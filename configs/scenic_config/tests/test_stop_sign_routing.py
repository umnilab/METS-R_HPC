"""Stop-route planner reuse and route validation without CARLA or PCLA.

Run with: python -m unittest discover -s configs/scenic_config/tests -p test_stop_sign_routing.py
"""
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from scenic_integration.stop_sign.routing import generate_route_via_stop
from scenic_integration.stop_sign.targets import StopSignCandidate


def location(x, y=0.0):
    return SimpleNamespace(x=float(x), y=float(y), z=0.0)


def waypoint(x, y=0.0, *, lane=-1):
    pose = location(x, y)
    pose.lane_id = lane
    return SimpleNamespace(
        road_id=1, lane_id=lane,
        transform=SimpleNamespace(location=pose, rotation=SimpleNamespace(yaw=0.0)),
    )


class StopRoutePlannerTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.output = Path(self.directory.name) / "routes" / "stop.xml"
        target = waypoint(0)
        target.next = lambda distance: [waypoint(distance)]
        self.world_map = SimpleNamespace(
            get_spawn_points=lambda: [],
            get_waypoint=lambda pose, **kwargs: waypoint(
                pose.x, pose.y, lane=getattr(pose, "lane_id", -1)),
        )
        self.world = SimpleNamespace(get_map=lambda: self.world_map)
        self.client = SimpleNamespace(get_world=lambda: self.world)
        self.start = location(-5)
        self.ego = SimpleNamespace(get_location=lambda: self.start)
        self.candidate = StopSignCandidate(
            index=0, actor_id="stop", route_location=target.transform.location,
            visual_location=location(0, 2), visual_extent_m=.65, source="test",
            approach_transform=waypoint(-5).transform, approach_distance_m=5,
            same_road_distance_m=5, road_id=1, route_is_junction=False, route_waypoint=target,
        )
        self.pcla = SimpleNamespace(
            location_to_waypoint=Mock(),
            route_maker=Mock(side_effect=lambda points, path: Path(path).write_text("<route/>")),
            interpolate_trajectory=Mock(side_effect=lambda world, anchors: (
                [], [(point.transform, "LANEFOLLOW") for point in (
                    waypoint(anchors[0].x), waypoint(0), waypoint(anchors[-1].x),
                )],
            )),
        )

    def generate(self, **kwargs):
        with patch("builtins.print"):
            return generate_route_via_stop(
                self.pcla, self.client, self.ego, self.candidate, self.output, 20.0, **kwargs)

    def test_existing_planner_is_reused_and_rejected_routes_are_not_written(self):
        # The first proposal jumps sideways immediately after the stop; its
        # replacement continues through the same lane to the next destination.
        invalid = [waypoint(-5), waypoint(0), waypoint(0, 3.5), waypoint(20, 3.5)]
        valid = [waypoint(-5), waypoint(0), waypoint(8), waypoint(16)]
        planner = SimpleNamespace(trace_route=Mock(side_effect=[
            [(point, "LANEFOLLOW") for point in invalid],
            [(point, "LANEFOLLOW") for point in valid],
        ]))
        self.pcla.location_to_waypoint.side_effect = AssertionError("Legacy planner must not be constructed")
        self.assertEqual(self.generate(route_planner=planner), self.output)
        self.assertEqual(planner.trace_route.call_count, 2)
        self.assertTrue(all(call.args[0] is self.start for call in planner.trace_route.call_args_list))
        self.assertEqual([call.args[1].x for call in planner.trace_route.call_args_list], [20.0, 16.0])
        self.pcla.location_to_waypoint.assert_not_called()
        self.pcla.route_maker.assert_called_once_with([valid[0], valid[-1]], str(self.output))
        self.pcla.interpolate_trajectory.assert_called_once_with(
            self.world, [valid[0].transform.location, valid[-1].transform.location])
        self.assertTrue(self.output.is_file())

    def test_existing_planner_must_still_reach_the_selected_stop_lane(self):
        wrong_lane = [waypoint(-5, lane=-2), waypoint(0, lane=-2), waypoint(30, lane=-2)]
        planner = SimpleNamespace(trace_route=Mock(return_value=[(point, None) for point in wrong_lane]))
        with self.assertRaisesRegex(RuntimeError, "continuous PCLA route"):
            self.generate(route_planner=planner)
        self.assertGreater(planner.trace_route.call_count, 1)
        self.pcla.location_to_waypoint.assert_not_called()
        self.pcla.route_maker.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_existing_planner_must_provide_sufficient_downstream_distance(self):
        short = [waypoint(-5), waypoint(0), waypoint(2)]
        planner = SimpleNamespace(trace_route=Mock(return_value=[(point, None) for point in short]))
        with self.assertRaisesRegex(RuntimeError, "continuous PCLA route"):
            self.generate(route_planner=planner)
        self.pcla.location_to_waypoint.assert_not_called()
        self.pcla.route_maker.assert_not_called()

    def test_lightweight_planner_can_return_waypoints_directly(self):
        route = [waypoint(-5), waypoint(0), waypoint(10), waypoint(20)]
        planner = SimpleNamespace(trace_route=Mock(return_value=route))
        self.assertEqual(self.generate(route_planner=planner), self.output)
        planner.trace_route.assert_called_once()
        self.pcla.location_to_waypoint.assert_not_called()
        self.pcla.route_maker.assert_called_once_with([route[0], route[-1]], str(self.output))

    def test_omitted_or_none_planner_preserves_existing_pcla_route_generation(self):
        route = [waypoint(-5), waypoint(0), waypoint(10), waypoint(20)]
        for kwargs in ({}, {"route_planner": None}):
            with self.subTest(kwargs=kwargs):
                self.pcla.location_to_waypoint.reset_mock(return_value=True)
                self.pcla.route_maker.reset_mock()
                self.pcla.location_to_waypoint.return_value = route
                self.assertEqual(self.generate(**kwargs), self.output)
                self.pcla.location_to_waypoint.assert_called_once()
                call = self.pcla.location_to_waypoint.call_args
                self.assertIs(call.args[0], self.client)
                self.assertIs(call.args[1], self.start)
                self.assertEqual(call.args[2].x, 20.0)
                self.pcla.route_maker.assert_called_once_with([route[0], route[-1]], str(self.output))

    def test_native_endpoint_route_must_preserve_stop_lane_before_writing(self):
        route = [waypoint(-5), waypoint(0), waypoint(10), waypoint(20)]
        planner = SimpleNamespace(trace_route=Mock(return_value=route))
        wrong_lane = [waypoint(-5, lane=-2), waypoint(0, lane=-2), waypoint(20, lane=-2)]
        self.pcla.interpolate_trajectory.side_effect = None
        self.pcla.interpolate_trajectory.return_value = (
            [], [(point.transform, "LANEFOLLOW") for point in wrong_lane],
        )
        with self.assertRaisesRegex(RuntimeError, "continuous PCLA route") as caught:
            self.generate(route_planner=planner)
        self.assertIn("does not preserve the selected stop lane", str(caught.exception.__cause__))
        self.pcla.route_maker.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_native_endpoint_route_must_not_backtrack_after_stop(self):
        route = [waypoint(-5), waypoint(0), waypoint(10), waypoint(20)]
        planner = SimpleNamespace(trace_route=Mock(return_value=route))
        native = [waypoint(-5), waypoint(0), waypoint(-1), waypoint(20)]
        self.pcla.interpolate_trajectory.side_effect = None
        self.pcla.interpolate_trajectory.return_value = (
            [], [(point.transform, "RIGHT") for point in native],
        )
        with self.assertRaisesRegex(RuntimeError, "continuous PCLA route"):
            self.generate(route_planner=planner)
        self.pcla.route_maker.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_two_anchor_route_keeps_junction_in_a_single_planning_leg(self):
        # Model PCLA's per-leg junction classification: a leg ending within a
        # turn lacks its exit direction, so neither the RIGHT command nor the
        # exit target survives navigation downsampling.
        route = [waypoint(-5), waypoint(0), waypoint(2), waypoint(20)]
        planner = SimpleNamespace(trace_route=Mock(return_value=route))
        planned = []

        def interpolate(world, anchors):
            planned.clear()
            for first, last in zip(anchors, anchors[1:]):
                command = "RIGHT" if first.x < 0 and last.x > 2 else "LANEFOLLOW"
                planned.extend((point.transform, command) for point in route
                               if first.x <= point.transform.location.x <= last.x)
            return [], list(planned)

        self.pcla.interpolate_trajectory.side_effect = interpolate
        self.generate(route_planner=planner)
        exported = self.pcla.route_maker.call_args.args[0]
        _, agent_plan = interpolate(self.world, [point.transform.location for point in exported])
        self.assertEqual({command for _, command in agent_plan}, {"RIGHT"})
        self.assertTrue(any(transform.location.x == 2 and command == "RIGHT"
                            for transform, command in agent_plan))


if __name__ == "__main__":
    unittest.main()
