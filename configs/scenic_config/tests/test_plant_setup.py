"""PlanT target points must match CARLA world poses on georeferenced maps."""
from collections import deque
from types import SimpleNamespace
import unittest

from scenic_integration.plant_setup import configure_plant_world_route


class Planner:
    def __init__(self, min_distance, max_distance):
        self.min_distance, self.max_distance = min_distance, max_distance
        self.route = deque()
        self.route_distances = deque()

    def set_route(self, route, gps=False):
        self.route.clear()
        # This fixture deliberately retains distance entries, like the native
        # planner. Reusing it would leave GPS-route distance caches behind.
        for transform, command in route:
            p = transform.location
            self.route.append(((p.x, p.y, p.z), command))
            self.route_distances.append(0)
        self.gps = gps


class Agent:
    def __init__(self):
        self._global_plan_world_coord = [
            (SimpleNamespace(location=SimpleNamespace(x=100.0, y=200.0, z=3.0)), "follow"),
            (SimpleNamespace(location=SimpleNamespace(x=110.0, y=200.0, z=3.0)), "left"),
        ]
        self._waypoint_planner = object()
        self.init_count = 0

    def _init(self, hd_map, vehicle):
        self.init_count += 1
        self._route_planner = Planner(7.5, 50)
        # Approximate the erroneous GPS-with-zero-reference route in the
        # installed initializer; it is far from this vehicle's world position.
        self._route_planner.route.append(((222639.0, -5160979.0, 3), "follow"))
        self._route_planner.route_distances.extend((0, 13.456))
        self.native_planner = self._route_planner
        self.init_arguments = (hd_map, vehicle)
        return vehicle


class PlanTSetupTests(unittest.TestCase):
    def test_georeferenced_route_is_replaced_with_matching_world_positions(self):
        agent = Agent()
        privileged = agent._waypoint_planner
        self.assertEqual(configure_plant_world_route(agent), {"plant_target_route_frame": "carla_world"})
        vehicle = object()
        self.assertIs(agent._init(None, vehicle), vehicle)
        planner = agent._route_planner
        self.assertEqual(list(planner.route), [((100.0, 200.0, 3.0), "follow"), ((110.0, 200.0, 3.0), "left")])
        # The second target is ten metres forward, not thousands of kilometres.
        self.assertEqual(planner.route[1][0][0] - 100.0, 10.0)
        self.assertFalse(planner.gps)
        self.assertIsNot(planner, agent.native_planner)
        self.assertEqual(len(planner.route_distances), len(agent._global_plan_world_coord))
        self.assertEqual((planner.min_distance, planner.max_distance), (7.5, 50))
        self.assertIs(agent._waypoint_planner, privileged)
        self.assertEqual(agent.init_arguments, (None, vehicle))

    def test_hook_is_idempotent_and_handles_reinitialization(self):
        agent = Agent()
        configure_plant_world_route(agent)
        original_hook = agent._init
        configure_plant_world_route(agent)
        self.assertIs(agent._init, original_hook)
        agent._init(None, None)
        agent._init(None, None)
        self.assertEqual(agent.init_count, 2)
        self.assertEqual(len(agent._route_planner.route), 2)

    def test_missing_or_malformed_route_cannot_start_native_initialization(self):
        for route in ([], [(SimpleNamespace(transform=object()), "follow")], [(object(),)]):
            with self.subTest(route=route):
                agent = Agent()
                agent._global_plan_world_coord = route
                configure_plant_world_route(agent)
                with self.assertRaisesRegex(RuntimeError, "PlanT"):
                    agent._init(None, None)
                self.assertEqual(agent.init_count, 0)

    def test_nonfinite_position_is_rejected(self):
        agent = Agent()
        agent._global_plan_world_coord[0][0].location.x = float("nan")
        configure_plant_world_route(agent)
        with self.assertRaisesRegex(RuntimeError, "nonfinite"):
            agent._init(None, None)


if __name__ == "__main__":
    unittest.main()
