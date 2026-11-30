"""Conservative classification of an interrupted off-road simulation."""
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scenic_integration.ego_departure import EgoOffRoad, classify_bubble_departure


class SimulationCreationError(Exception):
    pass


def location(x, y, z=0):
    return SimpleNamespace(x=x, y=y, z=z)


class EgoDepartureTests(unittest.TestCase):
    def setUp(self):
        self.pose = location(-933.063232, 3599.401855, 361.275940)
        self.waypoint = SimpleNamespace(
            road_id=135, lane_id=-2,
            transform=SimpleNamespace(
                location=location(-831.278931, 3599.217041, 363.298187)),
        )
        self.on_lane = None
        self.projected = self.waypoint
        self.road_map = Mock()
        self.road_map.get_waypoint.side_effect = (
            lambda point, *, project_to_road, lane_type:
            self.projected if project_to_road else self.on_lane
        )
        self.geometry = Mock()
        self.geometry.distance.return_value = 100.159527772
        self.point = Mock(return_value=object())
        self.simulation = SimpleNamespace(
            currentTime=1108, timestep=.05, bubble_size=100,
            ego=SimpleNamespace(carlaActor=Mock(get_location=Mock(return_value=self.pose))),
            map=self.road_map,
            bubble_topology=SimpleNamespace(roads_by_id={"135": object()}),
            workspace=SimpleNamespace(network=SimpleNamespace(
                drivableRegion=SimpleNamespace(polygons=self.geometry))),
        )
        self.error = SimulationCreationError(
            "The ego's CARLA road is absent from the Scenic bubble: road=135"
        )
        self.modules = patch.dict(sys.modules, {
            "carla": SimpleNamespace(LaneType=SimpleNamespace(Driving=object())),
            "scenic.core.simulators": SimpleNamespace(
                SimulationCreationError=SimulationCreationError),
            "shapely.geometry": SimpleNamespace(Point=self.point),
        })
        self.modules.start()
        self.addCleanup(self.modules.stop)

    def test_recorded_departure_has_serializable_evidence_and_original_error(self):
        import json

        result = classify_bubble_departure(self.simulation, self.error)
        self.assertIsInstance(result, EgoOffRoad)
        self.assertIn("55.40 s", str(result))
        self.assertIn(str(self.error), str(result))
        evidence = result.diagnostics
        self.assertEqual(evidence["projected_road_id"], "135")
        self.assertEqual(evidence["carla_location"]["z"], self.pose.z)
        self.assertAlmostEqual(evidence["projected_distance_m"], 101.78447, places=4)
        self.assertEqual(evidence["drivable_distance_m"], 100.159527772)
        self.point.assert_called_once_with(self.pose.x, -self.pose.y)
        json.dumps(evidence, allow_nan=False)

    def test_other_failures_and_same_text_with_wrong_exception_type_stay_fatal(self):
        for error in (
            RuntimeError(str(self.error)),
            SimulationCreationError("Error identifying associated ID for 6265"),
            SimulationCreationError("Cannot determine the ego's CARLA road for bubble selection"),
            KeyboardInterrupt(),
        ):
            with self.subTest(error=error):
                self.assertIsNone(classify_bubble_departure(self.simulation, error))
        self.road_map.get_waypoint.assert_not_called()

    def test_on_road_actor_and_missing_road_mapping_are_not_policy_failures(self):
        self.on_lane = self.waypoint
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))
        self.on_lane = None
        self.simulation.bubble_topology.roads_by_id = {}
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))

    def test_entire_bubble_must_be_outside_drivable_geometry(self):
        for distance in (0, 2, 99.9, 100, float("nan"), float("inf")):
            with self.subTest(distance=distance):
                self.geometry.distance.return_value = distance
                self.assertIsNone(classify_bubble_departure(self.simulation, self.error))
        self.geometry.distance.return_value = 150
        self.waypoint.transform.location = location(self.pose.x + 5, self.pose.y)
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))

    def test_setup_missing_actor_projection_and_failed_evidence_stay_fatal(self):
        self.simulation.currentTime = 0
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))
        self.simulation.currentTime = 1108
        self.projected = None
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))
        self.projected = self.waypoint
        actor = self.simulation.ego.carlaActor
        self.simulation.ego.carlaActor = None
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))
        self.simulation.ego.carlaActor = actor
        actor.get_location.side_effect = RuntimeError("RPC disconnected")
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))
        actor.get_location.side_effect = None
        self.geometry.distance.side_effect = ValueError("Geometry unavailable")
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))

    def test_nonfinite_locations_or_invalid_clock_and_radius_stay_fatal(self):
        for key, values in (
            ("bubble_size", (0, -1, float("nan"), float("inf"))),
            ("timestep", (0, float("nan"), float("inf"))),
        ):
            original = getattr(self.simulation, key)
            for value in values:
                with self.subTest(key=key, value=value):
                    setattr(self.simulation, key, value)
                    self.assertIsNone(classify_bubble_departure(self.simulation, self.error))
            setattr(self.simulation, key, original)
        self.pose.z = float("nan")
        self.assertIsNone(classify_bubble_departure(self.simulation, self.error))


if __name__ == "__main__":
    unittest.main()
