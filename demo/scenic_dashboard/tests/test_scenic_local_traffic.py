"""Scenic local-traffic maps and optional offline CARLA geometry.

Run with: python -m unittest discover -s demo/scenic_dashboard/tests -p test_scenic_local_traffic.py
"""
import importlib.util
import math
import os
from pathlib import Path
import random
import sys
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from demo.scenic_dashboard.tests._module_overrides import override_modules

original_directory = Path.cwd()
try:
    from demo.scenic_dashboard.support import cosim_runtime
finally:
    os.chdir(original_directory)


def module(name, **attributes):
    result = ModuleType(name)
    vars(result).update(attributes)
    return result


class LocalTrafficHelperTests(unittest.TestCase):
    def setUp(self):
        self.network, self.topology, self.region = object(), object(), object()
        self.map_path = Path("Town12.net.xml")
        self.metadata = SimpleNamespace(
            lane_mapping={"48_-1": ["lane-a", "connector-a", "lane-b"],
                          "99_2": ["connector-b"], "60_1": ["lane-c"], "empty": []},
            lane_indices={"lane-a": 0, "lane-b": 1, "lane-c": 2},
        )
        self.load = Mock(return_value=self.metadata)
        self.build = Mock(return_value=self.topology)
        self.connected = Mock(return_value=["connected-road"])
        self.modules = {
            "scenic.simulators.cosim.bubble_utils": module(
                "scenic.simulators.cosim.bubble_utils",
                BubbleTopology=SimpleNamespace(from_network=self.build), connected_bubble_roads=self.connected),
            "scenic.simulators.metsr.network_utils": module(
                "scenic.simulators.metsr.network_utils", load_network_metadata=self.load),
        }

    def test_metadata_retains_only_mapped_driving_lanes_and_forwards_anchor(self):
        with override_modules(self.modules):
            helper = cosim_runtime._local_traffic_helper(self.network, self.map_path)
        self.load.assert_called_once_with(self.map_path)
        self.build.assert_called_once_with(self.network)
        self.assertIs(helper.workspace.network, self.network)
        self.assertEqual(helper.scenic_to_metsr_map_lanes,
                         {"48_-1": ("lane-a", "lane-b"), "60_1": ("lane-c",)})
        self.assertEqual(helper._get_bubble_roads(self.region, anchor_road_id=48), ["connected-road"])
        self.connected.assert_called_once_with(self.topology, self.region, anchor_road_id=48)

    def test_invalid_sumo_metadata_stops_before_topology_or_traffic_selection(self):
        failure = ValueError("SUMO lane metadata does not match Town12")
        self.load.side_effect = failure
        with override_modules(self.modules):
            with self.assertRaises(ValueError) as raised:
                cosim_runtime._local_traffic_helper(self.network, self.map_path)
        self.assertIs(raised.exception, failure)
        self.build.assert_not_called()
        self.connected.assert_not_called()

    def test_zero_demand_needs_no_map_or_scenic_import(self):
        for local, total in ((0, 100), (8, 0)):
            with self.subTest(local=local, total=total):
                self.assertEqual(cosim_runtime._local_traffic_plan(
                    SimpleNamespace(local_commuters=local, num_commuters=total), None, None, 33), ())

    def test_local_plan_uses_helper_factory_and_caps_count_to_total_demand(self):
        load_network = Mock(return_value=self.network)
        roads = module("scenic.domains.driving.roads", Network=SimpleNamespace(fromFile=load_network))
        helper, world_map, candidate = object(), object(), object()
        poses = ((1., 2., 0., 0., 48, -1), (11., 2., 0., 0., 48, -1))
        args = SimpleNamespace(local_commuters=8, num_commuters=2, bubble_size=100,
                               opendrive_map="Town12.xodr", sumo_map=self.map_path)
        with override_modules({roads.__name__: roads}), \
                patch.object(cosim_runtime, "_local_traffic_helper", return_value=helper) as factory, \
                patch.object(cosim_runtime, "_local_commuter_poses", return_value=poses) as place:
            self.assertEqual(cosim_runtime._local_traffic_plan(args, world_map, candidate, 33), poses)
        load_network.assert_called_once_with("Town12.xodr", writeCache=False)
        factory.assert_called_once_with(self.network, self.map_path)
        place.assert_called_once_with(world_map, helper, candidate, 2, 33, 100)


def offline_geometry_available():
    try:
        return all(importlib.util.find_spec(name) is not None for name in
                   ("carla", "scenic", "scenic.simulators.cosim"))
    except (ImportError, ValueError):
        return False


@unittest.skipUnless(offline_geometry_available(), "Requires CARLA Python API and the Scenic co-simulation fork")
class LocalTown05GeometryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import carla
        from scenic.domains.driving.roads import Network
        cls.carla = carla
        road = ROOT / "data/CARLA/Town05/facility/road"
        cls.map_path, cls.sumo_path = road / "Town05.xodr", road / "Town05.net.xml"
        cls.world_map = carla.Map("Town05-offline", cls.map_path.read_text())
        cls.network = Network.fromFile(cls.map_path, writeCache=False)
        cls.helper = cosim_runtime._local_traffic_helper(cls.network, cls.sumo_path)

    def candidate(self, index=2):
        location = self.carla.Location(-222.214264, -3.909813, 0) if index == 2 else \
            self.carla.Location(117.186821, 1.418701, .016792)
        waypoint = self.world_map.get_waypoint(location)
        return SimpleNamespace(index=index, label=f"stop {index}", approach_transform=waypoint.transform)

    def poses(self, *, index=2, seed=33):
        return cosim_runtime._local_commuter_poses(self.world_map, self.helper, self.candidate(index), 8, seed, 100)

    def test_paired_runs_have_repeatable_poses_without_consuming_global_randomness(self):
        before = random.getstate()
        self.assertEqual(self.poses(), self.poses())
        self.assertEqual(random.getstate(), before)
        self.assertNotEqual(self.poses(), self.poses(seed=34))

    def test_poses_are_spaced_and_belong_to_mapped_connected_ordinary_lanes(self):
        from scenic.core.regions import CircularRegion
        for index in (2, 4):
            with self.subTest(stop=index):
                candidate = self.candidate(index)
                start = candidate.approach_transform.location
                anchor = self.world_map.get_waypoint(start)
                component = {str(road.id) for road in self.helper._get_bubble_roads(
                    CircularRegion(center=(start.x, -start.y), radius=80), anchor_road_id=anchor.road_id)}
                poses = self.poses(index=index)
                self.assertEqual(len(poses), 8)
                for i, (x, y, z, heading, road_id, lane_id) in enumerate(poses):
                    waypoint = self.world_map.get_waypoint(self.carla.Location(x, -y, z))
                    lane = self.network.laneAt((x, y))
                    self.assertFalse(waypoint.is_junction)
                    self.assertIn(str(road_id), component)
                    self.assertEqual((waypoint.road_id, waypoint.lane_id), (road_id, lane_id))
                    self.assertEqual((lane.road.id, lane.id), (road_id, lane_id))
                    self.assertTrue(self.helper.scenic_to_metsr_map_lanes[f"{road_id}_{lane_id}"])
                    self.assertLess(abs(z - start.z), 2)
                    self.assertGreaterEqual(math.hypot(x - start.x, y + start.y), 15)
                    self.assertLessEqual(math.hypot(x - start.x, y + start.y), 80)
                    self.assertTrue(all(math.hypot(x - other[0], y - other[1]) >= 10 for other in poses[:i]))
                    expected = -math.radians(waypoint.transform.rotation.yaw + 90)
                    self.assertLess(abs(math.remainder(heading - expected, 2 * math.pi)), math.radians(1))

    def test_too_small_region_reports_insufficient_physical_space(self):
        with self.assertRaisesRegex(RuntimeError, "spaced local commuter poses"):
            cosim_runtime._local_commuter_poses(self.world_map, self.helper, self.candidate(), 8, 33, 10)


if __name__ == "__main__":
    unittest.main()
