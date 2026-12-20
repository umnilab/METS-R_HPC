"""Optional regression for the three Scenic dashboard stop approaches; no servers needed."""
from dataclasses import replace
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest


ROOT = Path(__file__).resolve().parents[3]


def dependencies_available(*names):
    try:
        return all(importlib.util.find_spec(name) is not None for name in names)
    except (ImportError, ValueError):
        return False


@unittest.skipUnless(dependencies_available("carla", "scenic", "scenic.simulators.cosim"),
                     "Requires CARLA Python API and the Scenic co-simulation fork")
class Town12BubbleMappingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from scenic.core.regions import CircularRegion
        from scenic.domains.driving.roads import Network
        from scenic.simulators.cosim import bubble_utils
        from scenic.simulators.metsr import network_utils, routing_utils

        road_path = ROOT / "data/CARLA/Town12/facility/road"
        if not (road_path / "Town12.xodr").is_file():
            raise unittest.SkipTest("Town12 OpenDRIVE geometry is not installed")
        cls.network = Network.fromFile(road_path / "Town12.xodr", writeCache=False)
        cls.topology = bubble_utils.BubbleTopology.from_network(cls.network)
        cls.metadata = network_utils.load_network_metadata(road_path / "Town12.net.xml")
        cls.module = routing_utils
        # Scenic XY coordinates and CARLA road IDs from the failed batch's
        # three stop approaches. Candidate 108 includes connector road 6265.
        approaches = (
            (98, 808, (-1173.408203125, -3665.968994140625)),
            (108, 587, (-981.0108642578125, -3791.1044921875)),
            (43, 198, (-1609.382568359375, -3789.673095703125)),
        )
        cls.bubbles = {
            candidate: tuple(bubble_utils.connected_bubble_roads(
                cls.topology, CircularRegion(center=center, radius=100), anchor))
            for candidate, anchor, center in approaches
        }

    def test_failed_connector_retains_geometry_without_inventing_native_ownership(self):
        from scenic_integration.bubble_mapping import install_bubble_mapping

        # The current Town12 export maps 6265 to :6244_5_0. Recreate the
        # missing connector in a copy so the regression also covers that export.
        lanes = {key: values for key, values in self.metadata.lane_mapping.items()
                 if key.rsplit("_", 1)[0] != "6265"}
        metadata = replace(self.metadata, lane_mapping=lanes)
        state = SimpleNamespace(metadata=metadata, controlled_roads={})
        roads = self.bubbles[108]
        original = self.module.classify_bubble_roads
        with self.assertRaisesRegex(AssertionError, "associated ID for 6265"):
            original(state, roads, self.topology.roads_by_id)
        represented = tuple(road for road in roads
                            if str(road.id) in metadata.roads_by_scenic)
        expected = original(state, represented, self.topology.roads_by_id)
        mapping_before = dict(metadata.roads_by_scenic)
        restore = install_bubble_mapping(self.module)
        try:
            actual = self.module.classify_bubble_roads(state, roads, self.topology.roads_by_id)
        finally:
            restore()
        self.assertEqual([id(road) for road in actual.roads], [id(road) for road in roads])
        self.assertEqual(actual.native_road_ids, expected.native_road_ids)
        self.assertEqual(actual.entering, expected.entering)
        self.assertEqual(actual.leaving, expected.leaving)
        self.assertNotIn("6265", actual.native_road_ids)
        self.assertEqual(dict(metadata.roads_by_scenic), mapping_before)
        self.assertEqual(state.controlled_roads, {})
        # The sampled ego itself is on a mapped ordinary road/lane.
        self.assertTrue(self.metadata.roads_by_scenic["587"])
        self.assertTrue(self.metadata.lane_mapping["587_-1"])

    def test_fully_mapped_approaches_keep_native_classification_unchanged(self):
        from scenic_integration.bubble_mapping import install_bubble_mapping

        state = SimpleNamespace(metadata=self.metadata, controlled_roads={})
        original = self.module.classify_bubble_roads
        candidates = (98, 43, 108) if "6265" in self.metadata.roads_by_scenic else (98, 43)
        expected = {candidate: original(state, self.bubbles[candidate], self.topology.roads_by_id)
                    for candidate in candidates}
        restore = install_bubble_mapping(self.module)
        try:
            for candidate, selection in expected.items():
                with self.subTest(candidate=candidate):
                    actual = self.module.classify_bubble_roads(
                        state, self.bubbles[candidate], self.topology.roads_by_id)
                    self.assertEqual(actual, selection)
        finally:
            restore()

    def test_missing_ordinary_road_mapping_still_fails(self):
        from scenic_integration.bubble_mapping import install_bubble_mapping

        mapping = {key: lanes for key, lanes in self.metadata.lane_mapping.items()
                   if key.rsplit("_", 1)[0] != "587"}
        metadata = replace(self.metadata, lane_mapping=mapping)
        state = SimpleNamespace(metadata=metadata, controlled_roads={})
        restore = install_bubble_mapping(self.module)
        try:
            with self.assertRaisesRegex(AssertionError, "associated ID for 587"):
                self.module.classify_bubble_roads(
                    state, self.bubbles[108], self.topology.roads_by_id)
        finally:
            restore()


if __name__ == "__main__":
    unittest.main()
