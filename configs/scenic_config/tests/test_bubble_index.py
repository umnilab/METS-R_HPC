"""Exact bubble-selection checks; optional Town12 comparisons need no servers.

Set SCENIC_TOWN12_BENCHMARK=1 to also print an offline lookup microbenchmark.
"""
from dataclasses import dataclass
import gc
import importlib.util
import os
from pathlib import Path
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import weakref


ROOT = Path(__file__).resolve().parents[3]


def dependencies_available(*names):
    try:
        return all(importlib.util.find_spec(name) is not None for name in names)
    except (ImportError, ValueError):
        return False


@dataclass(frozen=True)
class Topology:
    roads: tuple
    intersections: tuple
    adjacency: dict


class Road:
    def __init__(self, road_id, polygon, *, z=0):
        self.id, self.polygons, self.z = road_id, polygon, z
        self.calls = 0

    def intersects(self, region):
        self.calls += 1
        return self.z == region.z and self.polygons.intersects(region.polygons)


@unittest.skipUnless(dependencies_available("shapely"), "Requires Shapely")
class BubbleIndexTests(unittest.TestCase):
    def setUp(self):
        from shapely.geometry import Polygon, box
        from scenic_integration.bubble_index import install_bubble_index

        self.right = Road(3, box(2, 0, 4, 2))
        self.far = Road(8, box(100, 100, 102, 102))
        self.middle = Road(2, box(0, 0, 2, 2))
        self.disconnected = Road(9, box(0, 0, 2, 2))
        self.left = Road(1, box(-2, 0, 0, 2))
        self.hole = Road(4, Polygon(
            [(-10, -10), (10, -10), (10, 10), (-10, 10)],
            holes=[[(-1, -1), (5, -1), (5, 3), (-1, 3)]],
        ))
        self.elevated = Road(7, box(0, 0, 2, 2), z=1)
        # Source order intentionally differs from spatial and road-ID order.
        self.roads = (self.right, self.far, self.middle, self.disconnected,
                      self.left, self.hole, self.elevated)
        self.topology = Topology(self.roads, (), {
            "1": frozenset({"2"}), "2": frozenset({"1", "3"}),
            "3": frozenset({"2"}), "4": frozenset(), "7": frozenset(),
            "8": frozenset(), "9": frozenset(),
        })
        self.region = SimpleNamespace(polygons=box(0, 0, 4, 2), z=0)
        self.original_connected = Mock(return_value=["unindexed road"])
        self.original_intersections = Mock(return_value=["unindexed intersection"])
        self.module = SimpleNamespace(connected_bubble_roads=self.original_connected,
                                      intersections_for_roads=self.original_intersections)
        self.restore = install_bubble_index(self.module)
        self.addCleanup(self.restore)

    def test_candidates_keep_source_order_boundary_contact_and_exact_geometry(self):
        actual = self.module.connected_bubble_roads(self.topology, self.region)
        self.assertEqual(actual, [self.right, self.middle, self.disconnected, self.left])
        self.original_connected.assert_not_called()
        self.assertEqual(self.far.calls, 0)
        self.assertEqual(self.hole.calls, 1)  # Bbox overlap alone would be incorrect.
        self.assertEqual(self.elevated.calls, 1)  # Original region semantics still apply.
        self.assertEqual(self.left.calls, 1)  # Touching boundaries count as intersections.

    def test_anchor_retains_only_connected_component_without_reordering(self):
        for anchor in (1, "1", 2, "3"):
            with self.subTest(anchor=anchor):
                self.assertEqual(self.module.connected_bubble_roads(
                    self.topology, self.region, anchor_road_id=anchor),
                    [self.right, self.middle, self.left])
        self.assertEqual(self.module.connected_bubble_roads(
            self.topology, self.region, anchor_road_id=9), [self.disconnected])
        for anchor in (8, "missing"):
            self.assertEqual(self.module.connected_bubble_roads(
                self.topology, self.region, anchor_road_id=anchor), [])

    def test_intersection_links_include_maneuvers_once_and_preserve_source_order(self):
        maneuver = SimpleNamespace(connectingLane=SimpleNamespace(road=self.middle))
        through_maneuver = SimpleNamespace(roads=(), maneuvers=(maneuver,))
        unrelated = SimpleNamespace(roads=(self.far,), maneuvers=())
        duplicate_links = SimpleNamespace(roads=(self.middle, self.middle), maneuvers=(maneuver,))
        no_connector = SimpleNamespace(roads=(self.left,),
                                       maneuvers=(SimpleNamespace(connectingLane=None),))
        topology = Topology(self.roads, (through_maneuver, unrelated, duplicate_links, no_connector),
                            self.topology.adjacency)
        self.assertEqual(self.module.intersections_for_roads(
            topology, (road for road in (self.middle, self.left))),
            [through_maneuver, duplicate_links, no_connector])
        self.assertEqual(self.module.intersections_for_roads(topology, []), [])
        self.original_intersections.assert_not_called()

    def test_non_polygon_region_delegates_without_changing_arguments_or_errors(self):
        region = SimpleNamespace(polygons=object())
        self.assertEqual(self.module.connected_bubble_roads(
            self.topology, region, anchor_road_id=2), ["unindexed road"])
        self.original_connected.assert_called_once_with(self.topology, region, 2)
        failure = RuntimeError("Scenic region requires sampling")
        self.original_connected.side_effect = failure
        with self.assertRaises(RuntimeError) as raised:
            self.module.connected_bubble_roads(self.topology, region)
        self.assertIs(raised.exception, failure)

    def test_lazy_region_delegates_even_when_it_exposes_a_polygon(self):
        self.region._isLazy = True
        self.assertEqual(self.module.connected_bubble_roads(
            self.topology, self.region, anchor_road_id=2), ["unindexed road"])
        self.original_connected.assert_called_once_with(self.topology, self.region, 2)
        self.assertTrue(all(road.calls == 0 for road in self.roads))

    def test_empty_network_and_distant_region_return_no_roads(self):
        from shapely.geometry import box

        self.assertEqual(self.module.connected_bubble_roads(Topology((), (), {}), self.region), [])
        distant = SimpleNamespace(polygons=box(1000, 1000, 1002, 1002), z=0)
        self.assertEqual(self.module.connected_bubble_roads(self.topology, distant), [])
        self.assertTrue(all(road.calls == 0 for road in self.roads))

    def test_index_reuses_geometry_and_does_not_keep_the_topology_alive(self):
        from shapely import STRtree

        with patch("shapely.STRtree", wraps=STRtree) as build:
            for _ in range(3):
                self.module.connected_bubble_roads(self.topology, self.region)
            build.assert_called_once()
        self.assertEqual(self.middle.calls, 3)
        self.assertEqual(self.far.calls, 0)
        reference = weakref.ref(self.topology)
        self.topology = None
        gc.collect()
        self.assertIsNone(reference())

    def test_existing_network_tree_maps_mixed_elements_by_uid_and_identity(self):
        from shapely import STRtree
        from shapely.geometry import box

        # A lane and a different road reuse topology road IDs. Neither is the
        # actual topology object, so neither may be treated as a candidate.
        lane = SimpleNamespace(id=self.far.id, polygons=box(0, 0, 1, 1))
        other_road = Road(self.far.id, box(0, 0, 1, 1))
        elements = {f"road_{road.id}": road for road in self.roads}
        elements.update(lane=lane, other_road=other_road, middle_alias=self.middle)
        # Deliberately differ from both topology order and elements insertion
        # order, and represent the middle road twice to exercise deduplication.
        uids = tuple(reversed(tuple(elements)))
        network = SimpleNamespace(elements=elements, _uidForIndex=uids,
            _rtree=STRtree([elements[uid].polygons for uid in uids]))
        for road in self.roads:
            road.network = network

        with patch("shapely.STRtree", side_effect=AssertionError("built a duplicate tree")):
            for _ in range(3):
                self.assertEqual(self.module.connected_bubble_roads(self.topology, self.region),
                                 [self.right, self.middle, self.disconnected, self.left])
            self.assertEqual(self.module.connected_bubble_roads(
                self.topology, self.region, anchor_road_id=2),
                [self.right, self.middle, self.left])
        self.assertEqual(self.middle.calls, 4)
        self.assertEqual(self.far.calls, 0)
        self.assertEqual(other_road.calls, 0)
        self.assertEqual(self.hole.calls, 4)
        self.assertEqual(self.elevated.calls, 4)

    def test_incomplete_network_tree_falls_back_without_dropping_roads(self):
        from shapely import STRtree

        self.right.network = SimpleNamespace(
            elements={"right": self.right}, _uidForIndex=("right",),
            _rtree=STRtree([self.right.polygons]))
        with patch("shapely.STRtree", wraps=STRtree) as build:
            self.assertEqual(self.module.connected_bubble_roads(self.topology, self.region),
                             [self.right, self.middle, self.disconnected, self.left])
            build.assert_called_once()

    def test_restore_is_idempotent_and_restores_original_functions(self):
        self.restore()
        self.restore()
        self.assertIs(self.module.connected_bubble_roads, self.original_connected)
        self.assertIs(self.module.intersections_for_roads, self.original_intersections)

    def test_restore_preserves_hooks_installed_by_a_later_owner(self):
        subsequent = Mock()
        self.module.connected_bubble_roads = subsequent
        self.restore()
        self.assertIs(self.module.connected_bubble_roads, subsequent)
        self.assertIs(self.module.intersections_for_roads, self.original_intersections)


@unittest.skipUnless(dependencies_available("carla", "scenic", "scenic.simulators.cosim"),
                     "Requires CARLA Python API and the Scenic co-simulation fork")
class Town12BubbleIndexTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from scenic.domains.driving.roads import Network
        from scenic.simulators.cosim import bubble_utils

        path = ROOT / "data/CARLA/Town12/facility/road/Town12.xodr"
        if not path.is_file():
            raise unittest.SkipTest("Town12 OpenDRIVE geometry is not installed")
        cls.module = bubble_utils
        cls.network = Network.fromFile(path, writeCache=False)
        cls.topology = bubble_utils.BubbleTopology.from_network(cls.network)

    def test_actual_town12_matches_current_scenic_at_known_ego_and_stop_positions(self):
        from scenic.core.regions import CircularRegion
        from scenic_integration.bubble_index import install_bubble_index

        # Scenic XY coordinates: the selected live ego pose, plus two distant
        # physical stop-sign approaches. No running CARLA world is needed.
        centers = ((-1173.3807373046875, -3665.984375),
                   (-3923.2, -2094.9), (-3678.4, -1150.0))
        regions = [CircularRegion(center=center, radius=100) for center in centers]
        original = self.module.connected_bubble_roads
        original_intersections = self.module.intersections_for_roads
        cases = []
        for region in regions:
            unanchored = original(self.topology, region)
            self.assertTrue(unanchored)
            for anchor in (None, str(unanchored[0].id), "missing-road"):
                roads = original(self.topology, region, anchor_road_id=anchor)
                cases.append((region, anchor, roads, original_intersections(self.topology, roads)))

        restore = install_bubble_index(self.module)
        try:
            for region, anchor, expected, intersections in cases:
                with self.subTest(center=tuple(region.center), anchor=anchor):
                    actual = self.module.connected_bubble_roads(self.topology, region, anchor_road_id=anchor)
                    self.assertEqual([id(road) for road in actual], [id(road) for road in expected])
                    self.assertEqual([id(item) for item in self.module.intersections_for_roads(self.topology, actual)],
                                     [id(item) for item in intersections])
            if os.environ.get("SCENIC_TOWN12_BENCHMARK") == "1":
                repeat = 10
                elapsed = []
                for query in (original, self.module.connected_bubble_roads):
                    started = time.perf_counter()
                    for _ in range(repeat):
                        for region in regions:
                            query(self.topology, region)
                    elapsed.append(time.perf_counter() - started)
                print("\nTown12 bubble lookup: "
                      f"{len(self.topology.roads)} roads, {len(regions) * repeat} queries; "
                      f"original={elapsed[0]:.6f}s indexed={elapsed[1]:.6f}s "
                      f"speedup={elapsed[0] / max(elapsed[1], 1e-12):.1f}x", flush=True)
        finally:
            restore()
        self.assertIs(self.module.connected_bubble_roads, original)
        self.assertIs(self.module.intersections_for_roads, original_intersections)


if __name__ == "__main__":
    unittest.main()
