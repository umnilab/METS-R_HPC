"""Whole-road exclusions use prepared overlap metadata, never runtime clipping."""

from contextlib import ExitStack
import json
from pathlib import Path
import random
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import shapely
from shapely.geometry import MultiPolygon, Polygon, box
from shapely.geometry.base import BaseGeometry

try:
    from scenic.core.distributions import RejectionException
    from scenic.core.regions import PolygonalRegion, PolylineRegion
    from scenic.core.vectors import VectorField
    from scenic.domains.driving.road_sampling import RoadSampler
    from scenic.domains.driving.roads import Road
except ImportError:
    RoadSampler = None

from scenic_integration.demand import (
    _interior_overlaps, prepare_spawn_roads, sampled_spawn_road, spawn_region_outside_bubble,
)


def road(name, left, right):
    return Road(
        uid=f"road:{name}", id=name, polygon=box(left, 0, right, 4),
        centerline=PolylineRegion(points=[(left, 2), (right, 2)]),
        leftEdge=PolylineRegion(points=[(left, 4), (right, 4)]),
        rightEdge=PolylineRegion(points=[(left, 0), (right, 0)]),
        orientation=VectorField(name, lambda point: 0.4),
        lanes=(), forwardLanes=None, backwardLanes=None, sections=(), signals=(),
    )


class CountedRoads:
    def __init__(self, roads):
        self.roads = tuple(roads)
        self.scans = 0

    def __iter__(self):
        self.scans += 1
        return iter(self.roads)


def network(*roads, intersections=()):
    def no_query(*args, **kwargs):
        raise AssertionError("Spawn R-tree query")
    return SimpleNamespace(allRoads=CountedRoads(roads), intersections=intersections,
                           _rtree=SimpleNamespace(query=no_query))


def bubble(*uids):
    return SimpleNamespace(_bubble_element_uids=uids)


@unittest.skipUnless(RoadSampler, "Requires the METSR2 branch of the Scenic fork")
class SpawnRegionCacheTests(unittest.TestCase):
    def setUp(self):
        self.simulation = SimpleNamespace()
        self.first = road("first", 0, 10)
        self.second = road("second", 10, 20)
        self.partial = road("partial", 0, 2)
        self.network = network(self.first, self.second, self.partial)
        self.mapped = PolygonalRegion(polygon=box(0, 0, 20, 4))
        self.ids = ("first", "second")
        self.plan = prepare_spawn_roads(self.network, self.mapped, self.ids)

    def select(self, *uids):
        return spawn_region_outside_bubble(self.simulation, self.plan, bubble(*uids))

    def test_partial_overlap_removes_entire_road_but_boundary_contact_does_not(self):
        partial = self.select(self.partial.uid)
        self.assertIs(partial.plan, self.plan)
        self.assertEqual(partial.sampler.roads, (self.second,))
        touching = self.select(self.first.uid)
        self.assertEqual(touching.sampler.roads, (self.second,))
        self.assertEqual(touching.sampler.cumulative_areas, (40,))

    def test_overlap_uses_original_road_even_outside_its_mapped_fragment(self):
        mapped = PolygonalRegion(polygon=box(5, 0, 20, 4))
        plan = prepare_spawn_roads(self.network, mapped, self.ids)
        self.assertEqual(plan.sampler.areas, (20, 40))
        selection = spawn_region_outside_bubble(self.simulation, plan, bubble(self.partial.uid))
        self.assertEqual(selection.sampler.roads, (self.second,))

    def test_intersection_and_mapping_expanded_components_exclude_whole_roads(self):
        third = road("third", 30, 40)
        intersection = PolygonalRegion(polygon=box(19, 0, 21, 4))
        intersection.uid = "intersection:attached"
        road_network = network(self.first, self.second, third, self.partial,
                               intersections=(intersection,))
        plan = prepare_spawn_roads(road_network, PolygonalRegion(polygon=box(0, 0, 40, 4)),
                                   ("first", "second", "third"))
        # The union sources may include an attached intersection and a road added
        # by shared-native-road mapping repair, regardless of anchor adjacency.
        selection = spawn_region_outside_bubble(
            self.simulation, plan, bubble(self.partial.uid, intersection.uid)
        )
        self.assertEqual(selection.sampler.roads, (third,))

    def test_invalid_component_repairs_are_private_and_exclude_only_polygon_area(self):
        overlapping = MultiPolygon([box(1, 1, 3, 3), box(2, 1, 4, 3)])
        # The spike reaches the second road, but collapses to a line on repair.
        spike = Polygon([(1, 1), (3, 1), (3, 3), (1, 3), (1, 1), (12, 2), (1, 1)])
        collapsed = Polygon([(5, 0), (5, 4), (5, 2), (5, 0)])
        for geometry, expected in ((overlapping, (self.second,)),
                                   (spike, (self.second,)),
                                   (collapsed, (self.first, self.second))):
            with self.subTest(geometry=geometry):
                self.assertFalse(geometry.is_valid)
                original = geometry.wkb
                component = SimpleNamespace(uid="intersection:invalid", polygons=geometry)
                road_network = network(self.first, self.second, intersections=(component,))
                plan = prepare_spawn_roads(road_network, self.mapped, self.ids)
                self.assertEqual(plan.outside((component.uid,)).sampler.roads, expected)
                self.assertEqual(plan.sampler.roads, (self.first, self.second))
                self.assertEqual(plan.sampler.areas, (40, 40))
                self.assertIs(component.polygons, geometry)
                self.assertEqual(component.polygons.wkb, original)

    def test_valid_town12_polygons_with_geos_precision_conflict(self):
        fixture = Path(__file__).with_name("town12_overlap_pair.json")
        pair = json.loads(fixture.read_text(encoding="utf-8"))
        first, second = (shapely.from_wkb(bytes.fromhex(pair[key])) for key in ("a", "b"))
        self.assertTrue(first.is_valid)
        self.assertTrue(second.is_valid)
        original = first.wkb, second.wkb
        self.assertGreater(first.intersection(second).area, 0)
        self.assertEqual(list(_interior_overlaps(first, [second])), [True])
        self.assertEqual(list(_interior_overlaps(second, [first])), [True])
        self.assertEqual((first.wkb, second.wkb), original)

    def test_predicate_failure_fallback_preserves_boundary_only_exclusion(self):
        source = box(0, 0, 10, 4)
        candidates = [box(9, 0, 11, 4), box(10, 0, 20, 4)]
        with patch("shapely.relate_pattern", side_effect=shapely.errors.GEOSException("precision")):
            self.assertEqual(list(_interior_overlaps(source, candidates)), [True, False])

    def test_disconnected_xy_overlap_is_not_missed_by_road_id_only_exclusion(self):
        overpass = road("overpass", 0, 10)
        road_network = network(self.first, overpass, self.second)
        plan = prepare_spawn_roads(road_network, self.mapped, ("overpass", "second"))
        selection = spawn_region_outside_bubble(self.simulation, plan, bubble(self.first.uid))
        self.assertEqual(selection.sampler.roads, (self.second,))

    def test_fully_blocked_selection_rejects_clearly_without_sampling(self):
        blocked = self.select(self.first.uid, self.second.uid)
        self.assertEqual(blocked.sampler.roads, ())
        with self.assertRaisesRegex(RejectionException, "No eligible road area"):
            sampled_spawn_road(self.simulation, self.network, blocked, self.ids)

    def test_warm_and_equivalent_component_sets_reuse_selection(self):
        source = bubble(self.partial.uid)
        first = spawn_region_outside_bubble(self.simulation, self.plan, source)
        self.assertIs(spawn_region_outside_bubble(self.simulation, self.plan, source), first)
        self.assertIs(self.select(self.partial.uid, self.partial.uid), first)
        combined = self.select(self.partial.uid, self.first.uid)
        self.assertIs(self.select(self.first.uid, self.partial.uid), combined)
        self.assertIs(self.select(self.partial.uid), first)

    def test_unseen_transitions_and_points_use_prepared_data_without_geometry(self):
        scans = self.network.allRoads.scans
        def no_geometry(*args, **kwargs):
            raise AssertionError("Runtime spawn eligibility touched geometry")
        with ExitStack() as guards:
            guards.enter_context(patch.object(PolygonalRegion, "polygons", property(no_geometry)))
            for name in ("area", "bounds", "wkb"):
                guards.enter_context(patch.object(BaseGeometry, name, property(no_geometry)))
            for name in ("difference", "intersection", "relate_pattern"):
                guards.enter_context(patch.object(BaseGeometry, name, no_geometry))
            for name in ("STRtree", "difference", "intersection", "relate_pattern", "area", "bounds"):
                guards.enter_context(patch(f"shapely.{name}", side_effect=no_geometry))
            guards.enter_context(patch("scenic.core.regions.triangulatePolygon", side_effect=no_geometry))
            for uids, expected in (
                ((self.partial.uid,), (self.second,)),
                ((self.second.uid,), (self.first,)),
                ((), (self.first, self.second)),
                ((self.first.uid,), (self.second,)),
            ):
                selection = self.select(*uids)
                self.assertEqual(selection.sampler.roads, expected)
                selected = sampled_spawn_road(
                    self.simulation, self.network, selection, self.ids
                ).sample()
                self.assertIn(selected, expected)
                point = selected.uniformPointInner()
                self.assertAlmostEqual(point.heading.yaw, 0.4)
        self.assertEqual(self.network.allRoads.scans, scans)

    def test_missing_unknown_metadata_and_unprepared_origin_fail_explicitly(self):
        for invalid in (SimpleNamespace(), bubble("road:unknown")):
            with self.subTest(bubble=invalid), self.assertRaises(ValueError):
                spawn_region_outside_bubble(self.simulation, self.plan, invalid)
        with self.assertRaises(TypeError):
            spawn_region_outside_bubble(self.simulation, self.mapped, bubble())

    def test_filtering_preserves_random_state_and_subset_point_sequence(self):
        random.seed(871)
        before = random.getstate()
        selection = self.select(self.partial.uid)
        self.assertEqual(random.getstate(), before)
        self.assertIs(selection.sampler.roads[0], self.second)
        direct = self.plan.sampler.subset((1,))
        def draw(sampler):
            random.seed(913)
            result = []
            for _ in range(20):
                region = sampler.sample().sample()
                point = region.uniformPointInner()
                result.append((tuple(point), point.heading.yaw))
            return result
        self.assertEqual(draw(selection.sampler), draw(direct))

    def test_selection_cache_is_bounded_without_new_geometry(self):
        remote = tuple(road(f"remote-{index}", 100 + 2 * index, 101 + 2 * index)
                       for index in range(130))
        road_network = network(self.first, *remote)
        plan = prepare_spawn_roads(road_network, self.mapped, ("first",))
        first = spawn_region_outside_bubble(self.simulation, plan, bubble(remote[0].uid))
        for component in remote[1:]:
            selection = spawn_region_outside_bubble(self.simulation, plan, bubble(component.uid))
            self.assertEqual(selection.sampler.roads, (self.first,))
            self.assertLessEqual(len(plan._selections), 128)
        self.assertEqual(len(plan._selections), 128)
        refreshed = spawn_region_outside_bubble(self.simulation, plan, bubble(remote[0].uid))
        self.assertIsNot(refreshed, first)
        self.assertEqual(refreshed.sampler.roads, first.sampler.roads)

    def test_two_simulations_share_only_static_selection_metadata(self):
        source = bubble(self.partial.uid)
        first = spawn_region_outside_bubble(self.simulation, self.plan, source)
        other = SimpleNamespace()
        second = spawn_region_outside_bubble(other, self.plan, source)
        self.assertEqual(first.sampler.roads, second.sampler.roads)
        self.assertIsNot(self.simulation._traffic_spawn_region_cache,
                         other._traffic_spawn_region_cache)


if __name__ == "__main__":
    unittest.main()
