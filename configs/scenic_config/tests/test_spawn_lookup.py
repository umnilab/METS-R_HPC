"""Indexed spawn orientation keeps Scenic's ordered two-pass lookup semantics."""
import gc
import importlib.util
import math
import random
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import weakref

import shapely
from shapely.geometry import Polygon, box

from scenic_integration.spawn_lookup import install_spawn_lookup


class RejectionException(Exception):
    pass


class Heading:
    def __init__(self, name):
        self.name = name

    def __getitem__(self, point):
        return self.name, tuple(point)


class PolygonalRegion:
    def __init__(self, polygon, heading="road", z=0):
        self.polygons = polygon
        self.orientation = Heading(heading)
        self.z = z
        self.lazy = False
        self.contains_calls = self.distance_calls = 0

    def containsPoint(self, point):
        self.contains_calls += 1
        return shapely.intersects_xy(self.polygons, point[0], point[1])

    def distanceTo(self, point):
        self.distance_calls += 1
        point_z = point[2] if len(point) == 3 else 0
        return math.hypot(self.polygons.distance(shapely.Point(point[:2])), point_z - self.z)


class NetworkElement(PolygonalRegion):
    pass


class PiecewiseVectorField:
    def __init__(self, regions, tolerance=0, defaultHeading=None):
        self.regions = tuple(region for region in regions if region.orientation)
        self.tolerance = tolerance
        self.defaultHeading = defaultHeading
        self.value = self.valueAt

    def valueAt(self, point):
        for region in self.regions:
            if region.containsPoint(point):
                return region.orientation[point]
        if self.tolerance > 0:
            for region in self.regions:
                if region.distanceTo(point) <= self.tolerance:
                    return region.orientation[point]
        if self.defaultHeading is not None:
            return self.defaultHeading
        raise RejectionException("evaluated PiecewiseVectorField at undefined point")


class SpawnLookupTests(unittest.TestCase):
    def setUp(self):
        self.network = SimpleNamespace(elements={})
        self.original = PiecewiseVectorField.valueAt
        self.vectors = SimpleNamespace(
            PiecewiseVectorField=PiecewiseVectorField,
            RejectionException=RejectionException,
            isLazy=lambda value: getattr(value, "lazy", False),
            makeShapelyPoint=shapely.points,
        )
        self.regions = SimpleNamespace(PolygonalRegion=PolygonalRegion)
        self.roads = SimpleNamespace(NetworkElement=NetworkElement)
        self.restore = self.install()
        self.addCleanup(self.restore)

    def install(self, **kwargs):
        return install_spawn_lookup(self.vectors, self.regions, self.roads,
                                    min_regions=1, **kwargs)

    def road(self, polygon, heading="road", z=0):
        region = NetworkElement(polygon, heading, z)
        region.uid = str(len(self.network.elements))
        region.network = self.network
        self.network.elements[region.uid] = region
        return region

    def test_ordered_overlap_boundary_holes_and_distant_prefilter(self):
        right = self.road(box(1, 0, 3, 2), "right")
        distant = self.road(box(100, 100, 101, 101), "distant")
        left = self.road(box(0, 0, 2, 2), "left")
        hole = self.road(Polygon(
            [(-10, -10), (10, -10), (10, 10), (-10, 10)],
            holes=[[(-1, -1), (5, -1), (5, 3), (-1, 3)]],
        ), "hole")
        field = PiecewiseVectorField((hole, right, distant, left), defaultHeading="outside")
        self.assertEqual(field.value((1, 1)), ("right", (1, 1)))
        self.assertEqual(hole.contains_calls, 1)  # Bbox hit is not containment.
        self.assertEqual(distant.contains_calls, 0)
        self.assertEqual(left.contains_calls, 0)  # First match, not nearest road.
        self.assertEqual(field.value((50, 50)), "outside")

    def test_exact_pass_has_priority_over_tolerance_and_preserves_order(self):
        near = self.road(box(0, 0, 1, 1), "near")
        exact = self.road(box(1.5, 0, 2.5, 1), "exact")
        field = PiecewiseVectorField((near, exact), tolerance=1)
        self.assertEqual(field.value((2, .5)), ("exact", (2, .5)))
        self.assertEqual(near.distance_calls, 0)
        # Both are close: select the first region, not the closest one.
        self.assertEqual(field.value((1.25, .5)), ("near", (1.25, .5)))
        self.assertEqual(field.value((-1, .5)), ("near", (-1, .5)))

    def test_tolerance_uses_exact_geometry_and_three_dimensional_distance(self):
        road = self.road(box(0, 0, 1, 1), z=2)
        field = PiecewiseVectorField((road,), tolerance=.5, defaultHeading="outside")
        self.assertEqual(field.value((1.5, .5, 2)), ("road", (1.5, .5, 2)))
        self.assertEqual(field.value((1.5, .5, 3)), "outside")
        self.assertEqual(field.value((1.5, 1.5, 2)), "outside")  # Envelope corner.
        # Native containsPoint intentionally tests XY only.
        self.assertEqual(field.value((.5, .5, 20)), ("road", (.5, .5, 20)))

    def test_orientation_tolerance_and_default_remain_live(self):
        road = self.road(box(0, 0, 1, 1), "first")
        field = PiecewiseVectorField((road,), defaultHeading="outside")
        self.assertEqual(field.value((.5, .5)), ("first", (.5, .5)))
        road.orientation = Heading("second")
        self.assertEqual(field.value((.5, .5)), ("second", (.5, .5)))
        field.tolerance = 1
        self.assertEqual(field.value((2, .5)), ("second", (2, .5)))
        field.defaultHeading = "new outside"
        self.assertEqual(field.value((20, 20)), "new outside")

    def test_undefined_point_preserves_rejection(self):
        field = PiecewiseVectorField((self.road(box(0, 0, 1, 1)),))
        with self.assertRaisesRegex(RejectionException, "undefined point"):
            field.value((20, 20))

    def test_custom_lazy_non_network_and_noncanonical_regions_fall_back(self):
        class Custom(NetworkElement):
            def containsPoint(self, point):
                return True

        custom = Custom(box(0, 0, 1, 1), "custom")
        lazy = self.road(box(0, 0, 1, 1), "lazy")
        lazy.lazy = True
        unlinked = NetworkElement(box(0, 0, 1, 1), "unlinked")
        mutable = PolygonalRegion(box(0, 0, 1, 1), "ordinary")
        for region in (custom, lazy, unlinked, mutable):
            field = PiecewiseVectorField((region,), defaultHeading="outside")
            with patch("shapely.STRtree", side_effect=AssertionError("unexpected index")):
                self.assertEqual(field.value((20, 20)), self.original(field, (20, 20)))

    def test_tree_reuse_new_tuple_invalidation_and_no_rng_consumption(self):
        a = self.road(box(0, 0, 1, 1), "a")
        b = self.road(box(2, 0, 3, 1), "b")
        field = PiecewiseVectorField((a,), defaultHeading="outside")
        state = random.getstate()
        with patch("shapely.STRtree", wraps=shapely.STRtree) as build:
            for _ in range(100):
                self.assertEqual(field.value((.5, .5)), ("a", (.5, .5)))
            build.assert_called_once()
            field.regions = (b,)
            self.assertEqual(field.value((.5, .5)), "outside")
            self.assertEqual(field.value((2.5, .5)), ("b", (2.5, .5)))
            self.assertEqual(build.call_count, 2)
        self.assertEqual(random.getstate(), state)

    def test_bounded_cache_and_owner_collection(self):
        self.restore()
        self.restore = self.install(max_fields=1)
        self.addCleanup(self.restore)
        road = self.road(box(0, 0, 1, 1))
        a, b = PiecewiseVectorField((road,)), PiecewiseVectorField((road,))
        with patch("shapely.STRtree", wraps=shapely.STRtree) as build:
            for field in (a, b, a):
                field.value((.5, .5))
            self.assertEqual(build.call_count, 3)
        reference = weakref.ref(a)
        del field, a
        gc.collect()
        self.assertIsNone(reference())

    def test_restore_is_idempotent_and_preserves_later_hook(self):
        field = PiecewiseVectorField((self.road(box(0, 0, 1, 1)),))
        field.value((.5, .5))
        self.restore()
        self.restore()
        self.assertIs(PiecewiseVectorField.valueAt, self.original)
        with patch("shapely.STRtree", side_effect=AssertionError("restored hook built index")):
            self.assertEqual(field.value((.5, .5)), ("road", (.5, .5)))
        self.restore = self.install()
        later = lambda self, point: "later"
        PiecewiseVectorField.valueAt = later
        self.restore()
        self.assertIs(PiecewiseVectorField.valueAt, later)
        PiecewiseVectorField.valueAt = self.original


@unittest.skipUnless(importlib.util.find_spec("scenic"), "Requires Scenic installation")
class ScenicSpawnLookupTests(unittest.TestCase):
    def test_seeded_points_and_orientations_match_native_sampling(self):
        from scenic.core.regions import PolygonalRegion as ScenicRegion
        from scenic.core.vectors import VectorField
        from scenic.domains.driving.roads import NetworkElement as Element

        network = SimpleNamespace(elements={})
        roads = tuple(Element(uid=str(i), polygon=box(i * 3, 0, i * 3 + 2, 2),
                              orientation=VectorField(str(i), lambda _, i=i: i / 10))
                      for i in range(40))
        for road in roads:
            road.network = network
            network.elements[road.uid] = road
        state = random.getstate()
        self.addCleanup(random.setstate, state)
        original_region = ScenicRegion.unionAll(roads)
        random.seed(33)
        expected = [original_region.uniformPointInner() for _ in range(100)]
        expected_state = random.getstate()
        restore = install_spawn_lookup()
        self.addCleanup(restore)
        indexed_region = ScenicRegion.unionAll(roads)
        random.seed(33)
        actual = [indexed_region.uniformPointInner() for _ in range(100)]
        self.assertEqual(actual, expected)
        self.assertEqual(random.getstate(), expected_state)


if __name__ == "__main__":
    unittest.main()
