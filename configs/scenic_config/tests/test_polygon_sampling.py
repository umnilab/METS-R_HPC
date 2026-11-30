"""Cached polygon preparation preserves triangle order, float sums, and RNG."""

from functools import wraps
import importlib.util
import itertools
import random
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import shapely
from shapely.geometry import MultiPolygon, Polygon, box
from shapely.ops import triangulate

from scenic_integration.polygon_sampling import (
    _ComponentCache, install_polygon_sampling, prepare_polygon_sampling,
)


def cached_property(function):
    """Match current Scenic's per-object cache and explicit clearer contract."""
    attribute = f"_cached_{function.__name__}"

    @wraps(function)
    def get(instance):
        if not hasattr(instance, attribute):
            setattr(instance, attribute, function(instance))
        return getattr(instance, attribute)

    def clear(instance):
        if hasattr(instance, attribute):
            delattr(instance, attribute)

    get._scenic_cache_clearer = clear
    return property(get)


def fixture_module():
    triangulator = Mock(side_effect=triangulate)

    class PolygonalRegion:
        def __init__(self, polygon):
            self.polygons = MultiPolygon([polygon]) if polygon.geom_type == "Polygon" else polygon

        @cached_property
        def _samplingData(self):
            triangles = []
            for polygon in self.polygons.geoms:
                triangles.extend(triangulator(polygon))
            assert triangles
            shapely.prepare(triangles)
            return tuple((tri, tri.bounds) for tri in triangles), tuple(itertools.accumulate(tri.area for tri in triangles))

        def uniformPointInner(self):
            triangles, areas = self._samplingData
            triangle, (minx, miny, maxx, maxy) = random.choices(triangles, cum_weights=areas)[0]
            while True:
                x, y = random.uniform(minx, maxx), random.uniform(miny, maxy)
                if shapely.intersects_xy(triangle, x, y):
                    return x, y

    return SimpleNamespace(PolygonalRegion=PolygonalRegion, cached_property=cached_property,
                           triangulatePolygon=triangulator)


def exact_data(data):
    triangles, cumulative = data
    return tuple((triangle.wkb, bounds) for triangle, bounds in triangles), cumulative


class PolygonSamplingTests(unittest.TestCase):
    def setUp(self):
        self.module = fixture_module()
        self.polygons = [box(0, 0, 2, 3), box(8, 2, 11, 9), box(-20, -10, -15, -9)]
        state = random.getstate()
        self.addCleanup(random.setstate, state)

    def install(self, **limits):
        restore = install_polygon_sampling(self.module, **limits)
        self.addCleanup(restore)
        return restore

    def test_exact_data_coordinates_and_rng_with_changed_component_order(self):
        geometries = [MultiPolygon(self.polygons), MultiPolygon(self.polygons[::-1]),
                      MultiPolygon([self.polygons[0].difference(box(1, 1, 4, 4)), *self.polygons[1:]])]
        expected = []
        for geometry in geometries:
            region = self.module.PolygonalRegion(geometry)
            random.seed(33)
            values = [region.uniformPointInner() for _ in range(100)]
            expected.append((exact_data(region._samplingData), values, random.getstate()))
        self.module.triangulatePolygon.reset_mock()
        self.install()
        for geometry, (data, values, state) in zip(geometries, expected):
            region = self.module.PolygonalRegion(geometry)
            random.seed(33)
            before = random.getstate()
            self.assertEqual(exact_data(region._samplingData), data)
            self.assertEqual(random.getstate(), before)
            self.assertEqual([region.uniformPointInner() for _ in range(100)], values)
            self.assertEqual(random.getstate(), state)
        self.assertEqual(self.module.triangulatePolygon.call_count, 4)

    def test_winding_and_ring_start_are_not_normalized_for_cache_keys(self):
        polygon = self.polygons[0]
        coordinates = list(polygon.exterior.coords)[:-1]
        versions = [polygon, Polygon(coordinates[1:] + coordinates[:1]), Polygon(coordinates[::-1])]
        self.install()
        for polygon in versions * 2:
            self.module.PolygonalRegion(polygon)._samplingData
        self.assertEqual(self.module.triangulatePolygon.call_count, 3)

    def test_original_descriptor_cache_clearer_and_idempotent_restore_are_preserved(self):
        original = self.module.PolygonalRegion._samplingData
        restore = self.install()
        region = self.module.PolygonalRegion(self.polygons[0])
        first = region._samplingData
        self.assertIs(first, region._samplingData)
        self.assertIn("_cached__samplingData", vars(region))
        self.module.PolygonalRegion._samplingData.fget._scenic_cache_clearer(region)
        self.assertEqual(exact_data(first), exact_data(region._samplingData))
        self.assertEqual(self.module.triangulatePolygon.call_count, 1)
        restore()
        restore()
        self.assertIs(self.module.PolygonalRegion._samplingData, original)
        self.assertEqual(exact_data(first), exact_data(region._samplingData))

    def test_restore_does_not_remove_a_later_hook(self):
        restore = self.install()
        other = property(lambda self: "later hook")
        self.module.PolygonalRegion._samplingData = other
        restore()
        self.assertIs(self.module.PolygonalRegion._samplingData, other)

    def test_cache_evicts_lru_under_each_memory_cap_and_releases_on_clear(self):
        for limits in ((2, 100, 10000), (10, 4, 10000), (10, 100, 2 * len(self.polygons[0].wkb))):
            with self.subTest(limits=limits):
                cache = _ComponentCache(triangulate, *limits)
                first = cache.get(self.polygons[0])
                cache.get(self.polygons[1])
                self.assertIs(cache.get(self.polygons[0]), first)
                cache.get(self.polygons[2])
                self.assertEqual(set(cache.entries), {self.polygons[0].wkb, self.polygons[2].wkb})
                self.assertLessEqual(len(cache.entries), limits[0])
                self.assertLessEqual(cache.triangle_count, limits[1])
                self.assertLessEqual(cache.key_bytes, limits[2])
                cache.clear()
                self.assertEqual((len(cache.entries), cache.triangle_count, cache.key_bytes), (0, 0, 0))

    def test_oversized_components_and_zero_caps_still_return_exact_data(self):
        expected = exact_data(self.module.PolygonalRegion(self.polygons[0])._samplingData)
        for limits in ((1, 1, 10000), (1, 100, 1), (0, 100, 10000)):
            cache = _ComponentCache(triangulate, *limits)
            for _ in range(2):
                entry = cache.get(self.polygons[0])
                self.assertEqual(exact_data((entry.triangles_and_bounds, tuple(itertools.accumulate(entry.areas)))), expected)
            self.assertFalse(cache.entries)

    def test_invalid_limits_fail_before_modifying_descriptor(self):
        original = self.module.PolygonalRegion._samplingData
        for name, value in (("max_polygons", -1), ("max_triangles", True), ("max_key_bytes", 2.5)):
            with self.assertRaises(ValueError):
                install_polygon_sampling(self.module, **{name: value})
        self.assertIs(self.module.PolygonalRegion._samplingData, original)


@unittest.skipUnless(importlib.util.find_spec("scenic"), "Requires the current Scenic installation")
class ScenicPolygonSamplingTests(unittest.TestCase):
    def test_preparation_does_not_hide_unrelated_assertions(self):
        from scenic.core import regions

        region = regions.PolygonalRegion(polygon=box(0, 0, 1, 1))
        for failure in (AssertionError("unexpected failure"), AssertionError(region.polygons)):
            def fail(_):
                raise failure

            with self.subTest(failure=failure), \
                 patch.object(regions.PolygonalRegion, "_samplingData", property(fail)):
                with self.assertRaises(AssertionError) as caught:
                    prepare_polygon_sampling(region)
                self.assertIs(caught.exception, failure)

    def test_real_earcut_holes_rejections_orientation_and_rng_are_unchanged(self):
        from scenic.core import regions
        from scenic.core.vectors import VectorField, Orientation

        orientation = VectorField("fixed", lambda _: Orientation.fromEuler(0.25, 0, 0))
        shape = Polygon([(0, 0), (6, 0), (7, 4), (3, 8), (-1, 5)],
                        [[(1, 1), (1, 3), (3, 3), (3, 1)]])
        geometry = MultiPolygon([shape, box(10, 10, 13, 15)])
        state = random.getstate()
        self.addCleanup(random.setstate, state)
        baseline = regions.PolygonalRegion(polygon=geometry, z=7, orientation=orientation)
        random.seed(301)
        expected = [baseline.uniformPointInner() for _ in range(300)]
        expected_state = random.getstate()
        data = exact_data(baseline._samplingData)
        restore = install_polygon_sampling(regions)
        self.addCleanup(restore)
        for _ in range(2):
            candidate = regions.PolygonalRegion(polygon=geometry, z=7, orientation=orientation)
            random.seed(301)
            self.assertEqual(exact_data(candidate._samplingData), data)
            actual = [candidate.uniformPointInner() for _ in range(300)]
            self.assertEqual(actual, expected)
            self.assertEqual(random.getstate(), expected_state)


if __name__ == "__main__":
    unittest.main()
