"""Static geometry reuse must preserve exact inputs and invalidation semantics."""
from dataclasses import dataclass
import importlib.util
from pathlib import Path
import random
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock

import shapely
from shapely.geometry import Polygon, box

from scenic_integration.geometry_cache import install_geometry_cache


@dataclass(frozen=True)
class NetworkMetadata:
    contents: str


def polygon_union(polys, buf=0, tolerance=0, holeTolerance=0.002):
    if not polys:
        return Polygon()
    polys = tuple(polys)
    return shapely.union_all([poly.buffer(buf) for poly in polys]).buffer(-buf)


class GeometryCacheTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "map.xml"
        self.path.write_text("first")
        self.original_union = Mock(side_effect=polygon_union)
        self.original_metadata = Mock(side_effect=lambda path: NetworkMetadata(Path(path).read_text()))
        self.regions = SimpleNamespace(polygonUnion=self.original_union)
        self.metadata = SimpleNamespace(load_network_metadata=self.original_metadata,
                                        NetworkMetadata=NetworkMetadata)
        self.polygons = (box(0, 0, 4, 4), box(2, 2, 8, 8))

    def install(self, **kwargs):
        restore = install_geometry_cache(self.regions, self.metadata, **kwargs)
        self.addCleanup(restore)
        return restore

    def test_caches_exact_polygon_output_without_normalizing_input(self):
        expected = polygon_union(self.polygons).wkb
        self.install()
        first = self.regions.polygonUnion(self.polygons)
        copy = tuple(shapely.from_wkb(poly.wkb) for poly in self.polygons)
        self.assertIs(first, self.regions.polygonUnion(iter(copy)))
        self.assertEqual(first.wkb, expected)
        self.assertEqual(self.original_union.call_count, 1)
        # Equivalent unions with different ordering/ring starts remain distinct:
        # GEOS output ordering affects Scenic's subsequent seeded sampling.
        self.regions.polygonUnion(self.polygons[::-1])
        ring = list(self.polygons[0].exterior.coords)[:-1]
        rotated = Polygon(ring[1:] + ring[:1])
        self.regions.polygonUnion((rotated, self.polygons[1]))
        self.assertEqual(self.original_union.call_count, 3)

    def test_keys_include_every_option_exact_types_and_srid(self):
        self.install()
        self.regions.polygonUnion(self.polygons)
        self.regions.polygonUnion(self.polygons, buf=0.0)
        self.regions.polygonUnion(self.polygons, buf=0.1)
        self.regions.polygonUnion(self.polygons, tolerance=0.1)
        self.regions.polygonUnion(self.polygons, holeTolerance=0.1)
        self.regions.polygonUnion(tuple(shapely.set_srid(poly, 4326) for poly in self.polygons))
        self.assertEqual(self.original_union.call_count, 6)

    def test_lru_and_size_limits_bound_retained_polygons(self):
        self.install(max_entries=1)
        self.regions.polygonUnion(self.polygons)
        self.regions.polygonUnion(self.polygons, buf=0.1)
        self.regions.polygonUnion(self.polygons)
        self.assertEqual(self.original_union.call_count, 3)

    def test_oversized_and_disabled_polygon_reuse_pass_through(self):
        for limit in (0, 1, sum(len(poly.wkb) for poly in self.polygons)):
            with self.subTest(max_bytes=limit):
                restore = self.install(max_bytes=limit)
                self.original_union.reset_mock()
                self.regions.polygonUnion(self.polygons)
                self.regions.polygonUnion(self.polygons)
                self.assertEqual(self.original_union.call_count, 2)
                restore()

    def test_empty_input_and_failed_operation_preserve_original_behavior(self):
        self.install()
        self.assertTrue(self.regions.polygonUnion(None).is_empty)
        self.assertTrue(self.regions.polygonUnion([]).is_empty)
        self.original_union.side_effect = ValueError("invalid geometry")
        for _ in range(2):
            with self.assertRaisesRegex(ValueError, "invalid geometry"):
                self.regions.polygonUnion(self.polygons)
        self.assertEqual(self.original_union.call_count, 4)

    def test_xml_reuses_immutable_metadata_and_invalidates_changed_file(self):
        self.install()
        first = self.metadata.load_network_metadata(self.path)
        self.assertIs(first, self.metadata.load_network_metadata(self.path.parent / "." / self.path.name))
        self.assertEqual(self.original_metadata.call_count, 1)
        self.path.write_text("changed XML")
        second = self.metadata.load_network_metadata(self.path)
        self.assertIsNot(second, first)
        self.assertEqual(second.contents, "changed XML")
        self.path.unlink()
        with self.assertRaises(FileNotFoundError):
            self.metadata.load_network_metadata(self.path)

    def test_mutable_metadata_and_changes_during_read_are_not_retained(self):
        self.install()
        self.original_metadata.side_effect = lambda path: {}
        self.assertIsNot(self.metadata.load_network_metadata(self.path),
                         self.metadata.load_network_metadata(self.path))
        count = 0

        def changing(path):
            nonlocal count
            count += 1
            self.path.write_text(str(count) * count)
            return NetworkMetadata("before edit")

        self.original_metadata.side_effect = changing
        self.metadata.load_network_metadata(self.path)
        self.metadata.load_network_metadata(self.path)
        self.assertEqual(count, 2)

    def test_metadata_lru_eviction_and_zero_entry_limit(self):
        restore = self.install(max_entries=1)
        second_path = self.path.with_name("other.xml")
        second_path.write_text("second")
        self.metadata.load_network_metadata(self.path)
        self.metadata.load_network_metadata(second_path)
        self.metadata.load_network_metadata(self.path)
        self.assertEqual(self.original_metadata.call_count, 3)
        restore()
        self.install(max_entries=0)
        self.metadata.load_network_metadata(self.path)
        self.metadata.load_network_metadata(self.path)
        self.assertEqual(self.original_metadata.call_count, 5)

    def test_restore_is_idempotent_and_preserves_later_hooks(self):
        restore = self.install()
        restore()
        restore()
        self.assertIs(self.regions.polygonUnion, self.original_union)
        self.assertIs(self.metadata.load_network_metadata, self.original_metadata)
        restore = self.install()
        other_union, other_metadata = object(), object()
        self.regions.polygonUnion = other_union
        self.metadata.load_network_metadata = other_metadata
        restore()
        self.assertIs(self.regions.polygonUnion, other_union)
        self.assertIs(self.metadata.load_network_metadata, other_metadata)

    def test_invalid_limits(self):
        for name in ("max_entries", "max_bytes"):
            for value in (-1, True, 1.5):
                with self.subTest(name=name, value=value), self.assertRaises(ValueError):
                    install_geometry_cache(self.regions, self.metadata, **{name: value})


@unittest.skipUnless(importlib.util.find_spec("scenic"), "Requires the current Scenic installation")
class ScenicGeometryCacheTests(unittest.TestCase):
    def test_fresh_regions_keep_orientation_elevation_and_seeded_sampling(self):
        from scenic.core import regions
        from scenic.core.vectors import Orientation, VectorField

        state = random.getstate()
        self.addCleanup(random.setstate, state)
        metadata = SimpleNamespace(load_network_metadata=lambda path: None)
        field = VectorField("first", lambda _: Orientation.fromEuler(0.3, 0, 0))
        other_field = VectorField("second", lambda _: Orientation.fromEuler(-0.7, 0, 0))
        left = regions.PolygonalRegion(polygon=box(0, 0, 4, 4), z=7, orientation=field)
        right = regions.PolygonalRegion(polygon=box(3, 3, 8, 8), z=7, orientation=other_field)
        baseline = regions.PolygonalRegion.unionAll((left, right))
        random.seed(33)
        expected = [baseline.uniformPointInner() for _ in range(100)]
        expected_rng = random.getstate()
        self.addCleanup(install_geometry_cache(regions, metadata))
        first = regions.PolygonalRegion.unionAll((left, right))
        second = regions.PolygonalRegion.unionAll((left, right))
        self.assertIsNot(first, second)
        self.assertIsNot(first.orientation, second.orientation)
        for candidate in (first, second):
            self.assertEqual(candidate.polygons.wkb, baseline.polygons.wkb)
            self.assertEqual(candidate.z, baseline.z)
            self.assertEqual(candidate.orientation[(1, 1, 7)], baseline.orientation[(1, 1, 7)])
            self.assertEqual(candidate.orientation[(6, 6, 7)], baseline.orientation[(6, 6, 7)])
            random.seed(33)
            self.assertEqual([candidate.uniformPointInner() for _ in range(100)], expected)
            self.assertEqual(random.getstate(), expected_rng)


if __name__ == "__main__":
    unittest.main()
