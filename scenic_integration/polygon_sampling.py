"""Scoped reuse of Scenic polygon triangulations without changing sampling.

Exact WKB keys retain ring starts, winding, and component order. Geometrically
equivalent polygons are deliberately not normalized: Earcut's triangle order
affects seeded choices. Only preparation is cached; Scenic still draws points.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import itertools
from typing import Any, Callable


def prepare_polygon_sampling(region) -> bool:
    """Prewarm point sampling, excluding only confirmed zero-triangle regions.

    Clipping can leave precision-scale slivers with a positive Shapely area but
    no Earcut triangles. Scenic's stock and cached samplers both assert in that
    case. Verify that specific failure before treating the region as empty;
    unrelated assertions and triangulator errors must still propagate. No area
    tolerance is used, so small polygons which can be sampled remain eligible.
    """
    try:
        region._samplingData
    except AssertionError as error:
        if len(error.args) != 1 or error.args[0] is not region.polygons:
            raise
        from scenic.core.regions import triangulatePolygon

        if any(len(triangulatePolygon(polygon)) for polygon in region.polygons.geoms):
            raise
        return False
    return True


@dataclass(frozen=True)
class _Triangulation:
    triangles_and_bounds: tuple
    areas: tuple[float, ...]


class _ComponentCache:
    def __init__(self, triangulate, max_polygons, max_triangles, max_key_bytes):
        import numpy as np
        import shapely

        self.np = np
        self.shapely = shapely
        self.triangulate = triangulate
        self.max_polygons = max_polygons
        self.max_triangles = max_triangles
        self.max_key_bytes = max_key_bytes
        self.entries: OrderedDict[bytes, _Triangulation] = OrderedDict()
        self.triangle_count = 0
        self.key_bytes = 0

    def _prepare(self, polygon):
        # Keep the existing triangulator and its returned order. Convert once
        # for Shapely's vectorized operations, then retain ordinary Python floats.
        triangles = list(self.triangulate(polygon))
        triangle_array = self.np.asarray(triangles, dtype=object)
        self.shapely.prepare(triangle_array)
        bounds = self.shapely.bounds(triangle_array).tolist()
        areas = tuple(self.shapely.area(triangle_array).tolist())
        return _Triangulation(tuple(zip(triangles, map(tuple, bounds))), areas)

    def get(self, polygon):
        if not (self.max_polygons and self.max_triangles and self.max_key_bytes):
            return self._prepare(polygon)
        key = polygon.wkb
        entry = self.entries.get(key)
        if entry is not None:
            self.entries.move_to_end(key)
            return entry
        entry = self._prepare(polygon)
        size = len(entry.areas)
        # An oversized component is still sampled normally, without evicting
        # useful entries to retain something which cannot fit the cache.
        if size > self.max_triangles or len(key) > self.max_key_bytes:
            return entry
        while self.entries and (
            len(self.entries) >= self.max_polygons
            or self.triangle_count + size > self.max_triangles
            or self.key_bytes + len(key) > self.max_key_bytes
        ):
            previous_key, previous = self.entries.popitem(last=False)
            self.triangle_count -= len(previous.areas)
            self.key_bytes -= len(previous_key)
        self.entries[key] = entry
        self.triangle_count += size
        self.key_bytes += len(key)
        return entry

    def clear(self):
        self.entries.clear()
        self.triangle_count = self.key_bytes = 0


def install_polygon_sampling(
    regions_module: Any = None,
    *,
    max_polygons: int = 2048,
    max_triangles: int = 100000,
    max_key_bytes: int = 8 * 1024 * 1024,
) -> Callable[[], None]:
    """Optimize one worker batch; return an idempotent cache-clearing restore.

    This targets the current Scenic ``PolygonalRegion._samplingData`` contract.
    It uses Scenic's cached-property decorator, preserving its cache attribute
    and invalidation protocol. The bounded component LRU lives only until the
    returned hook is called. Any zero limit disables component reuse while
    keeping vectorized bounds/area preparation.
    """
    for name, value in (("max_polygons", max_polygons), ("max_triangles", max_triangles),
                        ("max_key_bytes", max_key_bytes)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{name} must be a nonnegative integer")
    if regions_module is None:
        from scenic.core import regions as regions_module

    region_class = regions_module.PolygonalRegion
    original = region_class._samplingData
    cache = _ComponentCache(regions_module.triangulatePolygon, max_polygons,
                            max_triangles, max_key_bytes)

    def _samplingData(self):
        triangles_and_bounds = []
        areas = []
        for polygon in self.polygons.geoms:
            entry = cache.get(polygon)
            triangles_and_bounds.extend(entry.triangles_and_bounds)
            areas.extend(entry.areas)
        assert triangles_and_bounds, self.polygons
        # Summing each component first, or using NumPy cumsum, can change float
        # rounding and therefore the selected triangle for a particular seed.
        return tuple(triangles_and_bounds), tuple(itertools.accumulate(areas))

    replacement = regions_module.cached_property(_samplingData)
    region_class._samplingData = replacement

    def restore():
        if region_class._samplingData is replacement:
            region_class._samplingData = original
        cache.clear()

    return restore
