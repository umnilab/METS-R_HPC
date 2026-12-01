"""Spatial prefilters for the fixed road orientation fields used by Scenic dashboard.

The map's roads/lanes are static for one worker batch, as required by the network
cache. Only large fields made entirely from native network elements qualify.
Scenic still performs its exact containment/distance tests and evaluates the
selected orientation; point sampling and random-number consumption do not change.
"""
from __future__ import annotations

from collections import OrderedDict
from functools import wraps
import math
from numbers import Real
from typing import Any, Callable
import weakref


def install_spawn_lookup(
    vectors_module: Any = None,
    regions_module: Any = None,
    roads_module: Any = None,
    *,
    min_regions: int = 32,
    max_fields: int = 128,
) -> Callable[[], None]:
    """Index static road fields created/loaded during one batch; return cleanup.

    Class hooks are installed before Scenic loads or compiles the map. Existing
    fields whose ``value`` already holds the old bound method remain valid but
    may not benefit. Arbitrary/custom regions retain the original method. Map
    geometry must stay immutable during the batch; replace the field's regions
    tuple if changing its composition. Orientation and tolerance remain live.
    """
    for name, value in (("min_regions", min_regions), ("max_fields", max_fields)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    if vectors_module is None:
        from scenic.core import vectors as vectors_module
    if regions_module is None:
        from scenic.core import regions as regions_module
    if roads_module is None:
        from scenic.domains.driving import roads as roads_module
    import shapely
    from shapely.geometry import box

    field_class = vectors_module.PiecewiseVectorField
    polygon_class = regions_module.PolygonalRegion
    element_class = roads_module.NetworkElement
    native_element_types = frozenset(
        value for value in vars(roads_module).values()
        if isinstance(value, type) and issubclass(value, element_class)
    )
    original = field_class.valueAt
    cache = OrderedDict()
    active = True

    def index_for(field):
        regions = field.regions
        key = id(field)
        entry = cache.get(key)
        if entry is not None and entry[0]() is field and entry[1] is regions:
            cache.move_to_end(key)
            return entry[2]

        polygons = []
        eligible = isinstance(regions, tuple) and len(regions) >= min_regions
        if eligible:
            for region in regions:
                # Exclude overrides whose containment could extend beyond the
                # polygon envelope, and mutable/non-network scenario regions.
                if (type(region) not in native_element_types
                        or type(region).containsPoint is not polygon_class.containsPoint
                        or type(region).distanceTo is not polygon_class.distanceTo
                        or "containsPoint" in vars(region) or "distanceTo" in vars(region)
                        or vectors_module.isLazy(region)):
                    eligible = False
                    break
                network = getattr(region, "network", None)
                try:
                    canonical = network.elements.get(region.uid) if network is not None else None
                except ReferenceError:
                    canonical = None
                if canonical is not region:
                    eligible = False
                    break
                polygon = region.polygons
                if not isinstance(polygon, shapely.Geometry):
                    eligible = False
                    break
                polygons.append(polygon)
        tree = shapely.STRtree(polygons) if eligible else None

        def discard(reference):
            current = cache.get(key)
            if current is not None and current[0] is reference:
                cache.pop(key, None)

        cache[key] = weakref.ref(field, discard), regions, tree
        cache.move_to_end(key)
        while len(cache) > max_fields:
            cache.popitem(last=False)
        return tree

    @wraps(original)
    def value_at(self, point):
        # The public __getitem__ distribution wrapper remains untouched. Direct
        # lazy/custom calls must retain Scenic's original behavior as well.
        # Fields constructed during installation also keep this bound method in
        # ``value``; restoring the class alone would leave those wrappers active.
        if not active or vectors_module.isLazy(point):
            return original(self, point)
        tolerance = self.tolerance
        if not isinstance(tolerance, Real) or not math.isfinite(tolerance):
            return original(self, point)
        tree = index_for(self)
        if tree is None:
            return original(self, point)
        try:
            query_point = vectors_module.makeShapelyPoint(point)
        except (TypeError, ValueError):
            # E.g. user vector-convertible objects accepted by region methods.
            return original(self, point)
        if not isinstance(query_point, shapely.Point) or query_point.is_empty:
            return original(self, point)
        # Bounding boxes only prefilter. Native containment preserves holes,
        # contacts, and the original 2D PolygonalRegion containment semantics.
        for index in sorted(tree.query(query_point)):
            region = self.regions[int(index)]
            if region.containsPoint(point):
                return region.orientation[point]
        if tolerance > 0:
            x, y = query_point.x, query_point.y
            envelope = box(x - tolerance, y - tolerance, x + tolerance, y + tolerance)
            for index in sorted(tree.query(envelope)):
                region = self.regions[int(index)]
                # Keep Scenic's full distanceTo, including elevation. A buffer
                # approximation or an XY-only predicate would change this.
                if region.distanceTo(point) <= tolerance:
                    return region.orientation[point]
        if self.defaultHeading is not None:
            return self.defaultHeading
        raise vectors_module.RejectionException(
            "evaluated PiecewiseVectorField at undefined point"
        )

    field_class.valueAt = value_at

    def restore():
        nonlocal active
        active = False
        if field_class.valueAt is value_at:
            field_class.valueAt = original
        cache.clear()

    return restore
