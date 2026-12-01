"""Reuse deterministic map operations during one fixed-template Scenic dashboard batch.

Scenic recompiles its driving model for every trial. The network cache retains
the road objects, but the model still rebuilds the road/shoulder polygon union
and reparses the SUMO XML. Cache only immutable Shapely outputs and immutable
network metadata; Scenic creates fresh regions, vector fields, scenarios and
vehicles on every compilation.
"""
from __future__ import annotations

from collections import OrderedDict
import math
from pathlib import Path
from typing import Any, Callable

from scenic_integration.network_cache import _fingerprint


def install_geometry_cache(
    regions_module: Any = None,
    metadata_module: Any = None,
    *,
    max_entries: int = 8,
    max_bytes: int = 32 * 1024 * 1024,
) -> Callable[[], None]:
    """Install bounded polygon/metadata caches and return their cleanup hook.

    Exact ordered WKB includes ring starts, coordinate precision and SRID. No
    geometric normalization is used: triangle order and seeded sampling must
    remain unchanged. Only Shapely 2 immutable geometries are retained. Key and
    result WKB sizes bound retained polygon data (excluding Python/GEOS object
    overhead). Metadata entries are bounded by ``max_entries`` and invalidated
    when the XML changes. Zero limits disable the corresponding reuse.
    """
    for name, value in (("max_entries", max_entries), ("max_bytes", max_bytes)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{name} must be a nonnegative integer")
    if regions_module is None:
        from scenic.core import regions as regions_module
    if metadata_module is None:
        from scenic.simulators.metsr import network_utils as metadata_module
    import shapely

    original_union = regions_module.polygonUnion
    original_metadata = metadata_module.load_network_metadata
    polygons: OrderedDict[Any, Any] = OrderedDict()
    metadata: OrderedDict[Any, Any] = OrderedDict()
    polygon_bytes = 0
    immutable_geometry = getattr(shapely, "Geometry", ())

    def union(polys, buf=0, tolerance=0, holeTolerance=0.002):
        nonlocal polygon_bytes
        if not max_entries or not max_bytes or not polys:
            return original_union(polys, buf=buf, tolerance=tolerance,
                                  holeTolerance=holeTolerance)
        # Match the original's materialization order, including generators.
        polys = tuple(polys)
        options = (buf, tolerance, holeTolerance)
        if (len(polys) < 2
                or any(not isinstance(poly, immutable_geometry) for poly in polys)
                or any(type(value) not in (int, float) or not math.isfinite(value)
                       for value in options)):
            return original_union(polys, buf=buf, tolerance=tolerance,
                                  holeTolerance=holeTolerance)
        keys = tuple(shapely.to_wkb(poly, include_srid=True) for poly in polys)
        size = sum(map(len, keys))
        key = (tuple((type(value), value) for value in options), keys)
        entry = polygons.get(key)
        if entry is not None:
            polygons.move_to_end(key)
            return entry[0]
        result = original_union(polys, buf=buf, tolerance=tolerance,
                                holeTolerance=holeTolerance)
        if size > max_bytes:
            return result
        size += len(shapely.to_wkb(result, include_srid=True))
        if size > max_bytes:
            return result
        while polygons and (len(polygons) >= max_entries
                            or polygon_bytes + size > max_bytes):
            _, previous = polygons.popitem(last=False)
            polygon_bytes -= previous[1]
        polygons[key] = result, size
        polygon_bytes += size
        return result

    def load_metadata(xml_path):
        if not max_entries:
            return original_metadata(xml_path)
        path = Path(xml_path).resolve()
        before = _fingerprint(path)
        if before is None:
            return original_metadata(xml_path)
        key = path, before
        if key in metadata:
            metadata.move_to_end(key)
            return metadata[key]
        result = original_metadata(xml_path)
        # Scenic's NetworkMetadata copies its inputs into immutable proxies.
        # Do not retain older forks' mutable dicts or custom loader results.
        metadata_type = getattr(metadata_module, "NetworkMetadata", None)
        frozen = getattr(getattr(type(result), "__dataclass_params__", None), "frozen", False)
        if (metadata_type is not None and isinstance(result, metadata_type)
                and frozen and before == _fingerprint(path)):
            for previous in tuple(metadata):
                if previous[0] == path:
                    metadata.pop(previous)
            metadata[key] = result
            while len(metadata) > max_entries:
                metadata.popitem(last=False)
        return result

    regions_module.polygonUnion = union
    metadata_module.load_network_metadata = load_metadata

    def restore():
        nonlocal polygon_bytes
        if regions_module.polygonUnion is union:
            regions_module.polygonUnion = original_union
        if metadata_module.load_network_metadata is load_metadata:
            metadata_module.load_network_metadata = original_metadata
        polygons.clear()
        metadata.clear()
        polygon_bytes = 0

    return restore
