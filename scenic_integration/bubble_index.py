"""Batch-scoped indexes for the current Scenic co-simulation road topology.

Only candidate discovery changes: Scenic still performs the exact road/region
intersection test and its original connected-component selection. Sampling,
geometry, road ordering, and simulation ownership remain unchanged.
"""
from __future__ import annotations

from functools import wraps
from typing import Any, Callable
import weakref


class _TopologyIndex:
    """Static data only; never retain the topology which owns this index."""

    def __init__(self, topology: Any):
        self.roads = topology.roads
        self.intersections = topology.intersections
        self._road_tree = None
        self._road_indices = None
        self._intersections_by_road = None

    def road_candidates(self, polygon: Any) -> list[Any]:
        if self._road_tree is None:
            # Scenic's existing tree includes all network elements, not just
            # roads. Resolve its indices through the UID table and match exact
            # topology objects so lanes and unrelated roads cannot enter here.
            network = getattr(self.roads[0], "network", None) if self.roads else None
            try:
                tree = getattr(network, "_rtree", None)
                uids = getattr(network, "_uidForIndex", None)
                elements = getattr(network, "elements", None)
            except ReferenceError:  # NetworkElement.network is a weak proxy.
                tree = uids = elements = None
            if tree is not None and uids is not None and elements is not None:
                positions = {}
                for index, road in enumerate(self.roads):
                    positions.setdefault(id(road), index)
                indices = tuple(positions.get(id(elements[uid])) for uid in uids)
                # Synthetic or mixed-network topologies may not be fully
                # represented by one network's tree; retain the exact fallback.
                if set(indices) - {None} == set(positions.values()):
                    self._road_tree = tree
                    self._road_indices = indices

            if self._road_tree is None:
                from shapely import STRtree

                self._road_tree = STRtree([road.polygons for road in self.roads])
                self._road_indices = tuple(range(len(self.roads)))
        # STRtree query order is unspecified. Preserve the network's road order
        # before the exact Scenic test, including boundary contacts and z checks.
        selected = {self._road_indices[int(index)] for index in self._road_tree.query(polygon)}
        selected.discard(None)
        return [self.roads[index] for index in sorted(selected)]

    def intersections_for_roads(self, roads: Any) -> list[Any]:
        if self._intersections_by_road is None:
            by_road: dict[str, set[int]] = {}
            for index, intersection in enumerate(self.intersections):
                attached_roads = list(intersection.roads)
                attached_roads.extend(
                    maneuver.connectingLane.road
                    for maneuver in intersection.maneuvers
                    if maneuver.connectingLane is not None
                )
                for road in attached_roads:
                    by_road.setdefault(str(road.id), set()).add(index)
            self._intersections_by_road = by_road
        selected: set[int] = set()
        for road in roads:
            selected.update(self._intersections_by_road.get(str(road.id), ()))
        return [self.intersections[index] for index in sorted(selected)]


def install_bubble_index(bubble_module: Any = None) -> Callable[[], None]:
    """Install exact spatial prefilters and return an idempotent restore hook.

    Intended for one scenic worker batch. Indexes are private to this installation
    and released when each simulation's topology is collected or the hook is
    restored. ``bubble_module`` permits testing without importing CARLA/Scenic.
    """
    if bubble_module is None:
        from scenic.simulators.cosim import bubble_utils as bubble_module
    from shapely.geometry.base import BaseGeometry

    original_roads = bubble_module.connected_bubble_roads
    original_intersections = bubble_module.intersections_for_roads
    cache: dict[int, tuple[weakref.ReferenceType, _TopologyIndex]] = {}

    def index_for(topology):
        key = id(topology)
        entry = cache.get(key)
        if entry is not None and entry[0]() is topology:
            return entry[1]

        def discard(reference):
            current = cache.get(key)
            if current is not None and current[0] is reference:
                cache.pop(key, None)

        reference = weakref.ref(topology, discard)
        index = _TopologyIndex(topology)
        cache[key] = reference, index
        return index

    @wraps(original_roads)
    def connected_bubble_roads(topology, bubble_region, anchor_road_id=None):
        # Current runtime bubbles are CircularRegion/PolygonalRegion. Preserve
        # Scenic's generic/lazy-region behavior for any other representation.
        if getattr(bubble_region, "_isLazy", False):
            return original_roads(topology, bubble_region, anchor_road_id)
        if hasattr(bubble_region, "polygon"):
            polygon = bubble_region.polygon
        else:
            polygon = getattr(bubble_region, "polygons", None)
        if not isinstance(polygon, BaseGeometry):
            return original_roads(topology, bubble_region, anchor_road_id)
        candidates = [road for road in index_for(topology).road_candidates(polygon)
                      if road.intersects(bubble_region)]
        if anchor_road_id is None:
            return candidates
        candidate_ids = {str(road.id) for road in candidates}
        selected = set()
        pending = [str(anchor_road_id)]
        while pending:
            road_id = pending.pop()
            if road_id in selected or road_id not in candidate_ids:
                continue
            selected.add(road_id)
            pending.extend(topology.adjacency[road_id] - selected)
        return [road for road in candidates if str(road.id) in selected]

    @wraps(original_intersections)
    def intersections_for_roads(topology, roads):
        return index_for(topology).intersections_for_roads(roads)

    bubble_module.connected_bubble_roads = connected_bubble_roads
    bubble_module.intersections_for_roads = intersections_for_roads

    def restore():
        if bubble_module.connected_bubble_roads is connected_bubble_roads:
            bubble_module.connected_bubble_roads = original_roads
        if bubble_module.intersections_for_roads is intersections_for_roads:
            bubble_module.intersections_for_roads = original_intersections
        cache.clear()

    return restore
