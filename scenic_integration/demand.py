"""Tick-aligned mobility demand without a one-vehicle-per-tick limit."""
from __future__ import annotations

import math


def demand_budget(rate: float, duration: float) -> int:
    """Count arrivals at 0, 1/rate, ... strictly before ``duration``.

    A zero rate disables demand. Moving one representable float toward zero
    avoids an extra arrival when a product rounds just above an integer.
    """
    for value, name in ((rate, "mobility_demand_rate"), (duration, "duration")):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{name} must be a finite nonnegative number")
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"{name} must be a finite nonnegative number")
    total = rate * duration
    if not math.isfinite(total):
        raise ValueError("mobility_demand_rate * duration must be finite")
    return max(0, math.ceil(math.nextafter(total, -math.inf)))


def arrivals_through_tick(rate: float, timestep: float, duration: float, tick: int) -> int:
    """Cumulative demand through one tick's interval, clipped to run duration.

    An arrival is created at the start of the tick containing its requested
    time. This preserves fractional rates and supports several arrivals in one
    tick; timing differs from the ideal stream by less than one control tick.
    """
    if isinstance(timestep, bool) or not isinstance(timestep, (int, float)):
        raise ValueError("timestep must be finite and positive")
    if not math.isfinite(timestep) or timestep <= 0:
        raise ValueError("timestep must be finite and positive")
    if isinstance(tick, bool) or not isinstance(tick, int) or tick < 0:
        raise ValueError("tick must be a nonnegative integer")
    return demand_budget(rate, min((tick + 1) * timestep, duration))


def origin_region(network, mapped_region, road_ids):
    """Restrict background positions to the selected mapped OpenDRIVE roads."""
    if not road_ids:
        return mapped_region
    from scenic.core.regions import PolygonalRegion

    selected = frozenset(str(road_id) for road_id in road_ids)
    roads = tuple(road for road in network.roads if str(road.id) in selected)
    if not roads:
        raise ValueError("Traffic origins contain no roads in the loaded Scenic map")
    region = PolygonalRegion.unionAll(roads).intersect(mapped_region)
    if getattr(region, "size", 0) <= 0:
        raise ValueError("Traffic origins contain no mapped driving area")
    return region


class SpawnRoadSelection:
    """A fixed subset of initialized roads; no sampled choices are retained."""

    def __init__(self, plan, sampler):
        self.plan = plan
        self.sampler = sampler


def _overlap_polygon(geometry):
    """Return valid polygon area for predicates, without changing Scenic regions."""
    if geometry.is_valid:
        return geometry
    import shapely
    from shapely.geometry import Polygon

    repaired = shapely.make_valid(geometry)
    if repaired.geom_type in ("Polygon", "MultiPolygon"):
        return repaired
    # Invalid rings can collapse into lines/points. Those have no driving area
    # and their interiors must not count as positive-area road overlaps.
    pending, polygons = [repaired], []
    while pending:
        part = pending.pop()
        if part.geom_type == "Polygon":
            polygons.append(part)
        elif part.geom_type in ("MultiPolygon", "GeometryCollection"):
            pending.extend(part.geoms)
    return shapely.union_all(polygons) if polygons else Polygon()


def _interior_overlaps(polygon, candidates):
    """Test polygon interiors, with an overlay fallback for GEOS precision errors."""
    import numpy as np
    import shapely

    try:
        return shapely.relate_pattern(polygon, candidates, "T********")
    except shapely.errors.GEOSException:
        # GEOS can fail this predicate even for individually valid Town12
        # polygons. Isolate failing pairs, preserving the normal vectorized path
        # and exact boundary-only exclusion. Overlay handles these pairs without
        # rounding coordinates or changing any sampling geometry.
        overlaps = []
        for candidate in candidates:
            try:
                overlaps.append(shapely.relate_pattern(polygon, candidate, "T********"))
            except shapely.errors.GEOSException:
                overlaps.append(shapely.intersection(polygon, candidate).area > 0)
        return np.asarray(overlaps, dtype=bool)


class SpawnRoadPlan:
    """Static spawn polygons and sparse bubble-component overlap metadata.

    Preparation performs the only eligibility geometry operations. Runtime bubble
    changes select whole roads by component UID, reusing areas and triangulations.
    Overlap means positive polygon area; shared boundaries do not block a road.
    """

    def __init__(self, network, mapped_region, road_ids=()):
        import numpy as np
        import shapely
        from shapely.geometry import MultiPolygon

        from scenic.core.lazy_eval import isLazy
        from scenic.core.regions import PolygonalRegion, nowhere
        from scenic.domains.driving.road_sampling import RoadSampler

        from .polygon_sampling import prepare_polygon_sampling

        if mapped_region is not nowhere and (
            not isinstance(mapped_region, PolygonalRegion) or isLazy(mapped_region)
        ):
            raise TypeError("Traffic road preparation requires a fixed polygonal mapped region")
        self.network = network
        self.all_roads = network.allRoads
        self.road_ids = frozenset(str(road_id) for road_id in road_ids)
        # Build the public-ID index once. Preserve duplicate IDs and source order.
        all_roads = tuple(self.all_roads)
        by_id = {}
        for index, road in enumerate(all_roads):
            by_id.setdefault(str(road.id), []).append(index)
        indices = (sorted(index for road_id in self.road_ids for index in by_id.get(road_id, ()))
                   if self.road_ids else range(len(all_roads)))
        roads, regions = [], []
        if mapped_region is not nowhere:
            geometry = mapped_region.polygons
            shapely.prepare(geometry)
            for index in indices:
                road = all_roads[index]
                polygon = road.polygons
                if polygon.is_empty or not math.isfinite(polygon.area) or polygon.area <= 0:
                    continue
                if geometry.covers(polygon):
                    region = road if road.z == mapped_region.z else PolygonalRegion(
                        polygon=polygon, orientation=road.orientation, z=mapped_region.z,
                        name=f"traffic spawn on road {road.id}",
                    )
                else:
                    # Static mapped-area limits are applied once, never to a bubble.
                    clipped = polygon.intersection(geometry)
                    if clipped.is_empty or not math.isfinite(clipped.area) or clipped.area <= 0:
                        continue
                    if clipped.geom_type == "GeometryCollection":
                        parts = []
                        for part in clipped.geoms:
                            if part.geom_type == "Polygon":
                                parts.append(part)
                            elif part.geom_type == "MultiPolygon":
                                parts.extend(part.geoms)
                        clipped = MultiPolygon(parts)
                    region = PolygonalRegion(
                        polygon=clipped, orientation=road.orientation, z=mapped_region.z,
                        name=f"traffic spawn on road {road.id}",
                    )
                # Positive area alone is insufficient for precision-scale
                # clipping slivers. Prewarm before assigning road/subset indices.
                if not prepare_polygon_sampling(region):
                    continue
                roads.append(road)
                regions.append(region)
        self.roads = tuple(roads)
        self.sampler = RoadSampler(regions)
        self._indices = frozenset(range(len(self.roads)))
        self._selections = {}
        components = {element.uid: element for element in
                      (*all_roads, *network.intersections) if not element.polygons.is_empty}
        # Tolerate map intersections containing overlapping/invalid rings.
        # Repair only private predicate copies; preserve road regions, area
        # weights, triangulations and component IDs used by Scenic and bubbles.
        overlap_polygons = {id(element): _overlap_polygon(element.polygons)
                            for element in (*all_roads, *network.intersections)}
        component_uids = tuple(components)
        polygons = tuple(overlap_polygons[id(element)] for element in components.values())
        bounds = np.asarray([polygon.bounds for polygon in polygons], dtype=float).reshape((-1, 4))
        blocked = {uid: set() for uid in component_uids}
        for road_index, road in enumerate(self.roads):
            # Cheap numeric bounds screen first, then test only possible interior
            # overlaps. Intersection polygons are needed only for GEOS failures.
            polygon = overlap_polygons[id(road)]
            if polygon.is_empty:
                continue
            minx, miny, maxx, maxy = polygon.bounds
            hits = np.flatnonzero((bounds[:, 0] < maxx) & (bounds[:, 2] > minx)
                                 & (bounds[:, 1] < maxy) & (bounds[:, 3] > miny))
            if len(hits):
                overlapping = _interior_overlaps(polygon, [polygons[index] for index in hits])
                for index in hits[overlapping]:
                    blocked[component_uids[index]].add(road_index)
        self._blocked_by_component = {uid: frozenset(indices) for uid, indices in blocked.items()}

    def outside(self, component_uids):
        """Exclude whole roads using initialized IDs, including on unseen transitions."""
        key = frozenset(component_uids)
        if not key.issubset(self._blocked_by_component):
            raise ValueError("Bubble component is outside the initialized spawn network; prepare spawn roads again")
        selection = self._selections.pop(key, None)
        if selection is None:
            blocked = set().union(*(self._blocked_by_component[uid] for uid in key))
            sampler = self.sampler.subset(sorted(self._indices - blocked))
            selection = SpawnRoadSelection(self, sampler)
        self._selections[key] = selection
        if len(self._selections) > 128:
            del self._selections[next(iter(self._selections))]
        return selection


def prepare_spawn_roads(network, mapped_region, road_ids=()):
    """Initialize road eligibility, overlap metadata and point sampling before ticks."""
    return SpawnRoadPlan(network, mapped_region, road_ids)


def spawn_region_outside_bubble(simulation, origin, bubble):
    """Return whole-road eligibility outside a road-based bubble, without geometry.

    ``origin`` must be prepared by ``prepare_spawn_roads`` before simulation.
    Any positive-area overlap with a bubble component excludes the entire original
    road, even if its mapped sampling fragment would lie outside the bubble.
    """
    if not isinstance(origin, SpawnRoadPlan):
        raise TypeError("Call prepare_spawn_roads before selecting outside-bubble spawn roads")
    components = getattr(bubble, "_bubble_element_uids", None)
    if components is None:
        raise ValueError("Spawn filtering requires road-based bubble component metadata")
    previous = getattr(simulation, "_traffic_spawn_region_cache", None)
    if (previous is not None and previous[0] is origin and previous[1] is bubble
            and previous[2] is components):
        return previous[3]
    selection = origin.outside(components)
    simulation._traffic_spawn_region_cache = (origin, bubble, components, selection)
    return selection


def sampled_spawn_road(simulation, network, allowed_region, road_ids=()):
    """Draw one area-weighted road from an initialized selection; never clip roads."""
    from scenic.core.distributions import RejectionException

    if isinstance(allowed_region, SpawnRoadPlan):
        plan, sampler = allowed_region, allowed_region.sampler
    elif isinstance(allowed_region, SpawnRoadSelection):
        plan, sampler = allowed_region.plan, allowed_region.sampler
    else:
        raise TypeError("Call prepare_spawn_roads before sampling traffic roads")
    if (plan.network is not network or plan.all_roads is not network.allRoads
            or plan.road_ids != frozenset(str(road_id) for road_id in road_ids)):
        raise ValueError("Spawn network or origins changed; prepare spawn roads again")
    if not sampler.roads:
        raise RejectionException("No eligible road area in the traffic spawn region")
    simulation._traffic_road_sampler = (network, plan, sampler)
    return sampler.sample()
