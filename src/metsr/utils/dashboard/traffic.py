"""Map-independent traffic regions and scoped destination routing.

Callers supply the central region in OpenDRIVE/Scenic meters as
``(min_x, min_y, max_x, max_y)``. SUMO's XML ``netOffset`` is removed before
classification; CARLA's reversed Y coordinates must be converted by callers.
"""
from __future__ import annotations

from functools import wraps
import math
from pathlib import Path
from typing import Any
import xml.etree.ElementTree as ET


TRAFFIC_PATTERNS = ("to_city_center", "from_city_center", "uniform")


def _validated_bounds(bounds):
    try:
        values = tuple(bounds)
        if len(values) != 4 or any(isinstance(value, bool) for value in values):
            raise ValueError
        values = tuple(float(value) for value in values)
        if (not all(math.isfinite(value) for value in values)
                or values[0] >= values[2] or values[1] >= values[3]):
            raise ValueError
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("bounds must be finite (min_x, min_y, max_x, max_y) with positive area") from exc
    return values


def _intersects_box(start, end, bounds):
    """Test a complete segment, including crossings with both ends outside."""
    minimum, maximum = 0.0, 1.0
    for first, last, low, high in ((start[0], end[0], bounds[0], bounds[2]),
                                   (start[1], end[1], bounds[1], bounds[3])):
        delta = last - first
        if delta == 0:
            if not low <= first <= high:
                return False
            continue
        left, right = sorted(((low - first) / delta, (high - first) / delta))
        minimum, maximum = max(minimum, left), min(maximum, right)
        if minimum > maximum:
            return False
    return True


def _road_groups(sumo_map, bounds):
    """Group mapped driving roads using all their ordinary SUMO lane shapes."""
    bounds = _validated_bounds(bounds)
    root = ET.parse(Path(sumo_map)).getroot()
    location = root.find("location")
    offset = (location.get("netOffset", "0,0") if location is not None else "0,0")
    offset_x, offset_y = map(float, offset.split(","))
    if not math.isfinite(offset_x) or not math.isfinite(offset_y):
        raise ValueError("SUMO netOffset must contain finite coordinates")
    classifications: dict[str, list[bool]] = {}
    for edge in root.iterfind("edge"):
        if (edge.get("function", "").lower() == "internal"
                or edge.get("id", "").startswith(":")):
            continue
        if not any(marker in edge.get("type", "").lower()
                   for marker in ("highway", "driving")):
            continue
        for lane in edge.findall("lane"):
            if lane.get("type", "driving").lower() != "driving":
                continue
            try:
                int(lane.get("id", "").rsplit("_", 1)[1])
            except (IndexError, ValueError):
                continue
            denied = set(lane.get("disallow", "").split())
            allowed = set(lane.get("allow", "").split())
            if denied & {"all", "passenger"} or (allowed and not allowed & {"all", "passenger"}):
                continue
            road_ids = set()
            for parameter in lane.findall("param"):
                if parameter.get("key") == "origId":
                    road_ids.update(value.rsplit("_", 1)[0]
                                    for value in parameter.get("value", "").split()
                                    if "_" in value)
            if not road_ids:
                continue
            points = [(float(point.split(",")[0]) - offset_x,
                       float(point.split(",")[1]) - offset_y)
                      for point in lane.get("shape", "").split()]
            width = float(lane.get("width", "3.2")) / 2
            if not points or not all(math.isfinite(value) for point in points for value in point):
                raise ValueError(f"Mapped SUMO lane {lane.get('id')} has no finite geometry")
            if not math.isfinite(width) or width < 0:
                raise ValueError(f"Mapped SUMO lane {lane.get('id')} has invalid width")
            inside = all(bounds[0] + width <= x <= bounds[2] - width
                         and bounds[1] + width <= y <= bounds[3] - width for x, y in points)
            expanded = (bounds[0] - width, bounds[1] - width,
                        bounds[2] + width, bounds[3] + width)
            outside = not any(_intersects_box(first, last, expanded)
                              for first, last in zip(points, points[1:] or points))
            for road_id in road_ids:
                previous = classifications.setdefault(road_id, [True, True])
                previous[0] &= inside
                previous[1] &= outside
    all_roads = tuple(sorted(classifications))
    central = tuple(road for road in all_roads if classifications[road][0])
    outer = tuple(road for road in all_roads if classifications[road][1])
    return all_roads, central, outer


def traffic_parameters(sumo_map, pattern: str, *, bounds) -> dict[str, tuple[str, ...]]:
    """Return Scenic road-ID constraints for a requested traffic pattern.

    Roads crossing the center boundary belong to neither directional endpoint
    set. Uniform demand includes all mapped passenger driving roads.
    """
    if pattern not in TRAFFIC_PATTERNS:
        raise ValueError(f"traffic_pattern must be one of {TRAFFIC_PATTERNS}")
    bounds = _validated_bounds(bounds)
    all_roads, central, outer = _road_groups(sumo_map, bounds)
    if not all_roads:
        raise ValueError("SUMO map has no ordinary passenger driving roads with origId mappings")
    if pattern != "uniform" and (not central or not outer):
        raise ValueError(
            "Traffic pattern needs mapped roads both wholly inside and outside "
            f"the central region {bounds} in OpenDRIVE meters"
        )
    origin, destination = {"to_city_center": (outer, central),
                           "from_city_center": (central, outer),
                           "uniform": (all_roads, all_roads)}[pattern]
    return {"traffic_origin_roads": origin, "traffic_destination_roads": destination}


class _DestinationRouteClient:
    """Expose physical-road routes to Scenic's older destination selector.

    The current API returns interleaved road/connector ``segmentIds``. Scenic's
    selector still expects physical-only ``roadIds``. Adapt a copy only within
    that selector, using the simulation's road inventory rather than guessing
    segment types from their names.
    """

    def __init__(self, client, physical_roads):
        self._client = client
        self._physical_roads = frozenset(str(road) for road in physical_roads)

    def __getattr__(self, name):
        return getattr(self._client, name)

    def query_route_between_roads(self, *args, **kwargs):
        response = self._client.query_route_between_roads(*args, **kwargs)
        if not isinstance(response, dict) or not isinstance(response.get("data"), (list, tuple)):
            return response
        records = []
        for record in response["data"]:
            if isinstance(record, dict) and "segmentIds" in record:
                segments = record["segmentIds"]
                if not isinstance(segments, (list, tuple)):
                    raise RuntimeError("METS-R route response must contain a segmentIds array")
                record = dict(record, roadIds=[str(segment) for segment in segments
                                              if str(segment) in self._physical_roads])
            records.append(record)
        return dict(response, data=records)


class _DestinationSimulation:
    """Delegate state, adapting routes and optionally restricting destinations."""

    def __init__(self, simulation, spawn_points):
        self._simulation = simulation
        self.spawn_points = spawn_points
        self.metsr_client = _DestinationRouteClient(
            simulation.metsr_client, simulation.metsr_state.valid_roads,
        )

    def __getattr__(self, name):
        return getattr(self._simulation, name)


def install_destination_routing():
    """Scope native co-simulation routing to each demand car's Scenic road IDs.

    Scenic's current native router samples CARLA spawn points and ignores the
    ordinary ``destination`` object property. This adapter retains that router's
    reachability checks while limiting its candidate points, without changing
    the simulation's spawn list. All actors, including ego and safety actors,
    receive the current route response adaptation. Call the returned callback
    in ``finally`` to restore the router after the simulation batch.
    """
    from scenic.simulators.metsr import routing_utils

    original = routing_utils.choose_destination_route
    # A simulation reference keeps identity keys safe, and this cache disappears
    # when the scoped adapter is restored after the batch.
    cache: dict[tuple[int, tuple[str, ...]], tuple[Any, tuple, frozenset[str]]] = {}

    @wraps(original)
    def choose_destination_route(simulation, obj, placement, attempts=100):
        requested = getattr(obj, "demand_destination_roads", ())
        if not requested:
            return original(_DestinationSimulation(simulation, simulation.spawn_points),
                            obj, placement, attempts=attempts)
        road_ids = tuple(sorted({str(road) for road in requested}))
        key = (id(simulation), road_ids)
        if cache and next(iter(cache))[0] != id(simulation):
            cache.clear()  # Do not retain completed simulations across a batch.
        if key not in cache:
            metadata = simulation.metsr_state.metadata
            selected = []
            native_roads = set()
            for spawn in simulation.spawn_points:
                waypoint = simulation.map.get_waypoint(spawn.location)
                if waypoint is None or str(waypoint.road_id) not in road_ids:
                    continue
                lane_key = f"{waypoint.road_id}_{waypoint.lane_id}"
                lanes = tuple(lane for lane in metadata.lane_mapping.get(lane_key, ())
                              if lane in metadata.lane_indices)
                if not lanes:
                    continue
                selected.append(spawn)
                native_roads.update(str(lane).rsplit("_", 1)[0] for lane in lanes)
            cache[key] = simulation, tuple(selected), frozenset(native_roads)
        _, spawn_points, native_roads = cache[key]
        if not spawn_points:
            raise routing_utils.SimulationCreationError(
                f"No mapped CARLA destination spawn points lie on the traffic pattern's "
                f"{len(road_ids)} selected destination roads for {getattr(obj, 'name', obj)}"
            )
        try:
            route = original(_DestinationSimulation(simulation, spawn_points), obj,
                             placement, attempts=attempts)
        except routing_utils.SimulationCreationError as error:
            raise routing_utils.SimulationCreationError(
                f"No reachable destination found within the traffic pattern's selected "
                f"roads for {getattr(obj, 'name', obj)}: {error}"
            ) from error
        if not route or str(route[-1]) not in native_roads:
            raise routing_utils.SimulationCreationError(
                "METS-R route ended outside the traffic pattern's selected destination roads"
            )
        return route

    routing_utils.choose_destination_route = choose_destination_route

    def restore():
        if routing_utils.choose_destination_route is choose_destination_route:
            routing_utils.choose_destination_route = original
        cache.clear()

    return restore
