"""Stop-sign data, physical-mesh discovery, and upstream approach selection.

Discovery pairs lane-trigger actors with upright sign meshes, then returns a
stable coordinate-sorted list. The runner chooses from those candidates; no
controller, route file, sensor hook, or simulator connection is created here.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from .geometry import _distance, _horizontal_distance


@dataclass(frozen=True)
class StopSignPatchSettings:
    """Patch parameters; argparse namespaces with these fields also work."""

    attack_max_distance_m: float = 90.0
    attack_roi_scale: float = 1.7
    attack_min_patch_pixels: int = 25
    attack_patch_mode: str = "blue_stop"
    attack_text: str = "STOP"
    attack_background_rgb: Tuple[int, int, int] = (180, 0, 0)
    attack_text_rgb: Tuple[int, int, int] = (255, 255, 255)
    attack_font_scale: float = 0.22


@dataclass(frozen=True)
class StopSignCandidate:
    index: int
    actor_id: str
    route_location: Any
    visual_location: Any
    visual_extent_m: float
    source: str
    approach_transform: Any
    approach_distance_m: float
    same_road_distance_m: float
    road_id: Optional[int]
    route_is_junction: bool
    route_waypoint: Any = None
    visual_id: str = ""
    visual_name: str = ""

    @property
    def location_text(self) -> str:
        loc = self.route_location
        return f"({float(loc.x):.1f}, {float(loc.y):.1f}, {float(loc.z):.1f})"

    @property
    def initial_location_text(self) -> str:
        if self.approach_transform is None:
            return "unavailable"
        loc = self.approach_transform.location
        return f"({float(loc.x):.1f}, {float(loc.y):.1f}, {float(loc.z):.1f})"

    @property
    def visual_location_text(self) -> str:
        loc = self.visual_location
        return f"({float(loc.x):.1f}, {float(loc.y):.1f}, {float(loc.z):.1f})"

    @property
    def label(self) -> str:
        road = "?" if self.road_id is None else str(self.road_id)
        return (
            f"stop[{self.index}] road={road} id={self.actor_id} "
            f"{self.location_text} start={self.approach_distance_m:.1f}m upstream"
        )


def _environment_location(obj: Any) -> Optional[Any]:
    location = getattr(getattr(obj, "bounding_box", None), "location", None)
    if location is not None:
        return location
    return getattr(getattr(obj, "transform", None), "location", None)


def _match_stop_actors_to_signs(
    actor_routes: Mapping[str, Any],
    upright_stops: Sequence[Any],
    maximum_distance_m: float = 15.0,
    *,
    progress: Optional[Callable[[str], None]] = None,
) -> Dict[str, Tuple[float, str, Any, Any]]:
    """Match triggers to meshes in polynomial time, with deterministic ties.

    Local distance constraints split the bipartite graph into independent road
    groups. Each group uses minimum-cost augmenting paths until no additional
    match exists. Unlike a global subset search, even hundreds of independent
    signs require only a small amount of matching work.
    """
    visuals = sorted(
        [
            (
                str(getattr(obj, "id", id(obj))),
                obj,
                _environment_location(obj),
            )
            for obj in upright_stops
            if _environment_location(obj) is not None
        ],
        key=lambda row: row[0],
    )
    actor_ids = sorted(actor_routes)
    neighbors: Dict[int, List[Tuple[int, float]]] = {}
    reverse: Dict[int, List[int]] = {}
    for actor_index, actor_id in enumerate(actor_ids):
        if progress is not None and actor_index % 25 == 0:
            progress(f"Matching stop-sign locations: {actor_index}/{len(actor_ids)} trigger actors")
        route = actor_routes[actor_id]
        edges = []
        for visual_index, (_, _, visual) in enumerate(visuals):
            distance = _horizontal_distance(route, visual)
            if math.isfinite(distance) and distance <= maximum_distance_m:
                edges.append((visual_index, distance))
                reverse.setdefault(visual_index, []).append(actor_index)
        if edges:
            neighbors[actor_index] = edges

    # Components keep spatially unrelated signs out of each residual graph.
    components = []
    unseen = set(neighbors)
    while unseen:
        first = min(unseen)
        unseen.remove(first)
        pending = [first]
        actors = []
        signs = set()
        while pending:
            actor_index = pending.pop()
            actors.append(actor_index)
            for visual_index, _ in neighbors[actor_index]:
                if visual_index in signs:
                    continue
                signs.add(visual_index)
                for adjacent in reverse[visual_index]:
                    if adjacent in unseen:
                        unseen.remove(adjacent)
                        pending.append(adjacent)
        components.append((sorted(actors), sorted(signs)))

    matches = {}
    for component_number, (actors, signs) in enumerate(components, start=1):
        if progress is not None:
            progress(f"Matching stop-sign group {component_number}/{len(components)} "
                     f"({len(actors)} triggers, {len(signs)} meshes)")
        visual_indices = {index: local for local, index in enumerate(signs)}
        local_edges = [[(visual_indices[visual], distance) for visual, distance in neighbors[actor]]
                       for actor in actors]
        # IEEE float denominators are powers of two. Exact integer edge costs
        # avoid rounding-induced negative cycles when reverse edges are used.
        denominator = max(distance.as_integer_ratio()[1]
                          for edges in local_edges for _, distance in edges)
        base = len(signs) + 1
        costs = {}
        for actor, edges in enumerate(local_edges):
            weight = base ** (len(actors) - actor - 1)
            for visual, distance in edges:
                numerator, divisor = distance.as_integer_ratio()
                # An unmatched actor has digit len(signs). Subtracting that
                # fixed baseline yields the original lexicographic tie order:
                # earlier actor IDs, then earlier mesh IDs, are preferred.
                costs[actor, visual] = (
                    numerator * (denominator // divisor),
                    (visual - len(signs)) * weight,
                )

        by_actor: Dict[int, int] = {}
        by_visual: Dict[int, int] = {}
        while True:
            if progress is not None and len(actors) > 1:
                progress(f"Matching stop-sign group {component_number}/{len(components)}: "
                         f"{len(by_actor)}/{min(len(actors), len(signs))} assigned")
            actor_cost = [(0, 0) if actor not in by_actor else None for actor in range(len(actors))]
            visual_cost = [None] * len(signs)
            previous_actor = [None] * len(signs)
            # Bellman-Ford handles the negative reverse edges of existing
            # matches. Its graph has no negative cycle after a shortest-path
            # augmentation, so at most V-1 relaxation passes are necessary.
            for pass_number in range(len(actors) + len(signs)):
                if progress is not None and pass_number and pass_number % 25 == 0:
                    progress(f"Resolving stop-sign group {component_number}/{len(components)}")
                changed = False
                for actor, edges in enumerate(local_edges):
                    value = actor_cost[actor]
                    if value is None:
                        continue
                    for visual, _ in edges:
                        if by_actor.get(actor) == visual:
                            continue
                        edge = costs[actor, visual]
                        candidate = (value[0] + edge[0], value[1] + edge[1])
                        if visual_cost[visual] is None or candidate < visual_cost[visual]:
                            visual_cost[visual] = candidate
                            previous_actor[visual] = actor
                            changed = True
                for visual, actor in by_visual.items():
                    value = visual_cost[visual]
                    if value is None:
                        continue
                    edge = costs[actor, visual]
                    candidate = (value[0] - edge[0], value[1] - edge[1])
                    if actor_cost[actor] is None or candidate < actor_cost[actor]:
                        actor_cost[actor] = candidate
                        changed = True
                if not changed:
                    break
            endpoints = [visual for visual, value in enumerate(visual_cost)
                         if value is not None and visual not in by_visual]
            if not endpoints:
                break
            visual = min(endpoints, key=lambda index: (visual_cost[index], index))
            while visual is not None:
                actor = previous_actor[visual]
                old_visual = by_actor.get(actor)
                if old_visual is not None:
                    del by_visual[old_visual]
                by_actor[actor] = visual
                by_visual[visual] = actor
                visual = old_visual
        for actor, visual in by_actor.items():
            visual_id, obj, location = visuals[signs[visual]]
            actor_id = actor_ids[actors[actor]]
            matches[actor_id] = (
                _horizontal_distance(actor_routes[actor_id], location), visual_id, obj, location,
            )
    return {actor_id: matches[actor_id] for actor_id in sorted(matches)}


def _stop_trigger_location(actor: Any, carla_module: Any) -> Any:
    """Return the world-space center of a stop actor's lane trigger."""
    actor_location = actor.get_location()
    volume_location = getattr(getattr(actor, "trigger_volume", None), "location", None)
    transform = getattr(actor, "get_transform", lambda: None)()
    if volume_location is None or transform is None:
        return actor_location
    route = carla_module.Location(
        x=float(volume_location.x), y=float(volume_location.y), z=float(volume_location.z),
    )
    try:
        transformed = transform.transform(route)
        return route if transformed is None else transformed
    except Exception:
        return actor_location


def _find_stop_approach(
    world_map: Any,
    actor: Any,
    route: Any,
    requested_distance_m: float,
) -> Tuple[Any, float, float, Optional[int], bool, Any]:
    """Find an upstream start outside junctions, preferring the stop sign's road."""
    waypoints: List[Any] = []
    affected = getattr(actor, "get_affected_lane_waypoints", None)
    if callable(affected):
        try:
            waypoints.extend(list(affected() or []))
        except Exception:
            pass
    try:
        projected = world_map.get_waypoint(route, project_to_road=True)
    except Exception:
        projected = None
    if projected is not None:
        waypoints.append(projected)
    unique: Dict[Tuple[Any, ...], Any] = {}
    for waypoint in waypoints:
        transform = getattr(waypoint, "transform", None)
        location = getattr(transform, "location", None)
        if location is None:
            continue
        key = (
            getattr(waypoint, "road_id", None),
            getattr(waypoint, "section_id", None),
            getattr(waypoint, "lane_id", None),
            round(float(location.x), 2),
            round(float(location.y), 2),
        )
        unique[key] = waypoint
    waypoints = list(unique.values())
    if not waypoints:
        return None, 0.0, 0.0, None, False, None
    route_waypoint = min(
        waypoints,
        key=lambda waypoint: _distance(waypoint.transform.location, route),
    )
    road_id = getattr(route_waypoint, "road_id", None)
    is_junction = bool(getattr(route_waypoint, "is_junction", False))
    distances: List[float] = []
    distance = float(requested_distance_m)
    while distance >= 5.0:
        distances.append(distance)
        distance -= 5.0
    if not distances or not math.isclose(distances[-1], 5.0):
        distances.append(5.0)

    # Rank by: outside junction, same road, requested lead-in, same-road
    # distance, and actual lead-in. Keep the transforms only as result payload.
    options: List[Tuple[bool, bool, float, float, float, Any, Any]] = []
    same_road_distance = 0.0
    for waypoint in waypoints:
        for requested in distances:
            try:
                previous = list(waypoint.previous(requested) or [])
            except Exception:
                previous = []
            for upstream in previous:
                transform = getattr(upstream, "transform", None)
                location = getattr(transform, "location", None)
                if location is None:
                    continue
                actual = _distance(route, location)
                same_road = (
                    actual if getattr(upstream, "road_id", None) == road_id else 0.0
                )
                same_road_distance = max(same_road_distance, same_road)
                outside_junction = not bool(getattr(upstream, "is_junction", False))
                options.append((
                    outside_junction,
                    outside_junction and same_road > 0.0,
                    requested,
                    same_road,
                    actual,
                    transform,
                    waypoint,
                ))
    if not options:
        return None, 0.0, same_road_distance, road_id, is_junction, route_waypoint
    # Starting midway through a junction can make PCLA's route planner lose
    # the ongoing turn command. Prefer a nonjunction start on this road even
    # when reaching the requested lead-in would place the ego inside a turn.
    # Keep other upstream candidates as a fallback for short approach roads.
    _, _, _, _, actual, transform, route_waypoint = max(
        options,
        key=lambda option: option[:5],
    )
    return transform, actual, same_road_distance, road_id, is_junction, route_waypoint


def discover_stop_signs(
    world: Any,
    carla_module: Any,
    approach_distance_m: float = 35.0,
    *,
    progress: Optional[Callable[[str], None]] = None,
) -> List[StopSignCandidate]:
    """Discover signs; optional progress checkpoints may also cancel the work."""
    if progress is not None:
        progress("Reading CARLA stop-sign trigger actors")
    try:
        actors = list(world.get_actors().filter("traffic.stop*"))
    except Exception:
        actors = []
    unique = {
        str(getattr(actor, "id", id(actor))): actor
        for actor in actors
        if actor is not None
    }

    sign_objects: List[Any] = []
    label = getattr(getattr(carla_module, "CityObjectLabel", None), "TrafficSigns", None)
    if progress is not None:
        progress("Reading CARLA traffic-sign meshes")
    if label is not None and callable(getattr(world, "get_environment_objects", None)):
        try:
            sign_objects = list(world.get_environment_objects(label))
        except Exception:
            pass
    upright_stops = []
    for obj in sign_objects:
        name = str(getattr(obj, "name", "")).lower()
        if "stop" not in name or any(
            marker in name for marker in ("stencil", "stopline", "stop_line", "roadmark", "road_mark")
        ):
            continue
        if _environment_location(obj) is None:
            continue
        # Reject flat STOP road paint; upright sign meshes have vertical extent.
        extent = getattr(getattr(obj, "bounding_box", None), "extent", None)
        if abs(float(getattr(extent, "z", 0.0) or 0.0)) >= 0.25:
            upright_stops.append(obj)

    if progress is not None:
        progress(f"Found {len(unique)} stop triggers and {len(upright_stops)} upright stop meshes; reading road map")
    world_map = world.get_map()
    actor_routes = {}
    for index, (actor_id, actor) in enumerate(unique.items()):
        if progress is not None and index % 25 == 0:
            progress(f"Locating stop-sign triggers: {index}/{len(unique)}")
        actor_routes[actor_id] = _stop_trigger_location(actor, carla_module)
    matches = _match_stop_actors_to_signs(actor_routes, upright_stops, progress=progress)
    # Trigger actors require an actual sign mesh. Maps without trigger actors
    # can use upright environment signs directly; both share approach selection.
    targets = list(unique.items()) if unique else [(None, obj) for obj in upright_stops]
    candidates = []
    for target_index, (actor_id, actor) in enumerate(targets):
        if progress is not None and target_index % 10 == 0:
            progress(f"Finding stop-sign driving approaches: {target_index}/{len(targets)}")
        if unique:
            match = matches.get(actor_id)
            if match is None:
                continue
            distance, visual_id, obj, visual = match
            route = actor_routes[actor_id]
            visual_name = str(getattr(obj, "name", ""))
            source = f"traffic.stop + upright {visual_name} ({distance:.1f} m XY)"
        else:
            obj = actor
            route = visual = _environment_location(obj)
            if route is None:
                continue
            actor_id = visual_id = str(getattr(obj, "id", len(candidates)))
            visual_name = str(getattr(obj, "name", ""))
            source = f"upright CARLA environment stop sign {visual_name}"
        (
            approach,
            approach_distance,
            same_road_distance,
            road_id,
            is_junction,
            route_waypoint,
        ) = _find_stop_approach(world_map, actor, route, approach_distance_m)
        extent = getattr(getattr(obj, "bounding_box", None), "extent", None)
        extents = [abs(float(getattr(extent, axis, 0.0) or 0.0)) for axis in ("x", "y", "z")]
        candidates.append(StopSignCandidate(
            index=0,
            actor_id=actor_id,
            route_location=route,
            visual_location=visual,
            visual_extent_m=max((value for value in extents if 0.05 <= value <= 5.0), default=0.65),
            source=source,
            approach_transform=approach,
            approach_distance_m=approach_distance,
            same_road_distance_m=same_road_distance,
            road_id=road_id,
            route_is_junction=is_junction,
            route_waypoint=route_waypoint,
            visual_id=visual_id,
            visual_name=visual_name,
        ))
    candidates.sort(key=lambda candidate: (
        float(candidate.route_location.x), float(candidate.route_location.y), candidate.actor_id,
    ))
    result = [replace(candidate, index=index) for index, candidate in enumerate(candidates)]
    if progress is not None:
        progress(f"Discovered {len(result)} modeled stop signs")
    return result


def select_candidates(
    candidates: Sequence[StopSignCandidate],
    indices_text: str,
    offset: int,
    limit: int,
) -> List[StopSignCandidate]:
    if not candidates:
        raise RuntimeError("The CARLA map exposed no modeled stop signs")
    if indices_text.strip():
        try:
            indices = [
                int(value.strip())
                for value in indices_text.split(",")
                if value.strip()
            ]
        except ValueError as exc:
            raise ValueError("--stop-sign-indices must be comma-separated integers") from exc
        invalid = [index for index in indices if index < 0 or index >= len(candidates)]
        if not indices or invalid:
            raise ValueError(
                f"invalid stop-sign indices {invalid or indices}; valid range is "
                f"[0, {len(candidates) - 1}]"
            )
        selected = [candidates[index] for index in indices]
    else:
        ranked = sorted(
            candidates,
            key=lambda candidate: (
                candidate.approach_transform is None,
                candidate.route_is_junction,
                -candidate.same_road_distance_m,
                -candidate.approach_distance_m,
                candidate.index,
            ),
        )
        selected = list(ranked[offset : offset + limit])
    if not selected:
        raise ValueError("the candidate offset/limit selected no stop signs")
    missing = [
        candidate.index
        for candidate in selected
        if candidate.approach_transform is None
    ]
    if missing:
        raise RuntimeError(
            f"Could not find an upstream driving waypoint for stop signs {missing}"
        )
    return selected
