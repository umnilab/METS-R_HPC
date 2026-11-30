"""Diagnose a bubble failure caused by the ego leaving the driving network."""
from __future__ import annotations

import math
from typing import Any


class EgoOffRoad(RuntimeError):
    """An interrupted trial with confirmed road departure, not a map failure."""

    def __init__(self, diagnostics: dict[str, Any]):
        self.diagnostics = diagnostics
        super().__init__(
            f"Ego left the driving network at {diagnostics['sim_time_s']:.2f} s: "
            f"{diagnostics['drivable_distance_m']:.2f} m from the nearest drivable "
            f"area, beyond the {diagnostics['bubble_radius_m']:g} m bubble. "
            f"Original error: {diagnostics['original_error']}"
        )


def _xyz(location):
    values = {key: float(getattr(location, key)) for key in ("x", "y", "z")}
    if not all(math.isfinite(value) for value in values.values()):
        raise ValueError("Nonfinite CARLA location")
    return values


def classify_bubble_departure(simulation, error) -> EgoOffRoad | None:
    """Return a trial outcome only when both maps confirm a distant departure.

    This runs before actor teardown, after the native selector has failed. It
    never expands the bubble, changes vehicle controls, or substitutes a road.
    A missing map road, an on-road actor, setup failure, or unavailable evidence
    leaves the original exception fatal. Diagnostics must never mask it.
    """
    if not str(error).startswith(
        "The ego's CARLA road is absent from the Scenic bubble:"
    ):
        return None
    try:
        import carla
        from scenic.core.simulators import SimulationCreationError
        from shapely.geometry import Point

        if not isinstance(error, SimulationCreationError):
            return None
        steps = int(simulation.currentTime)
        timestep = float(simulation.timestep)
        radius = float(simulation.bubble_size)
        if (steps <= 0 or not math.isfinite(timestep) or timestep <= 0
                or not math.isfinite(radius) or radius <= 0):
            return None

        actor = simulation.ego.carlaActor
        if actor is None:
            return None
        location = actor.get_location()
        pose = _xyz(location)
        road_map = simulation.map
        if road_map.get_waypoint(
            location, project_to_road=False, lane_type=carla.LaneType.Driving,
        ) is not None:
            return None
        waypoint = road_map.get_waypoint(
            location, project_to_road=True, lane_type=carla.LaneType.Driving,
        )
        if waypoint is None:
            return None
        road_id = str(waypoint.road_id)
        if road_id not in simulation.bubble_topology.roads_by_id:
            return None
        projected = _xyz(waypoint.transform.location)
        projected_distance = math.hypot(
            pose["x"] - projected["x"], pose["y"] - projected["y"],
        )
        # Scenic uses XY with the CARLA y axis reversed. Requiring the entire
        # bubble to be outside all drivable geometry excludes lane-boundary
        # jitter, elevation ambiguity, and an erroneous nearest-road anchor.
        drivable = simulation.workspace.network.drivableRegion.polygons
        distance = float(drivable.distance(Point(pose["x"], -pose["y"])))
        if (not math.isfinite(distance) or projected_distance <= radius
                or distance <= radius):
            return None

        diagnostics = dict(
            kind="ego_offroad", step=steps, sim_time_s=steps * timestep,
            carla_location=pose, projected_carla_location=projected,
            projected_road_id=road_id, projected_lane_id=int(waypoint.lane_id),
            projected_distance_m=projected_distance, drivable_distance_m=distance,
            bubble_radius_m=radius, on_driving_lane=False,
            road_present_in_scenic=True, original_error=str(error),
        )
        return EgoOffRoad(diagnostics)
    except Exception:
        # A map/RPC/geometry failure is infrastructure failure, not evidence
        # that the policy left the road. Preserve the original exception.
        return None
