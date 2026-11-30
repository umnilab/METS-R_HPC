"""Keep PlanT's target-point planner in the same frame as its ego positions."""
from __future__ import annotations

import functools
import math
from types import MethodType


def configure_plant_world_route(agent) -> dict[str, str]:
    """Use the supplied CARLA transforms instead of GPS with a zero map origin.

    The installed PlanT tick reads CARLA world coordinates directly, while its
    native initializer converts the GPS route using RoutePlanner's default
    latitude/longitude of zero. The host already supplies the matching world
    route, so converting GPS is unnecessary. The dense privileged route planner
    remains the native agent's responsibility.
    """
    profile = {"plant_target_route_frame": "carla_world"}
    if getattr(agent, "_demo5_plant_world_route", False):
        return profile
    original = getattr(agent, "_init", None)
    if not callable(original):
        raise RuntimeError("Unsupported PlanT agent: expected an _init method")

    @functools.wraps(original)
    def initialize(self, *args, **kwargs):
        route = getattr(self, "_global_plan_world_coord", None)
        if not route:
            raise RuntimeError("PlanT requires a nonempty CARLA world-coordinate route")
        for entry in route:
            try:
                transform, command = entry
                location = transform.location
                valid = all(math.isfinite(float(getattr(location, axis))) for axis in ("x", "y", "z"))
            except (TypeError, ValueError, AttributeError, OverflowError) as exc:
                raise RuntimeError("PlanT world route must contain (CARLA Transform, RoadOption) pairs") from exc
            if not valid:
                raise RuntimeError("PlanT world route contains a nonfinite position")
        result = original(*args, **kwargs)
        planner = getattr(self, "_route_planner", None)
        if not callable(getattr(planner, "set_route", None)):
            raise RuntimeError("Unsupported PlanT agent: _init did not create the target-point route planner")
        try:
            # A new instance avoids retaining GPS-based route-distance caches:
            # the native set_route clears its points but not route_distances.
            replacement = type(planner)(planner.min_distance, planner.max_distance)
            replacement.set_route(route, gps=False)
        except Exception as exc:
            raise RuntimeError(f"Cannot initialize PlanT's CARLA world-coordinate route: {exc}") from exc
        self._route_planner = replacement
        return result

    agent._init = MethodType(initialize, agent)
    agent._demo5_plant_world_route = True
    return profile
