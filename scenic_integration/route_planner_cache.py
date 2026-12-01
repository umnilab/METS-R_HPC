"""Reuse CARLA's static route graph within one Scenic dashboard worker batch.

Only the co-simulation adapter's planner binding is changed. CARLA worlds are
still loaded/reset normally; an episode ID change invalidates the old graph.
The inspected Scenic planner reads its prepared topology/graph during routing
and stores mutable turn decisions on the planner, so each trial gets a new
planner whose original constructor initializes that state.
"""
from __future__ import annotations

from collections import OrderedDict
from contextvars import ContextVar
from functools import wraps
import math
from typing import Any, Callable


_STATIC_FIELDS = ("_topology", "_graph", "_id_map", "_road_id_to_edge")
_KNOWN_FIELDS = frozenset((*_STATIC_FIELDS, "_sampling_resolution", "_wmap",
                          "_intersection_end_node", "_previous_decision"))


def install_route_planner_cache(cosim_module: Any = None, *, max_entries: int = 2
                                ) -> Callable[[], None]:
    """Cache prepared graphs for the same client, world episode, and resolution.

    Map names alone are insufficient: reloading the same town creates a new
    world. Missing/invalid episode IDs and planner calls outside ``setup`` are
    left uncached. The cache is deliberately scoped to Scenic dashboard's known Scenic
    adapter, whose routing code does not mutate its prepared graph structures.
    Call the returned hook in the batch's ``finally`` block.
    """
    if isinstance(max_entries, bool) or not isinstance(max_entries, int) or max_entries < 1:
        raise ValueError("max_entries must be a positive integer")
    if cosim_module is None:
        from scenic.simulators.cosim import simulator as cosim_module

    original_planner = getattr(cosim_module, "GlobalRoutePlanner", None)
    simulation_class = getattr(cosim_module, "CosimSimulation", None)
    original_setup = getattr(simulation_class, "setup", None)
    if (not isinstance(original_planner, type)
            or not isinstance(simulation_class, type)
            or not callable(original_setup)
            or any(not callable(getattr(original_planner, name, None)) for name in
                   ("_build_topology", "_build_graph", "_find_loose_ends", "_lane_change_link"))):
        # Older adapters/test doubles can still run without this optimization.
        return lambda: None
    missing = object()
    original_setup_attribute = vars(simulation_class).get("setup", missing)
    context: ContextVar[Any] = ContextVar("scenic_route_planner_world", default=None)
    cache: OrderedDict[Any, Any] = OrderedDict()

    class PreparedPlanner(original_planner):
        def __init__(self, wmap, sampling_resolution, prepared):
            self._pcla_prepared_graph = prepared
            try:
                # Keep the real constructor: it initializes fresh per-route
                # state (including turn decisions), even on a graph cache hit.
                super().__init__(wmap, sampling_resolution)
            finally:
                del self._pcla_prepared_graph

        def _build_topology(self):
            for name, value in self._pcla_prepared_graph.items():
                setattr(self, name, value)

        def _build_graph(self):
            pass

        def _find_loose_ends(self):
            pass

        def _lane_change_link(self):
            pass

    def make_planner(wmap, sampling_resolution):
        active = context.get()
        if (active is None or wmap is not active[2]
                or isinstance(sampling_resolution, bool)
                or not isinstance(sampling_resolution, (int, float))
                or not math.isfinite(sampling_resolution)
                or sampling_resolution <= 0):
            return original_planner(wmap, sampling_resolution)
        client, episode, _ = active
        # Keep client/map references in the bounded entry to prevent identity
        # reuse and retain the native map backing its cached waypoint objects.
        key = (id(client), episode, sampling_resolution)
        entry = cache.get(key)
        if entry is not None and entry[0] is client:
            cache.move_to_end(key)
            return PreparedPlanner(wmap, sampling_resolution, entry[2])

        planner = original_planner(wmap, sampling_resolution)
        prepared = {name: getattr(planner, name, None) for name in _STATIC_FIELDS}
        # Fail open to ordinary construction if an installed Scenic revision
        # adds state we have not audited for static/mutable ownership.
        if (vars(planner).keys() == _KNOWN_FIELDS
                and all(value is not None for value in prepared.values())):
            for previous in tuple(cache):
                if previous[0] == id(client) and previous[1] != episode:
                    cache.pop(previous)
            cache[key] = (client, wmap, prepared)
            while len(cache) > max_entries:
                cache.popitem(last=False)
        return planner

    @wraps(original_setup)
    def setup(self, *args, **kwargs):
        world = getattr(self, "carla_world", None)
        episode = getattr(world, "id", None)
        client = getattr(self, "carla_client", None)
        wmap = getattr(self, "map", None)
        valid = (client is not None and wmap is not None
                 and isinstance(episode, int) and not isinstance(episode, bool)
                 and episode >= 0)
        token = context.set((client, episode, wmap) if valid else None)
        try:
            return original_setup(self, *args, **kwargs)
        finally:
            context.reset(token)

    cosim_module.GlobalRoutePlanner = make_planner
    simulation_class.setup = setup

    def restore():
        if cosim_module.GlobalRoutePlanner is make_planner:
            cosim_module.GlobalRoutePlanner = original_planner
        if vars(simulation_class).get("setup") is setup:
            if original_setup_attribute is missing:
                del simulation_class.setup
            else:
                simulation_class.setup = original_setup_attribute
        cache.clear()

    return restore
