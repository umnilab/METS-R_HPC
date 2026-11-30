"""Batch-scoped PCLA startup optimizations, without retaining model state.

PCLA builds an unused PlanT2 route graph for every policy and independently
rebuilds its leaderboard route graph when checking and installing each route.
Defer the former until accessed; share only the latter's audited static graph.
Every request still gets a new planner and fresh intersection/turn state.
"""
from __future__ import annotations

from collections import OrderedDict
from contextvars import ContextVar
from functools import wraps
import math
import sys
from time import perf_counter


_STATIC_FIELDS = ("_topology", "_graph", "_id_map", "_road_id_to_edge")
_KNOWN_FIELDS = frozenset((*_STATIC_FIELDS, "_dao", "_intersection_end_node",
                          "_previous_decision"))


class _DeferredPlanner:
    """The provider's private planner, materialized on its first attribute use."""
    def __init__(self, factory, args, kwargs):
        object.__setattr__(self, "_factory", factory)
        object.__setattr__(self, "_args", args)
        object.__setattr__(self, "_kwargs", kwargs)
        object.__setattr__(self, "_instance", None)

    @property
    def __class__(self):
        # Preserve ordinary isinstance checks without forcing graph creation.
        return object.__getattribute__(self, "_factory")

    def _get(self):
        value = object.__getattribute__(self, "_instance")
        if value is None:
            factory = object.__getattribute__(self, "_factory")
            value = factory(*object.__getattribute__(self, "_args"),
                            **object.__getattribute__(self, "_kwargs"))
            object.__setattr__(self, "_instance", value)
            object.__setattr__(self, "_args", ())
            object.__setattr__(self, "_kwargs", {})
        return value

    def __getattr__(self, name):
        return getattr(self._get(), name)

    def __setattr__(self, name, value):
        setattr(self._get(), name, value)


def install_agent_startup(pcla_module, client, *, progress=None, max_entries=2):
    """Optimize known PCLA helpers until the returned restore hook is called.

    The caller owns one CARLA client for this batch. Graph entries require the
    same world episode, native map object and sampling resolution; combine this
    with the native map cache to avoid repeated CARLA map transfers as well.
    No sensor, control, model, tensor or actor state is reused. Unsupported
    helper shapes retain ordinary behavior. ``progress`` receives stage strings.
    Subclass overrides are left intact: Impromptu initializes a remote policy
    adapter rather than loading local weights, so only its inherited route and
    sensor setup methods receive these phase timings.
    """
    if isinstance(max_entries, bool) or not isinstance(max_entries, int) or max_entries < 1:
        raise ValueError("max_entries must be a positive integer")
    changes = []
    cache = OrderedDict()
    references = OrderedDict()
    active = ContextVar("demo5_pcla_route_world", default=None)
    latest_episode = None
    missing = object()

    def replace(owner, name, value):
        try:
            own = vars(owner).get(name, missing)
            setattr(owner, name, value)
        except (AttributeError, TypeError):
            return False  # Native/immutable custom hosts retain their methods.
        changes.append((owner, name, value, own))
        return True

    provider = getattr(pcla_module, "CarlaDataProvider", None)
    provider_module = sys.modules.get(getattr(provider, "__module__", ""))
    provider_planner = getattr(provider_module, "GlobalRoutePlanner", None)
    if (isinstance(provider_planner, type)
            and callable(getattr(provider_planner, "trace_route", None))
            and callable(getattr(provider, "set_world", None))):
        def deferred(*args, **kwargs):
            return _DeferredPlanner(provider_planner, args, kwargs)
        replace(provider_module, "GlobalRoutePlanner", deferred)

    interpolate = getattr(pcla_module, "interpolate_trajectory", None)
    route_module = sys.modules.get(getattr(interpolate, "__module__", ""))
    planner_class = getattr(route_module, "GlobalRoutePlanner", None)
    georeference = getattr(route_module, "_get_latlon_ref", None)
    can_cache = (client is not None and callable(interpolate)
                 and isinstance(planner_class, type)
                 and callable(getattr(planner_class, "setup", None))
                 and callable(getattr(planner_class, "trace_route", None))
                 and callable(georeference)
                 and getattr(route_module, "interpolate_trajectory", None) is interpolate)
    if can_cache:
        def make_planner(dao):
            context = active.get()
            resolution = getattr(dao, "_sampling_resolution", None)
            world_map = getattr(dao, "_wmap", None)
            if (context is None or world_map is None
                    or isinstance(resolution, bool)
                    or not isinstance(resolution, (int, float))
                    or not math.isfinite(resolution) or resolution <= 0):
                return planner_class(dao)
            context["map"] = world_map
            key = (id(client), context["episode"], id(world_map), resolution)

            class PreparedPlanner(planner_class):
                def setup(self):
                    entry = cache.get(key)
                    if (entry is not None and entry[0] is world_map
                            and vars(self).keys() == _KNOWN_FIELDS):
                        cache.move_to_end(key)
                        for name, value in entry[1].items():
                            setattr(self, name, value)
                        return
                    result = super().setup()
                    prepared = {name: getattr(self, name, None) for name in _STATIC_FIELDS}
                    if (vars(self).keys() == _KNOWN_FIELDS
                            and all(value is not None for value in prepared.values())):
                        cache[key] = (world_map, prepared)
                        while len(cache) > max_entries:
                            cache.popitem(last=False)
                    return result

            return PreparedPlanner(dao)

        @wraps(georeference)
        def cached_georeference(world):
            context = active.get()
            if context is None or context["world"] is not world or context["map"] is None:
                return georeference(world)
            # Keep the native map alive with the value, so a different map on
            # another world/client can never reuse an old object's identity.
            world_map = context["map"]
            key = (id(client), context["episode"], id(world_map))
            entry = references.get(key)
            if entry is None or entry[0] is not world_map:
                references[key] = (world_map, georeference(world))
                while len(references) > max_entries:
                    references.popitem(last=False)
            return references[key][1]

        @wraps(interpolate)
        def interpolate_cached(world, *args, **kwargs):
            nonlocal latest_episode
            episode = getattr(world, "id", None)
            valid = isinstance(episode, int) and not isinstance(episode, bool) and episode >= 0
            if valid and episode != latest_episode:
                cache.clear()
                references.clear()
                latest_episode = episode
            token = active.set(dict(world=world, episode=episode, map=None) if valid else None)
            try:
                return interpolate(world, *args, **kwargs)
            finally:
                active.reset(token)

        replace(route_module, "GlobalRoutePlanner", make_planner)
        replace(route_module, "_get_latlon_ref", cached_georeference)
        replace(route_module, "interpolate_trajectory", interpolate_cached)
        replace(pcla_module, "interpolate_trajectory", interpolate_cached)

    pcla_class = getattr(pcla_module, "PCLA", None)
    for method, label in (("setup_agent", "Loading AV model weights and policy"),
                          ("setup_route", "Preparing AV route and navigation commands"),
                          ("setup_sensors", "Attaching AV sensors and waiting for initial frames")):
        original = getattr(pcla_class, method, None)
        if not callable(original):
            continue

        def wrap_stage(original, method, label):
            @wraps(original)
            def measured(self, *args, **kwargs):
                if progress is not None:
                    progress(label)
                started = perf_counter()
                try:
                    return original(self, *args, **kwargs)
                finally:
                    records = getattr(self, "_demo5_startup_timings", None)
                    if records is None:
                        records = {}
                        self._demo5_startup_timings = records
                    records[method] = perf_counter() - started
            return measured

        replace(pcla_class, method, wrap_stage(original, method, label))

    def restore():
        for owner, name, installed, own in reversed(changes):
            if getattr(owner, name, None) is installed:
                if own is missing:
                    delattr(owner, name)
                else:
                    setattr(owner, name, own)
        changes.clear()
        cache.clear()
        references.clear()

    return restore
