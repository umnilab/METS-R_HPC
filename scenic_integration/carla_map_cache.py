"""Reuse CARLA's immutable map for one Scenic dashboard client and world episode.

Worlds and actors remain native objects and are queried normally. Only get_map
on worlds returned by the designated client can use the cached native Map.
"""
from __future__ import annotations

from collections import OrderedDict
from functools import wraps
from time import perf_counter


def install_carla_map_cache(carla_module, client, *, world=None, world_map=None):
    """Return a scoped restore hook with JSON-safe ``stats`` for diagnostics.

    Register fresh get_world results rather than keying arbitrary worlds by
    episode ID: two different servers must never share a map. Keep at most 16
    world handles, and invalidate on episode changes or explicit world loads.
    Unsupported extension classes simply retain their ordinary behavior.
    """
    stats = dict(enabled=False, hits=0, misses=0, load_seconds=0.0, invalidations=0)
    registrations = OrderedDict()
    cached = dict(episode=None, map=None)
    patches = []
    missing = object()

    def clear():
        if cached["episode"] is not None:
            stats["invalidations"] += 1
        registrations.clear()
        cached.update(episode=None, map=None)

    def register(value):
        episode = getattr(value, "id", None)
        if not isinstance(episode, int) or isinstance(episode, bool) or episode < 0:
            return value
        if cached["episode"] != episode:
            clear()
            cached["episode"] = episode
        registrations[id(value)] = value
        registrations.move_to_end(id(value))
        while len(registrations) > 16:
            registrations.popitem(last=False)
        return value

    def restore():
        for cls, name, prior, replacement in reversed(patches):
            if vars(cls).get(name) is replacement:
                if prior is missing:
                    delattr(cls, name)
                else:
                    setattr(cls, name, prior)
        patches.clear()
        registrations.clear()
        cached.update(episode=None, map=None)

    restore.stats = stats
    client_class = getattr(carla_module, "Client", None)
    world_class = getattr(carla_module, "World", None)
    if (not isinstance(client_class, type) or not isinstance(world_class, type)
            or not isinstance(client, client_class)):
        return restore
    original_world = getattr(client_class, "get_world", None)
    original_map = getattr(world_class, "get_map", None)
    if not callable(original_world) or not callable(original_map):
        return restore

    @wraps(original_world)
    def get_world(self, *args, **kwargs):
        result = original_world(self, *args, **kwargs)
        return register(result) if self is client else result

    @wraps(original_map)
    def get_map(self, *args, **kwargs):
        if (args or kwargs or registrations.get(id(self)) is not self
                or getattr(self, "id", None) != cached["episode"]):
            return original_map(self, *args, **kwargs)
        if cached["map"] is not None:
            stats["hits"] += 1
            return cached["map"]
        started = perf_counter()
        try:
            result = original_map(self)
        finally:
            stats["load_seconds"] += perf_counter() - started
            stats["misses"] += 1
        if result is not None:
            cached["map"] = result
        return result

    def patch(cls, name, replacement):
        prior = vars(cls).get(name, missing)
        setattr(cls, name, replacement)
        patches.append((cls, name, prior, replacement))

    def wrap_load(original):
        @wraps(original)
        def load(self, *args, **kwargs):
            if self is client:
                clear()
            result = original(self, *args, **kwargs)
            return register(result) if self is client else result
        return load

    try:
        patch(client_class, "get_world", get_world)
        patch(world_class, "get_map", get_map)
        for name in ("load_world", "reload_world", "generate_opendrive_world"):
            original = getattr(client_class, name, None)
            if callable(original):
                patch(client_class, name, wrap_load(original))
    except (AttributeError, TypeError) as exc:
        restore()
        stats["unavailable_reason"] = str(exc)
        return restore
    if world is not None:
        register(world)
        if cached["episode"] is not None and world_map is not None:
            cached["map"] = world_map
    stats["enabled"] = True
    return restore
