"""Bounded in-memory road loading for scenic's fixed Scenic template.

The current template and co-simulation keep mutable vehicle/ownership state on
the simulation, not the road network. This hook shares that static geometry and
its deterministic geometry caches within one batch. It is not a general cache
for arbitrary Scenic scenarios which may mutate their network.
"""
from __future__ import annotations

from collections import OrderedDict
import gc
import math
from pathlib import Path
from typing import Any, Callable


def _fingerprint(path: Path):
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns,
            stat.st_ctime_ns, stat.st_mode)


def install_network_cache(network_class: Any = None, *, max_entries: int = 2,
                          options_hash: Callable | None = None) -> Callable[[], None]:
    """Cache explicit OpenDRIVE loads until the returned restore hook is called.

    Cache keys include the concrete class, resolved path, loader flags, Scenic's
    options digest, and source/disk-cache fingerprints. ``useCache=False`` and
    formats other than an explicit ``.xodr`` always call the original loader.
    Cached-map deserialization temporarily pauses cyclic garbage collection;
    the previous GC state is restored before returning or parsing any fallback.
    ``network_class`` and ``options_hash`` allow dependency-free unit fixtures.
    """
    if isinstance(max_entries, bool) or not isinstance(max_entries, int) or max_entries < 1:
        raise ValueError("max_entries must be a positive integer")
    if network_class is None:
        from scenic.domains.driving.roads import Network

        network_class = Network
    if options_hash is None:
        from scenic.core.serialization import deterministicHash

        options_hash = deterministicHash

    original_descriptor = vars(network_class)["fromFile"]
    pickle_descriptor = vars(network_class).get("fromPickle")
    cache: OrderedDict[Any, Any] = OrderedDict()

    def load_pickle(cls, *args, **kwargs):
        # Town12 hydrates millions of reachable objects. Repeated collections
        # during unpickling scan the growing graph without reclaiming it. Keep
        # this pause inside fromPickle so invalid-cache OpenDRIVE fallback and
        # all simulation work retain their normal GC behavior. Reference
        # counting remains active, and no forced full collection is added.
        enabled = gc.isenabled()
        gc.disable()
        try:
            return pickle_descriptor.__get__(None, cls)(*args, **kwargs)
        finally:
            if enabled:
                gc.enable()
            else:
                gc.disable()

    def load(cls, path, useCache=True, writeCache=True, **kwargs):
        original = original_descriptor.__get__(None, cls)
        source = Path(path)
        if not useCache or source.suffix != ".xodr":
            return original(path, useCache=useCache, writeCache=writeCache, **kwargs)
        # Scenic's digest intentionally maps unsupported values to a common
        # placeholder and does not encode scalar types. Restrict RAM caching to
        # ordinary map options and retain their exact types alongside its digest.
        if any(type(value) not in (bool, int, float, str, type(None))
               or (isinstance(value, float) and not math.isfinite(value))
               for value in kwargs.values()):
            return original(path, useCache=useCache, writeCache=writeCache, **kwargs)
        exact_options = tuple((name, type(value), value) for name, value in sorted(kwargs.items()))
        source = source.resolve()
        disk_cache = source.with_suffix(cls.pickledExt)
        before = (_fingerprint(source), _fingerprint(disk_cache))
        if before[0] is None:
            return original(path, useCache=useCache, writeCache=writeCache, **kwargs)
        signature = (cls, source, useCache, writeCache,
                     options_hash(kwargs, digest_size=8), exact_options)
        key = signature, before
        if before[0] is not None and key in cache:
            cache.move_to_end(key)
            return cache[key]

        network = original(path, useCache=useCache, writeCache=writeCache, **kwargs)
        after = (_fingerprint(source), _fingerprint(disk_cache))
        # The original loader may create/replace .snet. Record its final state,
        # but never retain a load whose underlying source changed while reading.
        if before[0] is not None and before[0] == after[0]:
            # Discard older versions of this file/options rather than occupying
            # both LRU entries with stale copies of a large Town12 network.
            for previous in tuple(cache):
                if previous[0] == signature:
                    cache.pop(previous)
            cache[signature, after] = network
            while len(cache) > max_entries:
                cache.popitem(last=False)
        return network

    installed_descriptor = classmethod(load)
    installed_pickle = classmethod(load_pickle) if pickle_descriptor is not None else None
    if installed_pickle is not None:
        network_class.fromPickle = installed_pickle
    network_class.fromFile = installed_descriptor

    def restore():
        if vars(network_class).get("fromFile") is installed_descriptor:
            network_class.fromFile = original_descriptor
        if installed_pickle is not None and vars(network_class).get("fromPickle") is installed_pickle:
            network_class.fromPickle = pickle_descriptor
        cache.clear()

    return restore
