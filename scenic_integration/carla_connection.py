"""Reuse Scenic dashboard's verified CARLA connection without reloading a clean town.

The adapter is scoped to the Scenic co-simulation module during construction.
It never replaces the global CARLA module or wraps native World objects.
CARLA 0.9.15 documents the reset APIs used here:
https://carla.readthedocs.io/en/0.9.15/python_api/#carlaworld
"""
from __future__ import annotations

from contextlib import contextmanager
from time import perf_counter
from typing import Any, Callable, Iterator


_MAP_ACTORS = frozenset({
    "spectator", "traffic.traffic_light", "traffic.stop", "traffic.yield",
})


def _canonical_map(value: Any) -> str:
    """Normalize CARLA's Game prefix, retaining the complete asset path.

    0.9.15 reports ``Carla/Maps/Town12/Town12`` from Map.name but
    ``/Game/Carla/Maps/Town12/Town12`` from get_available_maps().
    """
    if not isinstance(value, str):
        return ""
    return value.replace("\\", "/").strip("/").removeprefix("Game/")


def _matches_map(requested: str, current: str, available_maps: Any) -> bool:
    """Match full paths exactly, or resolve a unique installed short name.

    Some servers list ``Town12`` while Map.name reports its full asset path.
    Only accept that alias when the preflight map catalogue confirms it; two
    different full asset paths must never match just because their names do.
    """
    if not requested or not current:
        return False
    if "/" in requested:
        return requested == current
    if current.rsplit("/", 1)[-1] != requested:
        return False
    installed = {_canonical_map(name) for name in available_maps}
    candidates = {name for name in installed if name.rsplit("/", 1)[-1] == requested}
    return candidates == {requested} or candidates == {current}


def _endpoint(args: tuple, kwargs: dict) -> tuple | None:
    if len(args) > 2 or set(kwargs) - {"host", "port"}:
        return None
    if (args and "host" in kwargs) or (len(args) > 1 and "port" in kwargs):
        return None
    host = args[0] if args else kwargs.get("host")
    port = args[1] if len(args) > 1 else kwargs.get("port")
    if not isinstance(host, str) or isinstance(port, bool):
        return None
    try:
        return host.strip().lower(), int(port)
    except (TypeError, ValueError, OverflowError):
        return None


def _inspect_world(native_client: Any, connection: dict, map_name: str,
                   carla_module: Any) -> tuple:
    requested = _canonical_map(map_name)
    cached_map = _canonical_map(getattr(connection.get("world_map"), "name", None))
    if not _matches_map(requested, cached_map, connection.get("available_maps", ())):
        return None, None, "the loaded map does not uniquely match the requested installed map"
    previous = connection.get("world")
    episode = getattr(previous, "id", None)
    if isinstance(episode, bool) or not isinstance(episode, int) or episode < 0:
        return None, None, "the probed CARLA world has no usable episode ID"
    world = native_client.get_world()
    if getattr(world, "id", None) != episode:
        return None, None, "the CARLA world changed after the connection check"
    for name in ("get_actors", "apply_settings", "reset_all_traffic_lights",
                 "freeze_all_traffic_lights"):
        if not callable(getattr(world, name, None)):
            return None, None, f"the CARLA world does not support {name}"
    settings_factory = getattr(carla_module, "WorldSettings", None)
    if not callable(settings_factory):
        return None, None, "CARLA WorldSettings is unavailable"
    for actor in world.get_actors():
        actor_type = str(getattr(actor, "type_id", ""))
        speed_sign = (actor_type.startswith("traffic.speed_limit.")
                      and actor_type.removeprefix("traffic.speed_limit.").isdigit())
        if actor_type not in _MAP_ACTORS and not speed_sign:
            return None, None, f"the CARLA world contains an actor to clear ({actor_type or 'unknown'})"
    return world, settings_factory(), None


class _CarlaModuleProxy:
    def __init__(self, native: Any, factory: Callable):
        self._native = native
        self.Client = factory

    def __getattr__(self, name):
        return getattr(self._native, name)


class _CarlaClientProxy:
    def __init__(self, native: Any):
        self._native = native

    def __getattr__(self, name):
        return getattr(self._native, name)


def unwrap_carla_client(client: Any) -> Any:
    """Return the native CARLA object for consumers with extension type checks."""
    return client._native if isinstance(client, _CarlaClientProxy) else client


@contextmanager
def reuse_carla_connection(cosim_module: Any, connection: dict, *,
                          log: Callable = print, stage: Callable | None = None
                          ) -> Iterator[None]:
    """Time connection setup and reuse the preflight client and a clean world.

    ``connection`` supplies client, world, world_map, host and port, plus the
    preflight's available_maps catalogue to resolve short map names. JSON-safe
    outcomes/timings are written to its ``startup`` dictionary. Missing or
    unsupported reuse inputs preserve Scenic's ordinary connection/loading.
    Use ``unwrap_carla_client`` on the constructed simulator's client before
    passing it to native extensions. Later ``load_world`` calls through a
    retained delegating client always use native CARLA behavior.
    """
    original_carla = getattr(cosim_module, "carla", None)
    original_metsr = getattr(cosim_module, "METSRClient", None)
    startup = connection.setdefault("startup", {})
    started = perf_counter()
    active = True
    attempted = False
    expected_endpoint = _endpoint((connection.get("host"), connection.get("port")), {})
    retained_client = connection.get("client")
    startup.update(carla_client_reused=False, carla_world_reused=False)

    def announce(message):
        if stage is not None:
            stage(message)
        else:
            log(message)

    class ClientProxy(_CarlaClientProxy):
        def load_world(self, map_name, *args, **kwargs):
            nonlocal attempted
            if not active or attempted:
                return self._native.load_world(map_name, *args, **kwargs)
            attempted = True
            world_started = perf_counter()
            try:
                reason = "the world load uses non-default options"
                world = settings = None
                if not args and not kwargs:
                    announce("Checking whether the loaded CARLA world can be reused")
                    inspected = perf_counter()
                    try:
                        world, settings, reason = _inspect_world(
                            self._native, connection, map_name, original_carla,
                        )
                    except Exception as exc:
                        reason = f"the CARLA world could not be inspected: {exc}"
                    finally:
                        startup["carla_inspect_s"] = perf_counter() - inspected
                if world is not None:
                    announce(f"Reusing the loaded CARLA world {map_name}")
                    reset_started = perf_counter()
                    try:
                        # Defaults remove inherited rendering/physics options;
                        # Scenic immediately sets its synchronous timestep.
                        world.apply_settings(settings)
                        world.reset_all_traffic_lights()
                        world.freeze_all_traffic_lights(False)
                    except Exception as exc:
                        reason = f"CARLA world state could not be reset: {exc}"
                    else:
                        startup.update(carla_world_reused=True,
                                       carla_world_action="reused",
                                       carla_map=str(map_name))
                        return world
                    finally:
                        startup["carla_reset_s"] = perf_counter() - reset_started
                startup["carla_reload_reason"] = reason
                announce(f"Loading CARLA world {map_name}: {reason}")
                load_started = perf_counter()
                try:
                    result = self._native.load_world(map_name, *args, **kwargs)
                except BaseException:
                    startup["carla_world_action"] = "load_failed"
                    raise
                else:
                    startup.update(carla_world_action="loaded", carla_map=str(map_name))
                    return result
                finally:
                    startup["carla_load_s"] = perf_counter() - load_started
            finally:
                startup["carla_world_s"] = perf_counter() - world_started

    client_proxy = ClientProxy(retained_client) if retained_client is not None else None

    def client_factory(*args, **kwargs):
        if (active and client_proxy is not None and expected_endpoint is not None
                and _endpoint(args, kwargs) == expected_endpoint):
            startup["carla_client_reused"] = True
            return client_proxy
        return original_carla.Client(*args, **kwargs)

    def metsr_factory(*args, **kwargs):
        announce("Connecting to METS-R")
        metsr_started = perf_counter()
        try:
            return original_metsr(*args, **kwargs)
        finally:
            startup["metsr_connect_s"] = perf_counter() - metsr_started

    module_proxy = None
    if callable(getattr(original_carla, "Client", None)):
        module_proxy = _CarlaModuleProxy(original_carla, client_factory)
        cosim_module.carla = module_proxy
    else:
        startup["carla_reload_reason"] = "the Scenic adapter has no supported CARLA Client binding"
    if callable(original_metsr):
        cosim_module.METSRClient = metsr_factory
    try:
        yield
    finally:
        active = False
        startup["total_connect_s"] = perf_counter() - started
        if module_proxy is not None and cosim_module.carla is module_proxy:
            cosim_module.carla = original_carla
        if callable(original_metsr) and cosim_module.METSRClient is metsr_factory:
            cosim_module.METSRClient = original_metsr
