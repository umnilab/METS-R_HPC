"""Read-only CARLA workload snapshots, captured outside the simulation tick loop.

Scenic's ``render`` flag controls its own preview, independently of CARLA's
``no_rendering_mode``. Streaming settings describe a request, not a measurement
of loaded tiles. Sensors outside the supplied panel are deliberately not assumed
to belong to the driving agent.
"""
from __future__ import annotations

import math


_WORLD_SETTINGS = (
    "synchronous_mode", "fixed_delta_seconds", "no_rendering_mode",
    "tile_stream_distance", "actor_active_distance", "spectator_as_ego",
    "substepping", "max_substeps", "max_substep_delta_time",
    "max_culling_distance", "deterministic_ragdolls",
)
_SENSOR_ATTRIBUTES = (
    "role_name", "sensor_tick", "image_size_x", "image_size_y", "fov",
    "enable_postprocess_effects", "gamma", "channels", "range",
    "points_per_second", "rotation_frequency",
)
_PANEL_SENSORS = ("camera_actor", "vehicle_camera_actor", "lidar_actor")


def _json_scalar(value):
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    return str(value)


def carla_runtime_snapshot(simulation, panel=None):
    """Return JSON-safe settings and one actor inventory without advancing CARLA.

    Call before sensors are destroyed. Missing or failed observations are null;
    errors identify failing reads. This function never imports CARLA, changes
    settings, or performs repeated inventories within a simulation step.
    """
    errors = []

    def read(obj, name, path):
        try:
            return getattr(obj, name, None)
        except Exception as exc:
            errors.append({"field": path, "error": f"{type(exc).__name__}: {exc}"})
            return None

    def call(obj, name, path):
        method = read(obj, name, path)
        if method is None:
            return None
        try:
            return method()
        except Exception as exc:
            errors.append({"field": path, "error": f"{type(exc).__name__}: {exc}"})
            return None

    world = read(simulation, "carla_world", "carla_world")
    client = read(simulation, "carla_client", "carla_client")
    settings = call(world, "get_settings", "world_settings")
    result = {
        "native_render_enabled": _json_scalar(read(simulation, "render", "render")),
        "client_version": _json_scalar(call(client, "get_client_version", "client_version")),
        "server_version": _json_scalar(call(client, "get_server_version", "server_version")),
        "world_settings": {
            name: _json_scalar(read(settings, name, f"world_settings.{name}"))
            for name in _WORLD_SETTINGS
        },
        "actor_counts": None,
        "sensors": None,
        "errors": errors,
    }
    observer_ids = {}
    for name in _PANEL_SENSORS:
        actor = read(panel, name, f"panel.{name}")
        actor_id = read(actor, "id", f"panel.{name}.id")
        if actor_id is not None:
            observer_ids[actor_id] = name

    actors = call(world, "get_actors", "actors")
    if actors is None:
        return result
    try:
        actors = list(actors)
    except Exception as exc:
        errors.append({"field": "actors", "error": f"{type(exc).__name__}: {exc}"})
        return result

    sensors = []
    counts = {"total": len(actors), "vehicles": 0, "sensors": 0,
              "camera_sensors": 0, "observer_sensors": 0,
              "other_sensors": 0, "unknown_type": 0}
    for actor in actors:
        actor_id = read(actor, "id", "actor.id")
        path = f"actors[{actor_id}]"
        type_id = read(actor, "type_id", f"{path}.type_id")
        if not isinstance(type_id, str):
            counts["unknown_type"] += 1
            continue
        counts["vehicles"] += int(type_id.startswith("vehicle."))
        if not type_id.startswith("sensor."):
            continue
        counts["sensors"] += 1
        counts["camera_sensors"] += int(type_id.startswith("sensor.camera."))
        slot = observer_ids.get(actor_id)
        counts["observer_sensors" if slot else "other_sensors"] += 1
        parent = read(actor, "parent", f"{path}.parent")
        attributes = read(actor, "attributes", f"{path}.attributes")
        try:
            attributes = ({name: _json_scalar(attributes.get(name))
                           for name in _SENSOR_ATTRIBUTES}
                          if attributes is not None else None)
        except Exception as exc:
            errors.append({"field": f"{path}.attributes",
                           "error": f"{type(exc).__name__}: {exc}"})
            attributes = None
        sensors.append({
            "id": _json_scalar(actor_id), "type_id": type_id,
            "ownership": "observer_panel" if slot else "other_or_unclassified",
            "observer_slot": slot,
            "parent_id": _json_scalar(read(parent, "id", f"{path}.parent.id")),
            "is_listening": _json_scalar(read(actor, "is_listening", f"{path}.is_listening")),
            "attributes": attributes,
        })
    if counts["unknown_type"]:
        # Partial inventories must not turn an unavailable type into "zero".
        for name in ("vehicles", "sensors", "camera_sensors", "observer_sensors", "other_sensors"):
            counts[name] = None
    result["actor_counts"] = counts
    result["sensors"] = sensors
    return result
