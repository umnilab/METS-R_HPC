"""Opt-in driving evidence without changing policy decisions or world stepping.

State samples and policy records use absolute CARLA actor positions. Collision
sensor transforms can be origin-rebased on large maps; retain them separately
and associate contacts with cached actor positions from the event's frame.
Policy predictions retain native coordinates and are never projected onto roads.
"""
from __future__ import annotations

import json
import math
from collections import OrderedDict
from pathlib import Path
from threading import RLock


_POSE_HISTORY_LIMIT = 256


def _number(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _xyz(value):
    return {key: _number(getattr(value, key, None)) for key in ("x", "y", "z")}


def _control(value):
    return {key: _number(getattr(value, key, None)) for key in ("throttle", "brake", "steer")}


def _native_tracking(record, previous):
    """Keep the path, navigation cue and PID data from the same prediction."""
    family = record.get("family")
    if family not in ("minddrive", "lmdrive") or record.get("policy_error"):
        return None
    frame = _number(record.get("carla_frame"))
    if frame is None or not frame.is_integer():
        return None
    frame = int(frame)
    if family == "lmdrive" and record.get("reused_previous_control"):
        # Only an identity-confirmed held command can refer to a prior path.
        # A held tick can advance navigation without sending a new instruction
        # to the model. Keep the original cue with its frame and coordinates.
        if (previous and previous["source"] == "lmdrive.waypoints"
                and previous["prediction_frame"] == record.get("control_prediction_frame")
                and previous["control_frame"] < frame):
            return dict(previous, control_frame=frame, reused_previous_control=True)
        return None
    source = "lmdrive.waypoints" if family == "lmdrive" else "minddrive.path_waypoint"
    prediction = next((p for p in record.get("predictions", ()) if p.get("source") == source), None)
    pid = next((s for s in record.get("stages", ()) if s.get("stage") == "native_pid"), None)
    if (not prediction or not pid or prediction.get("frame") != "model_reference"
            or prediction.get("units") != "m" or not 2 <= len(prediction["points"]) <= 64):
        return None
    result = dict(control_frame=frame, prediction_frame=frame, source=source,
                  frame="model_reference", axes=prediction["axes"], path_native_m=prediction["points"],
                  pid_steer=pid["output"]["steer"], reused_previous_control=False)
    navigation = record.get("navigation")
    if isinstance(navigation, dict):
        if family == "lmdrive":
            instruction = navigation.get("instruction_input")
            if isinstance(instruction, str) and instruction.strip():
                result["instruction_input"] = instruction[:512]
        else:
            for key in ("command_curr", "command_near"):
                if type(navigation.get(key)) in (float, int):
                    result[key] = navigation[key]
    if pid.get("aim_axes") == ["right", "forward"] and "aim_native" in pid:
        result.update(aim_axes=pid["aim_axes"], aim_native_m=pid["aim_native"])
    if "steer_terms_before_clip" in pid:
        result["steer_terms_before_clip"] = pid["steer_terms_before_clip"]
    return result


class DrivingDiagnostics:
    """Own a trial's JSONL stream, native hooks, and one collision sensor.

    Construction is explicit and may fail if the output is unwritable. Once
    installed, observation errors are counted and never change vehicle control.
    ``collision_blocked`` requires contact near the current pose plus at least
    two seconds of sampled low speed with applied throttle. The interval need
    not all follow the first impact: this is evidence classification, not proof
    of physical causality. A stopped vehicle alone is never a collision.
    """

    def __init__(self, path, *, sample_hz=5.0):
        if isinstance(sample_hz, bool) or not math.isfinite(sample_hz) or sample_hz <= 0:
            raise ValueError("sample_hz must be finite and positive")
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._stream = self.path.open("x", encoding="utf-8")
        self._lock = RLock()
        self._interval = 1.0 / sample_hz
        self._next_sample = float("-inf")
        self._time_s = 0.0
        self._actor = self._world = self._map = self._sensor = None
        self._restore = None
        self.latest_tracking = None
        self._closed = False
        self._errors = {}
        self._samples = self._policy_records = self._collisions = 0
        self._contact = None
        self._actor_locations_by_frame = OrderedDict()
        self._stationary_since = None
        self._stationary_world_since = None
        self._stationary_duration = 0.0
        self._max_stationary_duration = 0.0
        self._blocked = False
        self._ever_blocked = False
        self._sensor_status = "not_attached"
        self._write({"type": "header", "schema": "driving_diagnostics_v1",
                     "sample_hz": sample_hz, "pose_frame": "CARLA world; meters, yaw degrees",
                     "policy_control": "requested before Scenic action/attack application",
                     "state_control": "actor.get_control after stepping",
                     "collision_pose": "cached absolute actor position at event frame; otherwise callback actor position with unknown frame; raw sensor transform may be origin-rebased",
                     "blockage_rule": "contact near current pose plus >=2s sampled speed<0.1m/s, throttle>=0.2, brake<0.1; interval need not all follow first impact; evidence classification, not proof of causality"})

    def _error(self, field, exc):
        with self._lock:
            entry = self._errors.setdefault(field, {"count": 0, "last_error": ""})
            entry["count"] += 1
            entry["last_error"] = f"{type(exc).__name__}: {exc}"[:400]

    def _write(self, record):
        with self._lock:
            if self._closed:
                return
            try:
                self._stream.write(json.dumps(record, allow_nan=False) + "\n")
            except Exception as exc:
                self._error("write", exc)

    def attach(self, simulation, actor, carla_module):
        if self._closed or self._actor is not None:
            return
        self._actor = actor
        self._world = getattr(simulation, "carla_world", None)
        if self._world is None:
            self._world = getattr(simulation, "world", None)
        self._map = getattr(simulation, "map", None)
        try:
            if self._world is None:
                self._world = actor.get_world()
            if self._map is None:
                self._map = self._world.get_map()
            blueprint = self._world.get_blueprint_library().find("sensor.other.collision")
            self._sensor = self._world.spawn_actor(blueprint, carla_module.Transform(), attach_to=actor)
            self._sensor.listen(self._on_collision)
            self._sensor_status = "listening"
        except Exception as exc:
            self._sensor_status = "unavailable"
            self._error("collision_sensor", exc)
        self.sample(0.0, force=True)

    def _on_collision(self, event):
        try:
            other = event.other_actor
            record = {"type": "collision", "carla_frame": int(event.frame),
                      "world_time_s": _number(event.timestamp),
                      "other_actor_id": int(other.id), "other_actor_type": str(other.type_id),
                      "normal_impulse": _xyz(event.normal_impulse)}
            # Town12 collision transforms can be origin-rebased while actor
            # locations are absolute. Never infer/apply an offset from one pair.
            transform = getattr(event, "transform", None)
            if transform is not None:
                rotation = getattr(transform, "rotation", None)
                record["raw_event_transform"] = {
                    "location": _xyz(getattr(transform, "location", None)),
                    "rotation": {key: _number(getattr(rotation, key, None))
                                 for key in ("pitch", "yaw", "roll")},
                }
                record["raw_event_transform_coordinates"] = "native sensor coordinates; world-origin offset unverified"
            with self._lock:
                location = self._actor_locations_by_frame.get(int(event.frame))
                location = dict(location) if location is not None else None
            if location is not None:
                record["ego_location_source"] = "cached_actor_pose_at_event_frame"
                record["ego_location_carla_frame"] = int(event.frame)
            else:
                # A delayed callback may arrive after the bounded history has
                # expired or before this frame's policy/state observation.
                location = _xyz(self._actor.get_location())
                record["ego_location_source"] = "callback_actor_location"
                record["ego_location_carla_frame"] = None
            record["ego_location"] = location
            with self._lock:
                if self._closed:
                    return
                self._collisions += 1
                self._contact = record
                self._write(record)
        except Exception as exc:
            self._error("collision_callback", exc)

    def watch_policy(self, pcla, selector):
        if self._closed or self._restore is not None:
            return
        try:
            from .policy_diagnostics import install_policy_diagnostics

            self._restore = install_policy_diagnostics(pcla, selector, self._emit_policy)
        except Exception as exc:
            self._error("policy_hook", exc)

    def _pose(self):
        transform = self._actor.get_transform()
        return {"location": _xyz(transform.location),
                "rotation": {key: _number(getattr(transform.rotation, key, None))
                             for key in ("pitch", "yaw", "roll")}}

    def _remember_actor_location(self, record):
        """Cache existing observations only; never query or advance CARLA here."""
        frame = _number(record.get("carla_frame"))
        if frame is None or not frame.is_integer():
            return
        location = record["ego_pose"]["location"]
        if any(location[key] is None for key in ("x", "y", "z")):
            return
        with self._lock:
            self._actor_locations_by_frame[int(frame)] = dict(location)
            self._actor_locations_by_frame.move_to_end(int(frame))
            while len(self._actor_locations_by_frame) > _POSE_HISTORY_LIMIT:
                self._actor_locations_by_frame.popitem(last=False)

    def _emit_policy(self, record):
        try:
            self.latest_tracking = _native_tracking(record, self.latest_tracking)
        except Exception as exc:
            self.latest_tracking = None
            self._error("tracking", exc)
        try:
            record = dict(record)
            record["simulation_time_s"] = self._time_s
            record["ego_pose"] = self._pose()
            self._remember_actor_location(record)
            self._policy_records += 1
            self._write(record)
        except Exception as exc:
            self._error("policy_context", exc)

    def _lane(self, location, yaw):
        if self._map is None:
            return None
        on_lane = self._map.get_waypoint(location, project_to_road=False)
        nearest = on_lane or self._map.get_waypoint(location, project_to_road=True)
        result = {"on_driving_lane": on_lane is not None}
        if nearest is not None:
            center, rotation = nearest.transform.location, nearest.transform.rotation
            angle = math.radians(rotation.yaw)
            result.update(road_id=nearest.road_id, lane_id=nearest.lane_id,
                          lane_width_m=_number(nearest.lane_width), center=_xyz(center),
                          lane_yaw_deg=_number(rotation.yaw),
                          lateral_offset_m=-(location.x-center.x)*math.sin(angle)
                                           +(location.y-center.y)*math.cos(angle),
                          heading_error_deg=(yaw-rotation.yaw+180) % 360-180)
        return result

    def sample(self, time_s, *, force=False):
        self._time_s = float(time_s)
        # Scenic's tick * dt can be a few ulps below last_time + interval.
        # At 20 Hz a missed sample removes the readback for a whole action.
        if self._closed or self._actor is None or (not force and time_s + 1e-9 < self._next_sample):
            return
        self._next_sample = time_s + self._interval
        try:
            transform = self._actor.get_transform()
            velocity = self._actor.get_velocity()
            applied = _control(self._actor.get_control())
            speed = math.sqrt(velocity.x**2 + velocity.y**2 + velocity.z**2)
            snapshot = self._world.get_snapshot()
            world_time = _number(snapshot.timestamp.elapsed_seconds)
            record = {"type": "state", "simulation_time_s": float(time_s),
                      "carla_frame": int(snapshot.frame), "world_time_s": world_time,
                      "ego_pose": self._pose(), "speed_mps": speed, "applied_control": applied}
            self._remember_actor_location(record)
            try:
                record["lane"] = self._lane(transform.location, transform.rotation.yaw)
            except Exception as exc:
                record["lane"] = None
                self._error("lane", exc)
            trying_to_move = (speed < .1 and applied["throttle"] is not None
                              and applied["throttle"] >= .2 and applied["brake"] is not None
                              and applied["brake"] < .1)
            if trying_to_move:
                if self._stationary_since is None:
                    self._stationary_since, self._stationary_world_since = time_s, world_time
                self._stationary_duration = max(0.0, time_s - self._stationary_since)
            else:
                self._stationary_since = self._stationary_world_since = None
                self._stationary_duration = 0.0
            self._max_stationary_duration = max(self._max_stationary_duration, self._stationary_duration)
            with self._lock:
                contact = self._contact
            self._blocked = False
            if contact and self._stationary_duration >= 2.0 and self._stationary_world_since is not None:
                contact_time = contact["world_time_s"]
                position = contact["ego_location"]
                if contact_time is not None and all(position[key] is not None for key in ("x", "y", "z")):
                    distance = math.sqrt(sum((getattr(transform.location,key)-position[key])**2
                                             for key in ("x", "y", "z")))
                    self._blocked = (world_time is not None
                                     and self._stationary_world_since - .5 <= contact_time <= world_time
                                     and distance <= 2.0)
            self._ever_blocked |= self._blocked
            record["collision_blocked"] = self._blocked
            record["stationary_with_throttle_s"] = self._stationary_duration
            self._samples += 1
            self._write(record)
        except Exception as exc:
            self._error("state", exc)

    @property
    def collision_blocked(self):
        return self._blocked

    def summary(self):
        with self._lock:
            return {"path": str(self.path), "schema": "driving_diagnostics_v1",
                    "state_samples": self._samples, "policy_records": self._policy_records,
                    "collision_sensor": self._sensor_status, "collision_events": self._collisions,
                    "collision_blocked": self._blocked, "ever_collision_blocked": self._ever_blocked,
                    "stationary_with_throttle_s": self._stationary_duration,
                    "max_stationary_with_throttle_s": self._max_stationary_duration,
                    "errors": {key: dict(value) for key,value in self._errors.items()}}

    def close(self):
        if self._closed:
            return
        self.latest_tracking = None
        if self._restore is not None:
            try:
                self._restore()
            except Exception as exc:
                self._error("restore_policy", exc)
            self._restore = None
        if self._sensor is not None:
            for operation in ("stop", "destroy"):
                try:
                    getattr(self._sensor, operation)()
                except Exception as exc:
                    self._error("collision_sensor_" + operation, exc)
            self._sensor = None
        with self._lock:
            self._write({"type": "summary", **self.summary()})
            self._closed = True
            try:
                self._stream.close()
            except Exception as exc:
                self._error("close", exc)
