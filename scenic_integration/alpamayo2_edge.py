"""Scenic/PCLA adapter for NVIDIA Alpamayo 2 Edge.

PCLA owns the cameras, route and vehicle. Only the separate inference server
needs the NVIDIA Python environment. The camera rig and tracking controller
are experimental approximations for CARLA.
"""
from __future__ import annotations

import base64
import io
import json
import logging
import math
import warnings
from collections import deque
from contextvars import ContextVar
from pathlib import Path
from time import perf_counter
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from .alpamayo_navigation import RouteNavigation
from .alpamayo_selection import select_trajectory, validated_trajectory, world_positions
from .alpamayo_tracking import TrajectoryPID, calibrate_steering, pursuit_steer, rear_axle_offset, sample_path

logger = logging.getLogger(__name__)
MODEL_ID = "nvidia/Alpamayo2-Edge"
DEFAULT_SETTINGS = {
    "endpoint": "http://127.0.0.1:8011/v1",
    "request_timeout_s": 120.0,
    "inference_interval_s": .5,
    "num_trajectory_samples": 1,
    "camera_rig": "standard",
    "max_speed_mps": 13.4,
    "warmup_speed_mps": 0.,
    "warmup_duration_s": 2.,
    "warmup_mode": "fixed",
    "steering_mode": "bearing",
}
_settings = ContextVar("alpamayo2_edge_settings", default=None)

# ID, PCLA sensor, x, y, yaw, horizontal FOV. Front wide is the default
# target for the dashboard's single-camera effects. CARLA positive yaw is right.
_CAMERAS = (
    ("1", "CAM_FRONT", 1.3, 0., 0., 120.),
    ("6", "CAM_FRONT_TELE", 1.3, 0., 0., 30.),
    ("0", "CAM_CROSS_LEFT", 1.3, -.6, -65., 120.),
    ("2", "CAM_CROSS_RIGHT", 1.3, .6, 65., 120.),
    ("3", "CAM_REAR_LEFT", -.5, -.8, -135., 70.),
    ("5", "CAM_REAR_RIGHT", -.5, .8, 135., 70.),
)
# Sample ages in tenths of a simulation second, oldest first.
_AGES = {key: (20, 10, 5, 1, 0) if key in ("1", "6") else (10, 1, 0)
         for key, *_ in _CAMERAS}


def ticks_per_sample(timestep):
    """Reject clocks that cannot supply exact 10 Hz poses and camera times."""
    if (isinstance(timestep, (int, float)) and not isinstance(timestep, bool)
            and 0 < timestep <= .10000001 and math.isfinite(.1 / timestep)):
        ticks = round(.1 / timestep)
        if ticks > 0 and math.isclose(ticks * timestep, .1, rel_tol=1e-7):
            return ticks
    raise ValueError("Alpamayo 2 Edge requires a fixed timestep dividing 0.1 seconds, e.g. 0.05")


def validate_settings(settings):
    if settings is None:
        settings = {}
    if not isinstance(settings, dict) or settings.keys() - DEFAULT_SETTINGS.keys():
        raise ValueError("Invalid Alpamayo 2 Edge settings")
    result = {**DEFAULT_SETTINGS, **settings}
    count = result["num_trajectory_samples"]
    if type(count) is not int or count not in (1, 6):
        raise ValueError("Alpamayo 2 Edge num_trajectory_samples must be 1 or 6")
    if result["camera_rig"] not in ("standard", "standard_no_circle", "rdshq"):
        raise ValueError("Alpamayo 2 Edge camera_rig must be standard, standard_no_circle or rdshq")
    if result["warmup_duration_s"] not in (2., 2.2):
        raise ValueError("Alpamayo 2 Edge warmup_duration_s must be 2 or 2.2 seconds")
    if result["warmup_mode"] not in ("fixed", "settled"):
        raise ValueError("Alpamayo 2 Edge warmup_mode must be fixed or settled")
    if result["steering_mode"] not in ("bearing", "curvature"):
        raise ValueError("Alpamayo steering_mode must be bearing or curvature")
    endpoint = result["endpoint"]
    try:
        url = urlsplit(endpoint) if isinstance(endpoint, str) else None
        if (not url or url.scheme not in ("http", "https") or not url.hostname or url.port == 0
                or url.username is not None or any(c in endpoint for c in "?#\\")
                or any(c.isspace() or ord(c) < 32 for c in endpoint)):
            raise ValueError
    except ValueError:
        raise ValueError("Alpamayo 2 Edge endpoint requires HTTP(S), a host and no credentials, "
                         "query or fragment") from None
    result["endpoint"] = endpoint.rstrip("/")
    for key, low, high in (("request_timeout_s", .01, 1800), ("inference_interval_s", .1, 2),
                           ("max_speed_mps", .01, 70), ("warmup_speed_mps", 0, 5)):
        value = result[key]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not low <= value <= high:
            raise ValueError(f"Alpamayo 2 Edge {key} must be between {low:g} and {high:g}")
        result[key] = float(value)
    interval = result["inference_interval_s"]
    if not math.isclose(interval * 10, round(interval * 10), rel_tol=0, abs_tol=1e-8):
        raise ValueError("Alpamayo 2 Edge inference_interval_s must be a multiple of 0.1 seconds")
    return result


def install_settings(settings):
    token = _settings.set(validate_settings(settings))
    return lambda: _settings.reset(token)


def _request(settings, path, payload=None):
    data = None if payload is None else json.dumps(payload, allow_nan=False).encode("utf-8")
    request = Request(settings["endpoint"] + path, data=data, headers={"Content-Type": "application/json"})
    try:
        with urlopen(request, timeout=settings["request_timeout_s"]) as response:
            # A six-plan response includes all 384 rotations as well as XYZ.
            limit = 512 * 1024 if path == "/trajectory" and settings.get("num_trajectory_samples") == 6 else 65536
            body = response.read(limit + 1)
    except HTTPError as exc:
        exc.close()
        raise RuntimeError(f"Alpamayo 2 Edge {path} returned HTTP {exc.code}. Check the model server log.") from None
    except OSError:
        raise RuntimeError(f"Alpamayo 2 Edge {path} unavailable or timed out. "
                           "Check the endpoint and start serve_alpamayo2_edge.py.") from None
    if len(body) > limit:
        raise RuntimeError(f"Alpamayo 2 Edge response exceeded {limit // 1024} KiB")
    try:
        result = json.loads(body)
        if not isinstance(result, dict):
            raise TypeError("Expected a JSON object")
    except (ValueError, TypeError, RecursionError):
        raise RuntimeError("Alpamayo 2 Edge returned an invalid JSON object") from None
    return result


def preflight(settings):
    configured = validate_settings(settings)
    response = _request(configured, "/health")
    if response.get("model") != MODEL_ID or response.get("ready") is not True:
        raise RuntimeError(f"Alpamayo 2 Edge server does not have {MODEL_ID} ready")
    if configured["num_trajectory_samples"] == 6 and 6 not in response.get("trajectory_sample_counts", []):
        raise RuntimeError("Six trajectories require the updated Alpamayo 2 Edge server. Restart the model server.")
    metadata = ("revision", "dtype", "attention", "seed", "seed_schedule")
    return {**configured, "model": MODEL_ID, "status": "ready",
            "inference_metadata": {key: response[key] for key in metadata if key in response}}


def _jpeg(pixels):
    import numpy as np
    from PIL import Image

    pixels = np.asarray(pixels)
    if pixels.ndim != 3 or pixels.shape[2] not in (3, 4) or pixels.dtype != np.uint8:
        raise RuntimeError("Alpamayo 2 Edge requires uint8 BGR or BGRA cameras")
    buffer = io.BytesIO()
    Image.fromarray(np.ascontiguousarray(pixels[:, :, 2::-1])).save(buffer, format="JPEG", quality=95)
    return base64.b64encode(buffer.getvalue()).decode("ascii")


def _history_inputs(poses):
    """Map world-from-rig matrices into forward/left/up at the query pose."""
    import numpy as np

    # CARLA is forward/right/up. Reflect both the source and destination
    # bases of a relative rotation to preserve its handedness (determinant +1).
    flip = np.diag([1., -1., 1.])
    world_to_ego = flip @ poses[-1, :3, :3].T
    xyz = (poses[:, :3, 3] - poses[-1, :3, 3]) @ world_to_ego.T
    rotations = world_to_ego @ poses[:, :3, :3] @ flip
    return {"ego_history_xyz": xyz.tolist(), "ego_history_rot": rotations.tolist()}


def _world_plan(response, pose):
    """Validate a full 6.4 s prediction before replacing the active plan."""
    return world_positions(validated_trajectory(response), pose)[:, :2].tolist()


def _brake_reason(speed, ahead):
    """Explain the full-brake decision independently of normal PID slowing."""
    if speed < .1:
        return "Target speed below 0.10 m/s"
    if ahead < .05:
        return "Target behind the car" if ahead < 0. else "Target less than 0.05 m ahead"
    return None


class AlpamayoAgent:
    """One trial's bounded observation history, route cursor and PID state."""

    latest_generated_text_source = "Alpamayo 2 Edge response"

    def __init__(self, settings, sensor_interface, carla, game_time, timestep, *, pid_factory=None, camera_rig=None):
        self.settings = validate_settings(settings)
        self._camera_rig = camera_rig
        if (camera_rig is not None) != (self.settings["camera_rig"] == "rdshq"):
            raise ValueError("Alpamayo camera rig must match the configured profile")
        self.sensor_interface = sensor_interface
        self._carla = carla
        self._clock = game_time
        self._timestep = timestep

        # A sample spans several CARLA frames at high tick rates. Warmup and
        # inference intervals below count 0.1-second samples.
        self._stride = ticks_per_sample(timestep)
        self._interval = round(self.settings["inference_interval_s"] * 10)
        self._warmup_speed = min(self.settings["warmup_speed_mps"], self.settings["max_speed_mps"])
        settling = self.settings["warmup_mode"] == "settled" and self._warmup_speed > 0.
        self._min_sample = round(self.settings["warmup_duration_s"] * 10)
        self._first_sample = None if settling else self._min_sample
        self._handoff = None

        # The handoff check needs 21 poses for 20 speed estimates. Inference
        # takes the most recent 20 poses from the same history.
        self._history = deque(maxlen=21)
        self._start_frame = self._last_frame = None
        self._rig_offset = None

        self._route = []
        self._cursor = 0
        self._navigator = None
        self.navigation_status = "pending"
        self.navigation_diagnostics = {"status": self.navigation_status}
        self._instruction = None
        self._finished = False

        self._previous_plan = None
        self._prediction_frame = self._prediction_time = None
        self._trajectory = None
        self._pid_factory = pid_factory or TrajectoryPID
        self._pid = None
        self.latest_tracking = None

        self._audit_path = None
        self.latest_generated_text = None
        self._closed = False

        self.input_calibration = {
            "steering_mode": self.settings["steering_mode"],
            "camera_profile": self.settings["camera_rig"],
            "source": "approximate CARLA mounts and measured rear axle",
            "cameras": {key: spec for (key, *_), spec in zip(_CAMERAS, self.sensors())},
            "camera_ages_s": {key: [age / 10 for age in ages] for key, ages in _AGES.items()},
            "history_samples": 20, "sample_period_s": .1, "timestep_s": timestep,
            "ego_frame": "rear axle projected onto ground, forward/left/up",
            "warmup_target_mps": self._warmup_speed, "warmup_mode": self.settings["warmup_mode"],
            "warmup_s": None if settling else self.settings["warmup_duration_s"],
        }
        if camera_rig is not None:
            self.input_calibration.update(source="RDS-HQ projection with vehicle clearance",
                                          camera_rig=camera_rig.calibration)
        elif self.settings["camera_rig"] == "standard_no_circle":
            self.input_calibration["camera_overrides"] = {"lens_circle_multiplier": 0.}

    def sensors(self):
        if self._camera_rig is not None:
            return self._camera_rig.sensors()
        specs = [{"type": "sensor.camera.rgb", "id": tag, "x": x, "y": y, "z": 1.6, "yaw": yaw,
                  "pitch": 0., "roll": 0., "width": 960, "height": 540, "fov": fov}
                 for _, tag, x, y, yaw, fov in _CAMERAS]
        if self.settings["camera_rig"] == "standard_no_circle":
            for spec in specs:
                spec["_alpamayo_no_circle"] = True
        return specs

    def set_global_plan(self, global_plan_gps, global_plan_world_coord):
        self._route = list(global_plan_world_coord)
        self._cursor = 0
        if len(self._route) < 2:
            raise RuntimeError("Alpamayo 2 Edge needs at least two route points")
        self._navigator = RouteNavigation(self._route)
        self.navigation_diagnostics = self._navigator.diagnostics
        self.navigation_status = self.navigation_diagnostics["status"]
        self._finished = False

    def set_audit_path(self, path):
        self._audit_path = Path(path)
        self._audit_path.parent.mkdir(parents=True, exist_ok=True)

    def _audit(self, **record):
        if self._audit_path is not None:
            with self._audit_path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps({"carla_frame": self._last_frame, **record}, allow_nan=False) + "\n")

    def _navigation(self, location, forward=None):
        instruction = self._navigator.update(location, forward)
        self._cursor = self._navigator.cursor
        self.navigation_diagnostics = self._navigator.diagnostics
        self.navigation_status = self.navigation_diagnostics["status"]
        return instruction

    def _brake(self):
        return self._carla.VehicleControl(throttle=0., brake=1., steer=0.)

    def __call__(self, vehicle=None):
        if self._closed:
            raise RuntimeError("Alpamayo 2 Edge agent is closed")
        try:
            return self._step(vehicle)
        except Exception as exc:
            # No Scenic action will be returned on error. Invalidate the plan
            # and stop the actor without advancing the world or changing policy.
            self._trajectory = self._pid = None
            self.latest_tracking = None
            self._closed = True
            try:
                vehicle.apply_control(self._brake())
            except Exception:
                logger.exception("Could not apply Alpamayo 2 Edge failure brake")
            try:
                self._audit(status="failed", error=str(exc))
            except OSError:
                warnings.warn("Could not save Alpamayo 2 Edge failure", RuntimeWarning)
            raise

    def _step(self, vehicle):
        import numpy as np

        # Always drain the post-attack interface, including between queries.
        batch = self.sensor_interface.get_data()
        frame = self._clock.get_frame()
        if self._start_frame is None:
            self._start_frame = frame
        if self._last_frame is not None and frame != self._last_frame + 1:
            raise RuntimeError("Alpamayo 2 Edge requires consecutive CARLA frames")
        self._last_frame = frame
        for _, tag, *_ in _CAMERAS:
            if tag not in batch or batch[tag][0] != frame:
                raise RuntimeError(f"Alpamayo 2 Edge requires {tag} at CARLA frame {frame}")
        transform = vehicle.get_transform()
        self.latest_tracking = None
        instruction = None if self._finished else self._navigation(transform.location, transform.get_forward_vector())
        if instruction is None:
            self._finished = True
            self._trajectory = self._pid = None
            return self._brake()
        pose = np.array(transform.get_matrix(), dtype=float)
        if pose.shape != (4, 4) or not np.isfinite(pose).all():
            raise RuntimeError("Alpamayo 2 Edge received an invalid CARLA pose")
        if self._rig_offset is None:
            self._rig_offset = rear_axle_offset(vehicle.get_physics_control().wheels, pose,
                                                calibration=self.input_calibration)
            if self.settings["steering_mode"] == "curvature":
                calibrate_steering(self.input_calibration, vehicle.type_id)
            self.input_calibration["actor_to_rig_m"] = self._rig_offset.tolist()
            if self._camera_rig is not None:
                self._camera_rig.validate_offset(self._rig_offset)
            # CARLA mounts are actor-relative. Preserve the physical cameras,
            # and record their effective positions relative to the model rig.
            self.input_calibration["camera_positions_in_rig_m"] = {
                key: ((np.array([spec[k] for k in "xyz"]) - self._rig_offset) * [1., -1., 1.]).tolist()
                for key, spec in self.input_calibration["cameras"].items()
            }
        pose[:3, 3] += pose[:3, :3] @ self._rig_offset
        sample, remainder = divmod(frame - self._start_frame, self._stride)
        reference = None
        if self._first_sample is None:
            fx, fy = pose[:2, 0] / np.linalg.norm(pose[:2, 0])
            reference = self._navigator.warmup_reference(
                *pose[:2, 3], fx, fy, max(2., .8 * self._warmup_speed))
        if not remainder:
            # Until the first prediction is scheduled any image could be used.
            # Thereafter encode only frames required by the chosen cadence.
            images = {}
            for key, tag, *_ in _CAMERAS:
                if self._first_sample is None or any(
                        sample + age >= self._first_sample and
                        (sample + age - self._first_sample) % self._interval == 0 for age in _AGES[key]):
                    pixels = batch[tag][1]
                    if self._camera_rig is not None:
                        pixels = self._camera_rig.project(key, pixels)
                    images[key] = _jpeg(pixels)
            self._history.append((pose, images))
            if self._first_sample is None and sample >= self._min_sample:
                self._check_handoff(sample, reference)
            if self._first_sample is not None and sample >= self._first_sample:
                index, phase = divmod(sample - self._first_sample, self._interval)
                if not phase:
                    self._infer(frame, instruction, index)
        if self._prediction_frame is None:
            return self._warmup(vehicle, transform, reference)
        return self._track(vehicle, pose, (frame - self._prediction_frame) / self._stride)

    def _check_handoff(self, sample, reference):
        """Allow a bounded rolling approach only before the first prediction."""
        import numpy as np

        _, _, error, heading, remaining = reference
        poses = np.stack([p for p, _ in self._history])
        steps = np.diff(poses[:, :2, 3], axis=0)
        # Rollback on a grade must not count as a steady forward approach.
        speeds = np.linalg.norm(steps, axis=1) * 10.
        speeds[(steps * poses[1:, :2, 0]).sum(axis=1) < 0.] *= -1.
        target = self._warmup_speed
        distance = self.navigation_diagnostics["distance_to_maneuver_m"]
        # Avoid extending a forced start near a junction, road end or route
        # mismatch. A fallback always goes to the model with real observations.
        clearance = max(12., 3. * target)
        if (self.navigation_status not in ("approaching", "following") or remaining < clearance or
                (distance is not None and distance < clearance) or heading is None or
                abs(heading) > 10. or error > .75):
            reason = "route_limit"
        elif speeds[-1] < .5 * target or speeds[-1] > 1.5 * target:
            reason = "speed_limit"
        elif error <= .15 and abs(heading) <= 1. and np.max(abs(speeds - target)) <= .15 * target:
            reason = "settled"
        elif sample >= 50:
            reason = "timeout"
        else:
            return
        self._first_sample = sample
        self._handoff = dict(reason=reason, warmup_s=sample / 10., rear_error_m=float(error),
                             heading_error_deg=heading, min_speed_mps=float(speeds.min()),
                             max_speed_mps=float(speeds.max()))
        self.input_calibration.update(warmup_s=sample / 10., handoff=self._handoff)

    def _warmup(self, vehicle, transform, reference=None):
        # An optional rolling start supplies measured motion history. This
        # route reference is never used after the first prediction is due.
        if self._warmup_speed == 0:
            return self._brake()
        if reference is not None:
            ahead, right = reference[:2]
            pursuit = (pursuit_steer(ahead, right, self.input_calibration)
                       if self.settings["steering_mode"] == "curvature" else None)
            return self._drive(vehicle, self._warmup_speed, ahead, right, pursuit=pursuit)
        location = transform.location
        for index in range(self._cursor, len(self._route)):
            ahead = self._route[index][0].location
            if math.hypot(ahead.x - location.x, ahead.y - location.y) >= 5.:
                break
        # The route and spawn points use the CARLA actor origin.
        forward = transform.get_forward_vector()
        dx, dy = ahead.x - location.x, ahead.y - location.y
        return self._drive(vehicle, self._warmup_speed, dx * forward.x + dy * forward.y,
                           dy * forward.x - dx * forward.y)

    def _infer(self, frame, instruction, prediction_index):
        import numpy as np

        poses = np.stack([pose for pose, _ in self._history])[1:]
        history = _history_inputs(poses)
        images = {key: [self._history[-1 - age][1][key] for age in ages]
                  for key, ages in _AGES.items()}
        started = perf_counter()
        count = self.settings["num_trajectory_samples"]
        raw = _request(self.settings, "/trajectory", {
            "images": images, "navigation": instruction, "prediction_index": prediction_index, **history,
            "num_trajectory_samples": count,
        })
        request_wall_s = perf_counter() - started
        response, self._previous_plan = select_trajectory(
            raw, poses[-1], frame * self._timestep, self._previous_plan, num_trajectory_samples=count)
        self._trajectory = self._previous_plan.world_xyz[:, :2].tolist()
        if self._prediction_frame is None:
            self._pid = None  # Discard integral and steering history from the rolling start.
        self._origin = poses[-1, :2, 3].tolist()
        self._prediction_frame = frame
        self._prediction_time = float(self._clock.get_time())
        self._instruction = instruction
        reasoning = response.get("reasoning")
        self.latest_generated_text = reasoning if isinstance(reasoning, str) else None
        self._audit(status="ok", simulation_time_s=self._prediction_time, request_wall_s=request_wall_s,
                    prediction_index=prediction_index, sample_seed=response.get("sample_seed"),
                    selected_index=response["selected_index"], lateral_scores_m=response["lateral_scores_m"],
                    candidates=raw.get("candidates"), rotations=response["rotations"],
                    handoff=self._handoff,
                    steering_mode=self.settings["steering_mode"],
                    steering_geometry={k: self.input_calibration[k] for k in
                                       ("wheelbase_m", "front_track_m", "front_steer_limit_deg", "steering_response")
                                       if k in self.input_calibration},
                    navigation=instruction, reasoning=self.latest_generated_text,
                    navigation_diagnostics=self.navigation_diagnostics,
                    actor_to_rig_m=self._rig_offset.tolist(), rig_world_xyz=poses[-1, :3, 3].tolist(),
                    wheel_origin_xy_m=self.input_calibration["wheel_origin_xy_m"],
                    waypoints=response["trajectory"], waypoint_interval_s=.1,
                    world_waypoints=self._trajectory, **history)

    def _track(self, vehicle, pose, step):
        import numpy as np

        # Interpolate the world path at the actual simulator tick. Never
        # re-anchor a past prediction at the current vehicle pose.
        start = sample_path(self._origin, self._trajectory, step)
        stop = sample_path(self._origin, self._trajectory, step + 5)
        target = sample_path(self._origin, self._trajectory, step + 8)
        # Average the next half second of motion to avoid quantization and
        # near-zero initial displacement when accelerating from rest.
        speed = min(self.settings["max_speed_mps"], math.dist(start, stop) / .5)
        fx, fy = pose[:2, 0] / np.linalg.norm(pose[:2, 0])
        axes = np.array([[fx, -fy], [fy, fx]])
        ahead, right = ((target - pose[:2, 3]) @ axes).tolist()
        pursuit = None
        reason = _brake_reason(speed, ahead)
        if self.settings["steering_mode"] == "curvature" and reason is None:
            pursuit = pursuit_steer(ahead, right, self.input_calibration)
        control = self._drive(vehicle, speed, ahead, right, new_plan=step == 0, pursuit=pursuit)
        self.latest_tracking = {
            "status": "tracking" if self._pid is not None else "braking",
            "brake_reason": reason,
            "navigation": self._instruction, "navigation_status": self.navigation_status,
            "route_error_m": self.navigation_diagnostics.get("route_error_m"),
            "prediction_frame": self._prediction_frame, "control_frame": self._last_frame,
            "plan_age_s": step / 10, "target_speed_mps": speed,
            "steering_mode": self.settings["steering_mode"], "pursuit_steer": pursuit,
            "target_forward_m": ahead, "target_right_m": right, "requested_steer": float(control.steer),
            "path_ego_m": ((self._trajectory - pose[:2, 3]) @ axes).tolist(),
        }
        return control

    def _drive(self, vehicle, speed, ahead, right, *, new_plan=False, pursuit=None):
        if not all(math.isfinite(v) for v in (speed, ahead, right)):
            raise RuntimeError("Alpamayo 2 Edge received an invalid tracking target")
        if _brake_reason(speed, ahead) is not None:
            self._pid = None
            return self._brake()
        if self._pid is None:
            self._pid = self._pid_factory(vehicle, self._carla, self._timestep)
        bearing = math.atan2(right, ahead)
        if pursuit is None:
            return self._pid.run_step(speed * 3.6, bearing, new_plan=new_plan)
        return self._pid.run_step(speed * 3.6, bearing, new_plan=new_plan, pursuit=pursuit)

    def destroy(self):
        self._closed = True
        self._previous_plan = None
        self._history.clear()
        self._route.clear()
        self._navigator = None
        self._trajectory = self._pid = None
        self.latest_generated_text = None
        self.latest_tracking = None


def create_alpamayo_pcla(pcla_class, actor, route, client):
    """Keep native PCLA route building, sensor callbacks, timing and cleanup."""
    import carla
    from leaderboard_codes.sensor_interface import SensorInterface
    from leaderboard_codes.timer import GameTime
    config = validate_settings(_settings.get())
    rig = None
    if config["camera_rig"] == "rdshq":
        from .alpamayo_camera import RDSHQCameraRig
        rig = RDSHQCameraRig(actor)

    class AlpamayoPCLA(pcla_class):
        def setup_agent(self, agent):
            settings = self.world.get_settings()
            if not settings.synchronous_mode:
                raise RuntimeError("Alpamayo 2 Edge requires synchronous CARLA")
            GameTime.restart()
            self.agent_instance = AlpamayoAgent(config, SensorInterface(), carla, GameTime,
                                                 settings.fixed_delta_seconds, camera_rig=rig)

    if config["camera_rig"] != "standard":
        from .alpamayo_camera import neutral_camera_optics
        with neutral_camera_optics(pcla_class):
            return AlpamayoPCLA("alpamayo2_edge", actor, str(route), client)
    return AlpamayoPCLA("alpamayo2_edge", actor, str(route), client)
