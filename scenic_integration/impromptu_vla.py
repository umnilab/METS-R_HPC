"""Experimental CARLA adapter for Impromptu-VLA's released driving model.

The upstream deployment targets NeuroNCAP, not CARLA. The default bridge uses
three images, half-second history and six future positions, while adding
CARLA sensor ownership, route instructions and PID trajectory tracking. The
opt-in released_front_positions profile compares a single inline front image
and position-only history against public training examples. Camera
mounts are an approximation of the nuScenes views, not a validated calibration.
Model serving runs separately so its dependencies do not alter the PCLA process.

Reference: https://github.com/ahydchh/Impromptu-VLA/blob/main/neuroncap_evaluation/Impromptu/inference/server.py
The prompt retains the upstream status-row format, corrects the ambiguous
"3 timesteps" wording to six half-second positions, and adds CARLA navigation
and desired cruising speed. These instructions and PID control are bridge behavior, not an upstream CARLA
evaluation result. Each consumed view uses one image block (no extra tokens).
"""
from __future__ import annotations

import base64
from collections import deque
from contextvars import ContextVar
from dataclasses import dataclass
import io
import json
import math
import operator
import os
from pathlib import Path
import re
import warnings
from types import SimpleNamespace
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, urlopen

from .impromptu_calibration import (
    acceleration_mode, camera_input_calibration, motion_acceleration, resized_dimensions,
)


DEFAULT_SETTINGS = {
    "endpoint": "http://127.0.0.1:8010/v1",
    "model": "impromptu-vla-3b",
    "request_timeout_s": 120.0,
    "inference_interval_s": 0.5,
    "max_new_tokens": 768,
    "max_speed_mps": 13.4,
    "cruise_speed_mps": 5.0,
}
_settings: ContextVar[dict | None] = ContextVar("impromptu_vla_settings", default=None)
_CAMERA_IDS = ("CAM_FRONT", "CAM_FRONT_LEFT", "CAM_FRONT_RIGHT")
_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
_STARTUP_MAX_ACCELERATION_MPS2 = 100.0
_STARTUP_SENSOR_TIMEOUT_S = 2.0
_STARTUP_SETTLED_SAMPLES = 3
_STARTUP_SETTLED_SPEED_MPS = .1
_STARTUP_SETTLED_PLANAR_MPS2 = .5
_STARTUP_SETTLED_VERTICAL_MPS2 = 1.0


def input_mode() -> str:
    """Select a documented input contract, independently of the tracker."""
    mode = os.environ.get("METSR_IMPROMPTU_INPUT", "bridge_three").strip().lower()
    if mode not in {"bridge_three", "released_front_positions"}:
        raise ValueError("METSR_IMPROMPTU_INPUT must be bridge_three or released_front_positions")
    return mode


def navigation_mode() -> str:
    """Select wording only; the native profile retains the existing prompt."""
    mode = os.environ.get("METSR_IMPROMPTU_NAVIGATION", "native").strip().lower()
    if mode not in {"native", "lane_follow"}:
        raise ValueError("METSR_IMPROMPTU_NAVIGATION must be native or lane_follow")
    return mode


def startup_mode() -> str:
    mode = os.environ.get("METSR_IMPROMPTU_STARTUP", "settled").strip().lower()
    if mode not in {"spike_only", "settled"}:
        raise ValueError("METSR_IMPROMPTU_STARTUP must be spike_only or settled")
    return mode


def _startup_settling_thresholds():
    return {"required_consecutive_samples": _STARTUP_SETTLED_SAMPLES,
            "max_speed_mps": _STARTUP_SETTLED_SPEED_MPS,
            "max_physical_planar_acceleration_mps2": _STARTUP_SETTLED_PLANAR_MPS2,
            "max_physical_vertical_acceleration_mps2": _STARTUP_SETTLED_VERTICAL_MPS2,
            "timeout_s": _STARTUP_SENSOR_TIMEOUT_S,
            "frame_requirement": "current GameTime frame, matching IMU/speed, consecutive frame IDs"}


def validate_settings(settings: dict | None) -> dict:
    """Merge defaults and reject malformed settings without optional imports."""
    if settings is None:
        settings = {}
    if not isinstance(settings, dict):
        raise ValueError("Impromptu-VLA settings must be an object")
    unknown = set(settings) - set(DEFAULT_SETTINGS)
    if unknown:
        raise ValueError(f"Unknown Impromptu-VLA settings: {', '.join(sorted(map(str, unknown)))}")
    result = {**DEFAULT_SETTINGS, **settings}
    endpoint = result["endpoint"]
    if not isinstance(endpoint, str) or not endpoint.strip():
        raise ValueError("Impromptu-VLA endpoint must be an HTTP(S) URL")
    try:
        parts = urlsplit(endpoint.strip())
        port = parts.port
    except ValueError:
        raise ValueError("Impromptu-VLA endpoint has an invalid host or port") from None
    if (parts.scheme not in ("http", "https") or not parts.hostname
            or parts.username is not None or parts.password is not None
            or parts.query or parts.fragment or any(ch.isspace() for ch in endpoint)):
        raise ValueError("Impromptu-VLA endpoint requires HTTP(S), a host, and no credentials, query or fragment")
    if port is not None and port <= 0:
        raise ValueError("Impromptu-VLA endpoint port must be positive")
    result["endpoint"] = urlunsplit((parts.scheme, parts.netloc, parts.path.rstrip("/"), "", ""))
    model = result["model"]
    if not isinstance(model, str) or not model.strip() or any(ord(ch) < 32 for ch in model):
        raise ValueError("Impromptu-VLA model must be a nonempty model ID")
    result["model"] = model.strip()
    for name, minimum, maximum in (("request_timeout_s", .01, 1800.0),
                                    ("inference_interval_s", .05, 3.0),
                                    ("max_speed_mps", .01, 70.0),
                                    ("cruise_speed_mps", .01, 70.0)):
        value = result[name]
        if isinstance(value, bool) or not isinstance(value, (int, float)) \
                or not math.isfinite(value) or not minimum <= value <= maximum:
            raise ValueError(f"Impromptu-VLA {name} must be between {minimum:g} and {maximum:g}")
        result[name] = float(value)
    value = result["max_new_tokens"]
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 2048:
        raise ValueError("Impromptu-VLA max_new_tokens must be an integer from 1 to 2048")
    return result


def install_settings(settings: dict):
    """Apply settings to this worker's controller construction; return restore."""
    token = _settings.set(validate_settings(settings))
    restored = False

    def restore():
        nonlocal restored
        if not restored:
            _settings.reset(token)
            restored = True

    return restore


def _request(settings: dict, path: str, payload: dict | None = None) -> dict:
    headers = {"Accept": "application/json"}
    key = os.environ.get("IMPROMPTU_API_KEY")
    if key:
        headers["Authorization"] = f"Bearer {key}"
    data = None
    if payload is not None:
        data = json.dumps(payload, allow_nan=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = Request(settings["endpoint"] + path, data=data, headers=headers)
    try:
        with urlopen(request, timeout=settings["request_timeout_s"]) as response:
            encoded = response.read(_MAX_RESPONSE_BYTES + 1)
    except HTTPError as exc:
        # The bundled server exposes fixed diagnostic codes, not a partial
        # completion, when generation is numerically invalid. Do not reflect
        # arbitrary remote response bodies (which can contain credentials).
        try:
            failure = json.loads(exc.read(8192))
            error = failure.get("error", {}) if isinstance(failure, dict) else {}
        except (OSError, ValueError, UnicodeDecodeError):
            error = {}
        finally:
            exc.close()
        if (isinstance(error, dict) and error.get("type") == "generation_error"
                and error.get("code") == "nonfinite_logits"):
            raise RuntimeError(
                "Impromptu-VLA inference failed: the model produced non-finite generation scores. "
                "Check the model-server log and inference precision; use --dtype auto with the updated "
                "server (native bfloat16 when supported). Increasing max_new_tokens cannot fix this."
            ) from None
        raise RuntimeError(f"Impromptu-VLA server returned HTTP {exc.code} for {path}") from None
    except (URLError, TimeoutError, OSError):
        raise RuntimeError(f"Impromptu-VLA server request failed or timed out for {path}; check the configured inference server") from None
    if len(encoded) > _MAX_RESPONSE_BYTES:
        raise RuntimeError("Impromptu-VLA server response exceeded 2 MiB")
    try:
        result = json.loads(encoded)
    except (ValueError, UnicodeDecodeError):
        raise RuntimeError("Impromptu-VLA server returned invalid JSON") from None
    if not isinstance(result, dict):
        raise RuntimeError("Impromptu-VLA server response must be a JSON object")
    return result


def preflight(settings: dict) -> dict:
    """Check the configured model name before the runner starts simulators."""
    configured = validate_settings(settings)
    response = _request(configured, "/models")
    models = response.get("data")
    selected = next((item for item in models if isinstance(item, dict)
                     and item.get("id") == configured["model"]), None) if isinstance(models, list) else None
    if selected is None:
        raise RuntimeError(f"Impromptu-VLA server does not advertise the configured model {configured['model']!r}")
    result = {"endpoint": configured["endpoint"], "model": configured["model"],
              "adapter": "experimental CARLA bridge", "status": "ready"}
    metadata = selected.get("metadata")
    if isinstance(metadata, dict):
        # Archive precision for baseline/attack reproducibility. External
        # OpenAI-compatible servers need not advertise these optional fields.
        result["inference_metadata"] = {
            key: metadata[key] for key, allowed in (("dtype", ("bfloat16", "float16")),
                                                   ("quantization", ("none", "nf4")))
            if metadata.get(key) in allowed
        }
    return result


class TrajectoryFormatError(RuntimeError):
    """The model did not provide the required trajectory representation.

    Non-finite or implausible driving predictions deliberately use ordinary
    RuntimeError instead: changing their formatting cannot make them valid.
    """


class TrajectoryValidationError(RuntimeError):
    """A parsed prediction cannot be executed by the forward-driving tracker."""

    def __init__(self, message, *, reason, index, points, **details):
        super().__init__(message)
        self.diagnostics = {"reason": reason, "waypoint_index": index,
                            "future_time_s": index * .5, "waypoints": points,
                            **details}


def parse_trajectory(text: str) -> list[tuple[float, float]]:
    """Read six absolute (forward, left) positions without executing model text."""
    if not isinstance(text, str):
        raise TrajectoryFormatError("Impromptu-VLA response content must be text")
    # Read only the trained planning section. Coordinates in reasoning/history
    # must never silently become actions, including when generation is truncated.
    blocks = re.findall(r"<PLANNING>(.*?)</PLANNING>", text, flags=re.IGNORECASE | re.DOTALL)
    if len(blocks) != 1:
        raise TrajectoryFormatError("Impromptu-VLA response must contain one complete <PLANNING> trajectory")
    body = blocks[0].strip()
    if not body:
        raise TrajectoryFormatError(
            "Impromptu-VLA returned an empty <PLANNING> section: no waypoints were returned; "
            "expected exactly six finite (forward, left) positions"
        )
    number = r"[-+]?(?:(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?|inf(?:inity)?|nan)"
    pair = re.compile(r"([\[(])\s*(" + number + r")\s*,\s*(" + number + r")\s*([\])])", re.IGNORECASE)
    matches = list(pair.finditer(body))
    points = [(float(match[2]), float(match[3])) for match in matches]
    if any(not all(math.isfinite(value) for value in point) for point in points):
        raise RuntimeError(
            "Impromptu-VLA must return exactly six finite (forward, left) positions; "
            "a non-finite position was returned"
        )
    # Training prefixes these pairs with prose and '[x, y]:'. Permit that label,
    # but never discard an earlier malformed/non-finite coordinate as prose.
    prefix = body[:matches[0].start()] if matches else body
    prefix = re.sub(r"\[\s*x\s*,\s*y\s*\]\s*:", "", prefix, count=1, flags=re.IGNORECASE).rstrip()
    # The released training answer uses these two prose parentheses before its
    # XY label. Permit the exact known phrases, not arbitrary parenthesized text
    # which could conceal an earlier malformed coordinate or another action type.
    prefix = re.sub(r"\(\s*(?:sampled\s+at\s+0\.5-second\s+intervals|in\s+meters)\s*\)",
                    "", prefix, flags=re.IGNORECASE).rstrip()
    outer_list = prefix.endswith("[")
    if outer_list:
        prefix = prefix[:-1]
    invalid_prefix = any(character in prefix for character in "[]()")
    # After the first position allow only separators and the matching optional
    # outer list's closing bracket. Extra closing brackets are not harmless text.
    remainder = pair.sub("", body[matches[0].start():] if matches else body).replace(",", "").strip()
    expected_remainder = "]" if outer_list else ""
    if len(matches) != 6 or invalid_prefix or remainder != expected_remainder or any(
            (match[1], match[4]) not in (("[", "]"), ("(", ")")) for match in matches):
        raise TrajectoryFormatError(
            "Impromptu-VLA must return exactly six finite (forward, left) positions "
            f"with no extra coordinate fields; found {len(matches)} coordinate pairs"
        )
    previous = (0.0, 0.0)
    departing = True
    for index, point in enumerate(points, 1):
        if math.hypot(*point) > 150:
            raise TrajectoryValidationError(
                f"Impromptu-VLA waypoint {index} is more than 150 m from the ego; no trajectory was applied",
                reason="out_of_range", index=index, points=points)
        # A Euclidean segment length becomes a positive target speed in the PID
        # tracker. Reject initial backward movement even if it is less than the
        # old 2 m tolerance; never turn a reverse prediction into forward throttle.
        # Preserve centimetre-scale stationary rounding noise and curved paths.
        if point[0] < -2.0 or (departing and point[0] < -.05):
            raise TrajectoryValidationError(
                f"Impromptu-VLA predicted a reverse/behind-ego position at waypoint {index} "
                f"(t+{index * .5:g} s, forward={point[0]:g} m, left={point[1]:g} m). "
                "The forward-driving CARLA tracker cannot execute it; no trajectory was applied. "
                "This is a model prediction error, not a token-limit error; inspect the inference audit.",
                reason="reverse", index=index, points=points)
        distance = math.dist(previous, point)
        if distance > 35.0:
            raise TrajectoryValidationError(
                f"Impromptu-VLA waypoint {index} jumps {distance:g} m in 0.5 s "
                f"({distance / .5:g} m/s; maximum allowed jump is 35 m); no trajectory was applied",
                reason="half_second_jump", index=index, points=points,
                segment_distance_m=distance, segment_speed_mps=distance / .5)
        if math.hypot(*point) > .05:
            departing = False
        previous = point
    return points


def local_to_world(point, pose) -> tuple[float, float]:
    """Convert model forward/left to CARLA world x/y (CARLA y is right)."""
    forward, left = point
    x, y, yaw = pose
    cosine, sine = math.cos(yaw), math.sin(yaw)
    return x + cosine * forward + sine * left, y + sine * forward - cosine * left


def world_to_local(point, pose) -> tuple[float, float]:
    x, y, yaw = pose
    dx, dy = point[0] - x, point[1] - y
    cosine, sine = math.cos(yaw), math.sin(yaw)
    return cosine * dx + sine * dy, sine * dx - cosine * dy


@dataclass(frozen=True)
class _State:
    time: float
    x: float
    y: float
    yaw: float
    speed: float
    acceleration_forward: float
    acceleration_left: float
    acceleration_input: dict | None = None


class ImpromptuAgent:
    """PCLA-compatible policy; the host owns sensors and simulation stepping."""

    def __init__(self, settings, sensor_interface, carla_module, game_time, *, pid_factory=None):
        self.settings = validate_settings(settings)
        self.sensor_interface = sensor_interface
        self._carla = carla_module
        self._game_time = game_time

        self._input_mode = input_mode()
        self._history = deque(maxlen=7 if self._input_mode == "released_front_positions" else 6)
        self._route = []
        self._route_cursor = 0

        self._pid_factory = pid_factory
        self._pid = None
        self._trajectory = None
        self._prediction_time = None
        self._last_time = None
        self.last_prediction = None

        # Retain the raw reply for diagnostics even if trajectory validation fails.
        self._audit_path = None
        self._last_response = None
        self._last_prompt = None
        self._last_generation = None

        self._startup_sensor_wait = None
        self._startup_settling_count = 0
        self._startup_settling_last_frame = None
        self._startup_settling_last_time = None
        self._startup_settling_evidence = None
        self._stationary_since = None
        self._stationary_warning_sent = False
        self._closed = False

        self._acceleration_mode = acceleration_mode()
        self._navigation_mode = navigation_mode()
        self._startup_mode = startup_mode()
        self.input_calibration = camera_input_calibration(self.sensors())
        self.input_calibration.update(self._input_record())
        self.input_calibration["acceleration_profile"] = self._acceleration_mode
        self.input_calibration["navigation_profile"] = self._navigation_mode
        self.input_calibration.update(self._startup_calibration())

    def _input_record(self):
        released = self._input_mode == "released_front_positions"
        return {"input_profile": self._input_mode,
                "model_camera_ids": ["CAM_FRONT"] if released else list(_CAMERA_IDS),
                "navigation_in_prompt": not released,
                "motion_text_in_prompt": not released,
                "history_capacity_samples": self._history.maxlen,
                "history_position_precision_decimals": 2 if released else 1,
                "input_reference": ("released nuscenes_train.json: single inline front image and pose history; "
                                    "checkpoint training provenance and CARLA camera equivalence unverified"
                                    if released else "CARLA three-view bridge with motion and navigation text")}

    def _startup_calibration(self):
        result = {"startup_profile": self._startup_mode}
        if self._startup_mode == "settled":
            result["startup_settling_thresholds"] = _startup_settling_thresholds()
        return result

    @property
    def latest_generated_text(self):
        """The latest completion, including a reply rejected as a trajectory.

        Observers may display this without issuing another inference request.
        Only the model's text is exposed, never its input prompt or API metadata.
        """
        return self._last_response if isinstance(self._last_response, str) else None

    def sensors(self):
        cameras = []
        for sensor_id, yaw, lateral in (("CAM_FRONT", 0.0, 0.0),
                                         ("CAM_FRONT_LEFT", -55.0, -.3),
                                         ("CAM_FRONT_RIGHT", 55.0, .3)):
            cameras.append(dict(type="sensor.camera.rgb", id=sensor_id,
                                x=1.3, y=lateral, z=1.6, roll=0.0, pitch=0.0,
                                yaw=yaw, width=1600, height=900, fov=70.0))
        return cameras + [dict(type="sensor.speedometer", id="speed", reading_frequency=20),
                          dict(type="sensor.other.imu", id="imu", x=0.0, y=0.0, z=0.0,
                               roll=0.0, pitch=0.0, yaw=0.0)]

    def set_global_plan(self, global_plan_gps, global_plan_world_coord):
        self._route = list(global_plan_world_coord)
        if len(self._route) < 2:
            raise RuntimeError("Impromptu-VLA needs at least two route points")
        self._route_cursor = 0

    def set_audit_path(self, path):
        """Persist inference evidence without camera images or credentials."""
        destination = Path(path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        self._audit_path = destination

    def _audit(self, record):
        if self._audit_path is not None:
            with self._audit_path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(record, allow_nan=False) + "\n")

    def _route_instruction(self, location):
        # Recover when a tick passes a point by more than the proximity radius.
        # Limit the search by path distance, rather than finding the nearest point
        # anywhere on the route (which skips loops at a later road crossing).
        closest = self._route_cursor
        point = self._route[closest][0].location
        closest_distance = math.hypot(point.x - location.x, point.y - location.y)
        traversed = 0.0
        for index in range(self._route_cursor + 1, len(self._route)):
            following = self._route[index][0].location
            traversed += math.hypot(following.x - point.x, following.y - point.y)
            if traversed > 20.0:
                break
            distance = math.hypot(following.x - location.x, following.y - location.y)
            if distance < closest_distance:
                closest, closest_distance = index, distance
            point = following
        if closest_distance <= 6.0:
            self._route_cursor = closest
        while self._route_cursor < len(self._route) - 1:
            point = self._route[self._route_cursor][0].location
            if math.hypot(point.x - location.x, point.y - location.y) > 4.0:
                break
            self._route_cursor += 1
        command = self._route[self._route_cursor][1]
        name = str(getattr(command, "name", command)).upper()
        # CARLA LANEFOLLOW also describes curved roads. STRAIGHT is a distinct
        # junction command. This optional clarification is bridge behavior, not
        # recovered training wording: the upstream NeuroNCAP prompt ignores its
        # command field. Keep selection/cursor and the control prompt unchanged.
        if self._navigation_mode == "lane_follow" and name == "LANEFOLLOW":
            return "Follow the current lane and its curvature"
        return {"LEFT": "Turn left", "RIGHT": "Turn right", "STRAIGHT": "Go straight",
                "CHANGELANELEFT": "Change lane left", "CHANGELANERIGHT": "Change lane right"}.get(name, "Go straight")

    def _route_finished(self, location):
        if self._route_cursor < len(self._route) - 2:
            return False
        end = self._route[-1][0].location
        return math.hypot(end.x - location.x, end.y - location.y) <= 2.0

    def _brake(self):
        return self._carla.VehicleControl(throttle=0.0, brake=1.0, steer=0.0,
                                          hand_brake=False, manual_gear_shift=False)

    def _state(self, batch, now, transform):
        try:
            # PCLA reports signed longitudinal speed (including tiny rollback
            # on slopes). The upstream prompt uses a nonnegative speed norm.
            # Keep the post-attack sensor source; do not substitute CARLA truth.
            speed = abs(float(batch["speed"][1]["speed"]))
            imu = batch["imu"][1]
        except (KeyError, IndexError, TypeError, ValueError):
            raise RuntimeError("Impromptu-VLA requires speed and IMU samples") from None
        acceleration_forward, acceleration_left, acceleration_input = motion_acceleration(
            imu, transform.rotation, mode=self._acceleration_mode)
        yaw = math.radians(float(transform.rotation.yaw))
        state = _State(now, float(transform.location.x), float(transform.location.y), yaw,
                       speed, acceleration_forward, acceleration_left, acceleration_input)
        if not all(math.isfinite(getattr(state, name)) for name in (
                "time", "x", "y", "yaw", "speed", "acceleration_forward", "acceleration_left")):
            raise RuntimeError("Impromptu-VLA received a non-finite ego state")
        return state

    @staticmethod
    def _motion_record(state):
        result = {"speed_mps": state.speed,
                  "acceleration_forward_mps2": state.acceleration_forward,
                  "acceleration_left_mps2": state.acceleration_left}
        if state.acceleration_input is not None:
            result["acceleration_input"] = state.acceleration_input
        return result

    def _startup_record(self):
        result = {"startup_profile": self._startup_mode}
        if self._startup_settling_evidence is not None:
            result["startup_gate"] = dict(self._startup_settling_evidence)
        return result

    def _settled_startup_sample(self, state, batch):
        # The gate always uses physical acceleration, even when the comparison
        # profile sends raw IMU to the model. No gate value replaces an input.
        # Near-freefall has raw acceleration near zero, so the old planar-spike
        # check accepted it. At rest the residual should instead be near zero.
        motion = state.acceleration_input
        physical = [raw - gravity for raw, gravity in zip(
            motion["raw_imu_xyz_mps2"], motion["gravity_projection_xyz_mps2"])]
        planar, vertical = math.hypot(*physical[:2]), abs(physical[2])
        frame = imu_frame = speed_frame = None
        frames_current = False
        try:
            values = (self._game_time.get_frame(), batch["imu"][0], batch["speed"][0])
            if any(isinstance(value, bool) for value in values):
                raise ValueError("Boolean is not a sensor frame")
            frame, imu_frame, speed_frame = (operator.index(value) for value in values)
            frames_current = frame > 0 and frame == imu_frame == speed_frame
        except (AttributeError, KeyError, IndexError, TypeError, ValueError):
            pass
        previous_frame, previous_time = self._startup_settling_last_frame, self._startup_settling_last_time
        contiguous = previous_frame is None or (
            frame is not None and frame == previous_frame + 1
            and state.time > previous_time)
        duplicate = previous_frame is not None and (
            frame is not None and frame <= previous_frame or state.time <= previous_time)
        settled = (state.speed <= _STARTUP_SETTLED_SPEED_MPS
                   and planar <= _STARTUP_SETTLED_PLANAR_MPS2
                   and vertical <= _STARTUP_SETTLED_VERTICAL_MPS2)
        if not frames_current or duplicate or not settled:
            self._startup_settling_count = 0
        else:
            self._startup_settling_count = min(_STARTUP_SETTLED_SAMPLES,
                                               self._startup_settling_count + 1 if contiguous else 1)
        self._startup_settling_last_frame = frame if frames_current else None
        self._startup_settling_last_time = state.time if frames_current else None
        if not frames_current:
            reason = "startup IMU/speed frames are missing, invalid, or not current"
        elif duplicate:
            reason = "startup sample frame/time did not advance"
        elif state.speed > _STARTUP_SETTLED_SPEED_MPS:
            reason = "startup speed exceeds settling threshold"
        elif planar > _STARTUP_SETTLED_PLANAR_MPS2 or vertical > _STARTUP_SETTLED_VERTICAL_MPS2:
            reason = "startup physical acceleration exceeds settling threshold"
        elif self._startup_settling_count < _STARTUP_SETTLED_SAMPLES:
            reason = "waiting for consecutive settled startup samples"
        else:
            reason = "startup samples settled"
        ready = self._startup_settling_count >= _STARTUP_SETTLED_SAMPLES
        self._startup_settling_evidence = {
            "status": "ready" if ready else "waiting", "reason": reason,
            "current_frame": frame, "imu_frame": imu_frame, "speed_frame": speed_frame,
            "frames_current": frames_current, "contiguous": bool(contiguous),
            "consecutive_samples": self._startup_settling_count, "speed_mps": state.speed,
            "physical_acceleration_xyz_mps2": physical,
            "physical_planar_acceleration_mps2": planar,
            "physical_vertical_acceleration_mps2": physical[2],
            "thresholds": _startup_settling_thresholds(),
        }
        if ready:
            self._startup_settling_evidence.update(
                accepted_frame=frame, accepted_simulation_time_s=state.time)
        return ready, reason

    def _wait_for_startup_sensors(self, state, batch):
        # The host returns the first complete batch, which can contain CARLA's
        # spawn/teleport acceleration spike. Never feed that spike into history
        # or replace it with invented zeros. Let the caller advance normal ticks.
        # This gate applies only before the first inference, including to any
        # attack-modified startup sample; later IMU values are passed through.
        if self._prediction_time is not None:
            return False
        first_sample = self._startup_sensor_wait is None
        if self._startup_mode == "spike_only":
            if max(abs(state.acceleration_forward), abs(state.acceleration_left)) <= _STARTUP_MAX_ACCELERATION_MPS2:
                return False
            ready, reason = False, "startup IMU acceleration exceeds 100 m/s^2"
        else:
            ready, reason = self._settled_startup_sample(state, batch)
        if first_sample:
            self._startup_sensor_wait = state.time
        elapsed = state.time - self._startup_sensor_wait
        timed_out = elapsed >= _STARTUP_SENSOR_TIMEOUT_S - 1e-8
        if ready and not timed_out:
            self._startup_settling_evidence["wait_s"] = elapsed
            self._startup_settling_evidence["started_simulation_time_s"] = self._startup_sensor_wait
            return False
        if first_sample:
            warnings.warn("Impromptu-VLA is waiting for the startup IMU transient to settle; "
                          "holding the brake without sending this sample to the model", RuntimeWarning)
        if self._startup_settling_evidence is not None:
            self._startup_settling_evidence["wait_s"] = elapsed
            self._startup_settling_evidence["started_simulation_time_s"] = self._startup_sensor_wait
            if timed_out:
                reason = "startup settling timed out"
                self._startup_settling_evidence["status"] = "failed"
                self._startup_settling_evidence["reason"] = reason
                self._startup_settling_evidence.pop("accepted_frame", None)
                self._startup_settling_evidence.pop("accepted_simulation_time_s", None)
        self._audit({"simulation_time_s": state.time, "model": self.settings["model"],
                     "navigation_profile": self._navigation_mode,
                     **self._startup_record(),
                     "status": "failed" if timed_out else "startup_sensor_wait",
                     "reason": reason,
                     "ego_state": self._motion_record(state), "wait_s": elapsed})
        if timed_out:
            raise RuntimeError("Impromptu-VLA startup IMU acceleration did not settle within 2 simulation seconds")
        return True

    def __call__(self, vehicle=None):
        if self._closed:
            raise RuntimeError("Impromptu-VLA agent is closed")
        # Always consume the current sensor batch, including between inference
        # calls, so PCLA's queue and downstream camera taps cannot lag behind.
        batch = self.sensor_interface.get_data()
        now = float(self._game_time.get_time())
        if not math.isfinite(now) or (self._last_time is not None and now < self._last_time):
            raise RuntimeError("Impromptu-VLA simulation clock moved backwards")
        self._last_time = now
        transform = vehicle.get_transform()
        state = self._state(batch, now, transform)
        if self._wait_for_startup_sensors(state, batch):
            return self._brake()
        if not self._history or now - self._history[-1].time >= .5 - 1e-8:
            self._history.append(state)
        instruction = self._route_instruction(transform.location)
        if self._route_finished(transform.location):
            return self._brake()
        if self._prediction_time is None or now - self._prediction_time >= self.settings["inference_interval_s"] - 1e-8:
            self._last_response = None
            self._last_prompt = None
            self._last_generation = None
            try:
                points, response = self._infer(batch, state, instruction)
            except Exception as exc:
                # Invalidate the old plan before aborting; otherwise a caller
                # catching the exception could keep following an earlier plan.
                self._trajectory = None
                self._pid = None
                failure = {"simulation_time_s": now, "model": self.settings["model"],
                           **self._input_record(),
                           "navigation_profile": self._navigation_mode,
                           **self._startup_record(),
                           "status": "failed", "error": str(exc), "response": self._last_response,
                           "prompt": self._last_prompt, "generation": self._last_generation,
                           "ego_state": self._motion_record(state), "instruction": instruction}
                if isinstance(exc, TrajectoryValidationError):
                    failure["trajectory_validation"] = exc.diagnostics
                # Failures do not yield a Scenic action, so explicitly stop the
                # actor before raising. Do not tick the world or replace the plan.
                try:
                    vehicle.apply_control(self._brake())
                    failure["failure_control"] = "full_brake"
                except Exception:
                    failure["failure_control"] = "brake_application_failed"
                    warnings.warn("Could not apply the Impromptu-VLA failure brake; preserving the inference error",
                                  RuntimeWarning)
                try:
                    self._audit(failure)
                except OSError:
                    warnings.warn("Could not write the Impromptu-VLA failure audit; preserving the inference error", RuntimeWarning)
                raise
            pose = (state.x, state.y, state.yaw)
            self._trajectory = [(state.x, state.y)] + [local_to_world(point, pose) for point in points]
            self._prediction_time = now
            stationary = max(math.hypot(*point) for point in points) < .05
            if stationary and state.speed < .1:
                if self._stationary_since is None:
                    self._stationary_since = now
            else:
                self._stationary_since = None
                self._stationary_warning_sent = False
            stationary_s = 0.0 if self._stationary_since is None else now - self._stationary_since
            self.last_prediction = {"simulation_time_s": now, "model": self.settings["model"],
                                    **self._input_record(),
                                    "navigation_profile": self._navigation_mode,
                                    **self._startup_record(),
                                    "status": "ok",
                                    "coordinate_frame": "ego forward/left; metres",
                                    "waypoint_interval_s": .5, "waypoints": points,
                                    "world_waypoints": self._trajectory[1:], "instruction": instruction,
                                    "response": response, "prompt": self._last_prompt,
                                    "generation": self._last_generation,
                                    "ego_state": self._motion_record(state),
                                    "desired_cruise_speed_mps": min(self.settings["cruise_speed_mps"], self.settings["max_speed_mps"]),
                                    "target_speed_mps": min(self.settings["max_speed_mps"], math.hypot(*points[0]) / .5),
                                    "stationary_prediction": stationary, "stationary_duration_s": stationary_s}
            self._audit(self.last_prediction)
            if stationary_s >= 5.0 and not self._stationary_warning_sent:
                self._stationary_warning_sent = True
                warnings.warn("Impromptu-VLA has predicted no movement for at least 5 simulation seconds; "
                              "the controller is holding the brake. Inspect traffic and the inference audit "
                              "to distinguish a deliberate stop from model standstill.", RuntimeWarning)
        return self._track(vehicle, transform, state.speed, now)

    def _infer(self, batch, state, instruction):
        from PIL import Image
        import numpy as np

        self._last_prompt = self._prompt(state, instruction)
        released = self._input_mode == "released_front_positions"
        # LLaMA-Factory expands <image> at its position in the training text.
        # Keep that position rather than moving every image behind the history.
        if released:
            before_image, after_image = self._last_prompt.split("<image>")
            contents = [{"type": "text", "text": before_image}]
        else:
            contents = [{"type": "text", "text": self._last_prompt}]
        for sensor_id in (("CAM_FRONT",) if released else _CAMERA_IDS):
            try:
                pixels = np.asarray(batch[sensor_id][1])
            except (KeyError, TypeError, IndexError):
                raise RuntimeError(f"Impromptu-VLA camera sample is missing: {sensor_id}") from None
            if pixels.ndim != 3 or pixels.shape[2] < 3 or pixels.dtype != np.uint8:
                raise RuntimeError(f"Impromptu-VLA camera sample is not BGRA uint8: {sensor_id}")
            buffer = io.BytesIO()
            image = Image.fromarray(pixels[:, :, :3][:, :, ::-1].copy())
            resized = resized_dimensions(image.width, image.height)
            if resized != image.size:
                image = image.resize(resized, resample=Image.Resampling.LANCZOS)
            image.save(buffer, format="PNG", compress_level=1)
            encoded = base64.b64encode(buffer.getvalue()).decode("ascii")
            # Each view needs its own image block. Repeated image_url keys in one
            # object silently discard views in Python and JSON.
            contents.append({"type": "image_url", "image_url": {"url": "data:image/png;base64," + encoded}})
        if released:
            contents.append({"type": "text", "text": after_image})
        request = {
            "model": self.settings["model"], "messages": [{"role": "user", "content": contents}],
            "temperature": 0.0, "max_tokens": self.settings["max_new_tokens"], "stream": False,
        }
        if released:
            # Only the opt-in local serving extension needs a profile field.
            # Preserve the default OpenAI-compatible request for other servers.
            request["input_profile"] = self._input_mode
        result = _request(self.settings, "/chat/completions", request)
        try:
            choice = result["choices"][0]
            response = choice["message"]["content"]
            self._last_response = response
        except (KeyError, IndexError, TypeError):
            raise RuntimeError("Impromptu-VLA server response has no completion content") from None
        finish_reason = choice.get("finish_reason")
        self._last_generation = {"requested_max_tokens": self.settings["max_new_tokens"],
                                 "finish_reason": finish_reason if isinstance(finish_reason, str) else None}
        usage = result.get("usage")
        if isinstance(usage, dict):
            for key in ("prompt_tokens", "completion_tokens", "total_tokens"):
                value = usage.get(key)
                if type(value) is int and value >= 0:
                    self._last_generation[key] = value
        if isinstance(response, str):
            compact = "".join(response.split())
            if len(compact) >= 64 and len(set(compact)) == 1:
                raise TrajectoryFormatError(
                    "Impromptu-VLA generated repetitive text with no trajectory. Increasing max_new_tokens "
                    "is unlikely to help; check the model-server log and inference precision. "
                    "The raw response is preserved in the inference audit."
                )
        if finish_reason == "length":
            raise RuntimeError(
                f"Impromptu-VLA response was truncated at the {self.settings['max_new_tokens']}-token output limit; "
                "increase max_new_tokens in Connections & GPU if the saved response shows an unfinished "
                "trajectory. No partial trajectory was applied."
            )
        return parse_trajectory(response), response

    def _prompt(self, state, instruction):
        # Keep each historical pose paired with its own speed and acceleration.
        pose = (state.x, state.y, state.yaw)
        samples = list(self._history)
        if not samples or samples[-1].time != state.time:
            # A user can request inference between half-second history samples.
            # Include current motion instead of silently presenting old speed as
            # current; each row retains its actual observation age.
            samples = (samples + [state])[-self._history.maxlen:]
        history = []
        for sample in samples:
            forward, left = world_to_local((sample.x, sample.y), pose)
            # Public training rows retain centimetres. Position-only history
            # must not erase creeping motion or curvature by rounding to 10 cm.
            coordinates = (f"[{round(forward, 2)}, {round(left, 2)}]"
                           if self._input_mode == "released_front_positions"
                           else f"[{forward:.1f}, {left:.1f}]")
            row = f"(t-{state.time - sample.time:.1f}s) {coordinates}"
            if self._input_mode == "bridge_three":
                row += (f", Acceleration: X {sample.acceleration_forward:.2f}, "
                        f"Y {sample.acceleration_left:.2f} m/s^2, Velocity: {sample.speed:.2f} m/s")
            history.append(row)
        duration = max(0.0, state.time - samples[0].time)
        if self._input_mode == "released_front_positions":
            # Pinned public nuscenes_train.json (84f0f8516ea78f6dc0325c373fd90b7fdb07d029).
            # The separate released test JSON contains additional CAN text; do
            # not call this profile a verified recreation of checkpoint training.
            # Preserve real history/ages; never synthesize a moving start.
            return ("You are an autonomous driving agent. You have access to a front view camera image "
                    "of a vehicle <image>. Your task is to do your best to predict future waypoints for "
                    "the vehicle over the next 3 timesteps, given the vehicle's intent inferred from the "
                    "images.Provided are the previous ego vehicle status recorded over the last "
                    f"{duration:.1f} seconds (at 0.5-second intervals). This includes the x and y coordinates "
                    "of the ego vehicle. Positive x means forward direction while positive y means leftwards. "
                    "The data is presented in the format [x, y]:." + ", ".join(history) + "\n")
        # Match the released driving prompt's narrative/history format:
        # ahydchh/Impromptu-VLA, neuroncap_evaluation/Impromptu/inference/server.py.
        # An explicit '<PLANNING>...</PLANNING>' template caused this checkpoint
        # to emit an empty block on identical inputs; let it use its learned
        # answer format. The parser still requires six valid future positions.
        cruise_speed = min(self.settings["cruise_speed_mps"], self.settings["max_speed_mps"])
        return ("You are an autonomous driving agent. You have access to front view camera image, "
                "front left view camera image, front right view camera image. Your task is to do your best "
                "to predict future waypoints for the vehicle over the next 3 seconds, given the vehicle's "
                "intent inferred from the images. Provided are the previous ego vehicle status recorded "
                f"over the last {duration:.1f} seconds (at 0.5-second intervals). This includes the x and y coordinates "
                "of the ego vehicle. Positive x means forward direction while positive y means leftwards. "
                "The data is presented in the format [x, y]: " + ", ".join(history)
                + f"\nNavigation instruction: {instruction}."
                # Prediction alone repeatedly returned six zeros at rest. Give
                # a driving objective separately from the measured ego status.
                # This is intent, never a replacement speed/history observation.
                + "\nDriving goal: Follow the route and accelerate smoothly from rest when the road ahead is clear. "
                + f"Desired cruising speed is {cruise_speed} m/s; obey stop signs and other traffic rules. "
                + "The vehicle is in forward gear. Plan forward driving or a stop; do not request reversing.")

    def _track(self, vehicle, transform, speed, now):
        if self._trajectory is None or self._prediction_time is None:
            return self._brake()
        elapsed = now - self._prediction_time
        if elapsed >= 3.0:
            return self._brake()
        index = min(5, max(0, int(elapsed / .5)))
        target = self._trajectory[index + 1]
        desired_speed = min(self.settings["max_speed_mps"], math.dist(self._trajectory[index], target) / .5)
        if desired_speed < .1:
            return self._brake()
        if self._pid is None:
            factory = self._pid_factory
            if factory is None:
                from leaderboard_codes.controller import VehiclePIDController
                factory = VehiclePIDController
            dt = vehicle.get_world().get_settings().fixed_delta_seconds
            if not isinstance(dt, (int, float)) or not math.isfinite(dt) or dt <= 0:
                raise RuntimeError("Impromptu-VLA PID requires a positive CARLA fixed_delta_seconds")
            self._pid = factory(vehicle, args_lateral=dict(K_P=1.25, K_I=0.0, K_D=.2, dt=dt),
                                args_longitudinal=dict(K_P=.5, K_I=.05, K_D=0.0, dt=dt),
                                max_throttle=.75, max_brake=1.0, max_steering=.8)
        waypoint = SimpleNamespace(transform=SimpleNamespace(location=self._carla.Location(
            x=target[0], y=target[1], z=transform.location.z)))
        control = self._pid.run_step(desired_speed * 3.6, waypoint)
        control.manual_gear_shift = False
        return control

    def destroy(self):
        self._closed = True
        self._pid = None
        self._history.clear()
        self._route.clear()
        self._trajectory = None


def create_impromptu_pcla(pcla_class, actor, route, client):
    """Reuse installed PCLA ownership and callback contracts without editing it."""
    import carla
    from leaderboard_codes.sensor_interface import SensorInterface
    from leaderboard_codes.timer import GameTime

    settings = validate_settings(_settings.get())

    class ImpromptuPCLA(pcla_class):
        def setup_agent(self, agent):
            GameTime.restart()
            self._watchdog.start()
            try:
                self.agent_instance = ImpromptuAgent(settings, SensorInterface(), carla, GameTime)
            finally:
                self._watchdog.stop()

    pcla = ImpromptuPCLA("impromptu_vla", actor, str(route), client)
    try:
        # Record effective projection, synthetic image effects, and mounts once.
        # The matrices are evidence about this rig, not model inputs or proof of
        # nuScenes equivalence. No simulation tick or model request is added.
        agent = pcla.agent_instance
        get_transform = getattr(actor, "get_transform", None)
        agent.input_calibration = camera_input_calibration(
            agent.sensors(), sensor_objects=getattr(agent.sensor_interface, "_sensors_objects", None),
            vehicle_transform=get_transform() if callable(get_transform) else None)
        agent.input_calibration["acceleration_profile"] = agent._acceleration_mode
        agent.input_calibration["navigation_profile"] = agent._navigation_mode
        agent.input_calibration.update(agent._input_record())
        agent.input_calibration.update(agent._startup_calibration())
    except BaseException:
        try:
            pcla.cleanup(destroy_vehicle=False)
        except Exception:
            pass
        raise
    return pcla
