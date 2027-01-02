"""Small, simulator-independent payloads for live ego controls.

CARLA's ``steer`` is a normalized command. Keep route guidance and numeric
tracking data separate from generated text. Only the bounded navigation cue
belongs here. Never forward full prompts, audit records or agent objects.
"""
from __future__ import annotations

from collections.abc import Mapping
import math
from typing import Any


CONTROL_KEYS = (
    "requested_throttle", "requested_brake", "requested_steer",
    "applied_throttle", "applied_brake", "applied_steer",
)
MAX_GENERATED_TEXT_CHARS = 65_536
_MAX_PATH_POINTS = 64
_MISSING = object()


def _member(value: Any, name: str, default: Any = None) -> Any:
    """Read one known field; an unavailable diagnostic cannot stop a run."""
    try:
        return value.get(name, default) if isinstance(value, Mapping) else getattr(value, name, default)
    except Exception:
        return default


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _tracking_snapshot(tracking: Any) -> dict[str, Any]:
    """Keep each controller's coordinate frame explicit in the live state."""
    if not isinstance(tracking, dict):
        return {}

    def number(value):
        # Do not coerce tensors or other agent objects on the rendering path.
        return _finite(value) if isinstance(value, (int, float)) else None

    result = {}
    for key in ("prediction_frame", "control_frame"):
        value = tracking.get(key)
        if type(value) is int and 0 <= value < 2**53:
            result[key] = value
    native = tracking.get("frame") == "model_reference"
    if native:
        source = tracking.get("source")
        axes = tracking.get("axes")
        reused = tracking.get("reused_previous_control") is True
        if "prediction_frame" not in result or "control_frame" not in result:
            return {}
        if (source, axes) not in (("lmdrive.waypoints", ["right", "backward"]),
                                  ("minddrive.path_waypoint", ["right", "forward"])):
            return {}
        if reused:
            if source != "lmdrive.waypoints" or result["prediction_frame"] >= result["control_frame"]:
                return {}
        elif result["prediction_frame"] != result["control_frame"]:
            return {}
        result.update(source=source, frame="model_reference", axes=axes, reused_previous_control=reused)
        if source == "lmdrive.waypoints":
            instruction = tracking.get("instruction_input")
            if isinstance(instruction, str) and instruction.strip():
                result["instruction_input"] = instruction[:512]
        else:
            for key in ("command_curr", "command_near"):
                code = number(tracking.get(key))
                if code in (-1, 1, 2, 3, 4, 5, 6):  # CARLA RoadOption
                    result[key] = int(code)
        aim = tracking.get("aim_native_m")
        if (tracking.get("aim_axes") == ["right", "forward"] and isinstance(aim, list)
                and len(aim) == 2 and all(number(value) is not None for value in aim)):
            result.update(aim_native_m=aim, aim_axes=["right", "forward"])
        pid = number(tracking.get("pid_steer"))
        if pid is not None:
            result["pid_steer"] = pid
        terms = tracking.get("steer_terms_before_clip")
        if isinstance(terms, dict):
            parts = {key: number(terms.get(key)) for key in ("proportional", "integral", "derivative")}
            if None not in parts.values():
                result["steer_terms_before_clip"] = parts
    else:
        for key in ("status", "navigation_status", "navigation", "brake_reason"):
            value = tracking.get(key)
            if isinstance(value, str) and value.strip():
                result[key] = value[:160]
        for key in ("plan_age_s", "target_speed_mps", "route_error_m"):
            value = number(tracking.get(key))
            if value is not None and value >= 0:
                result[key] = value
        forward = number(tracking.get("target_forward_m"))
        right = number(tracking.get("target_right_m"))
        if forward is not None and right is not None:
            result.update(target_forward_m=forward, target_right_m=right)
    path_key = "path_native_m" if native else "path_ego_m"
    path = tracking.get(path_key)
    if isinstance(path, (list, tuple)) and 2 <= len(path) <= _MAX_PATH_POINTS:
        points = []
        for point in path:
            if not isinstance(point, (list, tuple)) or len(point) != 2:
                break
            forward, right = map(number, point)
            if forward is None or right is None:
                break  # Never draw a line across a missing sample.
            points.append([forward, right])
        else:
            result[path_key] = points
    if native and path_key not in result:
        return {}
    return result


def filter_ego_telemetry(values: Any) -> dict[str, Any]:
    """Keep control values, bounded tracking data and generated output.

    Requested controls are accepted only when a caller has a real pre-attack
    snapshot. Scenic's ``last_control`` is also an applied-state sample.
    """
    if not isinstance(values, Mapping):
        return {}
    result = {key: _finite(values[key]) for key in CONTROL_KEYS if key in values}
    tracking = _tracking_snapshot(values.get("tracking"))
    if tracking:
        result["tracking"] = tracking
    text = values.get("generated_text")
    if isinstance(text, str) and text.strip():
        if len(text) > MAX_GENERATED_TEXT_CHARS:
            text = text[:MAX_GENERATED_TEXT_CHARS] + "\n[Generated text preview truncated]"
        result["generated_text"] = text
        source = values.get("generated_text_source")
        if isinstance(source, str) and source.strip():
            result["generated_text_source"] = source[:120]
    return result


def ego_telemetry(actor: Any, ego: Any = None, *, agent_name: str | None = None,
                  diagnostic_tracking: dict | None = None) -> dict[str, Any]:
    """Read current applied controls and existing output without model work.

    ``get_control`` is the only actor read. No wheel physics, network metrics,
    inference calls, tensor transfers, or historical audit files are needed.
    """
    try:
        applied = actor.get_control()
    except Exception:
        applied = None
    result = {f"applied_{name}": _member(applied, name) for name in ("throttle", "brake", "steer")}

    pcla = _member(ego, "pcla")
    agent = _member(pcla, "agent_instance")
    native = (agent_name or "").split("_", 1)[0] in ("lmdrive", "minddrive")
    tracking = diagnostic_tracking if native else _member(agent, "latest_tracking")
    requested = _member(pcla, "latest_requested_steer", _MISSING)
    if isinstance(tracking, dict):
        # A prediction can span many control ticks. Only the controller's
        # current target is comparable to the just-applied steering sample.
        frame = _member(_member(pcla, "_pcla_input_contract"), "last_carla_frame")
        if frame is None or frame == tracking.get("control_frame"):
            result["tracking"] = tracking
            if requested is _MISSING:
                requested = tracking.get("requested_steer")
    if type(requested) in (float, int):
        result["requested_steer"] = requested
    text = _member(agent, "latest_generated_text", _MISSING)
    # Older Impromptu adapters already retain their successful completion. If a
    # newer adapter explicitly cleared its latest output, do not revive it here.
    if text is _MISSING:
        text = _member(_member(agent, "last_prediction"), "response")
    if isinstance(text, str) and text.strip():
        result["generated_text"] = text
        source = _member(agent, "latest_generated_text_source")
        result["generated_text_source"] = source if isinstance(source, str) else agent_name
    return filter_ego_telemetry(result)
