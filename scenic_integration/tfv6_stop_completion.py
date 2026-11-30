"""Recognition of a completed TFv6 stop at the vehicle's front.

This adapter only corrects native stop-completion bookkeeping. Native adjust
runs first and its exact result is returned unchanged. No throttle is forced,
no model brake is released, and no privileged map/actor observations are added.
"""
from __future__ import annotations

import functools
import math
import os


MODE_ENV = "METSR_TFV6_STOP_COMPLETION"
MODES = ("native", "bumper_completion")
_MISSING = object()
_MARKER = "_metsr_stop_completion_restore"
_STATIONARY_MPS = .05
_REARM_MOVING_MPS = .1
_DWELL_SECONDS = 1.0
_FRONT_WINDOW_M = (-.25, .5)


def _number(value):
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _restore_member(owner, name, own_value, wrapper):
    if getattr(owner, name, None) is wrapper:
        if own_value is _MISSING:
            delattr(owner, name)
        else:
            setattr(owner, name, own_value)


def install_tfv6_stop_completion(pcla, contract, *, mode=None):
    """Install one host's optional completion observer and return its restorer.

    ``contract['last_carla_frame']`` must be refreshed before each action;
    verified ``fixed_delta_seconds`` supplies the simulation clock. Duplicate
    calls cannot accrue dwell. Missing, reversed or skipped frames break the
    continuous-stop observation. Cleanup restores this wrapper before native
    teardown, and does not overwrite subsequently installed wrappers.
    """
    selector = str(contract.get("selector", ""))
    if selector.split("_", 1)[0] != "tfv6":
        return lambda: None
    selected = os.environ.get(MODE_ENV, "bumper_completion") if mode is None else mode
    if selected not in MODES:
        raise ValueError(f"{MODE_ENV} must be one of {MODES}; got {selected!r}")
    agent = getattr(pcla, "agent_instance", None)
    processor = getattr(agent, "stop_sign_post_processor", None)
    original = getattr(processor, "adjust", None)
    if callable(getattr(original, "__dict__", {}).get(_MARKER)):
        raise RuntimeError("TFv6 stop-completion adapter is already installed")
    audit = {"schema": "tfv6_stop_completion_v1", "mode": selected,
             "status": "native" if selected == "native" else "pending",
             "releases_model_brake": False, "forces_throttle": False,
             "completed_stops": 0, "last_completion": None,
             "current_dwell_s": 0.0, "completion_latched": False,
             "duplicate_frames": 0, "discontinuous_frame_resets": 0,
             "observation_errors": 0}
    contract["stop_completion"] = audit
    if selected == "native":
        return lambda: None

    config = getattr(processor, "config", None)
    test_config = getattr(processor, "config_test_time", None)
    extent_x = _number(getattr(config, "ego_extent_x", None))
    extent_y = _number(getattr(config, "ego_extent_y", None))
    timestep = _number(contract.get("fixed_delta_seconds"))
    cooldown = _number(getattr(test_config, "slower_for_stop_sign_cool_down", None))
    stop_buffer = getattr(processor, "stop_sign_buffer", None)
    if (not callable(original) or not hasattr(processor, "__dict__")
            or extent_x is None or extent_x <= 0 or extent_y is None or extent_y <= 0
            or timestep is None or not math.isclose(timestep, .05, rel_tol=0, abs_tol=1e-9)
            or cooldown is None or cooldown <= 0 or not cooldown.is_integer()
            or not callable(getattr(stop_buffer, "clear", None))
            or not hasattr(processor, "clear_stop_sign_cool_down")
            or not hasattr(processor, "slower_stop_sign_count")):
        raise RuntimeError("Unsupported TFv6 stop-completion contract: expected native "
                           "processor, vehicle extents, positive frame cooldown and 0.05s clock")
    if not getattr(test_config, "slower_for_stop_sign", False):
        audit["status"] = "native_stop_controller_disabled"
        return lambda: None

    audit.update(status="installed", active=True, fixed_delta_seconds=timestep,
                 required_dwell_s=_DWELL_SECONDS, stationary_speed_mps=_STATIONARY_MPS,
                 front_distance_window_m=list(_FRONT_WINDOW_M),
                 ego_front_extent_m=extent_x, lateral_tolerance_m=extent_y,
                 cooldown_frames=int(cooldown))
    own_adjust = vars(processor).get("adjust", _MISSING)
    original_cleanup = getattr(pcla, "cleanup", None)
    own_cleanup = vars(pcla).get("cleanup", _MISSING)
    active = True
    last_frame = start_frame = None
    latched = False

    def reset_dwell():
        nonlocal start_frame
        start_frame = None
        audit["current_dwell_s"] = 0.0

    def observe(speed):
        nonlocal last_frame, start_frame, latched
        if not getattr(processor.config_test_time, "slower_for_stop_sign", False):
            last_frame = None
            reset_dwell()
            return
        frame = _number(contract.get("last_carla_frame"))
        if frame is None or frame < 0 or not frame.is_integer():
            last_frame = None
            audit["discontinuous_frame_resets"] += 1
            reset_dwell()
            return
        frame = int(frame)
        if frame == last_frame:
            audit["duplicate_frames"] += 1
            return
        if last_frame is not None and frame != last_frame + 1:
            audit["discontinuous_frame_resets"] += 1
            reset_dwell()
        last_frame = frame
        speed = _number(speed)
        box = processor.stop_sign_buffer[0] if processor.stop_sign_buffer else None
        x, y = _number(getattr(box, "x", None)), _number(getattr(box, "y", None))
        # Only the native postprocessor's tracked stop box is eligible. Class 3
        # is TransfuserBoundingBoxClass.STOP_SIGN in the installed model schema.
        is_stop = _number(getattr(box, "clazz", None)) == 3
        front_distance = None if x is None else x - extent_x
        near_front = (is_stop and front_distance is not None and y is not None
                      and _FRONT_WINDOW_M[0] <= front_distance <= _FRONT_WINDOW_M[1]
                      and abs(y) <= extent_y)
        remaining_cooldown = _number(processor.clear_stop_sign_cool_down)
        if latched:
            # A stationary model brake must not manufacture repeated completed
            # stops every time the native frame cooldown expires.
            if (speed is not None and abs(speed) > _REARM_MOVING_MPS
                    and not near_front and remaining_cooldown is not None
                    and remaining_cooldown <= 0):
                latched = False
                audit["completion_latched"] = False
            reset_dwell()
            return
        if (speed is None or abs(speed) > _STATIONARY_MPS or not near_front
                or remaining_cooldown is None or remaining_cooldown > 0):
            reset_dwell()
            return
        if start_frame is None:
            start_frame = frame
        elapsed = (frame - start_frame) * timestep
        audit["current_dwell_s"] = elapsed
        if elapsed + 1e-9 < _DWELL_SECONDS:
            return
        processor.stop_sign_buffer.clear()
        processor.clear_stop_sign_cool_down = int(cooldown)
        processor.slower_stop_sign_count = 0
        latched = True
        audit["completion_latched"] = True
        audit["completed_stops"] += 1
        audit["last_completion"] = {"carla_frame": frame, "dwell_start_frame": start_frame,
                                     "dwell_s": elapsed, "front_distance_m": front_distance,
                                     "lateral_m": y, "speed_mps": speed}
        reset_dwell()

    @functools.wraps(original)
    def adjust(*args, **kwargs):
        result = original(*args, **kwargs)
        if active:
            try:
                speed = args[0] if args else kwargs.get("ego_speed")
                observe(speed)
            except Exception as exc:
                audit["observation_errors"] += 1
                audit["last_observation_error"] = f"{type(exc).__name__}: {exc}"[:300]
                reset_dwell()
        return result

    def restore():
        nonlocal active
        if not active:
            return
        active = False
        audit["active"] = False
        _restore_member(processor, "adjust", own_adjust, adjust)
        if callable(original_cleanup):
            _restore_member(pcla, "cleanup", own_cleanup, cleanup)

    def cleanup(*args, **kwargs):
        restore()
        return original_cleanup(*args, **kwargs)

    if callable(original_cleanup):
        cleanup = functools.wraps(original_cleanup)(cleanup)

    setattr(adjust, _MARKER, restore)
    processor.adjust = adjust
    if callable(original_cleanup):
        pcla.cleanup = cleanup
    return restore
