"""Scoped startup qualification before MindDrive's first native run_step.

Raw specific-force magnitude near gravity is a startup plausibility check, not
proof of contact or compensated physical acceleration. The native IMU is 1.4m
behind the ego origin. No sample, model input, route, pose, or clock is changed.
"""
from __future__ import annotations

from collections.abc import Mapping
import functools
import inspect
import math
from numbers import Real
import operator
import os
import weakref


MODE_ENV = "METSR_MINDDRIVE_STARTUP"
_MARKER = "_metsr_minddrive_startup_restore"
_MISSING = object()
_MAX_OBSERVATIONS = 48
_REQUIRED_SAMPLES = 3
_TIMEOUT_S = 2.


def _number(value):
    if isinstance(value, bool) or not isinstance(value, Real):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _frame(value):
    if isinstance(value, bool):
        return None
    try:
        return operator.index(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _aligned(state, *, installing=False):
    return (isinstance(state, Mapping) and state.get("mode") == "frame_aligned"
            and not state.get("restored")
            and state.get("status") in (("installed", "aligned") if installing else ("aligned",)))


def _restore_member(owner, name, own_value, wrapper):
    if getattr(owner, name, None) is wrapper:
        if own_value is _MISSING:
            delattr(owner, name)
        else:
            setattr(owner, name, own_value)


def install_minddrive_startup(pcla, contract, *, mode=None):
    """Install one agent's optional startup gate; return an idempotent restore."""
    if str(contract.get("selector", "")).split("_", 1)[0] != "minddrive":
        return lambda: None
    selected = os.environ.get(MODE_ENV, "native") if mode is None else mode
    if selected not in {"native", "settled"}:
        raise ValueError(f"{MODE_ENV} must be native or settled")
    agent = getattr(pcla, "agent_instance", None)
    original = getattr(agent, "run_step", None)
    if callable(getattr(original, "__dict__", {}).get(_MARKER)):
        raise RuntimeError("MindDrive startup adapter is already installed")
    audit = {"schema": "minddrive_startup_v1", "mode": selected, "status": "native",
             "active": False, "released": False, "waiting_calls": 0, "native_calls": 0,
             "consecutive_samples": 0, "observations": [], "observation_limit": _MAX_OBSERVATIONS,
             "last_observation": None, "rewrites_inputs": False}
    contract["minddrive_startup"] = audit
    if selected == "native":
        return lambda: None
    function = inspect.unwrap(getattr(original, "__func__", original)) if callable(original) else None
    caller = getattr(getattr(agent, "__call__", None), "__func__", None)
    clock = getattr(caller, "__globals__", {}).get("GameTime")
    carla = getattr(function, "__globals__", {}).get("carla")
    delta = _number(contract.get("fixed_delta_seconds"))
    interface = getattr(agent, "sensor_interface", None)
    alignment = contract.get("sensor_alignment")
    if (type(agent).__name__ != "MinddriveAgent" or not inspect.ismethod(original)
            or not inspect.isfunction(function) or function.__name__ != "run_step"
            or "run_step" in vars(agent) or getattr(agent, "step", None) != -1
            or getattr(agent, "initialized", None) is not False
            or not callable(getattr(interface, "get_data", None))
            or not callable(getattr(clock, "get_time", None))
            or not callable(getattr(clock, "get_frame", None))
            or not callable(getattr(carla, "VehicleControl", None))
            or delta is None or not math.isclose(delta, .05, rel_tol=0., abs_tol=1e-9)
            or contract.get("status") != "verified_clock"
            or contract.get("provider_tick") != "refreshed_before_action"):
        raise RuntimeError("Unsupported MindDrive startup contract: expected a pristine native "
                           "MinddriveAgent, native GameTime/CARLA control and verified 0.05s provider clock")
    signature = inspect.signature(original)
    if tuple(signature.parameters) != ("input_data", "timestamp", "sensors", "vehicle"):
        raise RuntimeError("Unsupported MindDrive startup run_step signature")
    if not _aligned(alignment, installing=True):
        raise RuntimeError("MindDrive settled startup requires an active frame_aligned collector")
    modes = alignment.get("sensor_modes", {})
    if (not isinstance(modes, Mapping)
            or any(not isinstance(modes.get(tag), Mapping) or modes[tag].get("mode") != "exact_frame"
                   for tag in ("IMU", "SPEED"))):
        raise RuntimeError("MindDrive settled startup requires exact-frame IMU and SPEED sensors")
    try:
        specs = {spec["id"]: spec for spec in agent.sensors()}
        imu, speed = specs["IMU"], specs["SPEED"]
        mount = {key: _number(imu.get(key)) for key in ("x", "y", "z", "roll", "pitch", "yaw")}
        if (imu.get("type") != "sensor.other.imu" or speed.get("type") != "sensor.speedometer"
                or mount != {"x": -1.4, "y": 0., "z": 0., "roll": 0., "pitch": 0., "yaw": 0.}
                or _number(imu.get("sensor_tick")) != .05
                or _number(speed.get("reading_frequency")) != 20.):
            raise ValueError("sensor declarations differ")
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("Unsupported MindDrive startup sensor IDs, mount or periods") from exc
    own_run = vars(agent).get("run_step", _MISSING)
    own_cleanup = vars(pcla).get("cleanup", _MISSING)
    original_cleanup = getattr(pcla, "cleanup", None)
    if not callable(original_cleanup):
        raise RuntimeError("MindDrive startup requires host sensor cleanup")
    weak_native = weakref.WeakMethod(original)
    native_function = original.__func__
    active, released = True, False
    first_time = previous_time = previous_frame = None
    streak = 0
    audit.update(status="installed", active=True, required_consecutive_samples=_REQUIRED_SAMPLES,
                 timeout_s=_TIMEOUT_S, max_abs_speed_mps=.1, raw_imu_magnitude_range_mps2=[8.81, 10.81],
                 imu_mount=mount, requires_finite_imu_components=7,
                 scope="post-collection run_step inputs; no native initialization/tick/history during wait")

    def native(*args, **kwargs):
        method = weak_native()
        if method is None:
            raise RuntimeError("MindDrive agent has already been released")
        return method(*args, **kwargs)

    @functools.wraps(original)
    def run_step(*args, **kwargs):
        nonlocal first_time, previous_time, previous_frame, streak, released
        if not active:
            return native(*args, **kwargs)
        if released:
            audit["native_calls"] += 1
            return native(*args, **kwargs)
        bound = signature.bind(*args, **kwargs)
        batch = bound.arguments["input_data"]
        now, timestamp = _number(clock.get_time()), _number(bound.arguments["timestamp"])
        if (now is None or timestamp is None or not math.isclose(now, timestamp, rel_tol=0., abs_tol=1e-6)
                or previous_time is not None and now < previous_time):
            audit.update(status="failed", failure_reason="invalid or reversed native simulation clock")
            raise RuntimeError("MindDrive startup requires a finite, matching, monotonic native simulation timestamp")
        if first_time is None:
            first_time = now
            audit["started_simulation_time_s"] = now
        frame, current = _frame(clock.get_frame()), _frame(contract.get("last_carla_frame"))
        aligned = contract.get("sensor_alignment")
        requested = _frame(aligned.get("last_requested_frame")) if isinstance(aligned, Mapping) else None
        delivered = aligned.get("last_delivered_frames", {}) if isinstance(aligned, Mapping) else {}
        if not isinstance(delivered, Mapping):
            delivered = {}
        values, magnitude, speed_value, imu_frame, speed_frame = None, None, None, None, None
        try:
            imu_sample, speed_sample = batch["IMU"], batch["SPEED"]
            imu_frame, speed_frame = _frame(imu_sample[0]), _frame(speed_sample[0])
            payload = imu_sample[1]
            if len(payload) == 7:
                values = [_number(payload[index]) for index in range(7)]
                if all(value is not None for value in values):
                    magnitude = _number(math.hypot(*values[:3]))
            speed_value = _number(speed_sample[1]["speed"])
        except (KeyError, IndexError, TypeError, ValueError, OverflowError):
            pass
        frames_current = (_aligned(aligned) and frame is not None and frame > 0
                          and frame == current == requested == imu_frame == speed_frame
                          and _frame(delivered.get("IMU")) == frame
                          and _frame(delivered.get("SPEED")) == frame)
        advances = previous_frame is None or frame is not None and frame > previous_frame and now > previous_time
        contiguous = previous_frame is None or frame is not None and frame == previous_frame + 1 and now > previous_time
        if not frames_current:
            reason = "missing, stale, or unaligned startup sensor frames"
        elif not advances:
            reason = "startup frame/time did not advance"
        elif magnitude is None or speed_value is None:
            reason = "startup IMU or speed is nonfinite or unsupported"
        elif abs(speed_value) > .1:
            reason = "startup speed exceeds settling threshold"
        elif not 8.81 <= magnitude <= 10.81:
            reason = "startup raw specific-force magnitude exceeds settling range"
        else:
            reason = "qualifying startup sample"
        if reason != "qualifying startup sample":
            streak = 0
        else:
            streak = min(_REQUIRED_SAMPLES, streak + 1 if contiguous else 1)
        previous_frame, previous_time = frame, now
        elapsed = now - first_time
        record = {"current_frame": current, "game_time_frame": frame, "requested_frame": requested,
                  "imu_frame": imu_frame, "speed_frame": speed_frame, "simulation_time_s": now,
                  "wait_s": elapsed, "frames_current": bool(frames_current), "reason": reason,
                  "raw_imu": values, "raw_acceleration_magnitude_mps2": magnitude,
                  "speed_mps": speed_value, "consecutive_samples": streak}
        audit.update(last_observation=record, consecutive_samples=streak)
        if len(audit["observations"]) < _MAX_OBSERVATIONS:
            audit["observations"].append(record)
        if elapsed >= _TIMEOUT_S - 1e-8:
            record["reason"] = "startup settling timed out"
            audit.update(status="failed", failure_reason=record["reason"])
            raise RuntimeError("MindDrive startup inputs did not settle within 2 simulation seconds")
        if streak >= _REQUIRED_SAMPLES:
            # Latch before entering native code, which can partially mutate its
            # own state before raising. Subsequent calls must never re-gate it.
            released = True
            audit.update(status="ready", released=True, first_native_frame=frame,
                         first_native_simulation_time_s=now, wait_s=elapsed, native_calls=1)
            return native(*args, **kwargs)
        audit.update(status="waiting", waiting_calls=audit["waiting_calls"] + 1)
        return carla.VehicleControl(throttle=0., steer=0., brake=1., hand_brake=False,
                                    reverse=False, manual_gear_shift=False)

    def restore():
        nonlocal active, agent, own_run, original
        if not active:
            return
        active = False
        audit.update(active=False, restored=True)
        _restore_member(agent, "run_step", own_run, run_step)
        _restore_member(pcla, "cleanup", own_cleanup, cleanup)
        run_step.__wrapped__ = native_function
        agent = original = None
        own_run = _MISSING

    @functools.wraps(original_cleanup)
    def cleanup(*args, **kwargs):
        try:
            restore()
        except Exception as exc:
            audit["restore_error"] = f"{type(exc).__name__}: {exc}"[:300]
        return original_cleanup(*args, **kwargs)

    setattr(run_step, _MARKER, restore)
    agent.run_step = run_step
    try:
        pcla.cleanup = cleanup
    except BaseException:
        restore()
        raise
    return restore
