"""Bounded observation metadata; leave native sensor queues and batches intact."""
from __future__ import annotations

from collections.abc import Mapping
import functools
import math
from numbers import Real
import operator


_MAX_SENSORS = 64
_MAX_KEYS = 16
_MAX_STARTUP_BATCHES = 32
_MAX_MOTION_SENSORS = 8
_STATE_ATTRIBUTE = "_demo5_sensor_frame_audit_state"


def _frame(value):
    if isinstance(value, bool):
        return None
    try:
        return operator.index(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _payload_description(payload):
    """Inspect array metadata or dictionary keys, never sensor contents."""
    description = {"type": type(payload).__name__}
    if isinstance(payload, Mapping):
        # Do not sort/copy an unbounded key collection or retain payload values.
        keys = []
        for key in payload:
            if len(keys) == _MAX_KEYS:
                break
            keys.append(str(key)[:128])
        description.update(keys=keys, key_count=len(payload))
        return description
    shape = getattr(payload, "shape", None)
    if isinstance(shape, (tuple, list)):
        description["shape"] = [_frame(size) for size in shape[:8]]
    dtype = getattr(payload, "dtype", None)
    if dtype is not None:
        description["dtype"] = str(dtype)[:64]
    return description


def _finite_scalar(value):
    if isinstance(value, bool) or not isinstance(value, Real):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _motion_description(identifier, payload):
    """Read only known native motion envelopes, never image/point-cloud arrays."""
    kind = identifier.casefold()
    if kind in {"speed", "speedometer"} and isinstance(payload, Mapping):
        speed = _finite_scalar(payload.get("speed"))
        return {"speed_mps": speed} if speed is not None else None
    if kind != "imu":
        return None
    if isinstance(payload, (tuple, list)):
        if len(payload) != 7:
            return None
    elif getattr(payload, "shape", None) != (7,):
        return None
    xyz = [_finite_scalar(payload[index]) for index in range(3)]
    if any(value is None for value in xyz):
        return None
    magnitude = math.hypot(*xyz)
    if not math.isfinite(magnitude):
        return None
    return {"raw_acceleration_xyz_mps2": xyz, "raw_acceleration_magnitude_mps2": magnitude}


def _observe_startup_motion(batch, state, contract):
    if state["batch_count"] > _MAX_STARTUP_BATCHES or len(state["startup_motion"]) >= _MAX_STARTUP_BATCHES:
        return
    alignment = contract.get("sensor_alignment")
    requested = alignment.get("last_requested_frame") if isinstance(alignment, Mapping) else None
    record = {"batch_index": state["batch_count"],
              "current_frame": _frame(contract.get("last_carla_frame")),
              "requested_frame": _frame(requested), "samples": {}}
    state["startup_motion"].append(record)
    if not isinstance(batch, Mapping):
        return
    for tag, sample in batch.items():
        if len(record["samples"]) >= _MAX_MOTION_SENSORS:
            break
        # Exact native IDs only. Avoid guessing that an unknown array is motion.
        if not isinstance(tag, str) or tag.casefold() not in {"imu", "speed", "speedometer"}:
            continue
        if not isinstance(sample, (tuple, list)) or len(sample) != 2:
            continue
        try:
            description = _motion_description(tag, sample[1])
            if description is not None:
                record["samples"][tag[:128]] = {"frame": _frame(sample[0]), **description}
        except Exception:
            # A custom payload's conversion/access must never affect the policy
            # or prevent other recognized sensors from being observed.
            state["startup_motion_errors"] += 1


def _observe(batch, state, expected_frame, opendrive_tag):
    if not isinstance(batch, Mapping):
        state["unrecognized_batches"] += 1
        return
    minimum = maximum = None
    for tag, sample in batch.items():
        if not isinstance(sample, (tuple, list)) or len(sample) != 2:
            state["unrecognized_samples"] += 1
            continue
        frame = _frame(sample[0])
        identifier = str(tag)[:128]
        sensor = state["sensors"].get(identifier)
        if sensor is None:
            if len(state["sensors"]) < _MAX_SENSORS:
                sensor = {"first_frame": frame, "last_frame": frame,
                          "alignment_excluded": tag == opendrive_tag,
                          "payload": _payload_description(sample[1])}
                state["sensors"][identifier] = sensor
            else:
                state["unrecorded_sensor_samples"] += 1
        elif frame is not None:
            sensor["last_frame"] = frame
            if sensor["first_frame"] is None:
                sensor["first_frame"] = frame
        if frame is None or tag == opendrive_tag:
            continue
        minimum = frame if minimum is None else min(minimum, frame)
        maximum = frame if maximum is None else max(maximum, frame)
    if minimum is None:
        return
    span = maximum - minimum
    state["max_frame_span"] = max(state["max_frame_span"], span)
    state["mixed_frame_batches"] += int(span > 0)
    if expected_frame is None:
        return
    state["batches_with_carla_frame"] += 1
    lag, lead = max(0, expected_frame - minimum), max(0, maximum - expected_frame)
    state["lagging_batches"] += int(lag > 0)
    state["leading_batches"] += int(lead > 0)
    state["max_frame_lag"] = max(state["max_frame_lag"], lag)
    state["max_frame_lead"] = max(state["max_frame_lead"], lead)


def install_sensor_audit(pcla, contract):
    """Wrap only this interface; collect O(sensor-count) metadata per batch.

    Lag/lead describe frame IDs relative to the host's last CARLA snapshot;
    lag alone does not establish an error (camera delivery can be delayed).
    The first 32 batches also retain bounded scalar IMU/speed evidence. This
    performs no simulator calls, array copies, or queue operations.
    """
    interface = getattr(getattr(pcla, "agent_instance", None), "sensor_interface", None)
    original = getattr(interface, "get_data", None)
    if not callable(original):
        contract["sensor_frames"] = {"status": "unavailable", "reason": "host_has_no_sensor_interface"}
        return
    previous = getattr(original, _STATE_ATTRIBUTE, None)
    if isinstance(previous, dict):
        contract["sensor_frames"] = previous
        return
    state = {"status": "collecting", "batch_count": 0, "mixed_frame_batches": 0,
             "max_frame_span": 0, "batches_with_carla_frame": 0,
             "lagging_batches": 0, "leading_batches": 0,
             "max_frame_lag": 0, "max_frame_lead": 0,
             "unrecognized_batches": 0, "unrecognized_samples": 0,
             "unrecorded_sensor_samples": 0, "audit_errors": 0, "sensors": {},
             "startup_motion_limit": _MAX_STARTUP_BATCHES,
             "startup_motion_sensor_limit": _MAX_MOTION_SENSORS,
             "startup_motion_scope": "interface-delivered at audit hook; later scenario attack transformations are not observed",
             "startup_motion_errors": 0, "startup_motion": []}

    @functools.wraps(original)
    def get_data(*args, **kwargs):
        batch = original(*args, **kwargs)
        # Count delivery before reading optional/custom metadata: even failed
        # metadata inspection must consume the bounded startup observation slot.
        state["batch_count"] += 1
        try:
            _observe(batch, state, _frame(contract.get("last_carla_frame")),
                     getattr(interface, "_opendrive_tag", None))
        except Exception:
            # Optional diagnostics must not change a native policy's behavior.
            state["audit_errors"] += 1
        try:
            _observe_startup_motion(batch, state, contract)
        except Exception:
            state["startup_motion_errors"] += 1
        return batch

    setattr(get_data, _STATE_ATTRIBUTE, state)
    try:
        interface.get_data = get_data
    except (AttributeError, TypeError):
        contract["sensor_frames"] = {"status": "unavailable", "reason": "sensor_interface_is_read_only"}
        return
    contract["sensor_frames"] = state
