"""Frame-aligned PCLA observations without adding simulator steps.

Only the constructed host's sensor-interface method is replaced. Callbacks keep
their native queue and payloads. The caller's existing provider callback must
set ``contract['last_carla_frame']`` before invoking the agent.
"""
from __future__ import annotations

from collections.abc import Mapping
import functools
import math
import operator
import os
from queue import Empty
import time


_MISSING = object()
_MARKER = "_demo5_sensor_alignment"
_MAX_SENSORS = 64
_MAX_PENDING_FRAMES = 4
_PERIODIC_TYPES = ("sensor.camera.", "sensor.lidar.", "sensor.other.radar",
                   "sensor.other.gnss", "sensor.other.imu")


class SensorAlignmentError(RuntimeError):
    """A complete observation for the requested simulation frame is unavailable."""


def _frame(value):
    if isinstance(value, bool):
        return None
    try:
        return operator.index(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _positive(value, name, *, zero=False):
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a finite {'nonnegative' if zero else 'positive'} number")
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{name} must be numeric") from exc
    if not math.isfinite(number) or number < 0 or (number == 0 and not zero):
        raise ValueError(f"{name} must be a finite {'nonnegative' if zero else 'positive'} number")
    return number


def _sensor_modes(interface, timestep):
    modes = {}
    sensors = interface._sensors_objects
    if len(sensors) > _MAX_SENSORS:
        raise SensorAlignmentError(f"Sensor alignment supports at most {_MAX_SENSORS} registered sensors")
    for tag, sensor in sensors.items():
        if tag == getattr(interface, "_opendrive_tag", None):
            modes[tag] = {"mode": "static_optional"}
            continue
        frequency = getattr(sensor, "_reading_frequency", None)
        if frequency is not None:
            period = 1 / _positive(frequency, f"{tag} reading_frequency")
        else:
            kind = str(getattr(sensor, "type_id", ""))
            attributes = getattr(sensor, "attributes", None)
            if (not kind.startswith(_PERIODIC_TYPES) or not isinstance(attributes, Mapping)
                    or "sensor_tick" not in attributes):
                raise SensorAlignmentError(
                    f"Cannot align sensor {tag!r}: its periodic sensor_tick or reader frequency "
                    "is not available; event-driven and unknown sensor rates require an explicit profile"
                )
            period = _positive(attributes["sensor_tick"], f"{tag} sensor_tick", zero=True) or timestep
        max_age = max(0, math.ceil(period / timestep - 1e-9) - 1)
        modes[tag] = {"mode": "exact_frame" if max_age == 0 else "bounded_age",
                      "period_s": period, "max_age_frames": max_age}
    return modes


def install_sensor_alignment(pcla, contract, *, enabled=None, timeout_s=None, timestep_s=None):
    """Install an instance-scoped collector and return an idempotent restorer.

    ``METSR_SENSOR_ALIGNMENT=native_pcla`` is a process-only A/B switch; the
    default is ``frame_aligned``. Slow periodic sensors may reuse only their
    latest nonfuture sample within the declared period. Static OpenDRIVE stays
    optional, as in PCLA. All per-tick sensors must match the requested frame.

    The timeout covers the entire batch, including a stream of duplicate or
    stale samples. No sensor values are synthesized, copied or retimestamped.
    Native constructor warmup samples are filtered through the same rules.
    """
    mode = os.environ.get("METSR_SENSOR_ALIGNMENT", "frame_aligned")
    if enabled is not None:
        mode = "frame_aligned" if enabled else "native_pcla"
    if mode not in ("frame_aligned", "native_pcla"):
        raise ValueError("METSR_SENSOR_ALIGNMENT must be frame_aligned or native_pcla")
    state = {"profile": "pcla-frame-aligned-v1", "mode": mode, "status": "disabled"}
    contract["sensor_alignment"] = state
    if mode == "native_pcla":
        return lambda: None

    def unavailable(reason):
        # The provider hook is evidence of native PCLA's action contract. A
        # changed native interface must not quietly revert to unaligned input.
        # Custom hosts can own a different observation mechanism altogether.
        state.update(status="unavailable", reason=reason)
        if contract.get("provider_tick") == "refreshed_before_action":
            state["status"] = "failed"
            raise SensorAlignmentError(
                f"Cannot install frame alignment for native PCLA: {reason}")
        return lambda: None

    interface = getattr(getattr(pcla, "agent_instance", None), "sensor_interface", None)
    original = getattr(interface, "get_data", None)
    queue = getattr(interface, "_new_data_buffers", None)
    sensors = getattr(interface, "_sensors_objects", None)
    initial = getattr(interface, "_data_buffers", None)
    if (not callable(original) or not isinstance(sensors, Mapping) or not isinstance(initial, dict)
            or not callable(getattr(queue, "get", None)) or not callable(getattr(queue, "get_nowait", None))
            or not callable(getattr(queue, "put", None))):
        return unavailable("unsupported_sensor_interface")
    previous = getattr(original, _MARKER, None)
    if isinstance(previous, tuple):
        contract["sensor_alignment"] = previous[0]
        return previous[1]
    timestep = timestep_s if timestep_s is not None else contract.get("fixed_delta_seconds")
    if timestep is None:
        return unavailable("unavailable_clock")
    timestep = _positive(timestep, "simulation timestep")
    timeout = _positive(timeout_s if timeout_s is not None else getattr(interface, "_queue_timeout", None),
                        "sensor alignment timeout", zero=True)
    modes = _sensor_modes(interface, timestep)
    required = {tag for tag, profile in modes.items() if profile["mode"] != "static_optional"}
    samples = {tag: {} for tag in modes}
    state.update(status="installed", timestep_s=timestep, timeout_s=timeout,
                 sensor_modes={str(tag): dict(profile) for tag, profile in modes.items()},
                 batch_count=0, stale_samples_discarded=0, duplicate_samples=0,
                 future_samples_buffered=0, reused_slow_samples=0, timeout_count=0,
                 failure_count=0, last_requested_frame=None, last_delivered_frames={},
                 total_wait_s=0.0, max_wait_s=0.0)
    own_get = vars(interface).get("get_data", _MISSING)
    original_cleanup = getattr(pcla, "cleanup", None)
    own_cleanup = vars(pcla).get("cleanup", _MISSING)
    restored = False

    def fail(message, *, timed_out=False):
        state["status"] = "failed"
        state["failure_count"] += 1
        state["timeout_count"] += int(timed_out)
        state["last_error"] = message[:1000]
        raise SensorAlignmentError(message)

    def ingest(tag, frame, payload, expected):
        if tag not in modes:
            fail(f"Sensor alignment received unregistered sensor {tag!r}")
        frame = _frame(frame)
        if frame is None:
            fail(f"Sensor alignment received invalid frame for {tag!r}")
        profile = modes[tag]
        if profile["mode"] == "static_optional":
            if not samples[tag] or frame >= max(samples[tag]):
                samples[tag] = {frame: payload}
            return
        if frame < expected - profile["max_age_frames"]:
            state["stale_samples_discarded"] += 1
            return
        bucket = samples[tag]
        if frame in bucket:
            state["duplicate_samples"] += 1
        if frame > expected:
            state["future_samples_buffered"] += 1
        bucket[frame] = payload
        if len(bucket) > _MAX_PENDING_FRAMES:
            fail(f"Sensor {tag!r} has too many future frames while waiting for frame {expected}; "
                 "check that only the simulation owner advances CARLA")

    def select(expected):
        result = {}
        for tag, profile in modes.items():
            bucket = samples[tag]
            if profile["mode"] == "static_optional":
                if bucket:
                    frame = max(bucket)
                    result[tag] = (frame, bucket[frame])
                continue
            oldest = expected - profile["max_age_frames"]
            # Retire previously delivered history without labeling it queue lag.
            for frame in tuple(bucket):
                if frame < oldest:
                    del bucket[frame]
            available = [frame for frame in bucket if oldest <= frame <= expected]
            if available:
                frame = max(available)
                result[tag] = (frame, bucket[frame])
        return result

    @functools.wraps(original)
    def get_data(*args, **kwargs):
        if restored:
            return original(*args, **kwargs)
        if args or kwargs:
            fail("This PCLA frame-alignment adapter expects get_data() without arguments")
        expected = _frame(contract.get("last_carla_frame"))
        if expected is None:
            fail("Sensor alignment requires last_carla_frame from the existing host provider callback")
        previous_frame = state["last_requested_frame"]
        if previous_frame is not None and expected < previous_frame:
            fail(f"Sensor frame moved backwards from {previous_frame} to {expected}; create a new agent after world reload")
        state["last_requested_frame"] = expected
        started = time.monotonic()
        deadline = started + timeout
        try:
            warmup = interface._data_buffers
            interface._data_buffers = {}
            for tag, sample in warmup.items():
                if not isinstance(sample, (tuple, list)) or len(sample) != 2:
                    fail(f"Malformed native warmup sample for {tag!r}")
                ingest(tag, sample[0], sample[1], expected)
            while True:
                batch = select(expected)
                ready = required.issubset(batch)
                try:
                    item = (queue.get_nowait() if ready else
                            queue.get(timeout=max(0.0, deadline - time.monotonic())))
                except Empty:
                    if ready:
                        break
                    missing = sorted(str(tag) for tag in required - batch.keys())
                    received = {str(tag): sorted(frames) for tag, frames in samples.items() if frames}
                    fail(f"Timed out aligning sensors to CARLA frame {expected}; "
                         f"missing current samples: {missing}; retained frames: {received}", timed_out=True)
                if not isinstance(item, (tuple, list)) or len(item) != 3:
                    fail("Malformed native sensor queue item")
                ingest(*item, expected)
                if time.monotonic() >= deadline:
                    batch = select(expected)
                    if required.issubset(batch):
                        break
                    missing = sorted(str(tag) for tag in required - batch.keys())
                    fail(f"Timed out aligning sensors to CARLA frame {expected}; "
                         f"missing current samples: {missing}", timed_out=True)
            state["status"] = "aligned"
            state["batch_count"] += 1
            state["last_delivered_frames"] = {str(tag): sample[0] for tag, sample in batch.items()}
            state["reused_slow_samples"] += sum(
                modes[tag]["mode"] == "bounded_age" and sample[0] < expected
                for tag, sample in batch.items())
            return batch
        finally:
            elapsed = time.monotonic() - started
            state["total_wait_s"] += elapsed
            state["max_wait_s"] = max(state["max_wait_s"], elapsed)

    def restore():
        nonlocal restored
        if restored:
            return
        restored = True
        # A later audit/attack wrapper may still call this closure. Once restored
        # it delegates to native get_data, without dismantling another owner.
        if getattr(interface, "get_data", None) is get_data:
            if own_get is _MISSING:
                delattr(interface, "get_data")
            else:
                interface.get_data = own_get
        if getattr(pcla, "cleanup", None) is cleanup:
            if own_cleanup is _MISSING:
                delattr(pcla, "cleanup")
            else:
                pcla.cleanup = own_cleanup
        # Preserve not-yet-consumed future observations if alignment is disabled
        # in place. Previously delivered current samples must not be replayed.
        last = state["last_requested_frame"]
        for tag, bucket in samples.items():
            for frame, payload in bucket.items():
                if last is None or frame > last:
                    queue.put((tag, frame, payload))
            bucket.clear()
        state["restored"] = True

    @functools.wraps(original_cleanup) if callable(original_cleanup) else (lambda fn: fn)
    def cleanup(*args, **kwargs):
        try:
            restore()
        except Exception as exc:
            # Native cleanup still runs and its exception retains precedence.
            state["restore_error"] = f"{type(exc).__name__}: {exc}"[:400]
        return original_cleanup(*args, **kwargs)

    setattr(get_data, _MARKER, (state, restore))
    interface.get_data = get_data
    if callable(original_cleanup):
        try:
            pcla.cleanup = cleanup
        except BaseException:
            restore()
            raise
    return restore
