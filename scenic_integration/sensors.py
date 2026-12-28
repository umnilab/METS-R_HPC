"""Sensor readings, camera labels and copy-on-write perturbations."""
from __future__ import annotations

import math
from numbers import Real
import operator
from typing import Any, Mapping


def frame_number(value):
    """Accept integer-like frame IDs without rounding fractional timestamps."""
    if isinstance(value, bool):
        return None
    try:
        return operator.index(value)
    except (TypeError, ValueError, OverflowError):
        return None


def finite_scalar(value):
    if isinstance(value, bool) or not isinstance(value, Real):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def camera_direction(yaw: float) -> str:
    """Use the same view names in dashboard and stop-sign camera labels."""
    if abs(abs(yaw) - 180.0) <= 30.0:
        return "Rear"
    if abs(yaw) > 90.0:
        return "Rear left" if yaw < 0 else "Rear right"
    if yaw < -8.0:
        return "Front left"
    if yaw > 8.0:
        return "Front right"
    return "Front center"


def perturb_sensor_batch(
    batch: Mapping[str, tuple[Any, Any]],
    sensor_id: str,
    security: str,
    config: Mapping[str, Any],
) -> dict[str, tuple[Any, Any]]:
    """Copy the selected payload while preserving its timestamp and other feeds.

    Speedometer input is a mapping; GNSS/IMU inputs are fixed-size vectors. Camera
    input is BGR/BGRA, so RGB patch colors are reversed and alpha is preserved.
    NumPy is loaded only when a sensor effect is actually applied.
    """
    import numpy as np

    if sensor_id not in batch:
        raise RuntimeError(f"PCLA sensor batch is missing configured sensor {sensor_id!r}")
    frame, payload = batch[sensor_id]
    if security == "sensor_spoofing":
        sensor_config = config["sensor"]
        kind = sensor_config["kind"]
        if kind == "speedometer":
            payload = dict(payload)
            payload["speed"] = max(0.0, float(payload["speed"]) + sensor_config["speed_bias_mps"])
        else:
            payload = np.array(payload, copy=True)
            offset_key = "gnss_offset" if kind == "gnss" else "imu_offset"
            offset = sensor_config[offset_key]
            if payload.shape != (len(offset),):
                raise RuntimeError(f"Unexpected {kind} sensor shape: {payload.shape}")
            payload = payload.astype(float) + np.asarray(offset)
    else:
        payload = np.array(payload, copy=True)
        if payload.ndim != 3 or payload.shape[2] not in (3, 4):
            raise RuntimeError(f"Expected an RGB camera's BGR/BGRA frame, got {payload.shape}")
        perception = config["perception"]
        if perception["mode"] == "blackout":
            payload[..., :3] = 0
        else:
            image_height, image_width = payload.shape[:2]
            left, top, width, height = perception["roi"]
            x0 = int(left * image_width)
            y0 = int(top * image_height)
            x1 = min(image_width, max(x0 + 1, math.ceil((left + width) * image_width)))
            y1 = min(image_height, max(y0 + 1, math.ceil((top + height) * image_height)))
            payload[y0:y1, x0:x1, :3] = perception["color_rgb"][::-1]
    result = dict(batch)
    result[sensor_id] = (frame, payload)
    return result
