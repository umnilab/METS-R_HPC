"""Explicit CARLA-to-Impromptu motion conversion and camera calibration audit.

CARLA 0.9.15 InertialMeasurementUnit.cpp adds world +9.81 Z before inverse
rotation; NeuroNCAP engine.py uses planar physical acceleration in CAN bus7/8.
This bridge removes only that known gravity projection from the post-attack
measurement. It does not replace sensor data with ground-truth acceleration.
Camera metadata describe the current synthetic rig, not a validated nuScenes
calibration. The released text/image model does not consume these matrices.
"""
from __future__ import annotations

import math
import os


CAMERA_ORDER = ("CAM_FRONT", "CAM_FRONT_LEFT", "CAM_FRONT_RIGHT")
_EFFECTS = ("lens_circle_multiplier", "lens_circle_falloff", "lens_k", "lens_kcube",
            "lens_x_size", "lens_y_size", "chromatic_aberration_intensity",
            "chromatic_aberration_offset", "enable_postprocess_effects")


def acceleration_mode():
    mode = os.environ.get("METSR_IMPROMPTU_ACCELERATION", "gravity_compensated")
    if mode not in ("native_imu", "gravity_compensated"):
        raise ValueError("METSR_IMPROMPTU_ACCELERATION must be native_imu or gravity_compensated")
    return mode


def _finite(value, name):
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{name} must be numeric") from exc
    if isinstance(value, bool) or not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def gravity_projection_carla(pitch_deg, roll_deg):
    """World +g expressed in CARLA's forward/right/up sensor axes.

    These signs follow Rotation::InverseRotateVector in CARLA 0.9.15.
    Yaw cancels because the projected world vector is vertical.
    """
    pitch = math.radians(_finite(pitch_deg, "pitch"))
    roll = math.radians(_finite(roll_deg, "roll"))
    return (9.81 * math.sin(pitch), -9.81 * math.cos(pitch) * math.sin(roll),
            9.81 * math.cos(pitch) * math.cos(roll))


def motion_acceleration(imu, rotation, *, mode="gravity_compensated"):
    """Return forward/left acceleration plus an audit of the original values.

    The adapter's IMU is at zero translation/rotation relative to the vehicle,
    so the existing ego rotation is the sensor rotation. The caller must retain
    that mount or provide the actual sensor rotation if its rig changes.
    """
    if mode not in ("native_imu", "gravity_compensated"):
        raise ValueError("Unknown Impromptu acceleration profile")
    try:
        raw = tuple(_finite(imu[index], "IMU acceleration") for index in range(3))
        pitch, roll = _finite(rotation.pitch, "pitch"), _finite(rotation.roll, "roll")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("Impromptu-VLA requires finite IMU xyz and ego pitch/roll") from exc
    gravity = gravity_projection_carla(pitch, roll)
    corrected = tuple(raw[index] - gravity[index] for index in range(3)) if mode == "gravity_compensated" else raw
    return corrected[0], -corrected[1], {
        "profile": mode, "raw_imu_xyz_mps2": list(raw),
        "gravity_projection_xyz_mps2": list(gravity),
        "gravity_removed": mode == "gravity_compensated",
        "physical_acceleration_xyz_mps2": list(corrected) if mode == "gravity_compensated" else None,
        "sensor_axes": "CARLA forward/right/up", "model_axes": "forward/left",
        "pitch_deg": pitch, "roll_deg": roll,
    }


def resized_dimensions(width, height, *, max_pixels=262144):
    if type(width) is not int or type(height) is not int or width <= 0 or height <= 0:
        raise ValueError("Camera dimensions must be positive integers")
    scale = min(1.0, math.sqrt(max_pixels / (width * height)))
    return max(1, int(width * scale)), max(1, int(height * scale))


def _intrinsics(width, height, fov):
    fov = _finite(fov, "camera FOV")
    if not 0 < fov < 180:
        raise ValueError("Camera horizontal FOV must be between 0 and 180 degrees")
    focal = width / (2 * math.tan(math.radians(fov) / 2))
    resized = resized_dimensions(width, height)
    sx, sy = resized[0] / width, resized[1] / height
    return {"size_wh": [width, height], "horizontal_fov_deg": fov,
            "nominal_K": [[focal, 0., width / 2], [0., focal, height / 2], [0., 0., 1.]],
            "adapter_resized_wh": list(resized),
            "nominal_resized_K": [[focal * sx, 0., resized[0] / 2],
                                  [0., focal * sy, resized[1] / 2], [0., 0., 1.]],
            "resizing_scope": "adapter pre-request resize; server vision preprocessing may resize further",
            "intrinsics_scope": "rectilinear approximation; lens/postprocess effects excluded"}


def _matrix(value):
    if len(value) != 4 or any(len(row) != 4 for row in value):
        raise ValueError("Expected a 4x4 transform")
    return [[_finite(number, "transform") for number in row] for row in value]


def _multiply(a, b):
    return [[sum(a[i][k] * b[k][j] for k in range(4)) for j in range(4)] for i in range(4)]


def _mount_matrix(mount):
    pitch, yaw, roll = (math.radians(mount[key]) for key in ("pitch", "yaw", "roll"))
    cp, sp, cy, sy, cr, sr = math.cos(pitch), math.sin(pitch), math.cos(yaw), math.sin(yaw), math.cos(roll), math.sin(roll)
    return [[cp * cy, cy * sp * sr - sy * cr, -cy * sp * cr - sy * sr, mount["x"]],
            [cp * sy, sy * sp * sr + cy * cr, -sy * sp * cr + cy * sr, mount["y"]],
            [sp, -cp * sr, cp * cr, mount["z"]], [0., 0., 0., 1.]]


def camera_input_calibration(specs, *, sensor_objects=None, vehicle_transform=None):
    """Validate the declared rig and record effective setup metadata if available.

    Optional sensor/vehicle transforms are read once by the construction caller;
    this function never obtains a world, snapshot or simulator tick. Actual
    camera actor transforms are read only when sensor_objects are supplied.
    """
    specs = list(specs)
    by_id = {item["id"]: item for item in specs}
    if len(by_id) != len(specs):
        raise ValueError("Impromptu sensor IDs must be unique")
    declared_cameras = [item["id"] for item in specs if item["type"].startswith("sensor.camera")]
    if tuple(declared_cameras) != CAMERA_ORDER:
        raise ValueError("Impromptu requires front, front-left, front-right RGB views in that order")
    imu = by_id.get("imu", {})
    if (imu.get("type") != "sensor.other.imu"
            or any(_finite(imu.get(key), "IMU mount") != 0 for key in ("x", "y", "z", "pitch", "yaw", "roll"))):
        raise ValueError("Impromptu gravity conversion requires its verified zero-offset ego IMU mount")
    report = {"schema": "impromptu_input_calibration_v1", "camera_order": list(CAMERA_ORDER),
              "reference_calibration": "unvalidated approximate CARLA rig; no matching nuScenes calibration supplied",
              "model_receives_calibration_matrices": False,
              "camera_sensor_axes": "CARLA forward/right/up relative to ego forward/right/up",
              "imu_mount": "declared zero translation and rotation relative to ego",
              "image_effects_scope": "selected lens/chromatic/postprocess attributes; not full photometric calibration",
              "cameras": {}}
    inverse_ego = (_matrix(vehicle_transform.get_inverse_matrix())
                   if vehicle_transform is not None else None)
    for tag in CAMERA_ORDER:
        spec = by_id[tag]
        if spec["type"] != "sensor.camera.rgb":
            raise ValueError("Impromptu policy views must be RGB cameras")
        width, height = spec["width"], spec["height"]
        entry = {"declared": _intrinsics(width, height, spec["fov"]),
                 "declared_mount": {key: _finite(spec[key], "camera mount")
                                    for key in ("x", "y", "z", "pitch", "yaw", "roll")}}
        entry["declared_sensor_to_ego_carla"] = _mount_matrix(entry["declared_mount"])
        sensor = sensor_objects.get(tag) if sensor_objects is not None else None
        entry["effective_calibration_status"] = "unavailable: sensor actor not supplied"
        if sensor is not None:
            attributes = sensor.attributes
            effective = _intrinsics(int(attributes["image_size_x"]), int(attributes["image_size_y"]),
                                    float(attributes["fov"]))
            entry["effective"] = effective
            entry["effective_matches_declared_projection"] = (
                effective["size_wh"] == entry["declared"]["size_wh"]
                and math.isclose(effective["horizontal_fov_deg"], entry["declared"]["horizontal_fov_deg"], abs_tol=1e-6))
            entry["effective_image_effects"] = {key: str(attributes[key]) for key in _EFFECTS if key in attributes}
            entry["effective_calibration_status"] = "projection observed; ego transform unavailable"
            if inverse_ego is not None:
                entry["effective_sensor_to_ego_carla"] = _multiply(
                    inverse_ego, _matrix(sensor.get_transform().get_matrix()))
                entry["max_abs_extrinsic_difference"] = max(
                    abs(entry["effective_sensor_to_ego_carla"][i][j] - entry["declared_sensor_to_ego_carla"][i][j])
                    for i in range(4) for j in range(4))
                entry["extrinsics_scope"] = "actor transforms measured once after sensor setup"
                entry["effective_calibration_status"] = "projection and extrinsics observed"
        report["cameras"][tag] = entry
    return report
