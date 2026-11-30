"""Gravity convention and rig evidence use actual inputs, not invented motion."""
import copy
import importlib.util
import json
import math
import os
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch

from scenic_integration.impromptu_calibration import (
    acceleration_mode, camera_input_calibration, gravity_projection_carla,
    motion_acceleration, resized_dimensions,
)
from scenic_integration.impromptu_vla import ImpromptuAgent


class ImpromptuCalibrationTests(unittest.TestCase):
    def test_stationary_vehicle_on_pitch_and_roll_has_zero_planar_acceleration(self):
        for pitch, roll in ((0., 0.), (10., 0.), (-8., 12.), (5., -15.)):
            rotation = NS(pitch=pitch, roll=roll, yaw=123.)
            raw = list(gravity_projection_carla(pitch, roll)) + [0., 0., 0., 0.]
            original = list(raw)
            forward, left, audit = motion_acceleration(raw, rotation)
            self.assertAlmostEqual(forward, 0.)
            self.assertAlmostEqual(left, 0.)
            self.assertEqual(raw, original)
            self.assertEqual(audit["raw_imu_xyz_mps2"], original[:3])
            self.assertTrue(audit["gravity_removed"])
            json.dumps(audit, allow_nan=False)

    def test_compensation_preserves_dynamic_acceleration_and_injected_bias(self):
        gravity = gravity_projection_carla(7., -11.)
        # These residuals include any sensor noise/attack; do not replace them
        # with a measured ground-truth velocity derivative or fabricated zero.
        raw = [gravity[0] + 1.2, gravity[1] - .8, gravity[2] + .3]
        forward, left, audit = motion_acceleration(raw, NS(pitch=7., roll=-11.))
        self.assertAlmostEqual(forward, 1.2)
        self.assertAlmostEqual(left, .8)
        self.assertAlmostEqual(audit["physical_acceleration_xyz_mps2"][2], .3)
        native_forward, native_left, native_audit = motion_acceleration(
            raw, NS(pitch=7., roll=-11.), mode="native_imu")
        self.assertEqual((native_forward, native_left), (raw[0], -raw[1]))
        self.assertFalse(native_audit["gravity_removed"])

    def test_missing_attitude_or_nonfinite_imu_fails_explicitly(self):
        with self.assertRaisesRegex(RuntimeError, "pitch/roll"):
            motion_acceleration([0., 0., 9.81], NS(yaw=0.))
        with self.assertRaisesRegex(RuntimeError, "finite IMU"):
            motion_acceleration([float("nan"), 0., 9.81], NS(pitch=0., roll=0.))

    def test_process_profile_is_explicit(self):
        with patch.dict(os.environ, {"METSR_IMPROMPTU_ACCELERATION": "native_imu"}):
            self.assertEqual(acceleration_mode(), "native_imu")
        with patch.dict(os.environ, {"METSR_IMPROMPTU_ACCELERATION": "invalid"}):
            with self.assertRaises(ValueError):
                acceleration_mode()

    def test_agent_uses_corrected_post_attack_imu_and_records_raw_input(self):
        with patch.dict(os.environ, {"METSR_IMPROMPTU_ACCELERATION": "gravity_compensated"}):
            agent = ImpromptuAgent({}, NS(), NS(), NS())
        gravity = gravity_projection_carla(6., 2.)
        imu = [gravity[0] + 2., gravity[1] + 3., gravity[2], 0, 0, 0, 0]
        batch = {"imu": (10, imu), "speed": (10, {"speed": -1.25})}
        transform = NS(location=NS(x=0., y=0., z=10.), rotation=NS(pitch=6., roll=2., yaw=50.))
        state = agent._state(batch, .5, transform)
        self.assertAlmostEqual(state.acceleration_forward, 2.)
        self.assertAlmostEqual(state.acceleration_left, -3.)
        self.assertEqual(state.speed, 1.25)
        self.assertEqual(agent._motion_record(state)["acceleration_input"]["raw_imu_xyz_mps2"], imu[:3])

    def test_declared_rig_is_not_claimed_to_be_nuscenes_calibrated(self):
        agent = ImpromptuAgent({}, NS(), NS(), NS())
        report = camera_input_calibration(agent.sensors())
        self.assertIn("unvalidated", report["reference_calibration"])
        self.assertFalse(report["model_receives_calibration_matrices"])
        front = report["cameras"]["CAM_FRONT"]
        self.assertIn("unavailable", front["effective_calibration_status"])
        self.assertEqual(front["declared"]["size_wh"], [1600, 900])
        self.assertEqual(front["declared"]["adapter_resized_wh"], list(resized_dimensions(1600, 900)))
        self.assertAlmostEqual(front["declared"]["nominal_K"][0][0], 1600 / (2 * math.tan(math.radians(35))))
        self.assertEqual(front["declared_sensor_to_ego_carla"][0][3], 1.3)
        json.dumps(report, allow_nan=False)

    def test_effective_projection_extrinsics_and_camera_effects_are_observed(self):
        agent = ImpromptuAgent({}, NS(), NS(), NS())
        specs = agent.sensors()
        declared = camera_input_calibration(specs)
        objects = {}
        for tag, item in declared["cameras"].items():
            matrix = copy.deepcopy(item["declared_sensor_to_ego_carla"])
            matrix[0][3] += 100.
            matrix[1][3] += 200.
            objects[tag] = NS(attributes={"image_size_x": "1600", "image_size_y": "900", "fov": "70",
                                           "chromatic_aberration_intensity": "0.5"},
                              get_transform=Mock(return_value=NS(get_matrix=lambda matrix=matrix: matrix)))
        parent = NS(get_inverse_matrix=lambda: [[1.,0.,0.,-100.], [0.,1.,0.,-200.],
                                                [0.,0.,1.,0.], [0.,0.,0.,1.]])
        report = camera_input_calibration(specs, sensor_objects=objects, vehicle_transform=parent)
        for tag, item in report["cameras"].items():
            self.assertEqual(item["effective_calibration_status"], "projection and extrinsics observed")
            self.assertTrue(item["effective_matches_declared_projection"])
            self.assertAlmostEqual(item["max_abs_extrinsic_difference"], 0., places=10)
            self.assertEqual(item["effective_image_effects"]["chromatic_aberration_intensity"], "0.5")
            objects[tag].get_transform.assert_called_once_with()
        objects["CAM_FRONT"].attributes["fov"] = "80"
        self.assertFalse(camera_input_calibration(specs, sensor_objects=objects)["cameras"]["CAM_FRONT"]
                         ["effective_matches_declared_projection"])

    def test_changed_imu_mount_cannot_silently_use_ego_attitude(self):
        specs = ImpromptuAgent({}, NS(), NS(), NS()).sensors()
        specs[-1]["pitch"] = 5.
        with self.assertRaisesRegex(ValueError, "zero-offset"):
            camera_input_calibration(specs)


@unittest.skipUnless(importlib.util.find_spec("carla"), "CARLA Python API unavailable")
class NativeCarlaRotationTests(unittest.TestCase):
    def test_gravity_projection_matches_actual_carla_inverse_rotation(self):
        import carla
        for pitch, roll, yaw in ((0., 0., 0.), (8., -11., 135.), (-6., 9., -78.)):
            transform = carla.Transform(carla.Location(), carla.Rotation(pitch=pitch, roll=roll, yaw=yaw))
            inverse = transform.get_inverse_matrix()
            native = [inverse[row][2] * 9.81 for row in range(3)]
            ours = gravity_projection_carla(pitch, roll)
            for actual, expected in zip(ours, native):
                self.assertAlmostEqual(actual, expected, places=5)

    def test_declared_camera_transform_matches_actual_carla_api(self):
        import carla
        specs = ImpromptuAgent({}, NS(), NS(), NS()).sensors()
        # Also cover a nonzero pitch and roll, beyond the current flat rig.
        specs[0].update(pitch=7., roll=-11., yaw=135.)
        report = camera_input_calibration(specs)
        for spec in specs[:3]:
            native = carla.Transform(
                carla.Location(x=spec["x"], y=spec["y"], z=spec["z"]),
                carla.Rotation(pitch=spec["pitch"], yaw=spec["yaw"], roll=spec["roll"])).get_matrix()
            ours = report["cameras"][spec["id"]]["declared_sensor_to_ego_carla"]
            for row in range(4):
                for column in range(4):
                    self.assertAlmostEqual(ours[row][column], native[row][column], places=5)


if __name__ == "__main__":
    unittest.main()
