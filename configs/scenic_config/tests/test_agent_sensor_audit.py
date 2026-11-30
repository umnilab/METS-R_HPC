"""Audit metadata and bounded motion scalars without simulator calls or images."""
import json
import math
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock

from scenic_integration.agent_sensor_audit import install_sensor_audit


class ArrayMetadata:
    shape = (512, 1024, 4)
    dtype = "uint8"

    def __getitem__(self, key):
        raise AssertionError("The audit must never read image pixels")


class SensorAuditTests(unittest.TestCase):
    def host(self, batches, opendrive_tag=None):
        interface = NS(get_data=Mock(side_effect=batches), _opendrive_tag=opendrive_tag)
        host = NS(agent_instance=NS(sensor_interface=interface), world=Mock())
        return host, interface

    def test_returns_original_batches_and_records_shapes_keys_and_frame_alignment(self):
        pixels = ArrayMetadata()
        speed = {"speed": 4.5}
        first = {"rgb": (10, pixels), "speed": (11, speed), "map": (1, {"opendrive": "not retained"})}
        second = {"rgb": (12, pixels), "speed": (12, speed), "map": (1, {"opendrive": "not retained"})}
        host, interface = self.host([first, second], opendrive_tag="map")
        native = interface.get_data
        contract = {"last_carla_frame": 11}
        install_sensor_audit(host, contract)
        self.assertIs(interface.get_data(), first)
        self.assertIs(first["rgb"][1], pixels)
        self.assertEqual(first["speed"][1], {"speed": 4.5})
        contract["last_carla_frame"] = 11
        self.assertIs(interface.get_data(), second)
        state = contract["sensor_frames"]
        self.assertEqual(state["batch_count"], 2)
        self.assertEqual(state["mixed_frame_batches"], 1)
        self.assertEqual(state["max_frame_span"], 1)
        self.assertEqual((state["lagging_batches"], state["max_frame_lag"]), (1, 1))
        self.assertEqual((state["leading_batches"], state["max_frame_lead"]), (1, 1))
        self.assertEqual(state["sensors"]["rgb"], {
            "first_frame": 10, "last_frame": 12, "alignment_excluded": False,
            "payload": {"type": "ArrayMetadata", "shape": [512, 1024, 4], "dtype": "uint8"}})
        self.assertEqual(state["sensors"]["speed"]["payload"]["keys"], ["speed"])
        self.assertTrue(state["sensors"]["map"]["alignment_excluded"])
        encoded = json.dumps(state)
        self.assertNotIn("not retained", encoded)
        self.assertEqual(state["startup_motion"][0]["samples"]["speed"],
                         {"frame": 11, "speed_mps": 4.5})
        self.assertEqual(native.call_count, 2)
        host.world.assert_not_called()
        self.assertEqual(host.world.mock_calls, [])

    def test_missing_snapshot_does_not_call_lagging_sensor_stale(self):
        batch = {"camera": (3, ArrayMetadata()), "speed": (5, {"speed": 2})}
        host, interface = self.host([batch])
        contract = {}
        install_sensor_audit(host, contract)
        self.assertIs(interface.get_data(), batch)
        state = contract["sensor_frames"]
        self.assertEqual(state["mixed_frame_batches"], 1)
        self.assertEqual(state["max_frame_span"], 2)
        self.assertEqual(state["batches_with_carla_frame"], 0)
        self.assertEqual(state["lagging_batches"], 0)

    def test_idempotent_wrapper_and_original_errors_and_arguments_are_preserved(self):
        failure = RuntimeError("sensor timeout")
        host, interface = self.host([failure])
        native = interface.get_data
        contract = {}
        install_sensor_audit(host, contract)
        wrapped = interface.get_data
        install_sensor_audit(host, contract)
        self.assertIs(interface.get_data, wrapped)
        with self.assertRaises(RuntimeError) as caught:
            interface.get_data(42, timeout=1)
        self.assertIs(caught.exception, failure)
        native.assert_called_once_with(42, timeout=1)
        self.assertEqual(contract["sensor_frames"]["batch_count"], 0)

    def test_missing_or_read_only_custom_interface_is_graceful(self):
        contract = {}
        install_sensor_audit(NS(), contract)
        self.assertEqual(contract["sensor_frames"]["status"], "unavailable")

        class ReadOnly:
            __slots__ = ()

            def get_data(self):
                return {}

        interface = ReadOnly()
        install_sensor_audit(NS(agent_instance=NS(sensor_interface=interface)), contract)
        self.assertEqual(contract["sensor_frames"]["reason"], "sensor_interface_is_read_only")
        self.assertEqual(interface.get_data(), {})

    def test_metadata_failures_do_not_block_or_replace_native_batches(self):
        class BadMetadata:
            @property
            def shape(self):
                raise ValueError("custom metadata is unavailable")

        batch = {"custom": (1, BadMetadata())}
        host, interface = self.host([batch])
        contract = {}
        install_sensor_audit(host, contract)
        self.assertIs(interface.get_data(), batch)
        self.assertEqual(contract["sensor_frames"]["audit_errors"], 1)

    def test_summary_size_is_bounded_for_custom_sensor_ids_and_payload_keys(self):
        batch = {f"sensor_{i}": (i, {f"key_{j}": "secret" for j in range(100)}) for i in range(80)}
        host, interface = self.host([batch])
        contract = {}
        install_sensor_audit(host, contract)
        self.assertIs(interface.get_data(), batch)
        state = contract["sensor_frames"]
        self.assertEqual(len(state["sensors"]), 64)
        self.assertEqual(state["unrecorded_sensor_samples"], 16)
        self.assertEqual(len(state["sensors"]["sensor_0"]["payload"]["keys"]), 16)
        self.assertEqual(state["sensors"]["sensor_0"]["payload"]["key_count"], 100)
        self.assertNotIn("secret", json.dumps(state))

    def test_native_numpy_motion_scalars_and_frame_evidence_preserve_identity(self):
        try:
            import numpy as np
        except ImportError:
            self.skipTest("NumPy is required to verify native scalar envelopes")
        pixels = ArrayMetadata()
        imu = np.array([-.000047825, .001893497, .012830145, 0., 0., 0., 0.], dtype=np.float64)
        speed = {"speed": np.float64(-.104021868)}
        batch = {"CAM_FRONT": (10, pixels), "IMU": (10, imu), "SPEED": (11, speed)}
        host, interface = self.host([batch])
        contract = {"last_carla_frame": 12, "sensor_alignment": {"last_requested_frame": 11}}
        install_sensor_audit(host, contract)
        self.assertIs(interface.get_data(), batch)
        self.assertIs(batch["IMU"][1], imu)
        self.assertIs(batch["SPEED"][1], speed)
        record = contract["sensor_frames"]["startup_motion"][0]
        self.assertEqual((record["batch_index"], record["current_frame"], record["requested_frame"]),
                         (1, 12, 11))
        self.assertEqual(record["samples"]["IMU"]["raw_acceleration_xyz_mps2"], list(imu[:3]))
        self.assertAlmostEqual(record["samples"]["IMU"]["raw_acceleration_magnitude_mps2"],
                               math.hypot(*imu[:3]))
        self.assertEqual(record["samples"]["SPEED"], {"frame": 11, "speed_mps": float(speed["speed"])})
        imu[0] = 999.
        speed["speed"] = 999.
        self.assertNotEqual(record["samples"]["IMU"]["raw_acceleration_xyz_mps2"][0], 999.)
        self.assertNotEqual(record["samples"]["SPEED"]["speed_mps"], 999.)
        json.dumps(contract["sensor_frames"], allow_nan=False)
        self.assertEqual(host.world.mock_calls, [])

    def test_only_first_32_delivered_batches_are_observed_including_unsupported_batches(self):
        class CountingMotion:
            shape = (7,)
            dtype = "float64"
            reads = 0

            def __getitem__(self, index):
                self.reads += 1
                return (0., 0., 9.81)[index]

        imu = CountingMotion()
        batch = {"IMU": (1, imu)}
        delivered = [None, {}] + [batch] * 40
        host, interface = self.host(delivered)
        contract = {}
        install_sensor_audit(host, contract)
        for item in delivered:
            self.assertIs(interface.get_data(), item)
        state = contract["sensor_frames"]
        self.assertEqual(state["batch_count"], 42)
        self.assertEqual(len(state["startup_motion"]), 32)
        self.assertEqual([r["batch_index"] for r in state["startup_motion"]], list(range(1, 33)))
        self.assertEqual(imu.reads, 30 * 3)
        self.assertEqual(state["startup_motion"][:2], [
            {"batch_index": 1, "current_frame": None, "requested_frame": None, "samples": {}},
            {"batch_index": 2, "current_frame": None, "requested_frame": None, "samples": {}}])

    def test_motion_is_collected_despite_unrelated_metadata_error(self):
        class BadMetadata:
            @property
            def shape(self):
                raise RuntimeError("custom metadata")

        batch = {"image": (1, BadMetadata()), "imu": (1, [1., 2., 3., 0., 0., 0., 0.]),
                 "speed": (1, {"speed": -2.})}
        host, interface = self.host([batch])
        contract = {}
        install_sensor_audit(host, contract)
        self.assertIs(interface.get_data(), batch)
        state = contract["sensor_frames"]
        self.assertEqual(state["audit_errors"], 1)
        self.assertEqual(state["startup_motion"][0]["samples"]["speed"]["speed_mps"], -2.)
        self.assertEqual(state["startup_motion"][0]["samples"]["imu"]["raw_acceleration_xyz_mps2"],
                         [1., 2., 3.])

    def test_nonfinite_unsupported_and_malformed_motion_is_skipped_without_affecting_batch(self):
        class BadMotion:
            shape = (7,)

            def __getitem__(self, index):
                raise RuntimeError("unavailable motion")

        imu_cases = [ArrayMetadata(), [0., 0., 9.81], [float("nan")] * 7,
                     [float("inf")] * 7, [1.7e308] * 7, [True] * 7, ["1"] * 7, BadMotion()]
        batches = [{"IMU": (1, imu), "SPEED": (1, {"speed": 1.}),
                    "unknown_imu": (1, [1.] * 7)} for imu in imu_cases]
        batches += [{"SPEED": (1, {"speed": speed})}
                    for speed in (float("nan"), float("inf"), True, "3", 1j)]
        host, interface = self.host(batches)
        contract = {}
        install_sensor_audit(host, contract)
        for batch in batches:
            self.assertIs(interface.get_data(), batch)
        state = contract["sensor_frames"]
        for record in state["startup_motion"][:len(imu_cases)]:
            self.assertEqual(record["samples"], {"SPEED": {"frame": 1, "speed_mps": 1.}})
        for record in state["startup_motion"][len(imu_cases):]:
            self.assertEqual(record["samples"], {})
        self.assertEqual(state["startup_motion_errors"], 1)
        json.dumps(state, allow_nan=False)

    def test_motion_sensor_count_per_batch_is_bounded(self):
        tags = ["imu", "Imu", "iMu", "imU", "IMu", "ImU", "iMU", "IMU", "speed", "SPEED"]
        batch = {tag: (1, [0., 0., 9.81, 0., 0., 0., 0.] if tag.lower() == "imu" else {"speed": 0.})
                 for tag in tags}
        host, interface = self.host([batch])
        contract = {}
        install_sensor_audit(host, contract)
        self.assertIs(interface.get_data(), batch)
        self.assertEqual(len(contract["sensor_frames"]["startup_motion"][0]["samples"]), 8)

    def test_failing_interface_metadata_cannot_bypass_delivered_batch_bound(self):
        batch = {"speed": (1, {"speed": 0.})}

        class CustomInterface:
            @property
            def _opendrive_tag(self):
                raise ValueError("custom interface metadata failed")

            def get_data(self):
                return batch

        interface = CustomInterface()
        host = NS(agent_instance=NS(sensor_interface=interface))
        contract = {}
        install_sensor_audit(host, contract)
        for _ in range(40):
            self.assertIs(interface.get_data(), batch)
        state = contract["sensor_frames"]
        self.assertEqual(state["batch_count"], 40)
        self.assertEqual(state["audit_errors"], 40)
        self.assertEqual(len(state["startup_motion"]), 32)
        self.assertEqual([r["batch_index"] for r in state["startup_motion"]], list(range(1, 33)))


if __name__ == "__main__":
    unittest.main()
