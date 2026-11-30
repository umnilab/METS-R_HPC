"""Observation alignment preserves payloads and the simulator owner's clock."""
import ast
import os
from pathlib import Path
from queue import Empty, Queue
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch

from scenic_integration.agent_sensor_sync import (
    SensorAlignmentError, install_sensor_alignment,
)


def camera(tick=0):
    return NS(type_id="sensor.camera.rgb", attributes={"sensor_tick": str(tick)})


class Interface:
    def __init__(self, sensors=None):
        self._sensors_objects = sensors if sensors is not None else {"rgb": camera(), "speed": NS(_reading_frequency=20)}
        self._new_data_buffers = Queue()
        self._data_buffers = {}
        self._opendrive_tag = None
        self._queue_timeout = .01

    def get_data(self):
        return {"native": True}


def host(interface=None):
    return NS(agent_instance=NS(sensor_interface=interface or Interface()),
              world=NS(tick=Mock(side_effect=AssertionError("extra world tick")),
                       get_snapshot=Mock(side_effect=AssertionError("extra snapshot"))),
              cleanup=Mock(return_value="cleaned"))


def contract(frame=42):
    return {"fixed_delta_seconds": .05, "last_carla_frame": frame}


class SensorAlignmentTests(unittest.TestCase):
    def setUp(self):
        self.environment = patch.dict(os.environ, {"METSR_SENSOR_ALIGNMENT": "frame_aligned"})
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def test_warmup_stale_complete_batch_is_discarded_and_payloads_are_identical(self):
        pcla, report = host(), contract()
        interface = pcla.agent_instance.sensor_interface
        interface._data_buffers = {"rgb": (41, object()), "speed": (41, object())}
        rgb, speed = object(), {"speed": 7.5}
        interface._new_data_buffers.put(("speed", 42, speed))
        interface._new_data_buffers.put(("rgb", 42, rgb))
        restore = install_sensor_alignment(pcla, report)
        result = interface.get_data()
        self.assertEqual({tag: value[0] for tag, value in result.items()}, {"rgb": 42, "speed": 42})
        self.assertIs(result["rgb"][1], rgb)
        self.assertIs(result["speed"][1], speed)
        self.assertEqual(report["sensor_alignment"]["stale_samples_discarded"], 2)
        self.assertEqual(interface._data_buffers, {})
        pcla.world.tick.assert_not_called()
        pcla.world.get_snapshot.assert_not_called()
        restore()

    def test_future_sample_never_substitutes_for_current_and_is_retained(self):
        pcla, report = host(), contract()
        interface = pcla.agent_instance.sensor_interface
        future, current = object(), object()
        for item in (("rgb", 43, future), ("speed", 42, object()), ("rgb", 42, current)):
            interface._new_data_buffers.put(item)
        restore = install_sensor_alignment(pcla, report)
        self.assertIs(interface.get_data()["rgb"][1], current)
        report["last_carla_frame"] = 43
        interface._new_data_buffers.put(("speed", 43, object()))
        self.assertIs(interface.get_data()["rgb"][1], future)
        restore()

    def test_missing_current_frame_has_whole_batch_timeout(self):
        pcla, report = host(), contract()
        interface = pcla.agent_instance.sensor_interface
        interface._new_data_buffers.put(("rgb", 43, object()))
        interface._new_data_buffers.put(("speed", 42, object()))
        restore = install_sensor_alignment(pcla, report)
        with self.assertRaisesRegex(SensorAlignmentError, "frame 42.*rgb"):
            interface.get_data()
        self.assertEqual(report["sensor_alignment"]["timeout_count"], 1)
        self.assertLess(report["sensor_alignment"]["max_wait_s"], .5)
        restore()

    def test_duplicate_flood_does_not_extend_batch_deadline(self):
        pcla, report = host(), contract()
        interface = pcla.agent_instance.sensor_interface
        interface._new_data_buffers = NS(get=Mock(return_value=("rgb", 42, object())),
                                         get_nowait=Mock(side_effect=Empty), put=Mock())
        restore = install_sensor_alignment(pcla, report, timeout_s=1)
        with patch("scenic_integration.agent_sensor_sync.time.monotonic",
                   side_effect=[0, .1, .3, .5, .7, .9, 1.1, 1.2]):
            with self.assertRaisesRegex(SensorAlignmentError, "Timed out.*speed"):
                interface.get_data()
        self.assertEqual(report["sensor_alignment"]["timeout_count"], 1)
        self.assertLessEqual(interface._new_data_buffers.get.call_count, 3)
        restore()

    def test_slow_sensor_has_explicit_bounded_age_without_retimestamping(self):
        interface = Interface({"rgb": camera(), "slow": camera(.1)})
        pcla, report = host(interface), contract()
        slow = object()
        interface._new_data_buffers.put(("slow", 41, slow))
        interface._new_data_buffers.put(("rgb", 42, object()))
        restore = install_sensor_alignment(pcla, report)
        self.assertEqual(interface.get_data()["slow"], (41, slow))
        self.assertEqual(report["sensor_alignment"]["sensor_modes"]["slow"],
                         {"mode": "bounded_age", "period_s": .1, "max_age_frames": 1})
        report["last_carla_frame"] = 43
        interface._new_data_buffers.put(("rgb", 43, object()))
        with self.assertRaisesRegex(SensorAlignmentError, "slow"):
            interface.get_data()
        restore()

    def test_static_map_is_optional_cached_and_not_retimestamped(self):
        interface = Interface({"rgb": camera(), "map": NS(_reading_frequency=1)})
        interface._opendrive_tag = "map"
        pcla, report = host(interface), contract()
        interface._new_data_buffers.put(("rgb", 42, object()))
        restore = install_sensor_alignment(pcla, report)
        self.assertNotIn("map", interface.get_data())
        opendrive = {"opendrive": "original map"}
        interface._new_data_buffers.put(("map", 40, opendrive))
        report["last_carla_frame"] = 43
        interface._new_data_buffers.put(("rgb", 43, object()))
        self.assertEqual(interface.get_data()["map"], (40, opendrive))
        report["last_carla_frame"] = 44
        interface._new_data_buffers.put(("rgb", 44, object()))
        self.assertIs(interface.get_data()["map"][1], opendrive)
        restore()

    def test_native_ab_switch_leaves_methods_and_queue_untouched(self):
        pcla, report = host(), contract()
        interface = pcla.agent_instance.sensor_interface
        original = interface.get_data
        cleanup = pcla.cleanup
        interface._data_buffers = {"rgb": (41, object())}
        with patch.dict(os.environ, {"METSR_SENSOR_ALIGNMENT": "native_pcla"}):
            restore = install_sensor_alignment(pcla, report)
        self.assertEqual(interface.get_data, original)
        self.assertIs(pcla.cleanup, cleanup)
        self.assertEqual(interface._data_buffers["rgb"][0], 41)
        self.assertEqual(report["sensor_alignment"]["status"], "disabled")
        restore()

    def test_unknown_sensor_rate_fails_before_mutation(self):
        interface = Interface({"unknown": NS(type_id="sensor.other.collision", attributes={})})
        pcla = host(interface)
        original = interface.get_data
        with self.assertRaisesRegex(SensorAlignmentError, "explicit profile"):
            install_sensor_alignment(pcla, contract())
        self.assertEqual(interface.get_data, original)

    def test_native_host_interface_or_clock_cannot_silently_disable_alignment(self):
        for interface, report, reason in (
                (NS(get_data=Mock()), contract(), "unsupported_sensor_interface"),
                (Interface(), {}, "unavailable_clock")):
            report["provider_tick"] = "refreshed_before_action"
            original = interface.get_data
            with self.assertRaisesRegex(SensorAlignmentError, reason):
                install_sensor_alignment(host(interface), report)
            self.assertEqual(report["sensor_alignment"]["status"], "failed")
            self.assertEqual(interface.get_data, original)

        report = {}
        install_sensor_alignment(host(NS(get_data=Mock())), report)
        self.assertEqual(report["sensor_alignment"]["status"], "unavailable")

    def test_cleanup_restores_once_and_preserves_native_exception(self):
        pcla, report = host(), contract()
        interface = pcla.agent_instance.sensor_interface
        failure = RuntimeError("native cleanup failed")
        original_cleanup = pcla.cleanup
        original_cleanup.side_effect = failure
        restore = install_sensor_alignment(pcla, report)
        with self.assertRaises(RuntimeError) as raised:
            pcla.cleanup(destroy_vehicle=False)
        self.assertIs(raised.exception, failure)
        original_cleanup.assert_called_once_with(destroy_vehicle=False)
        self.assertIs(pcla.cleanup, original_cleanup)
        self.assertNotIn("get_data", vars(interface))
        self.assertEqual(interface.get_data(), {"native": True})
        restore()

    def test_restore_respects_later_wrappers_and_releases_future_payloads(self):
        pcla, report = host(), contract()
        interface = pcla.agent_instance.sensor_interface
        restore = install_sensor_alignment(pcla, report)
        aligned = interface.get_data
        interface.get_data = lambda: aligned()
        future = object()
        for item in (("rgb", 42, object()), ("speed", 42, object()), ("rgb", 43, future)):
            interface._new_data_buffers.put(item)
        interface.get_data()
        restore()
        self.assertEqual(interface.get_data(), {"native": True})
        self.assertEqual(interface._new_data_buffers.get_nowait(), ("rgb", 43, future))
        self.assertTrue(interface._new_data_buffers.empty())

    def test_future_history_is_bounded(self):
        pcla, report = host(), contract()
        interface = pcla.agent_instance.sensor_interface
        for frame in range(43, 48):
            interface._new_data_buffers.put(("rgb", frame, object()))
        restore = install_sensor_alignment(pcla, report)
        with self.assertRaisesRegex(SensorAlignmentError, "too many future frames"):
            interface.get_data()
        restore()

    def test_clock_must_be_known_and_may_not_move_backwards(self):
        pcla = host()
        report = {}
        install_sensor_alignment(pcla, report)
        self.assertEqual(report["sensor_alignment"]["reason"], "unavailable_clock")
        report = contract()
        restore = install_sensor_alignment(pcla, report)
        interface = pcla.agent_instance.sensor_interface
        for tag in ("rgb", "speed"):
            interface._new_data_buffers.put((tag, 42, object()))
        interface.get_data()
        report["last_carla_frame"] = 41
        with self.assertRaisesRegex(SensorAlignmentError, "backwards"):
            interface.get_data()
        restore()


class InstalledPclaAlignmentTests(unittest.TestCase):
    def test_actual_interface_warmup_and_queue_are_aligned_without_native_edits(self):
        roots = [Path(p) for p in (os.environ.get("PCLA_HOME"), "D:/git/PCLA", "/mnt/d/git/PCLA") if p]
        source = next((r / "leaderboard_codes/sensor_interface.py" for r in roots
                       if (r / "leaderboard_codes/sensor_interface.py").is_file()), None)
        if source is None:
            self.skipTest("Installed PCLA source unavailable")
        tree = ast.parse(source.read_text(encoding="utf-8"))
        keep = {"SensorInterface", "SensorConfigurationInvalid", "SensorReceivedNoData"}
        tree.body = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name in keep]
        import time
        namespace = dict(Queue=Queue, Empty=Empty, time=time, GameTime=NS(get_frame=lambda: 42))
        exec(compile(tree, str(source), "exec"), namespace)
        interface = namespace["SensorInterface"]()
        interface.register_sensor("rgb", "sensor.camera.rgb", camera())
        interface.register_sensor("speed", "sensor.speedometer", NS(_reading_frequency=20))
        interface.update_sensor("rgb", object(), 41)
        interface.update_sensor("speed", object(), 41)
        self.assertTrue(interface.wait_for_data(.01))
        rgb, speed = object(), {"speed": 3.}
        interface.update_sensor("rgb", rgb, 42)
        interface.update_sensor("speed", speed, 42)
        pcla, report = host(interface), contract()
        restore = install_sensor_alignment(pcla, report, enabled=True)
        result = interface.get_data()
        self.assertEqual(result, {"rgb": (42, rgb), "speed": (42, speed)})
        restore()


if __name__ == "__main__":
    unittest.main()
