"""Stop completion uses observed simulation dwell and cannot release model brakes."""
import ast
from collections import deque
import importlib.util
import math
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scenic_integration.tfv6_stop_completion import (
    MODE_ENV, install_tfv6_stop_completion,
)


def box(*, x=2.6, y=0., clazz=3):
    return SimpleNamespace(x=x, y=y, clazz=clazz, w=1.5, h=1.5, yaw=0.,
                           norm=math.hypot(x, y))


class CompletionTests(unittest.TestCase):
    def setUp(self):
        self.config = SimpleNamespace(ego_extent_x=2.45, ego_extent_y=1.06, max_x_meter=64.)
        self.settings = SimpleNamespace(slower_for_stop_sign=True,
                                        slower_for_stop_sign_dist_threshold=1.,
                                        slower_for_stop_sign_cool_down=120,
                                        slower_for_stop_sign_count=40,
                                        slower_for_stop_sign_throttle_threshold=.1)
        self.processor = SimpleNamespace(config=self.config, config_test_time=self.settings,
                                         stop_sign_buffer=deque([box()], maxlen=1),
                                         clear_stop_sign_cool_down=0, slower_stop_sign_count=0)
        self.result = (0., True)
        def native_adjust(ego_speed, current_throttle, current_brake):
            if self.processor.clear_stop_sign_cool_down > 0:
                self.processor.clear_stop_sign_cool_down -= 1
            return self.result
        self.original = Mock(side_effect=native_adjust)
        self.processor.adjust = self.original
        self.host = SimpleNamespace(agent_instance=SimpleNamespace(stop_sign_post_processor=self.processor),
                                    cleanup=Mock(return_value="cleaned"))
        self.cleanup = self.host.cleanup
        self.contract = dict(selector="tfv6_visiononly", fixed_delta_seconds=.05,
                             last_carla_frame=100)

    def install(self):
        restore = install_tfv6_stop_completion(self.host, self.contract, mode="bumper_completion")
        self.addCleanup(restore)
        return restore

    def step(self, frame, *, speed=0., stop_box=True):
        if stop_box is True:
            stop_box = box()
        self.contract["last_carla_frame"] = frame
        if stop_box is None:
            self.processor.stop_sign_buffer.clear()
        else:
            self.processor.stop_sign_buffer.append(stop_box)
        result = self.processor.adjust(speed, 0., 1.)
        self.assertIs(result, self.result)
        return self.contract["stop_completion"]

    def test_completion_requires_one_continuous_simulation_second_and_preserves_control(self):
        self.install()
        for frame in range(100, 120):
            self.assertEqual(self.step(frame)["completed_stops"], 0)
        audit = self.step(120)
        self.assertEqual(audit["completed_stops"], 1)
        self.assertEqual(audit["last_completion"]["carla_frame"], 120)
        self.assertEqual(audit["last_completion"]["dwell_start_frame"], 100)
        self.assertEqual(audit["last_completion"]["dwell_s"], 1.)
        self.assertAlmostEqual(audit["last_completion"]["front_distance_m"], .15)
        self.assertEqual(self.processor.clear_stop_sign_cool_down, 120)
        self.assertEqual(list(self.processor.stop_sign_buffer), [])
        self.assertFalse(audit["releases_model_brake"])
        self.assertFalse(audit["forces_throttle"])
        self.assertEqual(self.original.call_count, 21)
        self.original.assert_called_with(0., 0., 1.)

    def test_duplicate_calls_do_not_advance_dwell(self):
        self.install()
        for _ in range(100):
            audit = self.step(100)
        self.assertEqual(audit["completed_stops"], 0)
        self.assertEqual(audit["current_dwell_s"], 0.)
        self.assertEqual(audit["duplicate_frames"], 99)
        for frame in range(101, 121):
            audit = self.step(frame)
        self.assertEqual(audit["completed_stops"], 1)

    def test_missing_reversed_and_skipped_frames_break_continuous_dwell(self):
        for interrupted_frame, restart in ((None, 200), (109, 110), (113, 114)):
            with self.subTest(frame=interrupted_frame):
                self.setUp()
                self.install()
                for frame in range(100, 111):
                    self.step(frame)
                self.step(interrupted_frame)
                start = restart if interrupted_frame is None else interrupted_frame
                for frame in range(restart, start + 20):
                    self.assertEqual(self.step(frame)["completed_stops"], 0)
                audit = self.step(start + 20)
                self.assertEqual(audit["completed_stops"], 1)
                self.assertEqual(audit["last_completion"]["dwell_start_frame"], start)
                self.assertEqual(audit["discontinuous_frame_resets"], 1)

    def test_movement_or_nonmatching_front_box_prevents_completion(self):
        cases = [dict(speed=.051), dict(speed=-.2), dict(stop_box=box(x=3.0)),
                 dict(stop_box=box(x=2.19)), dict(stop_box=box(y=1.07)),
                 dict(stop_box=box(clazz=0)), dict(stop_box=box(x=float("nan"))),
                 dict(stop_box=None)]
        for options in cases:
            with self.subTest(options=options):
                self.setUp()
                self.install()
                for frame in range(100, 131):
                    audit = self.step(frame, **options)
                self.assertEqual(audit["completed_stops"], 0)
                self.assertEqual(self.processor.clear_stop_sign_cool_down, 0)

    def test_short_stop_then_motion_resets_dwell(self):
        self.install()
        for frame in range(100, 120):
            self.step(frame)
        self.step(120, speed=.2)
        for frame in range(121, 141):
            self.assertEqual(self.step(frame)["completed_stops"], 0)
        self.assertEqual(self.step(141)["completed_stops"], 1)

    def test_completion_does_not_repeat_while_stationary_after_cooldown(self):
        self.install()
        for frame in range(100, 401):
            audit = self.step(frame)
        self.assertEqual(audit["completed_stops"], 1)
        self.assertEqual(self.processor.clear_stop_sign_cool_down, 0)
        self.assertTrue(audit["completion_latched"])
        # Moving alone, or leaving the zone while stationary, cannot rearm.
        self.step(401, speed=.2)
        self.step(402, stop_box=None)
        self.assertTrue(audit["completion_latched"])
        self.step(403, speed=.2, stop_box=None)
        self.assertFalse(audit["completion_latched"])
        for frame in range(404, 425):
            audit = self.step(frame)
        self.assertEqual(audit["completed_stops"], 2)

    def test_cleanup_restores_before_native_cleanup_and_retained_wrappers_are_inert(self):
        restore = self.install()
        adjust = self.processor.adjust
        cleanup = self.host.cleanup
        third_adjust = lambda *args: adjust(*args)
        third_cleanup = lambda *args, **kwargs: cleanup(*args, **kwargs)
        self.processor.adjust = third_adjust
        self.host.cleanup = third_cleanup
        self.assertEqual(self.host.cleanup(destroy_vehicle=False), "cleaned")
        self.assertIs(self.processor.adjust, third_adjust)
        self.assertIs(self.host.cleanup, third_cleanup)
        for frame in range(100, 130):
            self.step(frame)
        self.assertEqual(self.contract["stop_completion"]["completed_stops"], 0)
        self.assertFalse(self.contract["stop_completion"]["active"])
        self.cleanup.assert_called_once_with(destroy_vehicle=False)
        restore()  # Idempotent even with later third-party wrappers.

    def test_native_exception_identity_and_manual_restoration(self):
        restore = self.install()
        failure = ValueError("native error")
        self.original.side_effect = failure
        with self.assertRaises(ValueError) as caught:
            self.step(100)
        self.assertIs(caught.exception, failure)
        restore()
        self.assertIs(self.processor.adjust, self.original)
        self.assertIs(self.host.cleanup, self.cleanup)

    def test_disabled_native_stop_controller_cannot_complete_a_stop(self):
        self.install()
        self.settings.slower_for_stop_sign = False
        for frame in range(100, 131):
            audit = self.step(frame)
        self.assertEqual(audit["completed_stops"], 0)
        self.assertEqual(audit["current_dwell_s"], 0.)

    def test_class_method_shadows_are_removed_before_native_cleanup(self):
        owner = self
        class Processor:
            config = owner.config
            config_test_time = owner.settings
            stop_sign_buffer = deque([box()], maxlen=1)
            clear_stop_sign_cool_down = 0
            slower_stop_sign_count = 0
            def adjust(self, *args):
                return owner.result
        class Host:
            agent_instance = SimpleNamespace(stop_sign_post_processor=Processor())
            def cleanup(self, destroy_vehicle=True):
                owner.assertNotIn("adjust", vars(self.agent_instance.stop_sign_post_processor))
                owner.assertNotIn("cleanup", vars(self))
                return destroy_vehicle
        host = Host()
        restore = install_tfv6_stop_completion(host, self.contract, mode="bumper_completion")
        self.addCleanup(restore)
        self.assertIn("adjust", vars(host.agent_instance.stop_sign_post_processor))
        self.assertFalse(host.cleanup(destroy_vehicle=False))

    def test_native_mode_does_not_wrap_or_require_processor_dependencies(self):
        with patch.dict(os.environ, {MODE_ENV: "native"}, clear=True):
            restore = install_tfv6_stop_completion(SimpleNamespace(), self.contract)
        self.assertEqual(self.contract["stop_completion"]["status"], "native")
        self.assertIs(self.processor.adjust, self.original)
        restore()

    def test_reinstallation_cannot_relabel_active_adapter_as_native(self):
        self.install()
        audit = self.contract["stop_completion"]
        with self.assertRaisesRegex(RuntimeError, "already installed"):
            install_tfv6_stop_completion(self.host, self.contract, mode="native")
        self.assertIs(self.contract["stop_completion"], audit)
        self.assertTrue(audit["active"])

    def test_explicit_mode_overrides_environment_and_unknown_modes_fail(self):
        with patch.dict(os.environ, {MODE_ENV: "bumper_completion"}):
            install_tfv6_stop_completion(self.host, self.contract, mode="native")
            self.assertIs(self.processor.adjust, self.original)
        for mode in ("", "bumper", True):
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                install_tfv6_stop_completion(self.host, self.contract, mode=mode)
        with self.assertRaisesRegex(RuntimeError, "Unsupported"):
            install_tfv6_stop_completion(self.host, dict(self.contract, fixed_delta_seconds=.1),
                                         mode="bumper_completion")


_ROOTS = [Path(value) for value in (os.environ.get("PCLA_HOME"), "D:/git/PCLA", "/mnt/d/git/PCLA") if value]
_NATIVE = next((root / "pcla_agents/transfuserv6/lead/inference/sensor_agent.py" for root in _ROOTS
                if (root / "pcla_agents/transfuserv6/lead/inference/sensor_agent.py").is_file()),
               Path("missing_tfv6_native_source"))


@unittest.skipUnless(_NATIVE.is_file() and importlib.util.find_spec("numpy"),
                     "Installed TFv6 source and NumPy needed")
class InstalledNativeCompletionTests(unittest.TestCase):
    def test_actual_native_adjust_keeps_model_brake_and_moving_brake_unchanged(self):
        import numpy as np
        tree = ast.parse(_NATIVE.read_text(encoding="utf-8"))
        cls = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                   and node.name == "StopSignPostProcessor")
        cls.decorator_list = []
        for node in cls.body:
            if isinstance(node, ast.FunctionDef):
                node.decorator_list = []
        future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
        module = ast.fix_missing_locations(ast.Module(body=[future, cls], type_ignores=[]))
        carla = SimpleNamespace(Location=lambda **kwargs: SimpleNamespace(**kwargs),
                                Vector3D=lambda *args: args,
                                BoundingBox=lambda *args: SimpleNamespace(), Rotation=lambda *args: args)
        namespace = dict(deque=deque, np=np, carla=carla,
                         TransfuserBoundingBoxClass=SimpleNamespace(STOP_SIGN=3))
        exec(compile(module, str(_NATIVE), "exec"), namespace)
        config = SimpleNamespace(ego_extent_x=2.45, ego_extent_y=1.06, max_x_meter=64.)
        settings = SimpleNamespace(slower_for_stop_sign=True, slower_for_stop_sign_dist_threshold=1.,
                                    slower_for_stop_sign_cool_down=120, slower_for_stop_sign_count=40,
                                    slower_for_stop_sign_throttle_threshold=.1)
        boxes = deque([[box()]], maxlen=1)
        processor = namespace["StopSignPostProcessor"](config, settings, boxes)
        native_adjust = processor.adjust
        native_results = []
        def recorded_native(*args):
            result = native_adjust(*args)
            native_results.append(result)
            return result
        processor.adjust = recorded_native
        host = SimpleNamespace(agent_instance=SimpleNamespace(stop_sign_post_processor=processor))
        contract = dict(selector="tfv6_visiononly", fixed_delta_seconds=.05)
        restore = install_tfv6_stop_completion(host, contract, mode="bumper_completion")
        try:
            for frame in range(100, 121):
                contract["last_carla_frame"] = frame
                result = processor.adjust(0., 0., 1.)
                self.assertIs(result, native_results[-1])
                self.assertEqual(result, (0., 1.))
            self.assertEqual(contract["stop_completion"]["completed_stops"], 1)
            self.assertEqual(processor.clear_stop_sign_cool_down, 120)
            # A separate moving encounter remains under native full braking.
            processor.clear_stop_sign_cool_down = 0
            boxes.append([box(x=.5)])
            contract["last_carla_frame"] = 121
            result = processor.adjust(2., .75, 0.)
            self.assertIs(result, native_results[-1])
            self.assertEqual(result, (0., True))
        finally:
            restore()
        self.assertIs(processor.adjust, recorded_native)


if __name__ == "__main__":
    unittest.main()
