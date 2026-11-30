"""Shared stop-sign mode: configuration, ingress timing, ownership and cleanup."""
import importlib.util
import json
import math
from pathlib import Path
import sys
import tempfile
from types import ModuleType, SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scenic_integration.config import (
    SECURITY_SCENARIOS, load_test_config, resolve_test_parameters, validate_test_modes,
)
from scenic_integration.scenario import ScenarioRuntime


class StopConfigurationTests(unittest.TestCase):
    def test_stop_parameters_are_typed_and_bounded(self):
        stop = resolve_test_parameters()["stop_sign"]
        self.assertEqual(stop, dict(index=0, enabled=True, max_distance_m=90.,
                                    roi_scale=1.7, min_patch_pixels=25,
                                    mode="blue_stop", text="STOP", background_rgb=[180, 0, 0],
                                    text_rgb=[255, 255, 255], font_scale=.22))
        for key, value in (("index", -1), ("index", 1.5), ("index", True),
                           ("enabled", 1), ("enabled", "false"),
                           ("max_distance_m", 0), ("max_distance_m", math.inf),
                           ("roi_scale", 0), ("roi_scale", math.nan),
                           ("min_patch_pixels", 0), ("min_patch_pixels", 2.5)):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                resolve_test_parameters({"stop_sign": {key: value}})

    def test_custom_appearance_survives_json_profile_roundtrip_without_aliasing(self):
        overrides = {"stop_sign": {
            "mode": "custom_text", "text": "安全\nPLEASE WAIT", "background_rgb": (0, 128, 255),
            "text_rgb": [255, 0, 12], "font_scale": .05,
        }}
        resolved = resolve_test_parameters(overrides)
        profile = {"security_scenario": "stop_sign_patch", "test_parameters": resolved}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "custom-sign.json"
            path.write_text(json.dumps(profile), encoding="utf-8")
            loaded = load_test_config(path)
        self.assertEqual(loaded, profile)
        self.assertEqual(loaded["test_parameters"]["stop_sign"]["background_rgb"], [0, 128, 255])
        resolved["stop_sign"]["text_rgb"][0] = 1
        resolved["stop_sign"]["background_rgb"][0] = 2
        self.assertEqual(overrides["stop_sign"]["text_rgb"], [255, 0, 12])
        self.assertEqual(overrides["stop_sign"]["background_rgb"], (0, 128, 255))
        self.assertEqual(loaded["test_parameters"]["stop_sign"]["text_rgb"], [255, 0, 12])
        self.assertEqual(resolve_test_parameters()["stop_sign"]["background_rgb"], [180, 0, 0])

    def test_text_accepts_blank_multiline_and_unicode_without_trimming(self):
        for text in ("", "  ", "\n" * 5, "line\n" * 5 + "end", "🚦" * 240, "Café\nALTO"):
            with self.subTest(text=text):
                resolved = resolve_test_parameters({"stop_sign": {"mode": "custom_text", "text": text}})
                self.assertEqual(resolved["stop_sign"]["text"], text)

    def test_text_rejects_wrong_types_excess_length_lines_and_control_characters(self):
        for text in (None, 12, True, ["STOP"], "x" * 241, "\n" * 6,
                     "STOP\x00", "STOP\t", "STOP\r", "STOP\v", "STOP\f", "STOP\x7f", "STOP\x85"):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "stop_sign.text"):
                resolve_test_parameters({"stop_sign": {"text": text}})

    def test_colors_require_exactly_three_integer_channels(self):
        for key in ("background_rgb", "text_rgb"):
            for value in (None, "red", [1, 2], [1, 2, 3, 4], [-1, 0, 0], [0, 256, 0],
                          [0, 1.0, 2], [0, True, 2], [0, False, 2], [0, math.nan, 2]):
                with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, "stop_sign." + key):
                    resolve_test_parameters({"stop_sign": {key: value}})

    def test_mode_and_font_scale_reject_unknown_or_nonfinite_values(self):
        for mode in ("overlay", "", None, True, "recolor"):
            with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, "stop_sign.mode"):
                resolve_test_parameters({"stop_sign": {"mode": mode}})
        for size in (0, .0499, .5001, math.nan, math.inf, -math.inf, True, ".2", None):
            with self.subTest(size=size), self.assertRaisesRegex(ValueError, "stop_sign.font_scale"):
                resolve_test_parameters({"stop_sign": {"font_scale": size}})
        for size in (.05, .22, .5):
            self.assertEqual(resolve_test_parameters(
                {"stop_sign": {"font_scale": size}})["stop_sign"]["font_scale"], size)

    def test_controller_ownership_rules_allow_only_external_stop_mode(self):
        self.assertIn("stop_sign_patch", SECURITY_SCENARIOS)
        validate_test_modes("none", "stop_sign_patch", "external")
        validate_test_modes("merge", "stop_sign_patch", "pcla")
        for safety, security, controller in (("merge", "stop_sign_patch", "external"),
                                             ("none", "sensor_spoofing", "external"),
                                             ("none", "stop_sign_patch", "autopilot")):
            with self.subTest(safety=safety, security=security, controller=controller), self.assertRaises(ValueError):
                validate_test_modes(safety, security, controller)


@unittest.skipUnless(importlib.util.find_spec("numpy"), "NumPy required for stop-sign frames")
class StopRuntimeTests(unittest.TestCase):
    def make_runtime(self, *, enabled=True, rgb=True, index=0):
        from scenic_integration.stop_sign import StopSignCandidate
        origin = NS(x=0., y=0., z=0.)
        target = NS(x=10., y=0., z=0.)
        transform = NS(location=origin, rotation=NS(roll=0., pitch=0., yaw=0.))
        actor = NS(get_location=lambda: origin, get_transform=lambda: transform)
        candidate = StopSignCandidate(index=index, actor_id="123", route_location=target,
                                     visual_location=target, visual_extent_m=.65, source="fixture",
                                     approach_transform=None, approach_distance_m=35., same_road_distance_m=35.,
                                     road_id=1, route_is_junction=False, visual_id="mesh-123")
        ego = NS(name="ego", carlaActor=actor)
        simulation = NS(currentTime=0, timestep=.1, objects=[ego], destroy=Mock(), carla_world=object())
        config = resolve_test_parameters({"trigger": {"start_s": .2},
            "event": {"duration_s": .2, "repeat_s": .4}, "stop_sign": {"enabled": enabled, "index": index}})
        runtime = ScenarioRuntime(simulation, ego, "none", "stop_sign_patch", config)
        self.addCleanup(runtime.close)
        delivered = []
        interface = NS(update_sensor=lambda tag, data, timestamp: delivered.append((tag, data, timestamp)))
        sensors = [{"id": "front", "type": "sensor.camera.rgb", "fov": 90.}] if rgb else []
        pcla = NS(agent_instance=NS(sensor_interface=interface, sensors=lambda: sensors))
        return runtime, simulation, pcla, interface, delivered, candidate

    def test_scheduled_ingress_adds_board_only_during_active_frames_and_reports_target(self):
        import numpy as np
        runtime, simulation, pcla, interface, delivered, candidate = self.make_runtime()
        original_update = interface.update_sensor
        tap = runtime.bind_pcla(pcla, stop_candidate=candidate)
        self.assertIs(tap, runtime.stop_sign_tap)
        source = np.full((200, 200, 4), [0, 0, 200, 77], dtype=np.uint8)
        for step in range(8):
            simulation.currentTime = step
            runtime.before_step()
            interface.update_sensor("front", source, step + 100)
        self.assertEqual([stamp for _, _, stamp in delivered], list(range(100, 108)))
        changed_steps = [step for step, (_, image, _) in enumerate(delivered) if image is not source]
        self.assertEqual(changed_steps, [2, 3, 6, 7])
        for step in changed_steps:
            image = delivered[step][1]
            self.assertEqual(image[100, 100].tolist(), [0, 0, 200, 77])
            self.assertTrue(np.any(image[..., :3] != source[..., :3]))
            self.assertTrue((image[..., 3] == 77).all())
        self.assertTrue((source[..., 2] == 200).all())
        record = runtime.snapshot()
        self.assertEqual(record["sensor_frames_modified"], 4)
        self.assertEqual(record["stop_sign"]["frames_patched"], 4)
        self.assertGreater(record["stop_sign"]["pixels_patched"], 0)
        self.assertEqual(record["stop_sign"]["target"], dict(x=10., y=0., z=0.))
        self.assertEqual(record["stop_sign"]["candidate_id"], "123")
        simulation.destroy()
        self.assertTrue(runtime.closed)
        self.assertIs(interface.update_sensor, original_update)
        self.assertEqual(runtime.snapshot()["stop_sign"]["frames_patched"], 4)

    def test_native_binding_discovers_configured_candidate_and_applies_settings(self):
        from scenic_integration import stop_sign
        runtime, simulation, pcla, _, _, candidate = self.make_runtime(index=4)
        runtime.config["stop_sign"].update(max_distance_m=50., roi_scale=2., min_patch_pixels=9)
        carla = ModuleType("carla")
        with patch.dict(sys.modules, {"carla": carla}), patch.object(stop_sign, "discover_stop_signs", return_value=[candidate]) as discover:
            tap = runtime.bind_pcla(pcla)
        discover.assert_called_once_with(simulation.carla_world, carla, approach_distance_m=35.0)
        self.assertIs(runtime.stop_candidate, candidate)
        self.assertEqual(tap._args, stop_sign.StopSignPatchSettings(50., 2., 9))

    def test_custom_appearance_is_passed_to_tap_and_recorded_independently(self):
        from scenic_integration import stop_sign

        runtime, _, pcla, _, _, candidate = self.make_runtime()
        appearance = dict(mode="custom_text", text="WAIT\nGO SLOW", background_rgb=[12, 34, 56],
                          text_rgb=[210, 220, 230], font_scale=.31)
        runtime.config = resolve_test_parameters({**runtime.config, "stop_sign": {
            **runtime.config["stop_sign"], **appearance,
        }})
        tap = runtime.bind_pcla(pcla, stop_candidate=candidate)
        self.assertEqual(tap._args, stop_sign.StopSignPatchSettings(
            attack_patch_mode="custom_text", attack_text="WAIT\nGO SLOW",
            attack_background_rgb=(12, 34, 56), attack_text_rgb=(210, 220, 230), attack_font_scale=.31,
        ))
        recorded = runtime.snapshot()["stop_sign"]
        self.assertEqual({key: recorded[key] for key in appearance}, appearance)
        self.assertEqual(json.loads(json.dumps(recorded))["text"], appearance["text"])
        recorded["background_rgb"][0] = 255
        recorded["text_rgb"][0] = 0
        self.assertEqual(runtime.snapshot()["stop_sign"]["background_rgb"], [12, 34, 56])
        self.assertEqual(runtime.config["stop_sign"]["text_rgb"], [210, 220, 230])
        self.assertEqual(tap._args.attack_text_rgb, (210, 220, 230))

    def test_unavailable_candidate_and_missing_rgb_fail_before_installing_hook(self):
        from scenic_integration import stop_sign
        runtime, _, pcla, interface, _, candidate = self.make_runtime(rgb=False)
        original_update = interface.update_sensor
        with patch.dict(sys.modules, {"carla": ModuleType("carla")}), patch.object(stop_sign, "discover_stop_signs", return_value=[]):
            with self.assertRaisesRegex(ValueError, "available indices"):
                runtime.bind_pcla(pcla)
        self.assertIsNone(runtime.stop_sign_tap)
        self.assertIs(interface.update_sensor, original_update)
        with self.assertRaisesRegex(RuntimeError, "RGB camera"):
            runtime.bind_pcla(pcla, stop_candidate=candidate)
        self.assertIs(interface.update_sensor, original_update)

    def test_disabled_baseline_keeps_input_unmodified_and_allows_no_rgb(self):
        import numpy as np
        for rgb in (False, True):
            with self.subTest(rgb=rgb):
                runtime, simulation, pcla, interface, delivered, candidate = self.make_runtime(enabled=False, rgb=rgb)
                runtime.bind_pcla(pcla, stop_candidate=candidate)
                simulation.currentTime = 2
                runtime.before_step()
                source = np.full((20, 20, 4), [0, 0, 200, 77], dtype=np.uint8)
                interface.update_sensor("front", source, 15)
                self.assertIs(delivered[0][1], source)
                self.assertFalse(runtime.active)
                self.assertIsNone(runtime.onset)
                self.assertEqual(runtime.snapshot()["stop_sign"]["frames_patched"], 0)

    def test_double_binding_is_rejected_and_does_not_leak_sensor_wrappers(self):
        runtime, _, pcla, interface, _, candidate = self.make_runtime()
        original_update = interface.update_sensor
        runtime.bind_pcla(pcla, stop_candidate=candidate)
        wrapped_update = interface.update_sensor
        with self.assertRaisesRegex(RuntimeError, "already.*bound"):
            runtime.bind_pcla(pcla, stop_candidate=candidate)
        self.assertIs(interface.update_sensor, wrapped_update)
        runtime.close()
        runtime.close()
        self.assertIs(interface.update_sensor, original_update)
        with self.assertRaisesRegex(RuntimeError, "closed"):
            runtime.bind_pcla(pcla, stop_candidate=candidate)


if __name__ == "__main__":
    unittest.main()
