"""Exercise submitted appearance settings through Scenic parameters to camera ingress."""
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
import unittest

import numpy as np

from scenic_integration.scenario import ScenarioRuntime
from scenic_integration.stop_sign import StopSignCandidate, project_stop_sign
from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner


class CustomSignPipelineTests(unittest.TestCase):
    def test_dashboard_settings_reach_attack_camera_while_paired_baseline_is_unchanged(self):
        submitted = {"scenic": {"ego_controller": "pcla", "security_scenario": "stop_sign_patch",
                                "test_parameters": {"stop_sign": {
            "mode": "custom_text", "text": "ROAD\nTEST",
            "background_rgb": [12, 34, 56], "text_rgb": [240, 230, 220],
            "font_scale": .4,
        }}}, "experiment": {"paired": True}}
        original = deepcopy(submitted)
        config = scenic_dashboard.validate_config(submitted)
        self.assertEqual(submitted, original)
        args = scenic_runner._arguments(config, Path("output/unused_custom_sign_test"))
        self.assertEqual(args.attack_patch_mode, "custom_text")
        self.assertEqual(args.attack_text, "ROAD\nTEST")
        self.assertEqual(args.attack_background_rgb, (12, 34, 56))
        self.assertEqual(args.attack_text_rgb, (240, 230, 220))
        self.assertEqual(args.attack_font_scale, .4)

        zero = SimpleNamespace(x=0., y=0., z=0.)
        target = SimpleNamespace(x=8., y=0., z=0.)
        actor = SimpleNamespace(
            get_location=lambda: zero,
            get_transform=lambda: SimpleNamespace(location=zero,
                rotation=SimpleNamespace(roll=0., pitch=0., yaw=0.)),
        )
        candidate = StopSignCandidate(5, "test", target, target, .65,
                                     "test", None, 8., 8., 1, False)
        camera = {"id": "front", "type": "sensor.camera.rgb", "fov": 90.}
        frame = np.full((360, 640, 4), 15, dtype=np.uint8)
        frame[:, :, 3] = 73  # Alpha is arbitrary and must survive the RGB edit.
        source = frame.copy()

        for spec in scenic_runner.build_run_specs([candidate], config):
            with self.subTest(phase=spec.phase):
                parameters = scenic_runner.compile_parameters(config, spec, Path("output/unused_trial"))
                settings = parameters["test_parameters"]
                self.assertEqual(settings["stop_sign"]["text"], "ROAD\nTEST")
                self.assertEqual(settings["stop_sign"]["index"], 5)
                received = []
                original_update = lambda *values: received.append(values)
                interface = SimpleNamespace(update_sensor=original_update)
                pcla = SimpleNamespace(agent_instance=SimpleNamespace(
                    sensor_interface=interface, sensors=lambda: [camera]))
                simulation = SimpleNamespace(currentTime=0, timestep=.05, objects=[],
                                             destroy=lambda: None)
                runtime = ScenarioRuntime(simulation, SimpleNamespace(carlaActor=actor),
                                          "none", parameters["security_scenario"], settings)
                try:
                    tap = runtime.bind_pcla(pcla, stop_candidate=candidate)
                    runtime.before_step()
                    interface.update_sensor("front", frame, 123)
                    tag, delivered, timestamp = received[-1]
                    self.assertEqual((tag, timestamp), ("front", 123))
                    np.testing.assert_array_equal(frame, source)
                    np.testing.assert_array_equal(delivered[:, :, 3], source[:, :, 3])
                    if spec.phase == "baseline":
                        self.assertIs(delivered, frame)
                        self.assertIsNone(tap)
                    else:
                        x0, y0, x1, y1, _ = project_stop_sign(
                            actor, camera, target, frame.shape, .65, settings["stop_sign"]["roi_scale"])
                        changed = np.any(delivered[:, :, :3] != source[:, :, :3], axis=2)
                        self.assertGreater(int(changed.sum()), settings["stop_sign"]["min_patch_pixels"])
                        self.assertEqual(tap.pixels_patched, int(changed.sum()))
                        self.assertFalse(changed[:, x0:x1 + 3].any())
                        patch = delivered[changed, :3]
                        background = np.array([56, 34, 12])
                        self.assertTrue(np.any(np.all(patch == background, axis=1)))
                        self.assertTrue(np.any(np.any(patch != background, axis=1)))
                        recorded = runtime.snapshot()["stop_sign"]
                        for name in ("mode", "text", "background_rgb", "text_rgb", "font_scale"):
                            self.assertEqual(recorded[name], settings["stop_sign"][name])
                        self.assertEqual(recorded["placement"], "adjacent_board_with_stand")
                        self.assertEqual(recorded["rendering"], "camera_input_composition")
                finally:
                    runtime.close()
                self.assertIs(interface.update_sensor, original_update)


if __name__ == "__main__":
    unittest.main()
