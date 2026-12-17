"""Validate observational driving capture and clean baseline presets."""
import json
from pathlib import Path
import unittest

from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support.experiment_runner import _arguments


class DrivingOptionsTests(unittest.TestCase):
    def test_capture_is_opt_in_and_forwarded_to_worker(self):
        self.assertFalse(scenic_dashboard.validate_config({})["diagnostics"]["enabled"])
        config = scenic_dashboard.validate_config({"diagnostics": {"enabled": True, "sample_hz": 4}})
        args = _arguments(config, Path("output/test_diagnostics"))
        self.assertEqual(args.diagnostics, {"enabled": True, "sample_hz": 4})

    def test_invalid_capture_settings_are_rejected(self):
        for options in ({"enabled": "yes"}, {"sample_hz": 0},
                        {"sample_hz": float("nan")}, {"sample_hz": 21}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({"diagnostics": options})

    def test_settled_preset_changes_only_the_alpamayo_handoff(self):
        examples = Path(scenic_dashboard.__file__).parent / "examples"

        def preset(name):
            path = examples / f"pcla_{name}_alpamayo2_edge.json"
            return scenic_dashboard.validate_config(json.loads(path.read_text()))

        expected = preset("baseline")
        expected["alpamayo2_edge"]["warmup_mode"] = "settled"
        self.assertEqual(preset("settled"), expected)

    def test_baselines_select_native_agents_without_attack_or_traffic(self):
        examples = Path(scenic_dashboard.__file__).parent / "examples"
        for selector in ("tfv6_visiononly", "minddrive_3b", "impromptu_vla", "alpamayo2_edge"):
            with self.subTest(selector=selector):
                config = scenic_dashboard.validate_config(json.loads(
                    (examples / f"pcla_baseline_{selector}.json").read_text()))
                scenic = config["scenic"]
                self.assertEqual(scenic["ego_controller"], "pcla")
                self.assertEqual(scenic["pcla_agent"], selector)
                if selector == "alpamayo2_edge":
                    self.assertEqual(config[selector]["warmup_speed_mps"], 3.)
                    self.assertEqual(config[selector]["warmup_mode"], "fixed")
                self.assertFalse(scenic["test_parameters"]["stop_sign"]["enabled"])
                self.assertEqual(scenic["attack_behavior"], "none")
                self.assertEqual(scenic["mobility_demand_rate"], 0)
                self.assertEqual(config["experiment"]["local_commuters"], 0)
                self.assertFalse(config["experiment"]["paired"])
                self.assertTrue(config["diagnostics"]["enabled"])
                self.assertEqual(scenic["timestep"], .05)


if __name__ == "__main__":
    unittest.main()
