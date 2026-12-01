"""Model settings and early worker failure must not initialize simulators."""
import builtins
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scenic_integration import impromptu_vla
from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from utils.dashboard import profiling as scenic_profiling


class ImpromptuConfigurationTests(unittest.TestCase):
    def test_saved_config_roundtrip_and_legacy_defaults(self):
        legacy = scenic_dashboard.validate_config({})
        self.assertEqual(legacy["impromptu_vla"], impromptu_vla.DEFAULT_SETTINGS)
        self.assertEqual(legacy["impromptu_vla"]["cruise_speed_mps"], 5.0)
        configured = scenic_dashboard.validate_config({
            "scenic": {"ego_controller": "pcla", "pcla_agent": "impromptu_vla"},
            "impromptu_vla": {"endpoint": "https://model.example/v1/", "max_new_tokens": 1024,
                              "cruise_speed_mps": 7.5, "max_speed_mps": 4.0},
        })
        self.assertEqual(configured["impromptu_vla"]["endpoint"], "https://model.example/v1")
        self.assertEqual(configured["impromptu_vla"]["cruise_speed_mps"], 7.5)
        self.assertEqual(configured["impromptu_vla"]["max_speed_mps"], 4.0)
        self.assertEqual(scenic_dashboard.validate_config(json.loads(json.dumps(configured))), configured)
        self.assertEqual(scenic_dashboard.default_config()["impromptu_vla"], impromptu_vla.DEFAULT_SETTINGS)

    def test_invalid_or_unsafe_settings_are_rejected_before_launch(self):
        for options in ({"endpoint": "http://user:secret@localhost/v1"},
                        {"endpoint": "http://localhost/v1?token=secret"},
                        {"endpoint": "file:///tmp/model"}, {"api_key": "secret"},
                        {"model": ""}, {"max_new_tokens": 2049},
                        {"request_timeout_s": float("nan")}, {"inference_interval_s": 0}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({"impromptu_vla": options})

    def test_inference_interval_cannot_be_faster_than_simulation(self):
        with self.assertRaisesRegex(ValueError, "at least the simulation timestep"):
            scenic_dashboard.validate_config({"scenic": {"ego_controller": "pcla", "pcla_agent": "impromptu_vla", "timestep": .1},
                                   "connection": {"metsr_client_timestep": .1},
                                   "impromptu_vla": {"inference_interval_s": .05}})

    def test_profile_attributes_model_http_wait_to_agent_runtime(self):
        self.assertEqual(scenic_profiling._category(
            ("/repo/scenic_integration/impromptu_vla.py", 100, "_request")), "PCLA")


class ImpromptuWorkerTests(unittest.TestCase):
    def test_preflight_failure_precedes_scenic_import_and_restores_settings(self):
        with tempfile.TemporaryDirectory() as directory:
            config = scenic_dashboard.default_config()
            config["scenic"]["ego_controller"] = "pcla"
            config["scenic"]["pcla_agent"] = "impromptu_vla"
            for key in ("opendrive_map", "sumo_map"):
                path = Path(directory) / key
                path.touch()
                config["connection"][key] = str(path)
            session = Path(directory) / "session"
            initial = impromptu_vla._settings.get()
            original_import = builtins.__import__
            imports = []

            def guarded_import(name, *args, **kwargs):
                if name == "scenic" or name.startswith("scenic."):
                    imports.append(name)
                    raise AssertionError("Scenic must not load before model readiness")
                return original_import(name, *args, **kwargs)

            with patch.object(impromptu_vla, "preflight", side_effect=RuntimeError("Model unavailable")), \
                    patch("builtins.__import__", side_effect=guarded_import), patch("builtins.print"):
                self.assertEqual(scenic_runner.run_batch(config, session), 1)
            self.assertEqual(imports, [])
            self.assertIs(impromptu_vla._settings.get(), initial)
            progress = json.loads((session / "progress.json").read_text())
            self.assertEqual(progress["state"], "failed")
            self.assertIn("Model unavailable", progress["message"])
            self.assertFalse((session / "connection.json").exists())


if __name__ == "__main__":
    unittest.main()
