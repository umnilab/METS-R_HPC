"""Offline dashboard checks for the Alpamayo 2 Edge PCLA adapter."""
import builtins
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from demo.scenic_dashboard import main as dashboard
from demo.scenic_dashboard.support import experiment_runner
from scenic_integration import alpamayo2_edge
from scenic_integration.policy_diagnostics import install_policy_diagnostics
from utils.dashboard import profiling

SELECTOR = "alpamayo2_edge"


def configuration(*, timestep=.05, settings=None, **scenic):
    return dashboard.validate_config({
        "scenic": {"ego_controller": "pcla", "pcla_agent": SELECTOR, "timestep": timestep, **scenic},
        "connection": {"metsr_client_timestep": timestep},
        SELECTOR: settings or {},
    })


class AlpamayoConfigurationTests(unittest.TestCase):
    def test_defaults_and_saved_settings_round_trip(self):
        legacy = dashboard.validate_config({})
        self.assertEqual(legacy[SELECTOR], alpamayo2_edge.DEFAULT_SETTINGS)
        self.assertEqual(legacy[SELECTOR]["warmup_speed_mps"], 0.)
        self.assertEqual(legacy[SELECTOR]["warmup_mode"], "fixed")
        self.assertEqual(legacy[SELECTOR]["steering_mode"], "bearing")
        self.assertEqual(legacy[SELECTOR]["camera_rig"], "standard")
        self.assertEqual(legacy["scenic"]["ego_controller"], "autopilot")
        config = configuration(settings={"endpoint": "https://model.example/v1/",
                                         "request_timeout_s": 45, "inference_interval_s": .3,
                                         "max_speed_mps": 8.5, "steering_mode": "curvature",
                                         "camera_rig": "standard_no_circle",
                                         "warmup_speed_mps": 3., "warmup_mode": "settled"})
        self.assertEqual(config[SELECTOR]["steering_mode"], "curvature")
        self.assertEqual(config[SELECTOR]["camera_rig"], "standard_no_circle")
        self.assertEqual(config[SELECTOR]["warmup_mode"], "settled")
        self.assertEqual(config[SELECTOR]["endpoint"], "https://model.example/v1")
        self.assertEqual(dashboard.validate_config(json.loads(json.dumps(config))), config)
        self.assertEqual(experiment_runner._arguments(config, Path("session")).pcla_agent, SELECTOR)

    def test_invalid_settings_are_rejected_before_launch(self):
        for settings in ({"endpoint": "http://user:secret@model.example/v1"},
                         {"endpoint": "http://model.example/v1?token=secret"},
                         {"endpoint": "file:///tmp/model"}, {"api_key": "secret"},
                         {"request_timeout_s": float("nan")}, {"request_timeout_s": 1801},
                         {"warmup_speed_mps": -1}, {"warmup_speed_mps": 5.1},
                         {"warmup_mode": "other"}, {"warmup_mode": None},
                         {"warmup_duration_s": 1.9}, {"warmup_duration_s": 2.25},
                         {"camera_rig": "unknown"}, {"camera_rig": None},
                         {"num_trajectory_samples": 0}, {"num_trajectory_samples": True},
                         {"num_trajectory_samples": 2}, {"num_trajectory_samples": "6"},
                         {"max_speed_mps": True}, {"max_speed_mps": 0},
                         {"steering_mode": "other"}, {"steering_mode": None},
                         {"inference_interval_s": .15}, {"inference_interval_s": 2.1}):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                configuration(settings=settings)

    def test_requires_exact_history_and_a_supported_attack(self):
        for step in (.025, .05, .1):
            with self.subTest(step=step):
                configuration(timestep=step, security_scenario="adversarial_perception")
        for options in ({"timestep": .04}, {"timestep": .125}, {"length": 2},
                        {"security_scenario": "sensor_spoofing"}):
            with self.subTest(options=options), self.assertRaisesRegex(ValueError, "Alpamayo"):
                configuration(**options)
        # A saved selector left behind when switching to autopilot is inactive.
        configuration(ego_controller="autopilot", timestep=.04, length=2)

    def test_only_moving_settled_warmup_reserves_five_seconds(self):
        moving = {"warmup_mode": "settled", "warmup_speed_mps": 3.}
        with self.assertRaisesRegex(ValueError, "longer than 5 seconds"):
            configuration(length=5, settings=moving)
        configuration(length=6, settings=moving)
        configuration(length=3, settings={"warmup_speed_mps": 3.})
        configuration(length=3, settings={"warmup_mode": "settled"})
        configuration(length=3, settings=moving, ego_controller="autopilot")

    def test_profile_and_diagnostics_capture_the_world_trajectory(self):
        self.assertEqual(profiling._category(
            ("/repo/scenic_integration/alpamayo2_edge.py", 1, "_request")), "PCLA")
        points = [[20 + i * .1, -4] for i in range(64)]
        agent = SimpleNamespace(_trajectory=points, _prediction_time=2.5)
        control = SimpleNamespace(throttle=.2, brake=0., steer=0.)
        host = SimpleNamespace(agent_instance=agent, get_action=lambda: control)
        records = []
        self.addCleanup(install_policy_diagnostics(host, SELECTOR, records.append))
        self.assertIs(host.get_action(), control)
        prediction, = records[0]["predictions"]
        self.assertEqual(prediction["frame"], "carla_world")
        self.assertEqual(prediction["axes"], ["x", "y"])
        self.assertEqual(prediction["prediction_time_s"], 2.5)
        self.assertEqual(prediction["points"], points)
        self.assertFalse(prediction["truncated"])


class AlpamayoWorkerTests(unittest.TestCase):
    def test_preflight_guards_simulator_start_and_restores_settings(self):
        config = configuration(settings={"endpoint": "https://model.example/v1",
                                         "warmup_speed_mps": 3., "warmup_mode": "settled"})
        previous = alpamayo2_edge._settings.get()
        original_import = builtins.__import__

        def stop_at_simulator(name, *args, **kwargs):
            if name == "scenic" or name.startswith("scenic."):
                raise RuntimeError("Simulator startup reached")
            return original_import(name, *args, **kwargs)

        for model, ready in (("wrong-model", True), (alpamayo2_edge.MODEL_ID, False),
                             (alpamayo2_edge.MODEL_ID, True)):
            with self.subTest(model=model, ready=ready), tempfile.TemporaryDirectory() as root:
                for key in ("opendrive_map", "sumo_map"):
                    path = Path(root) / key
                    path.touch()
                    config["connection"][key] = str(path)
                session = Path(root) / "session"
                health = {"model": model, "ready": ready, "dtype": "bfloat16"}

                def check_settings(settings, path, health=health):
                    self.assertEqual(alpamayo2_edge._settings.get(), settings)
                    return health

                with patch.object(alpamayo2_edge, "_request", side_effect=check_settings) as request, \
                        patch("builtins.__import__", side_effect=stop_at_simulator), patch("builtins.print"):
                    self.assertEqual(experiment_runner.run_batch(config, session), 1)
                request.assert_called_once_with(config[SELECTOR], "/health")
                self.assertIs(alpamayo2_edge._settings.get(), previous)
                progress = json.loads((session / "progress.json").read_text())
                self.assertEqual(progress["state"], "failed")
                metadata = session / f"{SELECTOR}.json"
                if model == alpamayo2_edge.MODEL_ID and ready:
                    self.assertIn("Simulator startup reached", progress["message"])
                    saved = json.loads(metadata.read_text())
                    self.assertEqual(saved["model"], model)
                    self.assertEqual(saved["inference_metadata"]["dtype"], "bfloat16")
                else:
                    self.assertIn(alpamayo2_edge.MODEL_ID, progress["message"])
                    self.assertFalse(metadata.exists())


if __name__ == "__main__":
    unittest.main()
