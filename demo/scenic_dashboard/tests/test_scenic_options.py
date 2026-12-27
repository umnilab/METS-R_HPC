"""Launcher validation and saved-media HTTP behavior without simulator dependencies."""
from copy import deepcopy
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo.scenic_dashboard import main as scenic_dashboard


_environment = patch.dict(os.environ)


def setUpModule():
    # The expected defaults assume that no PCLA checkout is configured.
    _environment.start()
    os.environ.pop("PCLA_HOME", None)


def tearDownModule():
    _environment.stop()


class DemoOptionsTests(unittest.TestCase):
    def test_fresh_defaults_select_single_autopilot_run_without_a_camera_attack(self):
        config = scenic_dashboard.validate_config({})
        self.assertEqual(config, scenic_dashboard.default_config())
        self.assertEqual(config["scenic"]["ego_controller"], "autopilot")
        self.assertEqual(config["scenic"]["security_scenario"], "none")
        self.assertFalse(config["experiment"]["paired"])
        self.assertFalse(config["dashboard"]["live_v2x"])

    def test_v2x_selects_each_exact_backend_without_mutating_input(self):
        expected = {"abstract": "abstract_event_profile", "veins": "veins_80211p_phy_mac",
                    "sim5g_uu": "simu5g_cellular_uu", "sim5g_pc5": "simu5g_lte_d2d_pc5"}
        self.assertEqual(scenic_dashboard.V2X_BACKENDS, expected)
        for backend in expected:
            for legacy_flag in (True, False):
                submitted = {"v2x": {"enabled": True, "backend": backend,
                                      "require_simu5g": legacy_flag}}
                original = deepcopy(submitted)
                with self.subTest(backend=backend, legacy=legacy_flag):
                    resolved = scenic_dashboard.validate_config(submitted)
                    self.assertEqual(resolved["v2x"]["backend"], backend)
                    self.assertEqual(scenic_dashboard.validate_config(resolved), resolved)
                    self.assertEqual(submitted, original)

    def test_v2x_backend_default_and_invalid_choices(self):
        for submitted in ({}, {"v2x": {"require_simu5g": False}}):
            self.assertEqual(scenic_dashboard.validate_config(submitted)["v2x"]["backend"], "sim5g_pc5")
        for backend in (None, "", "simu5g", "simu5g_cellular_uu", "any", [], {}, 1, True):
            with self.subTest(backend=backend), self.assertRaisesRegex(ValueError, "v2x.backend"):
                scenic_dashboard.validate_config({"v2x": {"backend": backend}})

    def test_old_config_defaults_and_autopilot_ignores_unused_agent_profile(self):
        config = scenic_dashboard.default_config()
        for key in ("recording", "v2x"):
            del config[key]
        del config["scenic"]["ego_controller"]
        config["scenic"]["pcla_agent"] = "lmdrive"
        original = deepcopy(config)
        resolved = scenic_dashboard.validate_config(config)
        self.assertEqual(config, original)
        self.assertFalse(resolved["recording"]["enabled"])
        self.assertFalse(resolved["v2x"]["enabled"])
        self.assertEqual(resolved["scenic"]["ego_controller"], "autopilot")
        self.assertEqual(resolved["scenic"]["pcla_agent"], "lmdrive")
        resolved = scenic_dashboard.validate_config({
            "scenic": {"ego_controller": "autopilot", "pcla_agent": "lmdrive",
                       "security_scenario": "none", "timestep": .1},
            "connection": {"metsr_client_timestep": .1},
        })
        self.assertEqual(resolved["scenic"]["ego_controller"], "autopilot")

    def test_explicit_saved_agent_and_paired_attack_are_preserved(self):
        submitted = {"scenic": {"ego_controller": "pcla", "pcla_agent": "tfv6_visiononly",
                                "security_scenario": "stop_sign_patch"},
                     "experiment": {"paired": True}}
        config = scenic_dashboard.validate_config(submitted)
        self.assertEqual(config["scenic"]["ego_controller"], "pcla")
        self.assertEqual(config["scenic"]["security_scenario"], "stop_sign_patch")
        self.assertTrue(config["experiment"]["paired"])
        self.assertEqual(scenic_dashboard.validate_config(config), config)

    def test_autopilot_rejects_ineffective_or_unsupported_camera_attacks(self):
        for threat in ("stop_sign_patch", "adversarial_perception", "sensor_spoofing",
                       "adversarial_driving"):
            with self.subTest(threat=threat), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({"scenic": {"ego_controller": "autopilot",
                                                    "security_scenario": threat}})
        scenic_dashboard.validate_config({"scenic": {"ego_controller": "autopilot",
                                           "security_scenario": "traffic_control_spoofing"}})

    def test_v2x_and_recording_validate_before_start(self):
        invalid = [
            {"scenic": {"ego_controller": "unknown"}},
            {"v2x": {"enabled": 1}}, {"v2x": {"require_simu5g": "yes"}},
            {"v2x": {"host": " "}}, {"v2x": {"port": 65536}},
            {"v2x": {"max_vehicles": True}}, {"v2x": {"max_messages": 0}},
            {"v2x": {"every_n_steps": 1.5}}, {"v2x": {"connect_timeout_s": 0}},
            {"v2x": {"request_timeout_s": float("nan")}},
            {"recording": {"enabled": "yes"}}, {"recording": {"fps": 0}},
            {"recording": {"fps": float("inf")}},
            {"recording": {"enabled": True, "fps": 30}},
            {"recording": {"output_dir": None}},
            {"recording": {"output_dir": "bad\x00path"}},
        ]
        for config in invalid:
            with self.subTest(config=config), self.assertRaises(ValueError):
                scenic_dashboard.validate_config(config)
        config = scenic_dashboard.validate_config({"recording": {"enabled": True, "fps": 20,
                                                       "output_dir": "output/scenic_videos"},
                                        "v2x": {"enabled": True}})
        self.assertTrue(Path(config["recording"]["output_dir"]).is_absolute())


class MediaHTTPTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.manager = scenic_dashboard.BatchManager(self.root, {})
        self.session = self.root / "sessions" / "demo"
        self.session.mkdir(parents=True)
        self.video = self.session / "ego camera.avi"
        self.video.write_bytes(b"0123456789")
        self.server = scenic_dashboard.make_server(self.manager)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.close)
        self.url = f"http://127.0.0.1:{self.server.server_port}/sessions/demo/ego%20camera.avi"

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)

    def test_configuration_api_exposes_all_four_backends(self):
        url = f"http://127.0.0.1:{self.server.server_port}/api/config"
        with urlopen(url, timeout=3) as response:
            payload = json.load(response)
        self.assertEqual(payload["v2x_backends"], scenic_dashboard.V2X_BACKENDS)
        self.assertEqual(set(payload["v2x_backends"]), {"abstract", "veins", "sim5g_uu", "sim5g_pc5"})
        self.assertEqual(payload["config"]["v2x"]["backend"], "sim5g_pc5")

    def test_recordings_stream_full_partial_suffix_and_invalid_ranges(self):
        for range_header, code, body, content_range in (
            (None, 200, b"0123456789", None),
            ("bytes=2-5", 206, b"2345", "bytes 2-5/10"),
            ("bytes=8-", 206, b"89", "bytes 8-9/10"),
            ("bytes=-3", 206, b"789", "bytes 7-9/10"),
            ("bytes=0-99", 206, b"0123456789", "bytes 0-9/10"),
            ("bytes=20-", 416, b"", "bytes */10"),
            ("bytes=-0", 416, b"", "bytes */10"),
            ("bytes=1-2,5-6", 416, b"", "bytes */10"),
        ):
            with self.subTest(range=range_header):
                request = Request(self.url, headers={"Range": range_header} if range_header else {})
                try:
                    response = urlopen(request, timeout=3)
                except HTTPError as exc:
                    response = exc
                with response:
                    self.assertEqual(response.status, code)
                    self.assertEqual(response.read(), body)
                    self.assertEqual(response.headers.get("Content-Range"), content_range)

    def test_status_links_only_session_videos_and_exposes_network_samples(self):
        self.manager._session = self.session
        external = self.root / "external.avi"
        external.write_bytes(b"outside")
        rows = [{"run": 1, "phase": "baseline", "recording": {"videos": [
            {"view": "camera", "path": str(self.video), "frames": 20},
            {"view": "birdeye", "path": str(external), "frames": 20},
        ]}}]
        metrics = {"run": 1, "samples": [{"time_s": 1, "arrived_vehicles": 4,
                                            "smoothed_speed_mps": 2.5}]}
        (self.session / "results.json").write_text(json.dumps(rows))
        (self.session / "network_metrics.json").write_text(json.dumps(metrics))
        status = self.manager.status()
        self.assertEqual(status["network_metrics"], metrics)
        self.assertEqual(status["videos"][0]["url"], "/sessions/demo/ego%20camera.avi")
        self.assertIsNone(status["videos"][1]["url"])
        self.assertEqual(status["videos"][1]["path"], str(external))


if __name__ == "__main__":
    unittest.main()
