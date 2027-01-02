"""Panel control and profiling artifact HTTP contracts, without simulators."""
import json
import contextlib
import importlib.util
import io
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo.scenic_dashboard import main as scenic_dashboard


class PanelAPITests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.manager = scenic_dashboard.BatchManager(Path(temporary.name), {})
        self.session = self.manager.output_dir / "sessions" / "current"
        self.session.mkdir(parents=True)
        self.manager._session = self.session
        self.manager._process = Mock(returncode=None)
        self.manager._process.poll.return_value = None
        self.server = scenic_dashboard.make_server(self.manager)
        thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 3)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def post(self, panels, *, session_id="current", token=True):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["X-Scenic-Token"] = self.manager.token
        request = Request(self.url + "/api/panels", headers=headers, data=json.dumps(
            {"session_id": session_id, "panels": panels}).encode())
        try:
            response = urlopen(request, timeout=3)
        except HTTPError as exc:
            response = exc
        with response:
            return response.status, json.load(response)

    def test_panel_changes_are_authenticated_validated_and_session_scoped(self):
        closed = dict.fromkeys(scenic_dashboard.DASHBOARD_PANEL_KEYS, False)
        self.assertEqual(self.post(closed, token=False)[0], 403)
        self.assertEqual(self.post(closed, session_id="old-session")[0], 409)
        for invalid in ({}, {**closed, "unexpected": True}, {**closed, "live_v2x": 0}):
            self.assertEqual(self.post(invalid)[0], 400)
        self.assertFalse((self.session / "dashboard_panels.json").exists())
        self.assertEqual(self.post(closed), (200, {"panels": closed}))
        self.assertEqual(json.loads((self.session / "dashboard_panels.json").read_text()), closed)
        self.assertFalse((self.session / "dashboard_panels.tmp").exists())
        self.assertEqual(self.manager.status()["panels"], closed)

    def test_no_visuals_rejects_enabling_live_panels(self):
        self.manager.config["performance"]["live_visuals"] = False
        self.post(dict.fromkeys(scenic_dashboard.DASHBOARD_PANEL_KEYS, False))
        self.assertEqual(self.post(dict.fromkeys(scenic_dashboard.DASHBOARD_PANEL_KEYS, True))[0], 400)
        snapshot = self.manager.status()
        self.assertFalse(snapshot["live_visuals"])
        self.assertFalse(any(snapshot["panels"].values()))
        self.assertIsNone(snapshot["analysis_url"])

    def test_closed_panels_skip_server_data_reads_and_resume_on_reopen(self):
        (self.session / "network_metrics.json").write_text('{"samples": [{"time_s": 1}]}')
        (self.session / "v2x_live.json").write_text('{"state": "active", "run": 1}')
        (self.session / "analysis").mkdir()
        (self.session / "analysis/index.html").write_text("<html></html>")
        self.post(dict.fromkeys(scenic_dashboard.DASHBOARD_PANEL_KEYS, False))
        with patch.object(scenic_dashboard, "_read_json", wraps=scenic_dashboard._read_json) as read:
            snapshot = self.manager.status()
        names = {call.args[0].name for call in read.call_args_list}
        self.assertFalse({"network_metrics.json", "v2x_live.json"} & names)
        for key in ("network_metrics", "v2x", "analysis_url"):
            self.assertIsNone(snapshot[key])
        with self.assertRaisesRegex(RuntimeError, "Expand Live V2X"):
            self.manager.v2x_command({"session": "current", "run": 1, "action": "send_once"})
        self.post(dict.fromkeys(scenic_dashboard.DASHBOARD_PANEL_KEYS, True))
        snapshot = self.manager.status()
        self.assertEqual(snapshot["network_metrics"]["samples"][0]["time_s"], 1)
        self.assertEqual(snapshot["v2x"]["run"], 1)
        self.assertEqual(snapshot["analysis_url"], "/sessions/current/analysis/index.html")

    def test_profile_links_are_only_published_for_existing_session_artifacts(self):
        self.manager.config["profiling"]["enabled"] = True
        folder = self.session / "profiling"
        folder.mkdir()
        (folder / "status.json").write_text(json.dumps(
            {"status": "complete", "engine": "pyinstrument", "report_url": "https://untrusted.invalid/report",
             "stats_url": "https://untrusted.invalid/session", "text_url": "https://untrusted.invalid/text"}))
        self.assertIsNone(self.manager.status()["profiling"]["report_url"])
        self.assertIsNone(self.manager.status()["profiling"]["stats_url"])
        self.assertIsNone(self.manager.status()["profiling"]["text_url"])
        for filename in ("report.html", "profile.pyisession", "report.txt", "summary.json"):
            (folder / filename).write_text("fixture")
        profile = self.manager.status()["profiling"]
        self.assertEqual(profile["status"], "complete")
        self.assertEqual(profile["stats_format"], "pyisession")
        for key, filename in (("report_url", "report.html"), ("stats_url", "profile.pyisession"),
                              ("text_url", "report.txt"), ("summary_url", "summary.json")):
            self.assertEqual(profile[key], "/sessions/current/profiling/" + filename)

    def test_historical_cprofile_download_retains_its_original_format(self):
        self.manager.config["profiling"]["enabled"] = True
        folder = self.session / "profiling"
        folder.mkdir()
        (folder / "status.json").write_text('{"status":"completed","engine":"pytest-profiling"}')
        (folder / "combined.prof").write_bytes(b"legacy fixture")
        profile = self.manager.status()["profiling"]
        self.assertEqual(profile["stats_format"], "pstats")
        with urlopen(self.url + profile["stats_url"], timeout=3) as response:
            self.assertEqual(response.read(), b"legacy fixture")

    @unittest.skipUnless(importlib.util.find_spec("pyinstrument"),
                         "Optional Pyinstrument dependency is required")
    def test_worker_cli_profiles_once_and_exposes_readable_artifacts(self):
        config = scenic_dashboard.validate_config({"profiling": {"enabled": True}})
        config_path = self.session / "config.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        self.manager.config = config
        output = io.StringIO()
        def run(*args):
            time.sleep(.03)
            return 0

        with patch("metsr.demo.scenic_dashboard.support.experiment_runner.run_batch", side_effect=run) as batch:
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
                result = scenic_dashboard.main(["--worker", str(config_path)])
        self.assertEqual(result, 0, output.getvalue())
        batch.assert_called_once_with(config, self.session.resolve())
        from pyinstrument.session import Session
        saved = Session.load(str(self.session / "profiling/profile.pyisession"))
        self.assertGreater(saved.sample_count, 0)
        self.assertFalse((self.session / "profiling/combined.prof").exists())
        self.manager._process.poll.return_value = 0
        self.manager._process.returncode = 0
        profile = self.manager.status()["profiling"]
        self.assertEqual(profile["status"], "completed")
        with urlopen(self.url + profile["summary_url"], timeout=3) as response:
            summary = json.load(response)
        self.assertEqual(summary["engine"], "pyinstrument")
        self.assertEqual(summary["batch_exit_code"], 0)
        self.assertTrue({"METS-R", "PCLA", "Scenic", "CARLA", "Dashboard"}.issubset(
            row["name"] for row in summary["categories"]))
        for key in ("report_url", "stats_url", "text_url"):
            with urlopen(self.url + profile[key], timeout=3) as response:
                self.assertGreater(len(response.read()), 0)


class PanelConfigurationTests(unittest.TestCase):
    def test_traffic_panels_default_on_and_v2x_and_profiling_are_opt_in(self):
        config = scenic_dashboard.validate_config({})
        self.assertEqual(config["dashboard"], {
            "live_analysis": True, "network_traffic": True, "live_v2x": False})
        self.assertFalse(config["profiling"]["enabled"])
        for group, key in [("dashboard", key) for key in scenic_dashboard.DASHBOARD_PANEL_KEYS] + [("profiling", "enabled")]:
            for value in (0, 1, "true", None):
                with self.subTest(group=group, key=key, value=value), self.assertRaises(ValueError):
                    scenic_dashboard.validate_config({group: {key: value}})

    def test_v2x_initial_panel_tracks_configuration_and_preserves_explicit_collapse(self):
        self.assertTrue(scenic_dashboard.validate_config({"v2x": {"enabled": True}})["dashboard"]["live_v2x"])
        for enabled in (False, True):
            config = scenic_dashboard.validate_config({"v2x": {"enabled": enabled},
                                            "dashboard": {"live_v2x": False}})
            self.assertFalse(config["dashboard"]["live_v2x"])
        config = scenic_dashboard.validate_config({"v2x": {"enabled": False},
                                        "dashboard": {"live_v2x": True}})
        self.assertFalse(config["dashboard"]["live_v2x"])
        self.assertEqual(scenic_dashboard.validate_config(config), config)

    def test_start_writes_initial_controls_before_launch_and_resets_previous_preferences(self):
        with tempfile.TemporaryDirectory() as directory:
            manager = scenic_dashboard.BatchManager(Path(directory), {})
            process = Mock(returncode=None)
            process.poll.return_value = None
            closed = dict.fromkeys(scenic_dashboard.DASHBOARD_PANEL_KEYS, False)

            def launch(command, **kwargs):
                config_path = Path(command[command.index("--worker") + 1])
                self.assertEqual(json.loads((config_path.parent / "dashboard_panels.json").read_text()), closed)
                return process

            with patch.object(scenic_dashboard.subprocess, "Popen", side_effect=launch):
                state = manager.start({"dashboard": closed})
            self.assertEqual(state["panels"], closed)
            manager.set_panels({"session_id": state["session_id"],
                                "panels": dict.fromkeys(scenic_dashboard.DASHBOARD_PANEL_KEYS, True)})
            config = json.loads((manager._session / "config.json").read_text())
            self.assertEqual(config["dashboard"], closed)  # Initial experiment settings stay immutable.
            process.poll.return_value = 0
            next_process = Mock(returncode=None)
            next_process.poll.return_value = None
            with patch.object(scenic_dashboard.subprocess, "Popen", return_value=next_process):
                next_state = manager.start({})
            self.assertEqual(next_state["panels"], scenic_dashboard.default_config()["dashboard"])


if __name__ == "__main__":
    unittest.main()
