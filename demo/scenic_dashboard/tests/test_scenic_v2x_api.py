"""Exercise live V2X controls across HTTP and the worker queue without simulators."""
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner


class LiveV2XOptionsTests(unittest.TestCase):
    def test_defaults_and_saved_options_are_validated(self):
        config = scenic_dashboard.validate_config({})
        self.assertEqual(config["connection"]["viz_url"], "https://umnilab.github.io/METSR_VIS/")
        self.assertEqual(config["v2x"]["traffic_mode"], "ego_neighbors")
        self.assertEqual(config["v2x"]["neighbor_count"], 8)
        for key, value in (("traffic_mode", "invalid"), ("neighbor_count", 0),
                           ("neighbor_count", True), ("radius_m", float("nan")),
                           ("radius_m", 0), ("continuous", 1)):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({"v2x": {key: value}})
        custom = scenic_dashboard.validate_config({"v2x": {"continuous": False, "traffic_mode": "all_pairs"},
                                       "connection": {"viz_url": "http://localhost:8080/"}})
        self.assertFalse(custom["v2x"]["continuous"])
        self.assertEqual(custom["connection"]["viz_url"], "http://localhost:8080/")


class LiveV2XAPITests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.manager = scenic_dashboard.BatchManager(Path(temporary.name), {"v2x": {"enabled": True}})
        self.session = self.manager.output_dir / "sessions" / "test-session"
        self.session.mkdir(parents=True)
        self.manager._session = self.session
        self.manager._process = Mock(returncode=None)
        self.manager._process.poll.return_value = None
        self.live = dict(state="active", run=2, vehicles=[{"vehicle_id": 3}, {"vehicle_id": 4}],
                         events=[], commands=[], counters={})
        self.publish()
        self.server = scenic_dashboard.make_server(self.manager)
        thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 3)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def publish(self):
        scenic_runner._atomic_json(self.session / "v2x_live.json", self.live)

    def post(self, payload=None, token=True):
        body = {"session": self.session.name, "run": 2, "action": "send_once",
                "sender_id": 3, "receiver_id": 4}
        body.update(payload or {})
        headers = {"Content-Type": "application/json"}
        if token:
            headers["X-Scenic-Token"] = self.manager.token
        request = Request(self.url + "/api/v2x", data=json.dumps(body).encode(), headers=headers)
        try:
            response = urlopen(request, timeout=3)
        except HTTPError as exc:
            response = exc
        with response:
            return response.status, json.load(response)

    def test_send_and_toggle_are_queued_in_order_and_consumed_once_by_worker(self):
        code, first = self.post()
        self.assertEqual((code, first["status"]), (200, "queued"))
        code, second = self.post({"action": "set_continuous", "enabled": False})
        self.assertEqual(code, 200)
        collector = Mock()
        scenic_runner._consume_v2x_commands(collector, self.session)
        commands = [call.args[0] for call in collector.queue_command.call_args_list]
        self.assertEqual([item["command_id"] for item in commands],
                         [first["command_id"], second["command_id"]])
        self.assertEqual((commands[0]["sender_id"], commands[0]["receiver_id"]), (3, 4))
        self.assertFalse(commands[1]["enabled"])
        self.assertEqual(commands[0]["run"], 2)
        scenic_runner._consume_v2x_commands(collector, self.session)
        self.assertEqual(collector.queue_command.call_count, 2)

    def test_rejects_stale_or_invalid_controls_and_missing_token(self):
        self.assertEqual(self.post(token=False)[0], 403)
        for payload, expected in (({"session": "previous"}, 409), ({"run": 1}, 409),
                                   ({"run": True}, 409), ({"receiver_id": 99}, 400),
                                   ({"receiver_id": 3}, 400), ({"sender_id": True}, 400),
                                   ({"action": "other"}, 400),
                                   ({"action": "set_continuous", "enabled": "yes"}, 400)):
            with self.subTest(payload=payload):
                self.assertEqual(self.post(payload)[0], expected)
        self.live["state"] = "finished"
        self.publish()
        self.assertEqual(self.post()[0], 409)
        self.live["state"] = "active"
        self.publish()
        (self.session / "cancel.requested").touch()
        self.assertEqual(self.post()[0], 409)
        self.assertFalse((self.session / "v2x_commands").exists())

    def test_queue_is_bounded_and_status_exposes_safe_log_download(self):
        directory = self.session / "v2x_commands"
        directory.mkdir()
        for index in range(64):
            (directory / f"{index}.json").write_text("{}")
        self.assertEqual(self.post()[0], 409)
        log = self.session / "v2x" / "trial.jsonl"
        log.parent.mkdir()
        log.write_text('{"type":"tick"}\n')
        self.live["log_path"] = str(log)
        self.publish()
        with urlopen(self.url + "/api/status", timeout=3) as response:
            snapshot = json.load(response)
        self.assertEqual(snapshot["v2x"]["log_url"], "/sessions/test-session/v2x/trial.jsonl")
        self.assertEqual(snapshot["v2x"]["run"], 2)
        self.live["log_path"] = str(self.manager.output_dir / "outside.jsonl")
        self.publish()
        self.assertIsNone(self.manager.status()["v2x"]["log_url"])

    def test_request_queued_during_trial_shutdown_is_reported_as_unexecuted(self):
        _, accepted = self.post()
        queued = self.manager.status()["v2x"]["commands"][-1]
        self.assertEqual(queued["status"], "queued")
        self.live["state"] = "finished"
        self.publish()
        rejected = self.manager.status()["v2x"]["commands"][-1]
        self.assertEqual(rejected["command_id"], accepted["command_id"])
        self.assertEqual(rejected["status"], "rejected")
        self.assertIn("before this command could execute", rejected["message"])


if __name__ == "__main__":
    unittest.main()
