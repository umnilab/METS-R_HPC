"""The dashboard's web server, tested over HTTP against a fake simulator."""

import http.client
import io
import json
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request
import zipfile

import metsr
from metsr import experiments
from metsr.dashboard import server
from metsr.errors import LaunchError
from metsr.tests.fake_server import ROAD, FakeSimulator
from metsr.tests.test_simulation import FakeCase
from metsr.v2x import read_trace

QUICK = {"config": "four-zone", "settings": {"traffic": {"vehicles": 3}}, "seed": 7, "horizon_s": 20, "record_s": 1}


class PageClient:
    """Does what the page does: it polls with the token and sends commands."""

    def __init__(self, dashboard, name="page"):
        self.dashboard, self.name = dashboard, name
        self.positions, self.feeds, self.seen, self.numbers = {}, {}, -1, 0

    def request(self, path, body=None, **headers):
        """Return the status, body and headers of one request."""
        data = body if body is None or isinstance(body, bytes) else json.dumps(body).encode()
        request = urllib.request.Request(f"http://127.0.0.1:{self.dashboard.port}{path}", data=data,
                                         headers={"X-METSR-Token": self.dashboard.token, **headers})
        try:
            with urllib.request.urlopen(request, timeout=15) as reply:
                return reply.status, reply.read(), reply.headers
        except urllib.error.HTTPError as error:
            with error:
                return error.code, error.read(), error.headers

    def json(self, path, body=None, status=200):
        code, content, _ = self.request(path, body)
        if code != status:
            raise AssertionError(f"{path} answered {code} instead of {status}: {content[:500]}")
        return json.loads(content)

    def poll(self, key, *panels, wait=False):
        reply = self.json("/api/poll", {"client": self.name, "key": key, "panels": panels, "seen": self.seen if wait else -1,
                                        "positions": self.positions})
        self.seen = reply["version"]
        for name, feed in reply.get("feeds", {}).items():
            self.feeds.setdefault(name, []).extend(feed["items"])
            self.positions[name] = feed["next"]
        return reply["run"]

    def wait(self, key, condition, *panels, timeout=60):
        """Poll until ``condition(run)`` holds."""
        deadline = time.monotonic() + timeout
        while not condition(run := self.poll(key, *panels)):
            if time.monotonic() > deadline:
                raise AssertionError(f"Still waiting: {json.dumps(run)[:600]}")
            time.sleep(0.02)
        return run

    def command(self, run, action, status=200, **fields):
        self.numbers += 1
        return self.json(f"/api/runs/{run['key']}/commands", {
            "action": action, "run_id": run.get("run_id"), "epoch": run.get("epoch"),
            "command_id": f"{self.name}-{self.numbers}", **fields}, status)

    def metrics(self, run, column):
        """Return ``[tick, value]`` pairs of the current epoch."""
        names = run["columns"]
        return [[row[names.index("tick")], row[names.index(column)]] for row in self.feeds.get("metrics", [])
                if row[names.index("epoch")] == run["epoch"]]


class DashboardCase(FakeCase):
    def setUp(self):
        super().setUp()
        self.dashboard = metsr.Dashboard(output_dir=self.folder / "runs")
        self.addCleanup(self.dashboard.close)
        self.page = PageClient(self.dashboard)

    def start(self, page=None, **changes):
        """Start a run from the form and return it once it moves."""
        page = page or self.page
        key = page.json("/api/experiments", {**QUICK, **changes})["key"]
        return page.wait(key, lambda run: run["state"] != "starting" and "tick" in run)


class AccessTest(DashboardCase):
    def test_the_page_needs_no_simulator_and_no_other_host(self):
        status, body, headers = self.page.request("/")
        self.assertEqual(status, 200)
        self.assertIn(self.dashboard.token.encode(), body)
        self.assertIn("default-src 'self'", headers["Content-Security-Policy"])
        for name in ("app.js", "radio.js", "charts.js", "app.css", "theme.css"):
            with self.subTest(name):
                self.assertIn(f"/static/{name}".encode(), body)
                text = self.page.request(f"/static/{name}")[1].decode().replace("http://www.w3.org/2000/svg", "")
                self.assertNotRegex(text, r"https?://")
        for asset, mime in (("logo.png", "image/png"), ("network.svg", "image/svg+xml")):
            status, data, headers = self.page.request(f"/static/{asset}")
            self.assertEqual(status, 200)
            self.assertEqual(headers.get_content_type(), mime)
            self.assertTrue(data)
        catalog = self.page.json("/api/catalog")
        self.assertIn("four-zone", [item["name"] for item in catalog["scenarios"] if item["available"]])
        self.assertIn("TaxiDispatch-v0", [item["id"] for item in catalog["tasks"]])
        self.assertEqual({item["name"]: item["ready"] for item in catalog["radio"]}["builtin"], True)
        self.assertEqual(self.page.json("/api/runs")["runs"], [])

    def test_an_occupied_port_is_explained(self):
        with self.assertRaisesRegex(LaunchError, f"cannot use 127.0.0.1:{self.dashboard.port}.*Choose another port"):
            metsr.Dashboard(port=self.dashboard.port)

    def test_other_hosts_and_old_pages_are_refused(self):
        self.assertEqual(self.page.request("/", Host="evil.example")[0], 403)
        self.assertEqual(self.page.request("/api/catalog", Host=f"evil.example:{self.dashboard.port}")[0], 403)
        self.assertEqual(self.page.request("/", Host=f"localhost:{self.dashboard.port}")[0], 200)
        status, body, _ = self.page.request("/api/poll", {}, **{"X-METSR-Token": "old"})
        self.assertEqual(status, 403)
        self.assertIn("Reload it", json.loads(body)["error"])

    def test_a_shared_dashboard_asks_for_its_token(self):
        self.dashboard.host = "0.0.0.0"  # As if it had been opened for the network.
        self.assertIn(f"?token={self.dashboard.token}", self.dashboard.url)
        self.assertEqual(self.page.request("/", **{"X-METSR-Token": ""})[0], 403)
        self.assertEqual(self.page.request("/?token=wrong", **{"X-METSR-Token": ""})[0], 403)
        status, _, headers = self.page.request(f"/?token={self.dashboard.token}", **{"X-METSR-Token": ""})
        self.assertEqual(status, 200)
        cookie = headers["Set-Cookie"]
        self.assertIn("HttpOnly", cookie)
        self.assertEqual(self.page.request("/api/catalog", Cookie=cookie.split(";")[0], **{"X-METSR-Token": ""})[0], 200)

    def raw(self, path, method="GET", body=b"", length=None):
        """Send a path as it is. Libraries would clean it up first."""
        connection = http.client.HTTPConnection("127.0.0.1", self.dashboard.port, timeout=10)
        self.addCleanup(connection.close)
        connection.putrequest(method, path, skip_accept_encoding=True)
        connection.putheader("X-METSR-Token", self.dashboard.token)
        connection.putheader("Content-Length", str(len(body) if length is None else length))
        connection.endheaders(body)
        reply = connection.getresponse()
        return reply.status, reply.read()

    def test_only_published_files_are_served(self):
        self.simulators()
        run = self.start(horizon_s=2)
        self.page.wait(run["key"], lambda item: item["state"] == "completed")
        folder = Path(run["run_dir"])
        (folder / "secret.txt").write_text("secret")
        (folder / "logs").mkdir(exist_ok=True)
        (folder / "logs" / "mets_r.log").write_text("log")
        self.assertEqual(json.loads(self.raw(f"/runs/{run['run_id']}/run.json")[1])["run_id"], run["run_id"])
        self.assertEqual(self.raw(f"/runs/{run['run_id']}/metrics.csv")[0], 200)
        for path in ("/static/../server.py", "/static/%2e%2e/server.py", "/static/..%2f..%2ferrors.py", "/static/..%5cserver.py",
                     "/viewer/../app.js/../../server.py", "/viewer/C:/Windows/win.ini", f"/runs/{run['run_id']}/secret.txt",
                     f"/runs/{run['run_id']}/logs/mets_r.log", f"/runs/{run['run_id']}/radio/../secret.txt",
                     f"/runs/{run['run_id']}/radio%5c..%5csecret.txt", f"/runs/{run['run_id']}/config.json/../secret.txt",
                     f"/runs/{run['run_id']}/trajectory_output/../../../../secret.txt", "/runs/unknown/run.json",
                     "/maps/nowhere/map.json", "/maps/four-zone/passwd", "/api/unknown", "//etc/passwd"):
            with self.subTest(path):
                self.assertEqual(self.raw(path)[0], 404)

    def test_bad_requests_get_a_reason(self):
        for body, words in ((b"{", "not valid JSON"), (b"[]", "JSON object")):
            status, reply = self.raw("/api/check", "POST", body)
            self.assertEqual(status, 400)
            self.assertIn(words, json.loads(reply)["error"])
        self.assertEqual(self.raw("/api/check", "POST", b"", length=server._JSON_LIMIT + 1)[0], 413)
        self.assertEqual(self.raw("/api/uploads?name=a.zip", "POST", b"", length=server._UPLOAD_LIMIT + 1)[0], 413)
        self.assertEqual(self.page.request("/api/nothing", {})[0], 404)
        self.assertIn("not open", self.page.json("/api/runs/r99/commands", {"action": "stop"}, 404)["error"])
        self.assertIn("no recorded run", self.page.json("/api/replays", {"run": "../../x"}, 404)["error"])

    def test_large_files_can_be_read_in_parts(self):
        whole = self.page.request("/static/app.js")[1]
        for wanted, part in (("bytes=0-9", whole[:10]), ("bytes=10-", whole[10:]), ("bytes=-5", whole[-5:])):
            with self.subTest(wanted):
                status, body, headers = self.page.request("/static/app.js", Range=wanted)
                self.assertEqual((status, body), (206, part))
                self.assertTrue(headers["Content-Range"].endswith(f"/{len(whole)}"))
        self.assertEqual(self.page.request("/static/app.js", Range=f"bytes={len(whole)}-")[0], 416)


class MapUploadTest(DashboardCase):
    def upload(self, name, content, status=200):
        reply = self.page.json(f"/api/uploads?name={name}", content, status)
        return reply.get("id") or reply["error"]

    def roads(self, *features):
        return json.dumps({"type": "FeatureCollection", "features": [
            {"type": "Feature", "properties": {"id": name}, "geometry": {"type": "LineString", "coordinates": line}}
            for name, line in features]}).encode()

    def test_a_geojson_file_becomes_a_map(self):
        file = self.upload("my%20town.geojson", self.roads(("a", [[8.0, 50.0], [8.001, 50.0]]), ("b", [[8.001, 50.0], [8.001, 50.001]])))
        item = self.page.json("/api/maps", {"file": file, "name": "upload-test"})
        self.assertEqual((item["name"], item["network"]), ("upload-test", False))
        self.assertIn("upload-test", [entry["name"] for entry in self.page.json("/api/catalog")["maps"]])
        roads = self.page.json("/maps/upload-test/roads.geojson")
        self.assertEqual([feature["properties"]["id"] for feature in roads["features"]], ["a", "b"])
        status, preview, headers = self.page.request("/api/maps/upload-test/preview")
        self.assertEqual((status, headers["Content-Type"]), (200, "text/html; charset=utf-8"))
        self.assertIn(b"upload-test", preview)
        with self.subTest("a map for display cannot be simulated"):
            self.assertRegex(self.page.json("/api/check", {**QUICK, "config": "upload-test"}, 400)["error"], "network")
        with self.subTest("the opening view"):
            view = {"file": file, "name": "upload-view", "center": [8.0005, 50.0], "zoom": 15.5}
            self.page.json("/api/maps", view)
            self.assertEqual([self.page.json("/maps/upload-view/map.json")["view"][key] for key in ("center", "zoom")], [[8.0005, 50.0], 15.5])
            for wrong in ({"center": [500, 50]}, {"center": [8]}, {"zoom": 99}):
                self.assertRegex(self.page.json("/api/maps", {**view, "name": "bad", **wrong}, 400)["error"], next(iter(wrong)))
        with self.subTest("the same version is kept unless it is replaced on purpose"):
            again = {"file": self.upload("other.geojson", self.roads(("c", [[8.0, 50.0], [8.1, 50.0]]))), "name": "upload-test"}
            self.assertIn("replace", self.page.json("/api/maps", again, 400)["error"])
            self.page.json("/api/maps", {**again, "replace": True})

    def test_unusable_files_are_refused(self):
        self.assertIn("not a map file", self.upload("run.exe", b"MZ", 400))
        self.assertIn("not a map file", self.upload("..%2f..%2fpasswd", b"x", 400))
        self.assertIn("gone", self.page.json("/api/maps", {"file": "0" * 16}, 400)["error"])
        self.assertIn("gone", self.page.json("/api/maps", {"file": "../../.."}, 400)["error"])
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.writestr("../../escaped.json", "{}")
        for name, content in (("broken.geojson", b"{"), ("empty.geojson", b'{"type": "FeatureCollection", "features": []}'),
                              ("escape.zip", archive.getvalue()), ("fake.zip", b"PK"), ("text.xml", b"<nothing/>")):
            with self.subTest(name):
                self.assertTrue(self.page.json("/api/maps", {"file": self.upload(name, content), "name": "bad"}, 400)["error"])
        self.assertFalse(list(self.folder.rglob("escaped.json")))
        self.assertNotIn("bad", [entry["name"] for entry in self.page.json("/api/catalog")["maps"]])


class FormTest(DashboardCase):
    def effective(self, run_dir):
        """Return the settings that a run really used, without the port."""
        settings = json.loads((Path(run_dir) / "config.json").read_text(encoding="utf-8"))
        return {name: value for name, value in settings.items() if name not in ("metsr_port", "experiment")}

    def test_page_json_and_python_give_the_same_run(self):
        started = self.simulators()
        request = {**QUICK, "horizon_s": 4, "settings": {"traffic": {"vehicles": 3, "trips_per_hour": 1800}, "n_threads": 2},
                   "v2x": {"backend": "builtin", "radius_m": 200}}
        run = self.start(**request)
        self.page.wait(run["key"], lambda item: item["state"] == "completed")
        folders = [run["run_dir"]]

        exported = self.page.json("/api/export", request)
        self.assertEqual(exported["experiment"]["v2x"], {"backend": "builtin", "radius_m": 200})
        path = self.folder / "experiment.json"
        path.write_text(json.dumps(exported), encoding="utf-8")
        folders.append(experiments.Experiment.load(path).run(output_dir=self.folder / "json")["run_dir"])

        script = self.page.json("/api/check", request)["python"]
        launch = metsr.launch

        def record(*arguments, **options):
            session = launch(*arguments, output_dir=self.folder / "python", **options)
            folders.append(session.run_dir)
            return session
        with mock.patch.object(metsr, "launch", record):
            exec(compile(script, "experiment.py", "exec"), {"print": lambda *_: None})

        # The downloads of a finished run say the same.
        self.assertEqual(self.page.json(f"/api/runs/{run['key']}/config.json"), exported)
        self.assertEqual(self.page.request(f"/api/runs/{run['key']}/experiment.py")[1].decode(), script)
        self.assertEqual(len(folders), 3)
        for other in folders[1:]:
            self.assertEqual(self.effective(other), self.effective(folders[0]))
            for file in ("metrics.csv", "map.json"):
                self.assertEqual((Path(other) / file).read_text(), (Path(folders[0]) / file).read_text())
        requests = [[message for message in simulator.requests if message["messageType"] in ("generateTripsByRoad", "step", "addZone")]
                    for simulator in started]
        self.assertGreater(len(requests[0]), 10)
        self.assertEqual(requests[1:], requests[:1] * 2)

    def test_an_exported_file_can_be_loaded_again(self):
        for request in (QUICK, {**QUICK, "record_s": None}, {"config": "intersection", "task": "TrafficSignal-v0", "horizon_s": 60,
                                                             "policy": "longest-queue", "seed": 3, "settings": {"n_threads": 1}}):
            with self.subTest(task=request.get("task"), record=request.get("record_s", 1)):
                exported = self.page.json("/api/export", request)
                again = self.page.json("/api/export", {"config": exported})
                self.assertEqual(again, exported)
        self.assertIsNone(self.page.json("/api/export", {**QUICK, "record_s": None})["experiment"]["record_s"])
        plain = {name: value for name, value in self.page.json("/api/export", QUICK).items() if name != "experiment"}
        self.assertEqual(self.page.json("/api/export", {"config": plain, "seed": 11})["experiment"]["seed"], 11)

    def test_mistakes_are_explained(self):
        cases = {
            "four-zoo": {"config": "four-zoo"}, "Choose a scenario": {"config": ""}, "whole number of .* ticks": {"horizon_s": 0.33},
            "horizon_s": {"horizon_s": -1}, "seed": {"seed": 1.5}, "record_s": {"record_s": 0}, "negative": {"settings": {"traffic": {"taxis": -1}}},
            "trafic": {"settings": {"trafic": {}}}, "TrafficSignal-v0": {"task": "TrafficSignal-v0"}, "policy": {"policy": "greedy"},
            "radio backend": {"v2x": {"backend": "wifi"}}, "both host= and port=": {"v2x": {"backend": "veins", "port": 9099}},
            "V2X has no option 'colour'": {"v2x": {"backend": "builtin", "colour": 1}},
            "unknown setting cars": {"settings": {"traffic": {"cars": 1}}},
        }
        for words, change in cases.items():
            for path in ("/api/check", "/api/experiments"):
                with self.subTest(change, path=path):
                    self.assertRegex(self.page.json(path, {**QUICK, **change}, 400)["error"], words)
        self.assertFalse(self.dashboard.monitors, "a refused form must not leave a run behind")


class RunTest(DashboardCase):
    def test_values_match_the_simulator(self):
        """Three vehicles drive 10 m/s from tick 0 on."""
        started = self.simulators()
        run = self.start(horizon_s=10)
        run = self.page.wait(run["key"], lambda item: item["state"] == "completed")
        self.assertEqual((run["tick"], run["time_s"], run["seed"], run["scenario"]), (50, 10.0, 7, "four-zone"))
        self.assertEqual(self.page.metrics(run, "vehicles"), [[tick, 3] for tick in range(0, 51, 5)])
        self.assertEqual(self.page.metrics(run, "mean_speed_mps"), [[tick, 10.0] for tick in range(0, 51, 5)])
        self.assertEqual(run["map"]["name"], "Grid4x4")
        self.assertTrue(started[0].ended)
        self.assertEqual(started[0].handles.stopped, 1)
        with self.subTest("a page that opens now sees the whole run"):
            late = PageClient(self.dashboard, "late")
            self.assertEqual(late.metrics(late.poll(run["key"]), "vehicles"), self.page.metrics(run, "vehicles"))
        with self.subTest("the finished run can be removed from the page"):
            self.assertIn("removed", self.page.json(f"/api/runs/{run['key']}/remove", {}))
            self.assertEqual(self.page.json("/api/runs")["runs"][0]["run_id"], run["run_id"])


class ControlTest(DashboardCase):
    def test_pause_step_resume_and_reset(self):
        started = self.simulators(tick_s=0.002)
        run = self.start(horizon_s=200)
        self.page.command(run, "pause")
        run = self.page.wait(run["key"], lambda item: item["state"] == "paused")
        tick = run["tick"]
        time.sleep(0.3)
        self.assertEqual(self.page.poll(run["key"])["tick"], tick, "time moved during a pause")
        self.assertEqual(started[0].tick, tick)

        self.page.command(run, "step", ticks=7)
        run = self.page.wait(run["key"], lambda item: item["commands"][0]["status"] == "applied")
        self.assertEqual((run["tick"], started[0].tick, run["commands"][0]["tick"]), (tick + 7,) * 3)
        with self.subTest("a double click sends one command"):
            for _ in range(2):
                self.page.json(f"/api/runs/{run['key']}/commands", {"action": "step", "ticks": 5, "run_id": run["run_id"],
                                                                   "epoch": run["epoch"], "command_id": "same"})
            self.page.wait(run["key"], lambda item: item["commands"][0]["status"] == "applied")
            time.sleep(0.1)
            self.assertEqual(started[0].tick, tick + 12)
        with self.subTest("impossible commands are refused"):
            self.assertIn("positive number of ticks", self.page.command(run, "step", 409, ticks=0)["error"])
            self.assertIn("another run", self.page.command({**run, "run_id": "other"}, "resume", 409)["error"])
            self.assertIn("Unknown command", self.page.command(run, "explode", 409)["error"])

        before = run
        self.page.command(run, "reset")
        run = self.page.wait(run["key"], lambda item: item["epoch"] == 1)
        self.assertEqual((run["tick"], run["state"]), (0, "paused"))
        self.assertIn("reset after this command", self.page.command(before, "step", 409, ticks=1)["error"])
        self.page.command(run, "step", ticks=5)
        run = self.page.wait(run["key"], lambda item: item["tick"] == 5 and item["commands"][0]["status"] == "applied")
        self.assertEqual(self.page.metrics(run, "vehicles"), [[0, 3], [5, 3]])  # The same demand starts over.

        self.page.command(run, "resume")
        self.page.wait(run["key"], lambda item: item["tick"] > 20)
        self.page.command(run, "stop")
        run = self.page.wait(run["key"], lambda item: item["state"] == "stopped")
        self.assertEqual(json.loads((Path(run["run_dir"]) / "run.json").read_text(encoding="utf-8"))["status"], "stopped")
        self.assertIn("has stopped", self.page.command(run, "resume", 409)["error"])
        self.assertEqual(started[0].handles.stopped, 1)

    def test_two_pages_control_one_run(self):
        self.simulators(tick_s=0.002)
        other = PageClient(self.dashboard, "other")
        run = self.start(horizon_s=200)
        self.page.command(run, "pause")
        self.assertEqual(other.wait(run["key"], lambda item: item["state"] == "paused")["tick"],
                         self.page.wait(run["key"], lambda item: item["state"] == "paused")["tick"])
        other.command(run, "step", ticks=3)
        self.page.command(run, "step", ticks=4)
        ticks = {page.wait(run["key"], lambda item: all(command["status"] == "applied" for command in item["commands"]))["tick"]
                 for page in (self.page, other)}
        self.assertEqual(len(ticks), 1)
        other.command(run, "stop")
        self.page.wait(run["key"], lambda item: item["state"] == "stopped")

    def test_the_speed_limit_holds(self):
        self.simulators()
        run = self.start(horizon_s=2000, record_s=None)
        self.page.command(run, "speed", speed=20)
        run = self.page.wait(run["key"], lambda item: item["speed"] == 20)
        first, start = run["tick"], time.monotonic()
        time.sleep(1.5)
        moved, elapsed = (self.page.poll(run["key"])["tick"] - first) * run["step_s"], time.monotonic() - start
        self.assertAlmostEqual(moved / elapsed, 20, delta=4)
        self.page.command(run, "stop")


class DisplayTest(DashboardCase):
    def test_folded_panels_stop_display_work_but_not_the_recording(self):
        started = self.simulators(tick_s=0.002)
        counts = {}
        for panels in ((), ("map", "traffic")):
            run = self.start(horizon_s=60)
            self.page.poll(run["key"], *panels)
            self.page.wait(run["key"], lambda item: item["tick"] > 50, *panels)
            simulator = started[-1]
            begin, first = len(simulator.requests), simulator.tick
            self.page.wait(run["key"], lambda item: item["tick"] >= first + 150, *panels)
            window, ticks = simulator.requests[begin:], simulator.tick - first
            counts[panels] = {kind: sum(item["messageType"] == kind for item in window) / ticks
                              for kind in ("onRoadVehicles", "stepStatus")}
            self.page.command(run, "stop")
            self.page.wait(run["key"], lambda item: item["state"] == "stopped")
            rows = (Path(run["run_dir"]) / "metrics.csv").read_text().splitlines()
            self.assertEqual([int(row.split(",")[1]) for row in rows[1:20]], list(range(0, 95, 5)))
        self.assertEqual(counts[()]["onRoadVehicles"], 0)
        self.assertAlmostEqual(counts[()]["stepStatus"], 1 / 5, delta=0.03)
        self.assertGreaterEqual(counts["map", "traffic"]["stepStatus"], 1 / 5 - 0.03)

    def test_a_request_that_the_page_gave_up_can_arrive_late(self):
        """A tab that moves to the background drops its pending request and sends one without panels."""
        self.simulators()
        with self.launch(dashboard=self.dashboard):
            key = next(iter(self.dashboard.monitors))
            for turn, panels, expected in ((1, ["map"], {"map"}), (3, [], set()), (2, ["map", "traffic"], set()), (4, ["traffic"], {"traffic"})):
                self.page.json("/api/poll", {"client": "tab", "turn": turn, "key": key, "panels": panels, "seen": -1})
                self.assertEqual(self.dashboard.open_panels(key), expected)

    def test_a_page_that_stops_reading_does_not_hold_up_the_run(self):
        self.simulators(tick_s=0.001)
        run = self.start(horizon_s=100)
        stuck = [socket.create_connection(("127.0.0.1", self.dashboard.port)) for _ in range(3)]
        for connection in stuck:
            self.addCleanup(connection.close)
            connection.sendall(b"GET /viewer/index.js HTTP/1.1\r\nHost: localhost\r\n\r\n" * 5)  # The answers are never read.
        half = socket.create_connection(("127.0.0.1", self.dashboard.port))
        self.addCleanup(half.close)
        half.sendall(b"POST /api/poll HTTP/1.1\r\nHost: localhost\r\nContent-Length: 500\r\n\r\n{")
        self.page.wait(run["key"], lambda item: item["state"] == "completed", "map")

    @mock.patch("metsr.dashboard.server._POLL_S", 60.0)
    def test_waiting_pages_wake_up_for_news(self):
        self.simulators(tick_s=0.002)
        run = self.start(horizon_s=100)
        self.page.command(run, "pause")
        self.page.wait(run["key"], lambda item: item["state"] == "paused")
        self.page.command(run, "stop")
        while self.page.poll(run["key"], wait=True)["state"] != "stopped":  # Without news it would run into the limit of a request.
            pass


class EndTest(DashboardCase):
    def test_a_lost_simulator_is_reported(self):
        self.simulators(close_at_tick=30)
        run = self.start(horizon_s=100)
        run = self.page.wait(run["key"], lambda item: item["state"] == "failed")
        self.assertTrue(run["error"])
        self.assertIn("The run failed", self.page.feeds["events"][-1]["text"])
        recorded = self.page.json("/api/runs")["runs"][0]
        self.assertEqual(recorded["status"], "failed")

    def test_a_simulator_that_does_not_start_is_reported(self):
        with mock.patch("metsr.simulation._start_server", side_effect=RuntimeError("no Docker here")):
            key = self.page.json("/api/experiments", QUICK)["key"]
            run = self.page.wait(key, lambda item: item["state"] == "failed")
        self.assertIn("no Docker here", run["error"])

    def test_closing_the_dashboard_stops_its_runs(self):
        started = self.simulators(tick_s=0.002)
        run = self.start(horizon_s=1000)
        waiting = threading.Thread(target=lambda: self.page.poll(run["key"], wait=True), daemon=True)
        waiting.start()
        self.dashboard.close()
        self.dashboard.close()
        self.assertEqual(started[0].handles.stopped, 1)
        self.assertEqual(json.loads((Path(run["run_dir"]) / "run.json").read_text(encoding="utf-8"))["status"], "stopped")
        with self.assertRaises(OSError):
            socket.create_connection(("127.0.0.1", self.dashboard.port), timeout=1)

    def test_a_run_can_be_stopped_while_it_starts(self):
        started = self.simulators(ready_after_s=0.5)
        summary = self.page.json("/api/experiments", QUICK)
        self.assertIn("still starting", self.page.command(summary, "pause", 409)["error"])
        self.page.command(summary, "stop")
        run = self.page.wait(summary["key"], lambda item: item["state"] == "stopped")
        self.assertEqual((run["tick"], started[0].handles.stopped), (0, 1))

    def test_the_update_interval_can_change(self):
        self.simulators(tick_s=0.002)
        run = self.start(horizon_s=200)
        self.assertIn("positive", self.page.command(run, "interval", 409, value=0)["error"])
        self.page.command(run, "interval", value=5)
        self.assertEqual(self.page.wait(run["key"], lambda item: item["tick"] > 60)["interval_s"], 5)
        self.page.command(run, "stop")


class RadioTest(DashboardCase):
    def test_messages_from_the_page_go_through_the_clock(self):
        self.simulators(tick_s=0.002)
        run = self.start(horizon_s=100, v2x={"backend": "builtin", "traffic": "none"}, settings={"traffic": {"vehicles": 2}})
        self.page.wait(run["key"], lambda item: item["tick"] > 0)
        self.page.command(run, "pause")
        run = self.page.wait(run["key"], lambda item: item["state"] == "paused" and item["radio"].get("vehicles"), "radio")
        self.assertEqual((run["radio"]["requested_deliveries"], run["radio"]["traffic"]), (0, "none"))
        names = [vehicle["address"] for vehicle in run["radio"]["vehicles"]]
        send = {"run_id": run["run_id"], "epoch": run["epoch"], "action": "send"}
        self.page.json(f"/api/runs/{run['key']}/messages", {**send, "sender": names[0], "receiver": names[1], "command_id": "1",
                                                            "payload": {"text": "there"}})
        self.page.json(f"/api/runs/{run['key']}/messages", {**send, "sender": names[1], "receiver": names[0], "command_id": "2",
                                                            "payload": {"text": "and back"}})
        self.page.command(run, "step", ticks=5)
        # The messages arrive before the last of the five ticks. One exchange belongs to tick zero.
        run = self.page.wait(run["key"], lambda item: item["commands"][0]["status"] == "applied"
                             and item["radio"]["exchanges"] == item["tick"] + 1, "radio")
        self.assertEqual(run["radio"]["received"], 2)
        shown = {packet["payload"]["application"]["text"]: packet for packet in run["radio"]["packets"]}
        self.assertEqual([(shown[text]["sender"], shown[text]["receiver"]) for text in ("there", "and back")],
                         [tuple(names), tuple(reversed(names))])
        with self.subTest("the trace says the same"):
            path = self.folder / "trace.jsonl"
            path.write_bytes(self.page.request(f"/runs/{run['run_id']}/radio/trace.jsonl")[1])
            stored = {packet["id"]: packet for packet in read_trace(path)["packets"]}
            self.assertEqual(set(stored), {packet["id"] for packet in shown.values()})
            for packet in shown.values():
                for name in ("sender", "receiver", "status", "manual", "payload"):
                    self.assertEqual(packet[name], stored[packet["id"]][name], name)
                for name in ("sent_s", "received_s", "latency_ms"):
                    self.assertAlmostEqual(packet[name], stored[packet["id"]][name], places=6)
        with self.subTest("refused"):
            url = f"/api/runs/{run['key']}/messages"
            for words, change in (("reset|earlier|epoch", {"epoch": 5}), ("private:99", {"sender": "private:99", "receiver": None})):
                self.assertRegex(self.page.json(url, {**send, "sender": names[0], "receiver": names[1], **change}, 409)["error"], words)
        with self.subTest("a hidden panel changes nothing"):
            before = run["radio"]["exchanges"]
            self.page.json(f"/api/runs/{run['key']}/messages", {**send, "action": "traffic", "value": "broadcast"})
            self.page.poll(run["key"])
            self.page.command(run, "step", ticks=10)
            self.page.wait(run["key"], lambda item: item["commands"][0]["status"] == "applied")
            run = self.page.wait(run["key"], lambda item: item["radio"]["exchanges"] == before + 10, "radio")
            self.assertGreater(run["radio"]["received"], 15)
        self.page.command(run, "stop")


class AttachTest(DashboardCase):
    def test_a_foreign_simulator_is_only_watched(self):
        with FakeSimulator() as simulator:
            simulator.place(100, 1)
            run = self.page.json("/api/attach", {"host": "localhost", "port": simulator.port, "step_size": 0.2})
            run = self.page.wait(run["key"], lambda item: "tick" in item, "traffic")
            self.assertEqual((run["interactive"], run["driver"], run["state"]), (False, "attached", "paused"))
            for action in ("resume", "step", "reset", "stop"):
                self.assertIn("read-only", self.page.command(run, action, 409, ticks=1)["error"])
            self.assertEqual(self.page.metrics(self.page.wait(run["key"], lambda _: self.page.feeds.get("metrics"), "traffic"),
                                               "vehicles"), [[0, 1]])
            self.page.command(run, "detach")
            self.page.wait(run["key"], lambda item: item["state"] == "stopped")
            self.assertFalse(simulator.ended)
            with metsr.connect(port=simulator.port, step_size=0.2) as session:  # The place for a client is free again.
                self.assertEqual(session.tick(2), 2)

    def test_the_page_drives_it_when_allowed(self):
        with FakeSimulator() as simulator:
            run = self.page.json("/api/attach", {"port": simulator.port, "step_size": 0.2, "interactive": True})
            run = self.page.wait(run["key"], lambda item: "tick" in item)
            self.page.command(run, "step", ticks=9)
            self.page.wait(run["key"], lambda item: item["tick"] == 9)
            self.dashboard.close()
            self.assertEqual((simulator.tick, simulator.ended), (9, False))

    def test_nobody_answers(self):
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            port = unused.getsockname()[1]
        with mock.patch("metsr.simulation.connect", side_effect=lambda *a, connect=metsr.connect, **k: connect(*a, connect_timeout=0.5, **k)):
            self.assertIn(f"No METS-R simulator answered at localhost:{port}",
                          self.page.json("/api/attach", {"port": port}, 400)["error"])


class ScriptTest(DashboardCase):
    def test_a_script_keeps_its_own_clock(self):
        self.simulators()
        with self.launch(dashboard=self.dashboard, record=1, traffic={"vehicles": 2}) as session:
            key = next(iter(self.dashboard.monitors))
            session.tick(10)
            run = self.page.poll(key)
            self.assertEqual((run["driver"], run["tick"], run["can_reset"]), ("script", 10, False))
            self.assertIn("only the script can reset", self.page.command(run, "reset", 409)["error"])
            session.reset()
            session.tick(5)
            run = self.page.poll(key)
            self.assertEqual((run["epoch"], self.page.metrics(run, "vehicles")), (1, [[0, 2], [5, 2]]))
        run = self.page.poll(key)
        self.assertEqual((run["state"], run["tick"]), ("completed", 5))
        self.assertFalse(self.dashboard.closed)

    def test_a_script_that_pauses_shows_its_last_tick_and_decision(self):
        """The limits on display work skip most ticks. Nothing may stay behind when the script stops for a while."""
        self.simulators()
        with self.launch(dashboard=self.dashboard, v2x="builtin", traffic={"vehicles": 6}) as session:
            key = next(iter(self.dashboard.monitors))
            self.page.poll(key, "radio", "traffic")
            session.episode = {"task": "Toy-v0", "policy": None}
            for decision in range(1, 41):
                session.tick(5)
                session.decided(decision / 2, {"decision": decision, "time_s": session.time, "reward_terms": {}, "metrics": {}})
            wanted = session.radio.summary()["exchanges"]
            run = self.page.wait(key, lambda run: (run["radio"] or {}).get("exchanges") == wanted and run["tick"] == 200, "radio", "traffic")
        self.assertEqual((run["task"], run["policy"]), ("Toy-v0", "Python script"))
        self.assertEqual([row["reward"] for row in self.page.feeds["decisions"]], [decision / 2 for decision in range(1, 41)])

    def test_stopping_from_the_page_ends_the_script_loop(self):
        self.simulators(tick_s=0.001)
        with self.launch(dashboard=self.dashboard) as session:
            run = self.page.poll(next(iter(self.dashboard.monitors)))
            timer = threading.Timer(0.2, self.page.command, (run, "stop"))
            timer.start()
            session.tick(100_000)
            self.fail("the loop should have ended")
        timer.join()
        self.assertEqual(self.manifest(session)["status"], "stopped")

    def test_a_display_failure_does_not_stop_the_run(self):
        self.simulators()
        with mock.patch("metsr.live.LiveMap.open", side_effect=OSError("no port")):
            with self.launch(dashboard=self.dashboard) as session:
                self.assertEqual(session.tick(20), 20)
        self.page.poll(next(iter(self.dashboard.monitors)))
        self.assertIn("The map display could not be updated: no port", [event["text"] for event in self.page.feeds["events"]])


class TrainingViewTest(DashboardCase):
    def test_progress_workers_and_end(self):
        monitor = self.dashboard.training("PPO", self.folder, algorithm="PPO", total_steps=100)
        monitor.add("update", {"environment_steps": 50, "recent_reward": 1.5})
        monitor.add("evaluation", {"environment_steps": 0, "reward": -3.0, "episodes": 10})
        monitor.add("workers", [{"worker": 0, "episode_seed": 0, "decision": 3, "time_s": 90.0, "reward": 1.0, "error": None},
                                {"worker": 1, "episode_seed": 1, "decision": 3, "time_s": 90.0, "reward": 2.0, "error": "its process ended"}])
        run = self.page.poll(monitor.key)
        self.assertEqual((run["kind"], run["state"], run["algorithm"], run["interactive"]), ("training", "running", "PPO", False))
        self.assertEqual((len(run["workers"]), run["reporting_workers"]), (2, 1))
        self.assertEqual(self.page.feeds["updates"][0]["recent_reward"], 1.5)
        for action in ("pause", "stop"):
            self.assertIn("read-only", self.page.command(run, action, 409)["error"])
        self.assertIn("no worker 7", self.page.command(run, "worker", 409, value=7)["error"])
        self.page.command(run, "worker", value=1)
        self.assertEqual(monitor.wanted, 1)
        self.page.command(run, "worker", value=None)
        self.assertEqual(monitor.wanted, -1)
        monitor.add("end", {"status": "completed"})
        self.assertEqual(self.page.poll(monitor.key)["state"], "completed")
        self.assertEqual([item["reward"] for item in self.page.feeds["evaluations"]], [-3.0])


class SizeTest(unittest.TestCase):
    def test_feeds_keep_the_latest_records(self):
        from metsr.dashboard.monitor import Feed
        feed = Feed(5)
        for number in range(12):
            feed.add(number)
        self.assertEqual(feed.after(0), {"next": 12, "items": [7, 8, 9, 10, 11]})
        self.assertEqual(feed.after(10), {"next": 12, "items": [10, 11]})
        self.assertEqual(feed.after(12), {"next": 12, "items": []})
        self.assertEqual(feed.after(0, limit=2), {"next": 9, "items": [7, 8]})


if __name__ == "__main__":
    unittest.main()
