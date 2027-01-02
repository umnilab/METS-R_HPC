"""Reports and bundles of recorded runs, checked against values worked out by hand."""

import csv
import json
import os
import re
import shutil
import threading
import time
from unittest import mock
import zipfile

import metsr
from metsr import recording, reports
from metsr.errors import ConfigurationError, RecordingError
from metsr.tests import recorded
from metsr.tests.recorded import car, road
from metsr.tests.test_simulation import FakeCase

FRAMES = {tick: ([car(7, 0.001 * tick, 0.002)], [road("A", 9.0, tick, 0.1)]) for tick in (0, 50, 100)}


class ReportCase(FakeCase):
    def setUp(self):
        super().setUp()
        self.calm, self.busy = recorded.write_two_runs(self.folder / "runs")

    def cells(self, text, label):
        """Return the values of one row in the report's tables."""
        row = re.search(rf'<tr><th scope="row">{re.escape(label)}</th>(.*?)</tr>', text)
        self.assertIsNotNone(row, f"no row {label!r}")
        return re.findall(r"<td>(.*?)</td>", row[1])


class ValuesTest(ReportCase):
    def test_a_run_knows_its_values(self):
        run = metsr.load_run(self.busy)
        self.assertTrue(run.complete)
        self.assertEqual((run.id, run.status, run.step_size), ("busy", "completed", 0.2))
        self.assertEqual(run.series("mean_speed_mps"), [[0, 5], [10, None], [20, 4.125]])
        self.assertEqual({name: run.final[name] for name in ("tick", "vehicles", "completed_trips", "energy_kwh", "waiting_requests")},
                         {"tick": 100, "vehicles": 7, "completed_trips": 6, "energy_kwh": 1234.5678, "waiting_requests": None})
        self.assertEqual([run["run_id"] for run in metsr.list_runs(self.folder / "runs")], ["busy", "calm"])  # Newest first.

    def test_html(self):
        path = metsr.save_report([self.calm, self.busy], self.folder / "report.html")
        text = path.read_text(encoding="utf-8")
        self.assertIn("Comparison of 2 METS-R runs", text)
        self.assertEqual(re.findall(r'<th scope="col">([^<]*)</th>', text)[:3], ["Setting", "fixture, seed 1", "fixture, seed 2"])
        for label, wanted in (("Vehicles on the road (vehicles)", ["0", "7"]), ("Mean speed (m/s)", ["no data", "4.125"]),
                              ("Completed private trips (trips)", ["5", "6"]), ("Energy used (kWh)", ["2.5", "1,234.568"]),
                              ("Simulated time", ["20 s", "20 s"]), ("Tick length", ["0.2 s", "0.2 s"]), ("Status", ["completed", "completed"])):
            with self.subTest(label):
                self.assertEqual(self.cells(text, label), wanted)
        with self.subTest("a metric that nobody measured is left out"):
            self.assertNotIn("Abandoned", text)
        charts = {item["title"]: item for item in json.loads(re.search(r'id="data">(.*?)</script>', text)[1])}
        self.assertEqual(charts["Energy used"]["unit"], "kWh")
        self.assertEqual(charts["Energy used"]["series"], [{"name": "fixture, seed 1", "points": [[0, 0], [10, 1.25], [20, 2.5]]},
                                                           {"name": "fixture, seed 2", "points": [[0, 0], [10, 0.1], [20, 1234.5678]]}])
        self.assertEqual(charts["Mean speed"]["series"][1]["points"], [[0, 5], [10, None], [20, 4.125]])
        with self.subTest("recorded text cannot add markup"):
            self.assertIn("&lt;calm&gt;", text)
            self.assertNotIn("<calm>", text)
        with self.subTest("nothing is loaded from elsewhere"):
            self.assertEqual(set(re.findall(r"https?://[^\s\"'<)]+", text)), {"http://www.w3.org/2000/svg"})
            self.assertNotRegex(text, r"<(script|img|iframe|link)[^>]*(src|href)=")

    def test_csv(self):
        path = metsr.save_report([self.calm, self.busy], self.folder / "report.csv")
        with open(path, newline="", encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual([(row["run_id"], row["seed"], row["time_s"]) for row in rows],
                         [("calm", "1", "0"), ("calm", "1", "10"), ("calm", "1", "20"), ("busy", "2", "0"), ("busy", "2", "10"), ("busy", "2", "20")])
        for name, wanted in recorded.TWO_RUNS.items():
            mine = [row for row in rows if row["run_id"] == name]
            for row, values in zip(mine, wanted):
                for column, value in values.items():
                    self.assertEqual(None if row[column] == "" else float(row[column]), value, (name, column))
                self.assertEqual(row["abandoned"], "", "a missing value must stay empty and not become 0")

    def test_the_script_and_the_page_agree(self):
        from metsr.dashboard.server import _comparison
        data = _comparison([metsr.load_run(self.calm), metsr.load_run(self.busy)])
        self.assertEqual(data["names"], ["fixture, seed 1", "fixture, seed 2"])
        self.assertEqual([run["final"]["energy_kwh"] for run in data["runs"]], [2.5, 1234.5678])
        self.assertEqual([item["name"] for item in data["metrics"]], ["vehicles", "mean_speed_mps", "completed_trips", "energy_kwh"])

    def test_only_the_last_epoch_counts(self):
        rows = (self.calm / "metrics.csv").read_text(encoding="utf-8")
        (self.calm / "metrics.csv").write_text(rows + "1,0,0,9,,0,,,,,,0\n1,50,10,8,3.5,1,,,,,,0.5\n", encoding="utf-8")
        run = metsr.load_run(self.calm)
        self.assertEqual((run.final["vehicles"], run.series("vehicles")), (8, [[0, 9], [10, 8]]))
        self.assertEqual(len(run.metrics), 5)

    def test_settings_that_differ(self):
        def run(name, seed, config, **fields):
            return recorded.write_run(self.folder / "chosen" / name, recorded.TWO_RUNS["calm"], seed=seed, config=config, **fields)

        same = {"sim_step_size": 0.2, "random_seeds": [9], "network_file": "data/a.net.xml"}
        first = run("first", 1, {**same, "traffic": {"vehicles": 10, "trips_per_hour": 600}, "rh_wait_file": None},
                    radio={"options": {"backend": "builtin", "radius_m": 300}, "received": 12})
        second = run("second", 1, {**same, "traffic": {"vehicles": 20, "trips_per_hour": 600}, "v2x": False},
                     radio={"options": {"backend": "veins", "radius_m": 300}, "received": 99}, episode={"policy": "fixed-time"})
        self.assertEqual(reports.differences([first, second]), [
            ("traffic.vehicles", [10, 20]), ("radio.backend", ["builtin", "veins"]), ("episode.policy", [None, "fixed-time"]), ("v2x", [None, False])])
        self.assertEqual(reports.differences([first, first]), [])
        text = metsr.save_report([first, second], self.folder / "differ.html").read_text(encoding="utf-8")
        self.assertEqual((self.cells(text, "traffic.vehicles"), self.cells(text, "v2x")), (["10", "20"], ["not set", "False"]))
        self.assertNotIn("trips_per_hour</th>", text)
        alike = run("alike", 1, dict(same)), run("again", 1, dict(same))
        self.assertIn("These runs have equal settings.", metsr.save_report(alike, self.folder / "alike.html").read_text(encoding="utf-8"))
        self.assertNotIn("Settings that differ", metsr.save_report(first, self.folder / "one.html").read_text(encoding="utf-8"))

    def test_requests_that_make_no_sense(self):
        for runs, name, words in (([], "a.html", "at least one run"), ([self.calm, self.calm], "a.html", "listed twice"),
                                  ([self.calm], "a.pdf", "end in .html, .csv or .zip"), ([self.calm, self.busy], "a.zip", "holds one run")):
            with self.subTest(words), self.assertRaisesRegex(ConfigurationError, words):
                metsr.save_report(runs, self.folder / name)


class DamagedRunTest(ReportCase):
    def test_a_manifest_is_replaced_while_others_read_it(self):
        path = self.folder / "busy.json"
        recording.write_json(path, {"count": 0})
        reader = open(path, encoding="utf-8")  # A program that takes its time.
        self.addCleanup(reader.close)
        threading.Timer(0.3, reader.close).start()
        recording.write_json(path, {"count": 1})
        self.assertEqual(recording.read_json(path), {"count": 1})
        done, seen = threading.Event(), set()

        def watch():
            while not done.is_set():
                seen.add(recording.read_json(path)["count"])
                time.sleep(0.001)

        watcher = threading.Thread(target=watch)
        watcher.start()
        for count in range(2, 60):
            recording.write_json(path, {"count": count})
        done.set()
        watcher.join()
        self.assertEqual((recording.read_json(path), max(seen) <= 59, sorted(item.name for item in self.folder.glob("*busy*"))), ({"count": 59}, True, ["busy.json"]))
        if os.name == "nt":
            with open(path, encoding="utf-8"), mock.patch.object(recording.patiently, "__defaults__", (0.05,)):
                with self.assertRaisesRegex(RecordingError, "busy.json could not be replaced. Close the program that has it open"):
                    recording.write_json(path, {"count": 60})
            self.assertEqual((recording.read_json(path), len(list(self.folder.glob("*busy*")))), ({"count": 59}, 1))

    def test_a_failed_export_keeps_the_earlier_file(self):
        for name in ("report.html", "report.csv", "bundle.zip"):
            path = metsr.save_report(self.calm, self.folder / "out" / name)
            good = path.read_bytes()

            def fail(runs, target, title):
                target.write_bytes(b"half a file")
                raise OSError("disk full")

            writer = {"html": "_write_html", "csv": "_write_csv", "zip": "_write_bundle"}[name.split(".")[1]]
            with self.subTest(name), mock.patch.object(reports, writer, fail), self.assertRaisesRegex(OSError, "disk full"):
                metsr.save_report(self.busy, path)
            self.assertEqual(path.read_bytes(), good)
        self.assertEqual(sorted(file.name for file in (self.folder / "out").iterdir()), ["bundle.zip", "report.csv", "report.html"])

    def test_an_interrupted_run_stays_labeled(self):
        record = json.loads((self.busy / "run.json").read_text(encoding="utf-8"))
        for status, error, words in (("running", None, "never closed. It is still going on, or its process was ended. The last sample is from "), ("interrupted", "KeyboardInterrupt", "interrupted: KeyboardInterrupt"),
                                     ("failed", "lost the simulator", "failed: lost the simulator")):
            with self.subTest(status):
                (self.busy / "run.json").write_text(json.dumps({**record, "status": status, "error": error}), encoding="utf-8")
                run = metsr.load_run(self.busy)
                self.assertFalse(run.complete)
                self.assertIn(words, run.problems()[0])
                text = metsr.save_report([self.calm, run], self.folder / "report.html").read_text(encoding="utf-8")
                self.assertIn(words, text)
                self.assertEqual(self.cells(text, "Status"), ["completed", status])

    def test_half_written_lines_are_skipped_and_reported(self):
        for name, tail in (("metrics.csv", "0,150,30,8,"), ("events.jsonl", '{"epoch": 0, "ti')):
            with open(self.busy / name, "a", encoding="utf-8") as stream:
                stream.write(tail)
        for change in (lambda text: text, lambda text: text + "\n", lambda text: text.replace("0,150,30,8,", "0,150,30,8,3,,,,,,,12")):
            path = self.busy / "metrics.csv"
            path.write_text(change(path.read_text(encoding="utf-8").rstrip("\n")), encoding="utf-8")
            run = metsr.load_run(self.busy)
            self.assertEqual((run.final["time_s"], len(run.events)), (20, 1))
            self.assertEqual(run.problems(), ["metrics.csv: line 5 is incomplete and was skipped",
                                              "events.jsonl: line 2 is incomplete and was skipped"])
            self.assertFalse(run.complete)

    def test_a_missing_chunk_ends_the_replay_there(self):
        folder = recorded.write_trajectory(self.busy, FRAMES, ["A"])
        run = metsr.load_run(self.busy)
        self.assertTrue(run.complete)
        self.assertEqual(run.trajectory()["metsr"]["last_valid_tick"], 100)
        (folder / "50.bin").unlink()
        self.assertEqual([chunk["file"] for chunk in run.trajectory()["chunks"]], ["0.bin"], "tick 100 must not follow tick 0 directly")
        self.assertEqual(run.problems(), ["The trajectory chunk 50.bin is missing. The last valid tick is 0."])
        self.assertFalse(run.complete)
        text = metsr.save_report(run, self.folder / "report.html").read_text(encoding="utf-8")
        self.assertEqual(self.cells(text, "Status"), ["completed, incomplete"])
        self.assertIn("The last valid tick is 0.", text)
        (folder / "0.bin").write_bytes(b"")
        self.assertIn("No tick can be replayed", run.problems()[0])
        (folder / "manifest.json").write_text('{"chunks": [', encoding="utf-8")
        self.assertIn("is damaged", run.problems()[0])
        self.assertFalse(run.complete)

    def test_a_chunk_that_was_being_written(self):
        folder = recorded.write_trajectory(self.busy, FRAMES, ["A"])
        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        last = manifest["chunks"].pop()
        for closed, tick, problems in ((False, 50, ["The recording stopped while a chunk was being written. The last valid tick is 50."]),
                                       (True, 100, [])):
            with self.subTest(closed=closed):
                (folder / "manifest.json").write_text(json.dumps({**manifest, "activeChunk": {**last, "closed": closed}}), encoding="utf-8")
                run = metsr.load_run(self.busy)
                self.assertEqual((run.trajectory()["metsr"]["last_valid_tick"], run.problems()), (tick, problems))

    def test_files_that_are_no_run(self):
        record = json.loads((self.busy / "run.json").read_text(encoding="utf-8"))
        for content, words in ((None, "it has no run.json"), ("{", "is damaged"), ('{"format": "other"}', "does not describe a METS-R run"),
                               (json.dumps({**record, "format_version": 2}), "uses run format 2, but this version of metsr reads format 1. Update metsr")):
            with self.subTest(words):
                (self.busy / "run.json").unlink(missing_ok=True)
                if content is not None:
                    (self.busy / "run.json").write_text(content, encoding="utf-8")
                with self.assertRaisesRegex(RecordingError, words):
                    metsr.load_run(self.busy)
        self.assertEqual([run["run_id"] for run in metsr.list_runs(self.folder / "runs")], ["busy", "calm"],
                         "the list shows a run of a newer version, and opening it explains why it cannot be read")


class BundleTest(ReportCase):
    def test_a_bundle_has_what_a_replay_needs_and_nothing_else(self):
        run = recorded.write_run(self.folder / "runs" / "moved", recorded.TWO_RUNS["calm"], item=metsr.maps.get_map("Grid4x4"))
        recorded.write_trajectory(run, FRAMES, ["A"])
        for name in ("logs/mets_r.log", "checkpoints/1.zip", "initial.zip", "radio/packets.jsonl"):
            (run / name).parent.mkdir(exist_ok=True)
            (run / name).write_text("{}", encoding="utf-8")
        path = metsr.save_report(run, self.folder / "bundle.zip")
        with zipfile.ZipFile(path) as bundle:
            self.assertEqual(sorted(bundle.namelist()), sorted([
                "run.json", "map.json", "metrics.csv", "events.jsonl", "roads.geojson", "radio/packets.jsonl",
                *(f"trajectory_output/recorded/{name}" for name in ("0.bin", "50.bin", "100.bin", "manifest.json"))]))
        shutil.rmtree(run)
        with mock.patch.object(metsr.maps, "get_map", side_effect=metsr.errors.MapError("not on this machine")):
            opened = metsr.load_run(path)
            self.assertTrue(opened.complete, opened.problems())
            self.assertEqual(len(json.loads(opened.roads())["features"]), 48)
        self.assertEqual(opened.final["completed_trips"], 5)
        self.assertEqual(opened.trajectory()["metsr"]["last_valid_tick"], 100)
        folder = opened.path
        self.assertTrue(folder.is_dir())
        del opened
        self.assertFalse(folder.exists(), "the unpacked copy is deleted with the run")

    def test_unsafe_bundles_are_refused(self):
        for name in ("../evil.txt", "/evil.txt", "C:/evil.txt", "radio/../../evil.txt", "evil.exe", "radio\\..\\evil.txt"):
            with self.subTest(name):
                path = self.folder / "unsafe.zip"
                with zipfile.ZipFile(path, "w") as bundle:
                    bundle.writestr("run.json", "{}")
                    item = zipfile.ZipInfo("placeholder")
                    item.filename = name
                    bundle.writestr(item, "x")
                with self.assertRaisesRegex(RecordingError, "unexpected file"):
                    metsr.load_run(path)
        self.assertEqual([file for file in self.folder.rglob("evil*")], [])
        (self.folder / "text.zip").write_text("no archive", encoding="utf-8")
        with self.assertRaisesRegex(RecordingError, "not a run bundle"):
            metsr.load_run(self.folder / "text.zip")

    def test_a_map_that_changed_since_the_recording_is_reported(self):
        run = recorded.write_run(self.folder / "runs" / "old", recorded.TWO_RUNS["calm"], item=metsr.maps.get_map("Grid4x4"))
        record = json.loads((run / "run.json").read_text(encoding="utf-8"))
        record["map"]["fingerprint"] = "0" * 64
        (run / "run.json").write_text(json.dumps(record), encoding="utf-8")
        opened = metsr.load_run(run)
        self.assertIn("The map Grid4x4 has changed since this run was recorded", opened.problems())
        self.assertIsNotNone(opened.roads())
