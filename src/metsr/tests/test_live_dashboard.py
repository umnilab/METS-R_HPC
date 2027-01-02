"""The dashboard with real simulators and a real browser. See :mod:`metsr.tests.live`."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import unittest
from unittest import mock

from websockets.sync.client import connect

import metsr
from metsr.clients.METSRClient import DIRECT_CONNECTION
from metsr.dashboard.monitor import RunMonitor
from metsr.telemetry import read_records
from metsr.tests.browser import Browser, find_browser
from metsr.tests.live import BACKEND, LiveCase, running
from metsr.tests.test_browser import SHOTS
from metsr.tests.test_dashboard import PageClient
from metsr.tests.test_viewer import APP

FRAME = "document.querySelector('#map-holder iframe')"
TRAFFIC = {"vehicles": 15, "trips_per_hour": 900}


def digests(run_dir):
    """Return a digest of each recorded trajectory chunk. Equal traffic writes equal bytes."""
    run = metsr.load_run(run_dir)
    found = run.trajectory()
    return {chunk["file"]: hashlib.sha256((run.path / found["metsr"]["folder"] / chunk["file"]).read_bytes()).hexdigest()
            for chunk in found["chunks"]}


def fleet(session):
    """Return what every vehicle does at this tick."""
    return session.current_tick, sorted((record["vehicleId"], record["x"], record["y"], record["speed"], record.get("segmentId"))
                                        for record in session.snapshot().records)


@unittest.skipUnless(find_browser(), "needs Chrome, Chromium or Edge, or METSR_BROWSER")
class LivePageCase(LiveCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.folder = Path(cls.folder)
        home = mock.patch.dict(os.environ, METSR_HOME=str(cls.folder / "home"))
        home.start()
        cls.addClassCleanup(home.stop)
        cls.browser = Browser()
        cls.addClassCleanup(cls.browser.close)

    def tab(self, address):
        page = self.browser.open(address)
        self.addCleanup(page.close)
        return page

    def window(self, session):
        """Open the page of a session in a browser of its own. A tab behind another one draws nothing."""
        browser = Browser()
        self.addCleanup(browser.close)
        return browser.open(session.dashboard.url + "#run?key=" + next(iter(session.dashboard.monitors)))

    def picture(self, page, name):
        if SHOTS:
            page.drain(1)  # The vehicle icons load shortly after the map.
            page.screenshot(Path(SHOTS) / f"live-{name}.png")

    def opening_view(self, page):
        """Return the map that the viewer shows and its view before anyone moved it."""
        page.wait_for(f"!!{FRAME}?.contentWindow?.METSRVis && !!{APP}({FRAME}.contentDocument)?.state.mapName", timeout=30)
        return page.evaluate(f"(app => [app.state.mapName, app.roadSpeedByFeatureIndex.length, app.state.viewState.longitude, app.state.viewState.latitude,"
                             f" app.state.viewState.zoom])({APP}({FRAME}.contentDocument))")


class PacedRunMonitor(RunMonitor):
    """Start at real time so a short run cannot finish while the browser loads the map."""

    def attach(self, session):
        super().attach(session)
        self.command("speed", run_id=session.run_id, speed=1)


class FormRunCase(LivePageCase):
    """A run from the form gives the same traffic as its exported JSON file and its exported script."""

    def check(self, scenario, view=None):
        """``view`` is the center and zoom that the map was imported with."""
        folder = self.folder / scenario
        with (
            mock.patch("metsr.dashboard.server.RunMonitor", PacedRunMonitor),
            metsr.Dashboard(output_dir=folder / "form") as dashboard,
        ):
            page = self.tab(dashboard.url + "#new")
            page.wait_for("typeof catalog === 'object' && catalog !== null")
            for name, value in {"config": scenario, "seed": 11, "horizon_s": 60, "record_s": 1, "backend": BACKEND, **TRAFFIC}.items():
                page.fill(f"#experiment [name={name}]", value)
            page.click("#experiment button[type=submit]")
            page.wait_for("page.run?.run_id || page.run?.error || !document.querySelector('#form-error').hidden", timeout=60)
            self.assertTrue(page.evaluate("page.run?.run_id"), page.evaluate("[page.run?.error, document.querySelector('#form-error').textContent]"))
            monitor = dashboard.monitors[page.evaluate("page.key")]
            container = monitor.session.handles[0].identifier
            live = self.opening_view(page)
            self.assertEqual(live[2:], view or live[2:])
            page.wait_for(f"{FRAME}.contentWindow.METSRVis.getPlayback().lastTick > 20", timeout=30)
            page.click("[data-action=pause]")
            page.wait_for("document.querySelector('#run-state').textContent.includes('Paused')")
            self.picture(page, scenario)
            page.fill("#speed", "")  # Finish at full speed after checking the live map.
            page.wait_for("page.run.speed === null && !document.querySelector('[data-action=resume]').disabled")
            page.click("[data-action=resume]")
            page.wait_for("document.querySelector('#run-state').textContent.includes('Completed')", timeout=60)
            exported, script = page.evaluate("Promise.all(['config.json', 'experiment.py'].map(name => fetch(`/api/runs/${page.key}/${name}`).then(reply => reply.text())))")
            form = Path(page.evaluate("page.run.run_dir"))
            self.assertFalse(running(container), "the container is still there after the run")
            self.assertEqual(page.problems, [])
        (folder / "script").mkdir()
        (folder / "experiment.json").write_text(exported, encoding="utf-8")
        (folder / "script" / "experiment.py").write_text(script, encoding="utf-8")
        with ThreadPoolExecutor(2) as pool:
            repeated = pool.submit(metsr.Experiment.load(folder / "experiment.json").run, backend=BACKEND, output_dir=folder / "json")
            process = pool.submit(subprocess.run, [sys.executable, "experiment.py"], cwd=folder / "script", capture_output=True, text=True, timeout=100)
            self.assertEqual(process.result().returncode, 0, process.result().stderr)
            runs = [form, repeated.result()["run_dir"], metsr.list_runs(folder / "script" / "output")[0]["path"]]
        opened = [metsr.load_run(run) for run in runs]
        for other in opened[1:]:
            with self.subTest(scenario, run=str(other.path.relative_to(folder))):
                self.assertTrue(other.complete, other.problems())
                self.assertEqual(json.loads((other.path / "config.json").read_text(encoding="utf-8")),
                                 json.loads((form / "config.json").read_text(encoding="utf-8")))
                self.assertEqual(other.manifest["config_fingerprint"], opened[0].manifest["config_fingerprint"])
                self.assertEqual((other.path / "map.json").read_bytes(), (form / "map.json").read_bytes())
                self.assertEqual(other.metrics, opened[0].metrics)
                self.assertEqual(digests(other), digests(opened[0]))
        self.assertEqual(opened[0].final["time_s"], 60)
        self.assertGreater(opened[0].final["vehicles"], 5)
        self.assertGreater(len(digests(form)), 0)
        opened[1] = metsr.load_run(shutil.move(opened[1].path, folder / "moved"))
        bundle = metsr.save_report(opened[2], folder / "shared.zip")
        with metsr.Dashboard(output_dir=folder / "json") as dashboard:
            page = self.tab(dashboard.url)
            for run in opened:
                page.evaluate(f"location.hash = 'run?key={dashboard.replay(run).key}'")
                page.wait_for(f"page.run?.run_id === '{run.id}'")
                self.assertEqual(self.opening_view(page), live)
            page.wait_for(f"{FRAME}.contentWindow.METSRVis.getPlayback().tick > 100", timeout=30)
            self.assertEqual(page.evaluate(f"{FRAME}.contentWindow.METSRVis.getPlayback().stepSize"), opened[0].step_size)
            self.picture(page, f"{scenario}-replay")
        with mock.patch.dict(os.environ, METSR_HOME=str(folder / "colleague")), metsr.Dashboard(output_dir=folder / "received") as dashboard:
            page = self.tab(f"{dashboard.url}#run?key={dashboard.replay(bundle).key}")  # As on a computer that never saw the map.
            self.assertEqual(self.opening_view(page), live)
        return live


class BuiltInMapTest(FormRunCase):
    def test_town05(self):
        self.assertEqual(self.check("town05")[0], metsr.maps.get_map("Town05").title or "Town05")


class ImportedMapTest(FormRunCase):
    def test_a_map_from_the_page(self):
        """Choose the files, the center and the zoom on the page. The preview shows whether the roads lie on the network."""
        source = metsr.get_map("Town01" if "Town01" in [item.name for item in metsr.list_maps()] else "Town05")
        west, south, east, north = source.bounds()
        view = [round(west + 0.4 * (east - west), 5), round(south + 0.6 * (north - south), 5), 15.5]
        with metsr.Dashboard(output_dir=self.folder) as dashboard:
            page = self.tab(dashboard.url + "#maps")
            page.wait_for("typeof catalog === 'object' && catalog !== null")
            page.choose_files("#map-import [name=file]", source.geojson)
            page.choose_files("#map-import [name=network]", source.network)
            for name, value in {"name": "our-town", "center": f"{view[0]}, {view[1]}", "zoom": view[2]}.items():
                page.fill(f"#map-import [name={name}]", value)
            page.click("#map-import button[type=submit]")
            page.wait_for("document.querySelector('#map-preview iframe').contentDocument?.querySelector('svg, canvas') || !document.querySelector('#map-error').hidden", timeout=30)
            self.assertIn("our-town", page.text("#map-list"), page.text("#map-error"))
            preview = page.evaluate("document.querySelector('#map-preview iframe').contentDocument.body.innerText")
            self.picture(page, "import")
            self.assertEqual(page.problems, [])
        report = metsr.get_map("our-town").validate()
        roads = len(source.roads()["features"])
        self.assertEqual((report["warnings"], report["alignment"]["aligned"], report["alignment"]["matched"]), ([], True, roads))
        self.assertIn(str(roads), preview.replace(",", ""))
        self.check("our-town", view)


class EqualTraceTest(LivePageCase):
    def drive(self, name):
        """Run the same script with the dashboard off, on, too slow, or closed on the way."""
        with metsr.launch("four-zone", seed=42, backend=BACKEND, output_dir=self.folder / name, record=1, traffic=TRAFFIC, dashboard=name != "off") as session:
            page = client = stream = None
            if name in ("on", "closed"):
                page = self.window(session)
            elif name == "slow":  # A page that asks once, and a viewer that never reads what it gets.
                client = PageClient(session.dashboard)
            trace = []
            for step in range(60):
                session.tick(5)
                trace.append(fleet(session))
                if name == "slow" and stream is None:
                    address = client.poll(next(iter(session.dashboard.monitors)), "map", "traffic", "energy").get("stream")
                    stream = address and connect(address, max_queue=1, **DIRECT_CONNECTION)
                if name == "closed" and step == 30:
                    shown, deadline = f"{FRAME}?.contentWindow?.METSRVis?.getPlayback().lastTick > 0", time.monotonic() + 30
                    while not page.evaluate(shown) and time.monotonic() < deadline:
                        time.sleep(0.1)  # The simulation can be faster than the browser starts.
                    self.assertTrue(page.evaluate(shown), "the map did not open")
                    page.close()
            if name == "on":
                page.wait_for(f"{FRAME}?.contentWindow?.METSRVis?.getPlayback().lastTick === {session.current_tick}")
                self.assertEqual(page.problems, [])
                page.close()
            if name == "slow":
                self.assertIsNotNone(stream, "the map stream did not open")
                stream.close()
        self.assertFalse(running(session.handles[0].identifier))
        return trace, digests(session.run_dir), metsr.load_run(session.run_dir).metrics

    def test_the_dashboard_never_changes_the_traffic(self):
        with ThreadPoolExecutor(4) as pool:
            off, *others = pool.map(self.drive, ("off", "on", "slow", "closed"))
        self.assertGreater(len(off[0][-1][1]), 15)
        for name, other in zip(("on", "slow", "closed"), others):
            with self.subTest(name):
                self.assertEqual(other[0], off[0])
                self.assertEqual(other[1], off[1])
                self.assertEqual(other[2], off[2])


@unittest.skipUnless(metsr.check_installation()["features"]["kafka"]["ready"], 'needs python -m pip install "metsr[kafka]"')
class ServicesTest(LivePageCase):
    """Kafka and the radio are independent of each other and of the dashboard."""

    def drive(self, services):
        kafka, radio, opened = services
        options = {"telemetry": metsr.Telemetry(service="docker", sensor="cv2x")} if kafka else {}
        if radio:
            options["v2x"] = metsr.V2X("builtin", seed=5)
        with metsr.launch("four-zone", seed=7, backend=BACKEND, output_dir=self.folder / "-".join(map(str, services)), traffic=TRAFFIC,
                          dashboard=opened, **options) as session:
            page = self.window(session) if opened else None
            trace = []
            for _ in range(20):
                session.tick(10)
                trace.append(fleet(session))
            broker = session.telemetry._broker.name if kafka else None
            if kafka:
                self.assertTrue(session.telemetry.settle())
                self.assertTrue(running(broker))
            if opened:
                wanted = {"radio": radio, "telemetry": kafka}
                page.wait_for("page.run?.tick === 200")
                for name, on in wanted.items():
                    self.assertEqual(page.evaluate(f"!!document.querySelector('[data-panel={name}]')"), on, name)
                self.picture(page, f"services-{kafka}-{radio}")
                self.assertEqual(page.problems, [])
                page.close()
        self.assertFalse(running(session.handles[0].identifier))
        self.assertFalse(broker and running(broker), "the run left its broker behind")
        run = Path(session.run_dir)
        messages = [{key: item[key] for key in ("tick", "vehicle", "kind", "longitude", "latitude")} for item in read_records(run, "bsm")] if kafka else []
        packets = [json.loads(line) for line in (run / "radio" / "trace.jsonl").read_text(encoding="utf-8").splitlines()] if radio else []
        return {"trace": trace, "messages": sorted(messages, key=lambda item: (item["tick"], item["vehicle"])), "packets": packets,
                "folders": sorted(name for name in ("radio", "telemetry") if (run / name).exists())}

    def check(self, *choices):
        with ThreadPoolExecutor(4) as pool:
            return dict(zip(choices, pool.map(self.drive, choices)))

    def test_all_combinations(self):
        found = {}
        for opened in (False, True):
            found.update(self.check(*[(kafka, radio, opened) for kafka in (False, True) for radio in (False, True)]))
        reference = found[False, False, False]
        self.assertGreater(len(reference["trace"][-1][1]), 15)
        for (kafka, radio, opened), result in found.items():
            with self.subTest(kafka=kafka, radio=radio, dashboard=opened):
                self.assertEqual(result["trace"], reference["trace"])
                self.assertEqual(result["folders"], ["radio"] * radio + ["telemetry"] * kafka)
                same = found[kafka, radio, False]
                if kafka:
                    self.assertGreater(len(result["messages"]), 1000)
                    keys = [(item["tick"], item["vehicle"]) for item in result["messages"]]
                    self.assertEqual(len(set(keys)), len(keys), "a message arrived twice")
                    self.assertEqual(result["messages"], same["messages"])
                if radio:
                    sent = [item["packet"] for item in result["packets"] if item["type"] == "sent"]
                    ended = [item["packet"] for item in result["packets"] if item["type"] in ("received", "dropped")]
                    self.assertGreater(len(sent), 200)
                    self.assertEqual((len(set(sent)), len(set(ended))), (len(sent), len(ended)))
                    self.assertEqual(result["packets"], same["packets"])
                    self.assertEqual(result["packets"], found[False, True, False]["packets"], "Kafka changed the radio")
