"""Replays, comparisons and saved reports in a real browser, without any simulator."""

import json
from pathlib import Path
import shutil
import time
from unittest import mock

import metsr
from metsr import recording
from metsr.tests import recorded
from metsr.tests.test_browser import BrowserCase
from metsr.tests.test_viewer import APP, FRAMES as CAR_FRAMES, ROADS, SOUTH, WEST, ViewerCase, cars

FIXTURES = Path(__file__).parent / "fixtures"
FRAME = "document.querySelector('#map-holder iframe')"
LAST = 100
# Ticks 0 to 100, 0.2 s each. Metrics every second: the number of vehicles is the time in seconds, the speed half of it.
FRAMES = {tick: (cars(tick), CAR_FRAMES[0][1] if tick % 5 == 0 else []) for tick in range(LAST + 1)}
ROWS = [{"time_s": second, "vehicles": second, "mean_speed_mps": second / 2, "completed_trips": second // 10, "energy_kwh": second / 100}
        for second in range(21)]


class ReplayTest(ViewerCase):
    def record(self, name="trip", item=None, **fields):
        """Write a run and return its folder."""
        run = recorded.write_run(self.folder / "elsewhere" / name, ROWS, item=item or self.city, events=[{"time_s": 4, "kind": "incident", "road": "A"}],
                                 **fields)
        recorded.write_trajectory(run, FRAMES, ["B", "ghost", "A"])
        return run

    def bundle(self, name="trip", item=None, **fields):
        """Record a run, pack it and delete the original."""
        run = self.record(name, item, **fields)
        (run / "video").mkdir()
        shutil.copy(FIXTURES / "clock.mp4", run / "video" / "camera.mp4")
        path = metsr.save_report(run, self.folder / f"{name}.zip")
        shutil.rmtree(run)
        return path

    def replay(self, path):
        monitor = self.dashboard.replay(path)
        page = self.open(f"run?key={monitor.key}")
        page.wait_for(f"{FRAME}?.contentWindow?.METSRVis?.getPlayback().tick > 0")  # It starts by itself, once the first part is there.
        page.evaluate(f"(window.player = {FRAME}.contentWindow.METSRVis, window.app = {APP}({FRAME}.contentDocument), player.setPlaying(false))")
        page.wait_for("document.querySelector('#play').textContent === 'Play'")
        return page

    def seek(self, page, tick):
        page.evaluate(f"player.seek({tick})")
        page.wait_for(f"player.getPlayback().tick === {tick} && document.querySelector('#playback-time').textContent.startsWith('Tick {tick},')")
        page.drain(0.3)

    def test_a_moved_bundle_shows_the_recorded_run(self):
        """The road map comes with the bundle, so the machine needs neither the map nor a simulator."""
        path = self.bundle()
        metsr.maps.remove_map("city")
        with mock.patch("metsr.simulation._start_server", side_effect=AssertionError("a replay started a simulator")):
            page = self.replay(path)
        self.assertIn("Replay", page.text("#run-state"))
        self.assertIn("ended as completed", page.text("#run-facts"))
        self.assertTrue(page.evaluate("document.querySelector('#controls').hidden"))
        for tick in (0, 50, LAST):
            with self.subTest(tick=tick):
                self.seek(page, tick)
                wanted = {car["vehicleId"]: (round(car["x"], 5), round(car["y"], 5), car["speed"]) for car in cars(tick)}
                self.assertEqual(self.positions(page), wanted)
                self.assertIn(f"{tick * 0.2:g} s", page.text("#playback-time"))
        self.assertEqual(page.evaluate("[app.state.mapName, app.roadSpeedByFeatureIndex.length]"), ["city", 4])
        with self.subTest("totals"):
            last = page.evaluate("Object.fromEntries(page.run.columns.map((name, index) => [name, store.feeds.metrics.at(-1)[index]]))")
            self.assertEqual({name: last[name] for name in ("tick", "vehicles", "mean_speed_mps", "completed_trips", "energy_kwh", "abandoned")},
                             {"tick": 100, "vehicles": 20, "mean_speed_mps": 10, "completed_trips": 2, "energy_kwh": 0.2, "abandoned": None})
        self.picture(page, "replay")

    def test_a_folder_without_its_map_says_what_to_do(self):
        """A run folder uses the registered map. When that is gone, the charts still work and the page names the map."""
        run = self.record()
        metsr.maps.remove_map("city")
        page = self.open(f"run?key={self.dashboard.replay(run).key}")
        page.wait_for(f"store.feeds.metrics?.length === {len(ROWS)}")
        self.assertRegex(page.text("#map-holder"), r"The map city, version \S+, is not registered on this computer\. Import it, or open a bundle")
        self.assertTrue(page.evaluate("document.querySelector('#playback').hidden"))

    def test_charts_map_and_video_keep_the_same_time(self):
        page = self.replay(self.bundle(clocks={"video_start_s": 15.0}))
        playable = page.evaluate("document.createElement('video').canPlayType('video/mp4; codecs=\"avc1.64000A\"') !== ''")
        cursor = "Number(document.querySelector('[data-panel=traffic] .chart-cursor').getAttribute('x1'))"
        with self.subTest("a click in a chart moves the map"):
            page.click("[data-panel=traffic] .chart-area")  # The middle is 10 s, tick 50.
            page.wait_for("Math.abs(player.getPlayback().tick - 50) <= 1")
            box = page.evaluate("(() => { const box = document.querySelector('[data-panel=traffic] .chart-area'); return [box.x.baseVal.value, box.width.baseVal.value]; })()")
            page.drain(0.3)
            tick = page.evaluate("player.getPlayback().tick")
            self.assertAlmostEqual(page.evaluate(cursor), box[0] + box[1] * tick / LAST, delta=1)
        if playable:
            with self.subTest("the camera started 15 s after the simulation"):
                # The brightness of this video grows by 46.6 levels a second.
                brightness = """(() => { const video = document.querySelector('#video-holder video'), canvas = document.createElement('canvas');
                  canvas.width = canvas.height = 1; const pen = canvas.getContext('2d'); pen.drawImage(video, 0, 0, 1, 1);
                  return [video.currentTime, pen.getImageData(0, 0, 1, 1).data[0], video.seeking]; })()"""
                page.wait_for("document.querySelector('#video-holder video').readyState >= 2")
                for tick, second in ((90, 3.0), (80, 1.0), (40, 0.0)):
                    self.seek(page, tick)
                    page.wait_for(f"Math.abs(document.querySelector('#video-holder video').currentTime - {second}) < 0.31")
                    page.wait_for("!document.querySelector('#video-holder video').seeking")
                    page.drain(0.2)
                    self.assertAlmostEqual(page.evaluate(brightness)[1], 46.6 * second, delta=20)

    def test_playback_speed_and_pause(self):
        page = self.replay(self.bundle())
        change = f"""(speed => {{ const slider = [...{FRAME}.contentDocument.querySelectorAll('input[type=range]')].find(node => node.max === '100' && node.min === '20');
          Object.getOwnPropertyDescriptor({FRAME}.contentWindow.HTMLInputElement.prototype, 'value').set.call(slider, speed);
          slider.dispatchEvent(new ({FRAME}.contentWindow.Event)('input', {{bubbles: true}})); return app.state.settings.speed; }})"""
        moved = {}
        for speed in (20, 80):
            self.assertEqual(int(page.evaluate(f"{change}({speed})")), speed)
            self.seek(page, 0)
            page.click("#play")
            page.wait_for("document.querySelector('#play').textContent === 'Pause' && player.getPlayback().tick > 0")
            first, began = page.evaluate("player.getPlayback().tick"), time.monotonic()
            page.drain(1.0)
            moved[speed] = (page.evaluate("player.getPlayback().tick") - first) / (time.monotonic() - began)
            page.click("#play")
            page.wait_for("document.querySelector('#play').textContent === 'Play'")
        self.assertGreater(moved[80], 1.5 * moved[20], moved)
        tick = page.evaluate("player.getPlayback().tick")
        page.drain(0.6)
        self.assertEqual(page.evaluate("player.getPlayback().tick"), tick, "a paused replay moved")

    @mock.patch("metsr.dashboard.server._POLL_S", 60.0)  # Longer than any limit here, so the page has to ask at once.
    def test_two_replays_on_different_maps(self):
        """Each replay keeps its own roads, also when a reader goes back and forth."""
        shifted = {name: [[lon + 10, lat + 20] for lon, lat in line] for name, line in ROADS.items() if name in "AB"}
        first = self.dashboard.replay(self.bundle("first"))
        second = self.dashboard.replay(self.bundle("second", item=self.add_map("island", shifted), step_s=0.1))
        page = self.open(f"run?key={first.key}")
        for monitor, name, roads, west, step in 2 * ((first, "city", 4, WEST, 0.2), (second, "island", 2, WEST + 10, 0.1)):
            page.evaluate(f"location.hash = 'run?key={monitor.key}'")
            page.wait_for(f"page.run?.key === '{monitor.key}' && {FRAME}?.contentWindow?.METSRVis?.getPlayback().lastTick === {LAST}")
            found = page.evaluate(f"(app => [app.state.mapName, app.roadSpeedByFeatureIndex.length, app.state.viewState.longitude])({APP}({FRAME}.contentDocument))")
            self.assertEqual(found[:2], [name, roads])
            self.assertAlmostEqual(found[2], west + 0.002, places=3)
            self.assertEqual(page.evaluate(f"{FRAME}.contentWindow.METSRVis.getPlayback().stepSize"), step)

    def test_a_damaged_recording_plays_to_its_last_valid_tick(self):
        run = recorded.write_run(self.dashboard.output_dir / "broken", ROWS, item=self.city, status="interrupted", error="power failure")
        folder = recorded.write_trajectory(run, FRAMES, ["B", "ghost", "A"])
        (folder / "61.bin").unlink()
        page = self.open("runs")
        page.wait_for("document.querySelector('#recorded-runs a')")
        self.assertIn("interrupted", page.text("#recorded-runs"))
        page.click("#recorded-runs tbody a")
        page.wait_for(f"{FRAME}?.contentWindow?.METSRVis?.getPlayback().lastTick === 60")
        self.assertIn("interrupted: power failure", page.text("#run-error"))
        self.assertIn("The last valid tick is 60", page.text("#run-error"))

    def test_a_trajectory_of_a_newer_version_is_refused(self):
        run = recorded.write_run(self.dashboard.output_dir / "newer", ROWS, item=self.city)
        recorded.write_trajectory(run, {0: FRAMES[0]}, ["A"], version=10)
        monitor = self.dashboard.replay(run)
        page = self.open(f"run?key={monitor.key}", expected=("10",))
        page.wait_for(f"{FRAME}?.contentWindow?.METSRVis?.getPlayback().error")
        self.assertIn("10", page.evaluate(f"{FRAME}.contentWindow.METSRVis.getPlayback().error"))


class ComparisonTest(BrowserCase):
    def setUp(self):
        super().setUp()
        self.runs = recorded.write_two_runs(self.dashboard.output_dir)
        for run, vehicles in zip(self.runs, (10, 20)):
            recording.write_json(run / "config.json", {"sim_step_size": 0.2, "traffic": {"vehicles": vehicles, "trips_per_hour": 600}})

    def table(self, page, selector):
        return page.evaluate(f"[...document.querySelectorAll({json.dumps(selector)})].map(row => [...row.cells].map(cell => cell.textContent))")

    def check_values(self, page, charts, swapped=False):
        """The page and the saved report show the same numbers as the fixture. ``swapped`` has the second run first."""
        page.evaluate(f"document.querySelectorAll('{charts} .chart-toggle').forEach(button => button.click())")
        shown = dict(zip(page.evaluate(f"[...document.querySelectorAll('{charts} .chart-title')].map(node => node.textContent)"),
                         page.evaluate(f"[...document.querySelectorAll('{charts} .chart-table')].map(box => [...box.querySelectorAll('tr')].map(row => [...row.cells].map(cell => cell.textContent)))")))
        if swapped:
            shown = {title: [[row[0], row[2], row[1]] for row in rows] for title, rows in shown.items()}
        self.assertEqual(shown["Mean speed (m/s)"], [["Simulation time (s)", "fixture, seed 1", "fixture, seed 2"],
                                                     ["0", "10", "5"], ["10", "7.5", "no data"], ["20", "no data", "4.125"]])
        self.assertEqual(shown["Energy used (kWh)"][1:], [["0", "0", "0"], ["10", "1.25", "0.1"], ["20", "2.5", "1,234.5678"]])
        self.assertEqual(set(shown), {"Vehicles on the road (vehicles)", "Mean speed (m/s)", "Completed private trips (trips)", "Energy used (kWh)"})

    def test_search_keeps_comparison_selections(self):
        page = self.open("runs")
        page.wait_for("document.querySelector('#recorded-count').textContent === '2'")
        page.resize(390, 844)
        for name in ("CALM", "busy"):
            page.fill("#search-runs", name)
            self.assertEqual(page.text("#recorded-count"), "1 of 2")
            self.assertIn(name.lower(), page.text("#recorded-runs"))
            page.click("#recorded-runs tr:not([hidden]) input")
        page.fill("#search-runs", "no matching run")
        self.assertTrue(page.evaluate("document.querySelector('#no-results').checkVisibility()"))
        self.assertEqual(page.text("#selected-count"), "(2/8)")
        page.fill("#search-runs", "")
        self.assertEqual(page.evaluate("document.querySelectorAll('#recorded-runs :checked').length"), 2)
        self.assertLessEqual(page.evaluate("document.documentElement.scrollWidth - innerWidth"), 0)
        page.click("#compare-selected")
        page.wait_for("document.querySelector('#comparison .chart')")

    def test_the_comparison_page(self):
        page = self.open("runs")
        page.wait_for("document.querySelectorAll('#recorded-runs input[type=checkbox]').length === 2")
        self.assertTrue(page.evaluate("document.querySelector('#compare-selected').disabled"))
        page.evaluate("document.querySelectorAll('#recorded-runs input[type=checkbox]').forEach(box => box.click())")
        page.click("#compare-selected")
        page.wait_for("document.querySelectorAll('#comparison .chart').length === 4")
        rows = {row[0]: row[1:] for row in self.table(page, "#comparison > .table-box tbody tr, #comparison table:not(.chart-table table) tbody tr")}
        self.assertEqual(self.table(page, "#comparison thead tr")[0], ["Metric", "fixture, seed 2", "fixture, seed 1"])
        self.assertEqual(rows["Energy used (kWh)"], ["1,234.568", "2.5"])
        self.assertEqual(rows["Mean speed (m/s)"], ["4.125", "no data"])
        self.assertEqual(rows["Simulated time (s)"], ["20", "20"])
        self.assertEqual((self.table(page, "#comparison thead tr")[1][0], rows["traffic.vehicles"], rows["seed.simulator"]), ("Setting", ["20", "10"], ["2", "1"]))
        self.assertNotIn("traffic.trips_per_hour", rows)
        self.assertEqual(page.evaluate("document.querySelectorAll('#comparison .chart-single').length"), 2, "single values are not visible")
        self.picture(page, "compare")
        self.check_values(page, "#comparison", swapped=True)
        with self.subTest("downloads"):
            for kind in ("html", "csv"):
                link = f"document.querySelector('#compare-downloads a[href*=\"format={kind}\"]').href"
                name, text = page.evaluate(f"fetch({link}).then(async reply => [reply.headers.get('Content-Disposition'), await reply.text()])")
                self.assertIn(f"comparison.{kind}", name)
                self.assertIn("1234.5678", text)

    def test_the_saved_report_needs_no_network(self):
        path = metsr.save_report(self.runs, self.folder / "a report with spaces.html")
        page = self.browser.open()
        self.addCleanup(self.check, page, ())
        page.offline()
        page.go(path.as_uri())
        page.wait_for("document.querySelectorAll('.chart svg .chart-line').length === 8")
        self.picture(page, "report")
        self.check_values(page, "#charts")
        page.drain(0.3)
        self.assertEqual({address for address in page.requests if not address.startswith(("file:", "data:"))}, set())
