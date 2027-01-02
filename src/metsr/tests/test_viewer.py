"""The packaged map viewer in a real browser: maps that load at run time, live streams and replays."""

import json
import random
import threading
import time
from unittest import mock
from urllib.parse import urlencode

from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve

import metsr
from metsr.tests import recorded
from metsr.tests.recorded import car, needs_repository_maps, road
from metsr.tests.test_browser import BrowserCase

WEST, SOUTH, EAST, NORTH = -60.0, -3.1, -59.996, -3.096
# Roads A and B have traffic. No stream mentions C and D.
ROADS = {"A": [[WEST, SOUTH], [EAST, SOUTH]], "B": [[WEST, SOUTH], [WEST, NORTH]], "C": [[WEST, NORTH], [EAST, NORTH]],
         "D": [[EAST, SOUTH], [EAST, NORTH]]}
MIDDLE = {name: [(line[0][axis] + line[1][axis]) / 2 for axis in (0, 1)] for name, line in ROADS.items()}
DICTIONARY = ["B", "ghost", "A"]  # The simulator's order, with a road that is not on the map.
METRICS = [road("A", 10.0, 50, 1.5), road("B", 4.0, 7, 0.25), road("ghost", 30.0, 999, 99.0)]
QUARTER = WEST + 0.001


def cars(tick):
    """Car 7 drives east on road A, 1e-5 degrees per tick. Car 8 waits on road B."""
    return [car(7, QUARTER + tick * 1e-5, SOUTH, speed=10.0, roadId=3), car(8, WEST, SOUTH + 0.003, speed=0.0, bearing=0.0, roadId=1)]


FRAMES = {tick: (cars(tick), METRICS if tick % 5 == 0 else []) for tick in range(0, 31)}
# The viewer's own component, to read what it holds. The page has no other way to tell.
APP = """(page => {
  const node = page.querySelector('.app-shell'), key = node && Object.keys(node).find(name => name.startsWith('__reactInternalInstance$'));
  for (let fiber = node?.[key]; fiber; fiber = fiber.return) if (fiber.stateNode?.loadMap) return fiber.stateNode;
})"""
CARS = """(app => Array.from({length: app.frameVehicles.private?.length || 0}, (_, index) => app.getVehicleAt('private', index))
  .map(car => [car.id, car.lon, car.lat, car.speed]))"""
HELPERS = """
  window.mercator = (lon, lat) => { const sine = Math.sin(lat * Math.PI / 180);
    return [(lon + 180) / 360, 0.5 - Math.log((1 + sine) / (1 - sine)) / (4 * Math.PI)]; };
  window.onScreen = (lon, lat) => { const view = app.state.viewState, scale = 512 * 2 ** view.zoom, [x, y] = mercator(lon, lat),
    [x0, y0] = mercator(view.longitude, view.latitude); return [(x - x0) * scale + innerWidth / 2, (y - y0) * scale + innerHeight / 2]; };
"""


class Stream:
    """Sends hand-made frames to viewers in the format of ``start_viz``."""

    def __init__(self, roads=DICTIONARY, **options):
        self._roads, self._options = roads, options
        self._manifest = json.dumps({"type": "manifest", "manifest": recorded.manifest(roads, **options)})
        self._viewers, self._frame, self._lock = set(), None, threading.Lock()
        self._server = serve(self._serve, "127.0.0.1", 0)
        self.url = f"ws://127.0.0.1:{self._server.socket.getsockname()[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def _serve(self, socket):
        with self._lock:
            socket.send(self._manifest)
            self._send(socket)
            self._viewers.add(socket)
        try:
            for _ in socket:
                pass
        except ConnectionClosed:
            pass

    def _send(self, socket):
        if self._frame is not None:
            data, entry = self._frame
            socket.send(json.dumps({"type": "chunkMeta", "chunk": entry}))
            socket.send(data)

    def show(self, tick, vehicles=None, metrics=METRICS):
        """Send one tick to every viewer, and to viewers that come later."""
        with self._lock:
            self._frame = recorded.chunk(tick, cars(tick) if vehicles is None else vehicles, metrics, self._roads, **self._options)
            for socket in self._viewers:
                self._send(socket)

    def drop(self):
        """Close every connection, as a simulator that ends does."""
        with self._lock:
            for socket in self._viewers:
                socket.close()
            self._viewers.clear()

    def close(self):
        self._server.shutdown()
        self._thread.join(5)


class ViewerCase(BrowserCase):
    def setUp(self):
        super().setUp()
        self.city = self.add_map("city", ROADS)

    def add_map(self, name, roads, version="1", **settings):
        """Import a GeoJSON file the way a user does. Its IDs are in ``road_name``."""
        path = self.folder / f"{name}-{version}.geojson"
        path.write_text(json.dumps({"type": "FeatureCollection", "features": [
            {"type": "Feature", "properties": {"road_name": key}, "geometry": {"type": "LineString", "coordinates": line}}
            for key, line in roads.items()]}), encoding="utf-8")
        return metsr.maps.import_map(path, name=name, version=version, id_field="road_name", **settings)

    def viewer(self, expected=(), loaded=True, **parameters):
        """Open the viewer on its own. ``loaded`` waits for the map."""
        page = self.browser.open(f"http://127.0.0.1:{self.dashboard.port}/viewer/index.html?{urlencode(parameters)}")
        self.addCleanup(self.check, page, expected)
        page.wait_for(f"!!(window.app = {APP}(document))")
        page.evaluate(f"(() => {{ {HELPERS} }})()")
        if loaded:
            page.wait_for("app.state.mapName", timeout=120)  # Town12 is large.
        return page

    def stream(self, **options):
        stream = Stream(**options)
        self.addCleanup(stream.close)
        return stream

    def recording(self, name, frames=FRAMES, item=None, roads=DICTIONARY, **options):
        """Write a run with a trajectory and return the viewer parameters of its replay."""
        run = recorded.write_run(self.dashboard.output_dir / name, [{"time_s": tick * 0.2, "vehicles": 2} for tick in frames],
                                 item=item or self.city)
        folder = recorded.write_trajectory(run, frames, roads, **options)
        return {"MapConfig": f"/runs/{name}/map.json", "Replay": f"/runs/{name}/{folder.relative_to(run).as_posix()}/manifest.json"}

    def view(self, page):
        return page.evaluate("[app.state.viewState.longitude, app.state.viewState.latitude, app.state.viewState.zoom]")

    def hover(self, page, position, words):
        """Point at a position on the map and return the lines of the tooltip."""
        find = f"[...document.querySelectorAll('.tooltip')].find(node => node.innerText.includes({json.dumps(words)}))?.innerText"
        deadline = time.monotonic() + 30
        while not (lines := page.evaluate(find)):  # The map may still be drawing, so keep pointing.
            self.assertLess(time.monotonic(), deadline, f"no tooltip with {words!r}")
            x, y = page.evaluate(f"onScreen({position[0]}, {position[1]})")
            for shift in (3, 0):
                page.call("Input.dispatchMouseEvent", type="mouseMoved", x=x + shift, y=y)
            page.drain(0.1)
        return dict(line.split(": ", 1) if ": " in line else (line.rstrip(":"), "") for line in lines.splitlines())

    def road_values(self, page, name):
        tip = self.hover(page, MIDDLE[name], f"Link ID: {name}")
        return tip["Average speed"], tip["Energy consumed"], tip["Total flow"]

    def positions(self, page, app="app"):
        """Return the cars that the viewer draws as ``{ID: (longitude, latitude, speed)}``, to about a meter."""
        found = page.evaluate(f"{CARS}({app})")
        return {item[0]: tuple(round(value, 5) for value in item[1:]) for item in found}


class MapLoadTest(ViewerCase):
    def test_a_new_map_opens_moves_and_resets(self):
        page = self.viewer(MapConfig="/maps/city/map.json")
        self.assertEqual(page.evaluate("[app.state.mapName, app.roadSpeedByFeatureIndex.length, app.roadFeatureIndexById.size]"), ["city", 4, 4])
        self.assertEqual(page.evaluate("METSRVis.build"), json.loads(
            page.evaluate("fetch('build.json').then(reply => reply.text())"))["build"])
        self.assertIn("city", page.evaluate("document.querySelector('select').selectedOptions[0].textContent"))
        start = self.view(page)
        side = page.evaluate("document.querySelector('.app-shell aside').getBoundingClientRect().right")
        corners = page.evaluate(f"[onScreen({WEST}, {NORTH}), onScreen({EAST}, {SOUTH})]")
        with self.subTest("the whole map is visible beside the controls"):
            (left, top), (right, bottom) = corners
            self.assertGreater(left, side)
            self.assertLess(right, 1440)
            self.assertGreater(top, 0)
            self.assertLess(bottom, 900)
            self.assertGreater(bottom - top, 500, "the map is tiny")
        with self.subTest("zoom"):
            page.call("Input.dispatchMouseEvent", type="mouseWheel", x=900, y=400, deltaX=0, deltaY=-300)
            page.wait_for(f"app.state.viewState.zoom > {start[2]} + 0.3")
        with self.subTest("pan"):
            before = page.evaluate(f"onScreen({WEST}, {SOUTH})")
            page.call("Input.dispatchMouseEvent", type="mousePressed", x=900, y=300, button="left", clickCount=1)
            for step in range(1, 6):
                page.call("Input.dispatchMouseEvent", type="mouseMoved", x=900 + 20 * step, y=300 + 10 * step, button="left", buttons=1)
            page.call("Input.dispatchMouseEvent", type="mouseReleased", x=1000, y=350, button="left", clickCount=1)
            page.drain(0.5)
            after = page.evaluate(f"onScreen({WEST}, {SOUTH})")
            self.assertAlmostEqual(after[0] - before[0], 100, delta=25)
            self.assertAlmostEqual(after[1] - before[1], 50, delta=15)
        with self.subTest("reset"):
            page.evaluate("METSRVis.resetView()")
            page.drain(0.2)
            for value, wanted in zip(self.view(page), start):
                self.assertAlmostEqual(value, wanted, places=9)
        self.picture(page, "viewer-imported")

    def test_a_map_can_choose_its_own_view(self):
        self.add_map("view", ROADS, center=(EAST, NORTH), zoom=13.5)
        page = self.viewer(MapConfig="/maps/view/map.json", Sidebar=0)
        self.assertEqual(self.view(page), [EAST, NORTH, 13.5])

    def test_the_last_choice_wins(self):
        far = {name: [[lon + 100, lat + 50] for lon, lat in line] for name, line in ROADS.items() if name != "D"}
        self.add_map("slow", far)
        self.add_map("other", {"A": ROADS["A"]})
        release, served, roads = threading.Event(), threading.Event(), metsr.Map.roads

        def delayed(item):
            if item.name == "slow":
                release.wait(20)
                served.set()
            return roads(item)

        page = self.viewer(MapConfig="/maps/city/map.json")
        page.wait_for("[...document.querySelector('select').options].some(option => option.textContent === 'slow')")
        choose = """(name => { const menu = document.querySelector('select'); menu.value = [...menu.options].find(option => option.textContent === name).value;
          menu.dispatchEvent(new Event('change', {bubbles: true})); })"""
        self.addCleanup(release.set)
        with mock.patch.object(metsr.Map, "roads", delayed):
            for name in ("slow", "other"):
                page.evaluate(f"{choose}({json.dumps(name)})")
            page.wait_for("app.state.mapName === 'other'")
            release.set()
            self.assertTrue(served.wait(10))
            page.drain(0.7)
        self.assertEqual(page.evaluate("[app.state.mapName, app.roadSpeedByFeatureIndex.length, document.querySelector('select').selectedOptions[0].textContent]"),
                         ["other", 1, "other"])
        self.assertAlmostEqual(self.view(page)[1], SOUTH, delta=0.01)

    def test_a_map_that_fails_never_shows_another_one(self):
        broken = self.city.descriptor()
        cases = [({"MapConfig": "/maps/none/map.json"}, "HTTP 404", {}), ({"Map": 99}, "This viewer has no map 99", {}),
                 ({"Map": "atlantis"}, "This viewer has no map atlantis", {}), ({"Map": 1}, "New York City (ID 1) is not installed", {}),
                 ({"MapConfig": "/maps/city/map.json"}, "is not a METS-R map description", {"format": "something"}),
                 ({"MapConfig": "/maps/city/map.json"}, "uses map format 7, but this viewer reads format 1", {"format_version": 7}),
                 ({"MapConfig": "/maps/city/map.json"}, "could not be loaded", {"geojson": "none.geojson"})]
        stream = self.stream()
        stream.show(3)
        for parameters, words, change in cases:
            with self.subTest(words), mock.patch.object(metsr.Map, "descriptor", lambda item, base="", origin=None, change=change: {**broken, **change}):
                page = self.viewer(loaded=False, StreamURL=stream.url, expected=("status of 404", "Error: "), **parameters)
                page.wait_for("document.querySelector('.map-error[role=alert]')")
                self.assertIn(words, page.text(".map-error"))
                self.assertEqual(page.evaluate("[app.state.map, app.streamMode, app.frameVehicles.private?.length || 0]"), [None, False, 0])
        self.picture(page, "viewer-error")
        with self.subTest("the map on screen stays when the next one fails"):
            page = self.viewer(MapConfig="/maps/city/map.json", expected=("status of 404", "Error: "))
            page.wait_for("document.querySelector('select').options.length > 2")
            page.evaluate("app.loadMap(1).catch(() => null)")
            page.wait_for("document.querySelector('.map-error')")
            self.assertEqual(page.evaluate("[app.state.mapName, document.querySelector('select').selectedOptions[0].textContent]"), ["city", "city"])


class PrecisionTest(ViewerCase):
    def test_positions_survive_encoding_and_decoding(self):
        """The format keeps 1e-5 degrees, and the viewer 32-bit numbers. The camera does not matter."""
        pick = random.Random(5)
        for place, origin in (((-60.0, -3.1), (0.0, 0.0)), ((-86.91, 40.43), (-86.0, 40.0)), ((139.7, 35.7), (0.0, 0.0))):
            with self.subTest(place):
                sent = {number: [place[axis] + pick.uniform(-0.05, 0.05) for axis in (0, 1)] for number in range(400)}
                stream = self.stream(origin=origin)
                stream.show(1, [car(number, *position) for number, position in sent.items()])
                page = self.viewer(StreamURL=stream.url, MapConfig="/maps/city/map.json")
                page.wait_for("METSRVis.getPlayback().lastTick === 1")
                found = {item[0]: item[1:3] for item in page.evaluate(f"{CARS}(app)")}
                self.assertEqual(found.keys(), sent.keys())
                for axis in (0, 1):
                    limit = 0.5e-5 + abs(place[axis]) * 2 ** -24 + 1e-9  # Half a step of the format and of a 32-bit number.
                    self.assertLessEqual(max(abs(found[number][axis] - sent[number][axis]) for number in sent), limit * 1.02)
                page.evaluate("app.setState({viewState: {...app.state.viewState, longitude: 10, latitude: 50, zoom: 3}})")
                page.wait_for("app.state.viewState.zoom === 3")
                self.assertEqual({item[0]: item[1:3] for item in page.evaluate(f"{CARS}(app)")}, found)


class BuiltInMapTest(ViewerCase):
    def check_map(self, number, name):
        """Open a built-in map by its number and compare it with the map files."""
        item = metsr.maps.get_map(name)
        page = self.viewer(Map=number, Sidebar=0)
        self.assertEqual(page.evaluate("[app.state.mapName, app.roadSpeedByFeatureIndex.length]"),
                         [item.title or item.name, len(item.roads()["features"])])
        west, south, east, north = item.bounds()
        (left, top), (right, bottom) = page.evaluate(f"[onScreen({west}, {north}), onScreen({east}, {south})]")
        self.assertTrue(0 < left < right < 1440 and 0 < top < bottom < 900, (left, top, right, bottom))
        self.assertGreater(max(right - left, bottom - top), 500, "the map is tiny")
        self.picture(page, f"viewer-map-{number}")
        return page

    def test_town05(self):
        self.check_map(8, "Town05")

    def test_retired_ids_are_not_reassigned(self):
        for number in (12, 13):
            with self.subTest(number=number):
                page = self.viewer(loaded=False, Map=number, expected=("Error: ",))
                page.wait_for("document.querySelector('.map-error[role=alert]')")
                self.assertIn(f"This viewer has no map {number}", page.text(".map-error"))

    @needs_repository_maps
    def test_town12(self):
        self.check_map(14, "Town12")

    def test_by_name(self):
        self.check_map("Town05", "Town05")


class TrafficTest(ViewerCase):
    def test_live_and_replay_show_the_same_roads_and_cars(self):
        wanted = {"A": ("22.37 mph", "1.50 kWh", "50"), "B": ("8.95 mph", "0.25 kWh", "7"),
                  "C": ("n/a mph", "0.00 kWh", "0"), "D": ("n/a mph", "0.00 kWh", "0")}
        self.add_map("city", dict(reversed(ROADS.items())), version="2")
        stream = self.stream()
        stream.show(10)
        for version in ("1", "2"):
            with self.subTest("live", order=version):
                page = self.viewer(MapConfig=f"/maps/city/map.json?version={version}", StreamURL=stream.url, Sidebar=0)
                page.wait_for("METSRVis.getPlayback().live && METSRVis.getPlayback().lastTick === 10")
                live = self.positions(page)
                self.assertEqual(live, {7: (round(QUARTER + 1e-4, 5), SOUTH, 10.0), 8: (WEST, round(SOUTH + 0.003, 5), 0.0)})
                self.assertEqual({name: self.road_values(page, name) for name in ROADS}, wanted)
                tip = self.hover(page, (QUARTER + 1e-4, SOUTH), "Vehicle ID: 7")
                self.assertEqual(tip["Speed"], "22.37 mph")
                self.picture(page, f"viewer-live-{version}")
        for version in ("1", "2"):
            with self.subTest("replay", order=version):
                page = self.viewer(Sidebar=0, **self.recording(f"replay{version}", item=metsr.maps.get_map("city", version)))
                page.wait_for("METSRVis.getPlayback().lastTick === 30")
                page.evaluate("METSRVis.setPlaying(false)")
                page.evaluate("METSRVis.seek(10)")
                page.wait_for("METSRVis.getPlayback().tick === 10 && !METSRVis.getPlayback().playing")
                page.drain(0.3)
                self.assertEqual(self.positions(page), live)
                self.assertEqual({name: self.road_values(page, name) for name in ROADS}, wanted)
                self.picture(page, f"viewer-replay-{version}")

    def test_a_road_without_an_id_gets_no_traffic(self):
        """An import refuses such a road, but another server may offer one."""
        roads, stream = metsr.Map.roads, self.stream()
        stream.show(10)

        def without_id(item):
            document = roads(item)
            return {**document, "features": [{**feature, "properties": {} if feature["properties"]["id"] == "A" else feature["properties"]}
                                             for feature in document["features"]]}

        with mock.patch.object(metsr.Map, "roads", without_id):
            page = self.viewer(MapConfig="/maps/city/map.json", StreamURL=stream.url, Sidebar=0)
        page.wait_for("METSRVis.getPlayback().lastTick === 10")
        self.assertEqual(page.evaluate("[app.roadSpeedByFeatureIndex.length, app.roadFeatureIndexById.size]"), [4, 3])
        tip = self.hover(page, MIDDLE["A"], "Link ID:")
        self.assertEqual((tip["Link ID"].strip(), tip["Average speed"], tip["Total flow"]), ("", "n/a mph", "0"))
        self.assertEqual(self.road_values(page, "B"), ("8.95 mph", "0.25 kWh", "7"))

    def test_a_vehicle_is_followed_until_the_map_is_dragged(self):
        stream = self.stream()
        stream.show(0)
        page = self.viewer(MapConfig="/maps/city/map.json", StreamURL=stream.url, Sidebar=0)
        page.wait_for("app.frameVehicles.private?.length === 2")
        self.hover(page, (QUARTER, SOUTH), "Vehicle ID: 7")
        x, y = page.evaluate(f"onScreen({QUARTER}, {SOUTH})")
        for kind in ("mousePressed", "mouseReleased"):
            page.call("Input.dispatchMouseEvent", type=kind, x=x, y=y, button="left", clickCount=1)
        page.wait_for("app.state.selected_vehicle?.id === 7")
        page.evaluate("METSRVis.setFollowing(true)")
        for tick in (20, 60):
            stream.show(tick)
            page.wait_for(f"Math.abs(app.state.viewState.longitude - {QUARTER + tick * 1e-5}) < 2e-6")
        page.call("Input.dispatchMouseEvent", type="mousePressed", x=900, y=300, button="left", clickCount=1)
        for step in range(1, 5):
            page.call("Input.dispatchMouseEvent", type="mouseMoved", x=900 + 20 * step, y=300, button="left", buttons=1)
        page.call("Input.dispatchMouseEvent", type="mouseReleased", x=980, y=300, button="left", clickCount=1)
        page.wait_for("!app.state.following")
        page.drain(0.5)
        view = self.view(page)
        stream.show(90)
        page.wait_for("METSRVis.getPlayback().lastTick === 90")
        page.drain(0.3)
        self.assertEqual(self.view(page), view)

    def test_a_stream_without_vehicles_and_one_that_ends(self):
        stream = self.stream()
        page = self.viewer(MapConfig="/maps/city/map.json", StreamURL=stream.url)
        stream.show(5, [], [])
        page.wait_for("METSRVis.getPlayback().lastTick === 5")
        self.assertEqual(page.evaluate("[METSRVis.getPlayback().error, app.frameVehicles.private?.length || 0]"), [None, 0])
        self.assertEqual(self.road_values(page, "A")[0], "n/a mph")
        stream.show(6)
        page.wait_for("app.frameVehicles.private?.length === 2")
        stream.drop()
        page.wait_for("document.querySelector('.manifest-status').innerText.includes('Stream disconnected')")
        self.assertEqual(page.evaluate("[METSRVis.getPlayback().live, app.state.mapName]"), [False, "city"])
        self.assertEqual(len(self.positions(page)), 2)
        stream.show(8)
        page.evaluate(f"METSRVis.connectStream('{stream.url}')")
        page.wait_for("METSRVis.getPlayback().live && METSRVis.getPlayback().lastTick === 8")

    def test_recordings_of_versions_8_and_9(self):
        seen = {}
        for version in (8, 9):
            page = self.viewer(Sidebar=0, **self.recording(f"version{version}", version=version))
            page.wait_for("METSRVis.getPlayback().lastTick === 30")
            page.evaluate("METSRVis.setPlaying(false)")
            page.evaluate("METSRVis.seek(25)")
            page.wait_for("METSRVis.getPlayback().tick === 25")
            page.drain(0.3)
            seen[version] = self.positions(page), self.road_values(page, "A"), self.road_values(page, "B")
        self.assertEqual(seen[8], seen[9])
        self.assertEqual(seen[9][0][7], (round(QUARTER + 25e-5, 5), SOUTH, 10.0))
        with self.subTest("a newer version is refused with its number"):
            page = self.viewer(Sidebar=1, expected=("Unsupported", "version 10"), **self.recording("version10", version=10))
            page.wait_for("METSRVis.getPlayback().error")
            self.assertIn("10", page.evaluate("METSRVis.getPlayback().error"))
            self.assertEqual(self.positions(page), {})
