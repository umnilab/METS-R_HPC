"""Map packages: what they accept, how they line up with SUMO, and how they travel between machines."""

from dataclasses import replace
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time
import unittest
from unittest import mock
import zipfile

import metsr
from metsr import maps, resources
from metsr.errors import ConfigurationError, MapError
from metsr.projection import projection
from metsr.tests.recorded import needs_repository_maps
from metsr.tests.test_simulation import FakeCase

PROJECTION = "+proj=tmerc +lat_0=40.4 +lon_0=-86.9 +k=1 +x_0=0 +y_0=0 +datum=WGS84 +units=m"
# Edge IDs keep their minus signs and leading zeros. The footpath has a type that METS-R SIM ignores.
EDGES = {"-007": [(0, 0), (300, 0)], "main_2": [(300, 0), (300, 200)], "3": [(300, 200), (0, 0)]}
NETWORK = """<net version="1.9">
  <location netOffset="{offset[0]},{offset[1]}" convBoundary="0,0,300,200" origBoundary="0,0,1,1" projParameter="{projection}"/>
  {edges}
  <edge id="path" from="a" to="b" type="footway"><lane id="path_0" index="0" speed="1" length="10" shape="0,0 10,0"/></edge>
</net>"""


def network_text(edges=None, *, offset=(500, 500), text=PROJECTION, kind="highway.residential"):
    rows = []
    for name, points in (edges or EDGES).items():
        shape = " ".join(f"{x + offset[0]},{y + offset[1]}" for x, y in points)
        rows.append(f'<edge id="{name}" from="a" to="b" type="{kind}" shape="{shape}">'
                    f'<lane id="{name}_0" index="0" speed="10" length="300" shape="{shape}"/></edge>')
    return NETWORK.format(offset=offset, projection=text, edges="\n  ".join(rows))


def roads(edges=None, shift=(0, 0), key="id"):
    """Return GeoJSON roads for ``edges``, moved by meters east and north."""
    inverse = projection(PROJECTION).inverse
    return {"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {key: name},
         "geometry": {"type": "LineString", "coordinates": [list(inverse(x + shift[0], y + shift[1])) for x, y in points]}}
        for name, points in (edges or EDGES).items()]}


class MapCase(FakeCase):
    def write(self, name, content):
        path = self.folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content if isinstance(content, str) else json.dumps(content), encoding="utf-8")
        return path

    def pair(self, name="campus", shift=(0, 0), **settings):
        """Return a map with a GeoJSON file and the SUMO network it was made from."""
        return metsr.Map(name, geojson=self.write(f"{name}.geojson", roads(shift=shift)),
                         network=self.write(f"{name}.net.xml", network_text()), **settings)


class GeoJsonTest(MapCase):
    def test_errors_name_the_feature_and_the_repair(self):
        inside, line = [-86.9, 40.4], [[-86.9, 40.4], [-86.8, 40.4]]
        def feature(coordinates, kind="LineString", **properties):
            return {"type": "Feature", "properties": properties, "geometry": {"type": kind, "coordinates": coordinates}}
        good = feature(line, id="A")
        for wrong, message in (
                (feature([[37.8, -122.4], [37.8, -122.3]], id="B"), r"feature 1 \(id 'B'\).*looks like \[latitude, longitude\]"),
                (feature([[507000.5, 4473000.1], [507100, 4473000]], id="B"), r"feature 1 \(id 'B'\).*projected meters.*EPSG:4326"),
                (feature([inside, [float("nan"), 40.4]], id="B"), r"feature 1 \(id 'B'\).*finite"),
                (feature([inside, ["-86.8", 40.4]], id="B"), r"feature 1 \(id 'B'\).*not a \[longitude, latitude\] pair"),
                (feature([inside], id="B"), r"feature 1 \(id 'B'\).*fewer than two points"),
                (feature([line, []], "MultiLineString", id="B"), r"feature 1 \(id 'B'\).*no coordinates"),
                (feature(inside, "Point", id="B"), r"feature 1 \(id 'B'\) is a Point\. Use LineString"),
                (feature(line, id="A"), r"feature 1 \(id 'A'\) repeats the ID of feature 0"),
                (feature(line, name="B"), r"feature 1 has no 'id' property"),
                ({"type": "Feature", "properties": {"id": "B"}, "geometry": None}, "feature 1 has no geometry")):
            with self.subTest(message), self.assertRaisesRegex(MapError, message):
                maps.normalize_geojson({"type": "FeatureCollection", "features": [good, wrong]})
        for wrong, message in (({"type": "FeatureCollection", "features": []}, "no features"), ([], "must be a GeoJSON FeatureCollection"),
                               ({**roads(), "crs": {"properties": {"name": "EPSG:26916"}}}, "another coordinate system.*WGS84")):
            with self.subTest(message), self.assertRaisesRegex(MapError, message):
                maps.normalize_geojson(wrong)
        with self.assertRaisesRegex(MapError, "broken.geojson is not valid JSON"):
            metsr.Map("broken", geojson=self.write("broken.geojson", '{"type": ')).roads()

    def test_ids_stay_text_exactly_as_written(self):
        document = roads()
        for item, value in zip(document["features"], ("-007", 12, 3.0)):
            item["properties"] = {"road_name": value, "id": "another"}
        document["features"][0]["geometry"] = {"type": "MultiLineString", "coordinates": [
            [[-86.9, 40.4], [-86.89, 40.4]], [[-86.88, 40.4], [-86.87, 40.41]]]}
        found, bounds, warnings = maps.normalize_geojson(document, "road_name")
        self.assertEqual([item["properties"]["id"] for item in found["features"]], ["-007", "12", "3"])
        for value, wanted in zip((bounds[0], bounds[1], bounds[3]), (-86.9, 40.4, 40.41)):
            self.assertAlmostEqual(value, wanted, places=6)
        self.assertEqual(warnings, [])

    def test_other_layers_may_lack_ids(self):
        point = {"type": "Feature", "properties": {}, "geometry": {"type": "Point", "coordinates": [-86.9, 40.4]}}
        zones, _, warnings = maps.normalize_geojson({"features": [point, point]}, layer="zones")
        self.assertEqual([item["properties"]["id"] for item in zones["features"]], ["0", "1"])
        self.assertIn("2 zones features had no 'id' and were numbered by position", warnings)
        buildings, _, warnings = maps.normalize_geojson({"features": [point, point]}, layer="buildings")
        self.assertEqual(([item["properties"] for item in buildings["features"]], warnings), ([{}, {}], []))


class ViewTest(MapCase):
    def test_nothing_given_differs_from_zero(self):
        plain, zero = self.pair("plain"), self.pair("zero", center=(0, 0), zoom=0, origin=(0, 0))
        west, south, east, north = plain.bounds()
        self.assertEqual(plain.view(), {"center": None, "zoom": None, "bounds": [west, south, east, north]})
        self.assertAlmostEqual((east - west) * 111320 * 0.7615, 300, delta=1)
        self.assertEqual({key: zero.view()[key] for key in ("center", "zoom")}, {"center": [0, 0], "zoom": 0})
        self.assertIsNone(plain.descriptor()["trajectory_origin"])
        self.assertEqual(plain.descriptor(origin=(5, 6))["trajectory_origin"], [5, 6])
        self.assertEqual(zero.descriptor(origin=(5, 6))["trajectory_origin"], [0, 0])
        self.assertNotIn("initial_x", plain.scenario().settings)
        self.assertEqual(zero.scenario().settings["initial_x"], 0)
        self.assertEqual(plain.bounds(), zero.bounds(), "the view moved the roads")
        self.assertIn("more than one degree away", " ".join(zero.validate()["warnings"]))

    def test_values_that_make_no_sense(self):
        for settings, message in (({"center": (37.8, -122.4)}, "latitude, longitude"), ({"center": (1, 2, 3)}, "two finite numbers"),
                                  ({"center": (float("inf"), 1)}, "two finite numbers"), ({"zoom": 25}, "between 0 and 24"),
                                  ({"zoom": True}, "between 0 and 24"), ({"origin": "0,0"}, "two finite numbers"),
                                  ({"layers": {"rivers": "a"}}, "Unknown map layers: rivers"), ({"version": "../2"}, "Map versions use"),
                                  ({"geojson": None, "network": None}, "needs a GeoJSON file, a SUMO network or both")):
            with self.subTest(settings), self.assertRaisesRegex(MapError, message):
                metsr.Map("campus", **{"network": "campus.net.xml", **settings})
        for name in ("", "a/b", "..", "a b"):
            with self.subTest(name=name), self.assertRaisesRegex(MapError, "Map names use"):
                metsr.Map(name, network="campus.net.xml")


class AlignmentTest(MapCase):
    def test_a_matching_pair(self):
        report = self.pair().check()
        found = report["alignment"]
        self.assertEqual((found["roads"], found["edges"], found["matched"], found["only_in_geojson"], found["only_in_network"]), (3, 3, 3, [], []))
        self.assertTrue(report["launchable"] and found["aligned"])
        self.assertLess(found["max_distance_m"], 0.02)
        self.assertEqual(report["warnings"], ["METS-R SIM will ignore 1 edges whose type is not a road for cars, for example path"])

    def test_a_shifted_pair_is_flagged_with_its_shift(self):
        report = self.pair(shift=(-2, 17)).validate()
        self.assertEqual(report["alignment"]["median_shift_m"], [-2.0, 17.0])
        self.assertEqual(report["alignment"]["median_distance_m"], 17.12)
        self.assertFalse(report["alignment"]["aligned"])
        self.assertTrue(report["valid"], "a shift is a warning, because the user may know better")
        self.assertIn("17.1 m from the SUMO edges (-2.0 m east, +17.0 m north at the median)", " ".join(report["warnings"]))

    def test_reversed_coordinates_are_noticed(self):
        """In Indiana both numbers of a reversed pair are valid degrees. The network shows that they are wrong."""
        document = roads()
        for item in document["features"]:
            item["geometry"]["coordinates"] = [point[::-1] for point in item["geometry"]["coordinates"]]
        alone = metsr.Map("alone", geojson=self.write("alone.geojson", document))
        self.assertIn("beyond 85 degrees. Check that each pair is [longitude, latitude]", " ".join(alone.validate()["warnings"]))
        report = metsr.Map("both", geojson=alone.geojson, network=self.write("both.net.xml", network_text())).validate()
        self.assertFalse(report["alignment"]["aligned"])
        self.assertGreater(report["alignment"]["median_distance_m"], 1e6)

    def test_unmatched_roads_are_listed(self):
        edges = dict(EDGES, extra=[(0, 0), (0, 50)])
        partly = metsr.Map("partly", geojson=self.write("partly.geojson", roads({**EDGES, "only-here": EDGES["3"], "path": [(0, 0), (10, 0)]})),
                           network=self.write("partly.net.xml", network_text(edges)))
        found = partly.validate()["alignment"]
        self.assertEqual([found[key] for key in ("matched", "only_in_geojson", "only_in_network", "never_driven")], [3, ["only-here"], ["extra"], ["path"]])
        self.assertIn("1 roads are drawn but never have traffic, because METS-R SIM ignores their edge type, for example path", partly.validate()["warnings"])
        apart = metsr.Map("apart", id_field="name", network=partly.network,
                          geojson=self.write("apart.geojson", roads({f"other {key}": value for key, value in EDGES.items()}, key="name")))
        self.assertIn("No road ID appears in both", apart.validate()["errors"][0])

    def test_networks_that_cannot_be_used(self):
        for text, message in ((network_text(kind="footway"), "no edge that METS-R SIM would load"), (network_text(text="!"), "no projection"),
                              ("<network/>", "is not a SUMO network"), ("<net><edge", "is not valid XML")):
            with self.subTest(message):
                item = metsr.Map("bad", network=self.write("bad.net.xml", text))
                self.assertIn(message, " ".join(item.validate()["errors"]))
                with self.assertRaisesRegex(MapError, message):
                    item.check()
        with self.assertRaisesRegex(MapError, "not found"):
            metsr.Map("gone", network=self.folder / "gone.net.xml").check()

    def test_a_map_without_a_network_is_for_display_only(self):
        item = metsr.maps.import_map(self.write("sketch.geojson", roads()))
        report = item.check()
        self.assertEqual((report["valid"], report["launchable"], report["alignment"]), (True, False, None))
        started = self.simulators()
        with self.assertRaisesRegex(MapError, "display only. Add a SUMO network"):
            self.launch("sketch")
        self.assertEqual(started, [])

    def test_a_network_alone_draws_its_own_roads(self):
        item = metsr.Map("sumo", network=self.write("sumo.net.xml", network_text()))
        self.assertEqual({road["properties"]["id"] for road in item.roads()["features"]}, set(EDGES))
        for point, wanted in zip(item.roads()["features"][0]["geometry"]["coordinates"], roads()["features"][0]["geometry"]["coordinates"]):
            self.assertAlmostEqual(point[0], wanted[0], places=6)
            self.assertAlmostEqual(point[1], wanted[1], places=6)


@needs_repository_maps
class RepositoryMapsTest(unittest.TestCase):
    def test_carla_road_pairs(self):
        """Each CARLA town has matching GeoJSON and SUMO road IDs, including non-driving edges."""
        found = {}
        for item in maps._bundled().values():
            if item.geojson is not None:
                report = item.check()  # Duplicate or missing IDs and broken geometry are errors.
                found[item.name] = report["alignment"]
                with self.subTest(item.name):
                    self.assertEqual((found[item.name]["only_in_geojson"], found[item.name]["only_in_network"]), ([], []))
                    self.assertTrue(found[item.name]["aligned"])
                    self.assertLess(found[item.name]["median_distance_m"], 2)
        self.assertEqual(set(found), {f"Town{n:02d}" for n in (1, 2, 3, 4, 5, 6, 7, 10, 12)})
        ignored = {name: len(item["never_driven"]) for name, item in found.items() if item["never_driven"]}
        self.assertEqual(ignored, {"Town03": 14, "Town07": 6})
        self.assertEqual(sum(item["matched"] for item in found.values()) + sum(ignored.values()), 2776)

    def test_the_preview_of_a_large_map(self):
        begin = time.monotonic()
        page = metsr.maps.get_map("Town12").preview()
        self.assertLess(time.monotonic() - begin, 20)
        self.assertLess(len(page), 10_000_000)
        self.assertIn('"name":"Town12"', page)


class PackageTest(MapCase):
    def python(self, code):
        """Run code in another process that starts in another folder."""
        elsewhere = self.folder / "another folder"
        elsewhere.mkdir(exist_ok=True)
        done = subprocess.run([sys.executable, "-c", code], cwd=elsewhere, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stdout.strip()

    def test_a_package_moves_to_another_machine(self):
        zones = {"features": [{"type": "Feature", "properties": {"id": "west", "capacity": 7}, "geometry": {
            "type": "Point", "coordinates": roads()["features"][0]["geometry"]["coordinates"][0]}}]}
        item = self.pair(center=(-86.9, 40.4), zoom=15.5, origin=(0, 0), layers={"zones": self.write("zones/campus.geojson", zones)},
                         title="The campus", attribution="Somebody", license="CC0", version="2024.1")
        package = item.export(self.folder / "campus.zip")
        with zipfile.ZipFile(package) as archive:
            self.assertEqual(sorted(archive.namelist()), ["campus.geojson", "campus.net.xml", "map.json", "zones_campus.geojson"])
            self.assertNotIn(self.folder.name, archive.read("map.json").decode(), "the package names a folder of this machine")
        (self.folder / "elsewhere").mkdir()
        moved = shutil.move(package, self.folder / "elsewhere" / "received.zip")
        for path in (item.geojson, item.network, item.layers["zones"]):
            path.unlink()
        with mock.patch.dict("os.environ", METSR_HOME=str(self.folder / "their home")):
            metsr.maps.import_map(moved)
            Path(moved).unlink()
            again = json.loads(self.python(
                "import json, metsr; m = metsr.maps.get_map('campus'); r = m.check(); s = metsr.resolve_config('campus'); print(json.dumps("
                "[m.version, m.center, m.zoom, m.origin, m.title, m.license, r['alignment']['matched'], str(m.network), s.get('facilities'), m.fingerprint()]))"))
            here = metsr.maps.get_map("campus")
        self.assertEqual(again[:7], ["2024.1", [-86.9, 40.4], 15.5, [0, 0], "The campus", "CC0", 3])
        self.assertTrue(Path(again[7]).is_relative_to(self.folder / "their home"), again[7])
        self.assertEqual(again[8]["zones"][0] | {"x": 0, "y": 0}, {"name": "west", "x": 0, "y": 0, "degrees": True, "capacity": 7})
        self.assertEqual(again[9], here.fingerprint())

    def test_the_name_of_a_map_is_a_scenario(self):
        metsr.maps.import_map(self.pair().export(self.folder / "one.zip"))
        metsr.maps.import_map(metsr.get_map("Intersection").export(self.folder / "two.zip"), name="our-junction")
        for name, problem in (("campus", "TrafficSignal-v0 needs signals, which scenario 'campus' does not have"), ("our-junction", "TrafficSignal-v0 supports only: intersection")):
            with self.subTest(name):
                report = metsr.check_compatibility("TrafficSignal-v0", name)
                self.assertEqual((metsr.get_scenario(name).name, report["scenario"], report["compatible"], report["problems"][0]), (name, name, False, problem))
        own = replace(metsr.get_task("TrafficSignal-v0"), id="OurJunction-v0", scenarios=("our-junction",), default_scenario="our-junction", extras=())
        self.assertEqual(metsr.check_compatibility(own), {"task": "OurJunction-v0", "scenario": "our-junction", "compatible": True, "problems": []})
        with self.assertRaisesRegex(metsr.MetsrError, "campuss"):
            metsr.get_scenario("campuss")

    def test_versions_and_a_failed_import(self):
        first = metsr.maps.import_map(self.pair().export(self.folder / "one.zip"))
        self.write("campus.geojson", roads(dict(list(EDGES.items())[:2])))
        with self.assertRaisesRegex(MapError, "version 1 already exists. Use another version, or replace=True"):
            metsr.maps.import_map(self.folder / "campus.geojson")
        second = metsr.maps.import_map(self.folder / "campus.geojson", version="2")
        self.assertEqual((metsr.maps.get_map("campus").version, len(second.roads()["features"])), ("2", 2))
        self.assertEqual(metsr.maps.get_map("campus", "1").fingerprint(), first.fingerprint())
        broken = roads()
        broken["features"][1]["geometry"]["coordinates"][0] = [500000, 4000000]
        for source, options in ((self.write("campus.geojson", broken), {"version": "2", "replace": True}), (self.write("package.zip", "no archive"), {}),
                                (self.write("notes.txt", "?"), {"name": "campus"})):
            with self.subTest(source.name), self.assertRaises(MapError):
                metsr.maps.import_map(source, **options)
        self.assertEqual(self.python("import metsr; m = metsr.maps.get_map('campus'); print(m.version, len(m.roads()['features']))"), "2 2")
        self.assertEqual(sorted(path.name for path in (self.folder / "home" / "maps" / "campus").iterdir()), ["1", "2", "current.json"])
        with mock.patch("metsr.maps.os.replace", side_effect=[None, PermissionError("in use"), None]) as replaced, self.assertRaises(PermissionError):
            metsr.maps.register_map(second, replace=True)
        self.assertEqual(replaced.call_args.args[1], self.folder / "home" / "maps" / "campus" / "2", "the old version was not put back")
        with self.assertRaisesRegex(MapError, "name of a bundled map"):
            metsr.maps.import_map(self.write("Town05.geojson", roads()))
        metsr.maps.remove_map("campus")
        with self.assertRaisesRegex(MapError, "Unknown map 'campus'"):
            metsr.maps.get_map("campus")

    def test_unsafe_and_incomplete_packages(self):
        manifest = {"format": "metsr-map", "format_version": 1, "name": "guest", "geojson": "roads.geojson"}
        def package(members, count=0):
            path = self.folder / "guest.zip"
            with zipfile.ZipFile(path, "w") as archive:
                for name, content in members:
                    archive.writestr(name, content if isinstance(content, str) else json.dumps(content))
                for number in range(count):
                    archive.writestr(f"{number}.txt", "")
            return path
        good = ("roads.geojson", roads())
        link = zipfile.ZipInfo("roads.geojson")
        link.external_attr = 0o120777 << 16
        for members, message in (
                ([("map.json", manifest), good, ("../evil.txt", "")], "Unsafe file name"),
                ([("map.json", manifest), good, ("C:/evil.txt", "")], "Unsafe file name"),
                ([("map.json", manifest), good, ("/evil.txt", "")], "Unsafe file name"),
                ([("map.json", manifest), good, ("ROADS.geojson", "")], "lists 'ROADS.geojson' twice"),
                ([("map.json", manifest), (link, "/etc/passwd")], "contains a link"),
                ([("map.json", manifest)], "lists 'roads.geojson' for geojson, but the package does not contain it"),
                ([good], "has no map.json"),
                ([("map.json", "{"), good], "map.json is not valid JSON"),
                ([("map.json", {**manifest, "format": "other"}), good], '"format": "metsr-map"'),
                ([("map.json", {**manifest, "format_version": 2}), good], "format version 2. This release reads version 1"),
                ([("map.json", {**manifest, "geojson": "../../roads.geojson"}), good], "Unsafe file name"),
                ([("map.json", {**manifest, "name": None}), good], "has no name")):
            with self.subTest(message), self.assertRaisesRegex(MapError, message):
                metsr.maps.import_map(package(members))
        with self.assertRaisesRegex(MapError, "has 72 files. The limit is 64"):
            metsr.maps.import_map(package([("map.json", manifest), good], count=70))
        with mock.patch("metsr.maps.MAX_BYTES", 100), self.assertRaisesRegex(MapError, "larger than"):
            metsr.maps.import_map(package([("map.json", manifest), good]))
        self.assertFalse((self.folder / "home" / "maps").exists() and any((self.folder / "home" / "maps").iterdir()))
        self.assertFalse((self.folder / "evil.txt").exists() or (self.folder.parent / "evil.txt").exists())
        metsr.maps.import_map(package([("map.json", manifest), good]))

    def test_a_run_keeps_the_map_it_used(self):
        self.simulators()
        metsr.maps.import_map(self.pair().export(self.folder / "one.zip"))
        with self.launch("campus") as session:
            session.tick(1)
        self.write("campus.geojson", roads(dict(list(EDGES.items())[:2])))
        metsr.maps.import_map(self.folder / "campus.geojson", version="2")
        saved = metsr.load_run(session.run_dir)
        self.assertEqual((saved.map().version, len(saved.map().roads()["features"]), saved.problems()), ("1", 3, []))
        self.assertEqual(json.loads((session.run_dir / "map.json").read_text(encoding="utf-8"))["fingerprint"], metsr.maps.get_map("campus", "1").fingerprint())
        metsr.maps.import_map(self.folder / "campus.geojson", version="1", replace=True)
        self.assertRegex(" ".join(metsr.load_run(session.run_dir).problems()), "(?i)map .*changed")

    def test_a_run_needs_a_network(self):
        with self.assertRaisesRegex(ConfigurationError, "no network_file"):
            metsr.resolve_config({"name": "nowhere", "network_file": None}).validate()
