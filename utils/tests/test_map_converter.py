"""Offline source conversion checks. No CARLA server or Docker needed."""

from importlib.util import find_spec
import math
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

from utils.map_converter import CARLA_ROOT, compiler, convert_map, destination, paired_xodr
from utils.map_converter.network import Network, check_topology, length, partition, points, validate
from utils.map_converter.osm import lane_shape, rebuild


OSM = """<osm version="0.6">
  <node id="1" lat="40.001" lon="-86.0"/>
  <node id="2" lat="40.001" lon="-86.001"/>
  <node id="3" lat="40.001" lon="-86.002"/>
  <node id="4" lat="40.000" lon="-86.001"/>
  <node id="5" lat="40.0001" lon="-86.00101"><tag k="ele" v="4"/></node>
  <way id="12">
    <nd ref="1"/><nd ref="2"/><nd ref="3"/>
    <tag k="highway" v="residential"/><tag k="lanes" v="2"/><tag k="maxspeed" v="30"/>
  </way>
  <way id="13">
    <nd ref="2"/><nd ref="5"/><nd ref="4"/>
    <tag k="highway" v="secondary"/><tag k="oneway" v="yes"/>
  </way>
</osm>"""


def available(flag):
    try:
        exe, env = compiler(None)
        return flag in subprocess.check_output([exe, "--help"], text=True, env=env)
    except (OSError, subprocess.CalledProcessError):
        return False


class NetworkChecks(unittest.TestCase):
    def test_point_split_transfers_length_only_once(self):
        # Two turns share the same approach. Moving its endpoint must also
        # move the start of the nonzero turn without changing its route.
        net = Network(ET.fromstring("""<net>
          <location netOffset="0,0"/>
          <edge id="a"><lane id="a_0" shape="-2,0 0,0"/></edge>
          <edge id="b"><lane id="b_0" shape="0,0 2,0"/></edge>
          <edge id="c"><lane id="c_0" shape="0,1 0,2"/></edge>
          <edge id=":x" function="internal"><lane id=":x_0" shape="0,0 0,0"/></edge>
          <edge id=":y" function="internal"><lane id=":y_0" shape="0,0 0,1"/></edge>
          <connection from="a" to="b" fromLane="0" toLane="0" via=":x_0"/>
          <connection from="a" to="c" fromLane="0" toLane="0" via=":y_0"/>
          <connection from=":x" to="b" fromLane="0" toLane="0"/>
          <connection from=":y" to="c" fromLane="0" toLane="0"/>
        </net>"""))
        with patch("utils.map_converter.osm.source_sections", return_value=({}, {})):
            report, changed, joins = rebuild(None, net)
        self.assertEqual(report["cut_lane_ends"], 2)
        self.assertAlmostEqual(length(points(net.lanes[":x_0"])), .1)
        for a, b, chain in joins:
            line = [pt for k in [a, *chain, b] for pt in points(net.lanes[k])]
            self.assertAlmostEqual(length(line), 4)
        with TemporaryDirectory() as folder:
            path = Path(folder) / "split.net.xml"
            ET.ElementTree(net.root).write(path)
            self.assertEqual(validate(path, changed, joins)["max_join_gap_m"], 0)

    def test_center_lane_roundoff(self):
        line = [(1382., 88., 0.), (1381., 86., 1.), (1354., 37., 0.)]
        self.assertEqual(lane_shape(line, -4.44e-16, [line[0], line[-1]]), line)

    def test_names(self):
        self.assertEqual(destination(Path("x.osm.xml")), Path("x.net.xml"))
        self.assertEqual(destination(Path("x.osm")), Path("x.net.xml"))
        source = CARLA_ROOT / "Town10/facility/road/Town10HD.xodr"
        self.assertEqual(destination(source).name, "Town10.net.xml")
        self.assertEqual(paired_xodr(destination(source)), source)

    def test_partition_includes_elevation(self):
        parts = partition([(0, 0, 0), (0, 3, 4), (1, 3, 4)], [1, 1, 1])
        for part in parts:
            self.assertAlmostEqual(length(part), 2)
        self.assertEqual(parts[0][-1], parts[1][0])
        self.assertEqual(parts[1][-1], parts[2][0])

    def test_corrupt_indices_and_lengths(self):
        root = ET.parse(CARLA_ROOT / "Town05/facility/road/Town05.net.xml").getroot()
        net = Network(root)
        request = root.find("junction/request")
        old = request.get("foes")
        request.set("foes", "X")
        with self.assertRaisesRegex(ValueError, "foes"):
            check_topology(net)
        request.set("foes", old)
        signal = root.find("connection[@tl]")
        index = signal.get("linkIndex")
        signal.set("linkIndex", "999999")
        with self.assertRaisesRegex(ValueError, "link index"):
            check_topology(net)
        signal.set("linkIndex", index)
        lane = root.find("edge/lane")
        lane.set("length", "0")
        with TemporaryDirectory() as folder:
            path = Path(folder) / "bad.net.xml"
            ET.ElementTree(root).write(path)
            with self.assertRaisesRegex(ValueError, "length"):
                validate(path, {lane.get("id")}, [])


class ConversionTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.tmp = Path(folder.name)

    def test_reject_bad_destinations_and_resolutions(self):
        src = self.tmp / "sample.osm"
        src.write_text(OSM)
        with self.assertRaises(ValueError):
            convert_map(src, src, force=True)
        for value in (0, -1, math.inf, math.nan):
            with self.assertRaises(ValueError):
                convert_map(src, resolution=value)
        self.assertEqual(src.read_text(), OSM)

    @unittest.skipUnless(available("--osm.turn-lanes"), "requires SUMO netconvert")
    def test_osm_direction_speed_and_bend(self):
        src = self.tmp / "roads.osm.xml"
        src.write_text(OSM)
        report = convert_map(src, strict=True)
        out = self.tmp / "roads.net.xml"
        net = Network(ET.parse(out).getroot())
        self.assertEqual(report["source_edges"], 5)
        self.assertIn("13", net.edges)
        self.assertNotIn("-13", net.edges)
        self.assertAlmostEqual(float(net.lanes["12#0_0"].get("speed")), 30/3.6, places=4)
        bend = list(points(net.edges["13"]))[1]
        self.assertAlmostEqual(bend[2], 4)
        self.assertIn(bend, list(points(net.lanes["13_0"])))
        self.assertLess(report["validation"]["max_join_gap_m"], .001)
        self.assertEqual(set(self.tmp.iterdir()), {src, out})
        with self.assertRaises(FileExistsError):
            convert_map(src)
        with patch("utils.map_converter.validate", side_effect=ValueError("bad join")):
            previous = out.read_bytes()
            with self.assertRaisesRegex(ValueError, "bad join"):
                convert_map(src, force=True)
            self.assertEqual(out.read_bytes(), previous)

    @unittest.skipUnless(find_spec("carla") and available("--junctions.endpoint-shape"),
                         "requires CARLA and SUMO with OpenDRIVE junction support")
    def test_short_lane_and_continuous_split(self):
        src = CARLA_ROOT / "Town06/facility/road/Town06.xodr"
        out = self.tmp / "Town06.net.xml"
        out.write_text("must never be used as an input")
        report = convert_map(src, out, force=True)
        checks = report["validation"]
        self.assertLess(checks["max_endpoint_m"], .001)
        self.assertLess(checks["max_turn_sample_m"], .025)
        self.assertEqual(checks["max_join_gap_m"], 0)
        self.assertGreater(checks["conflict_rows"], 0)
        self.assertFalse(report["omitted_sections"])
        lanes = Network(ET.parse(out).getroot()).lanes
        short = list(points(lanes["-62_0"]))
        self.assertAlmostEqual(length(short), .9, places=3)
        self.assertLess(short[0][1], short[-1][1])
        self.assertEqual(list(points(lanes[":64.62_0_0"]))[-1], short[0])
        self.assertEqual(next(points(lanes[":747_6_0"])), short[-1])
        self.assertEqual(list(self.tmp.iterdir()), [out])

    @unittest.skipUnless(find_spec("carla") and available("--junctions.endpoint-shape"),
                         "requires CARLA and SUMO with OpenDRIVE junction support")
    def test_town03_preserves_explicit_movements(self):
        src = CARLA_ROOT / "Town03/facility/road/Town03.xodr"
        report = convert_map(src, self.tmp / "Town03.net.xml")
        self.assertEqual(report["sampled_movements"], 224)
        self.assertFalse(report["unmatched_movements"])
        self.assertFalse(report["inferred_paths"])


if __name__ == "__main__":
    unittest.main()
