import json
import tempfile
import unittest
from pathlib import Path

from demo.transit_dashboard.default_plan import load_first_route, MAPPING_FILE
from utils.transit import TransitService
from demo.transit_dashboard.tests.test_transit import NETWORK, FakeClient


class DefaultPlanTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.network = Path(temporary.name) / "network.xml"
        self.network.write_text(NETWORK.replace(
            'netOffset="10,20"',
            'netOffset="10,20" projParameter="+proj=utm +zone=16 +datum=WGS84 +units=m"'),
            encoding="utf-8")
        self.mapping = Path(temporary.name) / "mapping.json"
        self.route = {"stops": [[-87, 0], [-86.99, 0]],
                      "stop_zones": [901, 902], "assigned_links": ["a", "d"],
                      "route_links": ["d", "b", "a"]}
        self.mapping.write_text(json.dumps({"z-first": self.route, "a-second": self.route}),
                                encoding="utf-8")
        self.client = FakeClient()
        self.service = TransitService(client=self.client, network_file=self.network)

    def load(self):
        return load_first_route(self.network, self.service.road_index, self.mapping)

    def test_first_file_entry_preserves_stop_order_and_reference_links(self):
        plan = self.load()
        self.assertEqual(plan["lines"][0]["id"], "z-first")
        self.assertEqual([s["road_id"] for s in plan["stops"]], ["a", "d"])
        self.assertEqual(plan["lines"][0]["stops"], ["stop-1", "stop-2"])
        self.assertEqual(plan["lines"][0]["route_links"], ["d", "b", "a"])
        # UTM zone 16's central meridian; do not add SUMO's netOffset.
        self.assertAlmostEqual(plan["stops"][0]["x"], 500000, places=5)
        self.assertAlmostEqual(plan["stops"][0]["y"], 0, places=5)
        self.assertGreater(plan["stops"][1]["x"], plan["stops"][0]["x"] + 1000)

    def test_reference_links_survive_save_but_are_not_sent_as_driving_paths(self):
        self.service.set_scenario(self.load())
        self.assertEqual(self.service.state()["lines"][0]["route_links"], ["d", "b", "a"])
        self.service.deploy(0)
        route_commands = [c for c in self.client.commands if c[0] == "route"]
        self.assertEqual(route_commands, [("route", "z-first", [1, 2], ["a", "d"])])

    def test_other_networks_and_schematic_previews_keep_generic_plan(self):
        self.assertIsNone(load_first_route(self.network, {}, self.mapping))
        self.assertIsNone(load_first_route(self.network.with_name("absent.xml"), {}, self.mapping))

    def test_ineligible_source_stop_fails_instead_of_being_silently_dropped(self):
        self.service.road_index["a"]["stop_eligible"] = False
        with self.assertRaisesRegex(ValueError, "both incoming and outgoing"):
            self.load()

    def test_bundled_data_starts_with_requested_birmingham_route(self):
        mapping = json.loads(MAPPING_FILE.read_text(encoding="utf-8"))
        self.assertEqual(next(iter(mapping)), "100_36_1")
        route = mapping["100_36_1"]
        self.assertEqual(len(route["stops"]), 18)
        self.assertEqual(len(route["assigned_links"]), 18)
        self.assertEqual(len(route["route_links"]), 268)


if __name__ == "__main__":
    unittest.main()
