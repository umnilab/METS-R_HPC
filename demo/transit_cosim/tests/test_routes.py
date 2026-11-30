"""The displayed Town12 trace must become the native bus's scheduled paths."""
import copy
import json
import tempfile
import unittest
from pathlib import Path

from demo.transit_dashboard.tests.test_transit import FakeClient
from utils.transit import TransitService
from utils.transit_routes import fixed_route_paths


class FixedRouteTests(unittest.TestCase):
    def setUp(self):
        self.scenario = json.loads((Path(__file__).parents[1] / "scenario.json").read_text(encoding="utf-8"))
        self.links = self.scenario["lines"][0]["route_links"]
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.network = Path(self.temp.name) / "loop.net.xml"
        edges = [f'<edge id="{road}"><lane shape="{i * 30},0 {i * 30 + 30},0"/></edge>'
                 for i, road in enumerate(self.links)]
        connections = [f'<connection from="{a}" to="{b}"/>'
                       for a, b in zip(self.links, self.links[1:] + self.links[:1])]
        # A tempting shortcut exists, but a supplied trace must never take it.
        connections.append('<connection from="-524" to="-681"/>')
        self.network.write_text("<net>" + "".join(edges + connections) + "</net>", encoding="utf-8")
        self.client = FakeClient()
        self.service = TransitService(self.client, city="Town12", network_file=self.network,
                                      step_size=0.1, fixed_routes=True)
        self.service.set_scenario(self.scenario)

    def test_native_paths_cover_all_displayed_links_and_return_to_origin(self):
        state = self.service.deploy(0)
        route = next(c for c in self.client.commands if c[:2] == ("route", "town12-loop"))
        self.assertEqual(route[2], [1, 2, 3, 4, 1])
        self.assertEqual(route[3], ["-524", "-681", "350", "522", "-524"])
        self.assertEqual(route[4], [
            ["-524", "-525", "-526", "-527", "-681"],
            ["-681", "-682", "-683", "-338", "327", "350"],
            ["350", "921", "920", "658", "657", "522"],
            ["522", "521", "-524"],
        ])
        flattened = route[4][0] + [road for path in route[4][1:] for road in path[1:]]
        self.assertEqual(flattened, self.links + self.links[:1])
        runs = next(c for c in self.client.commands if c[0] == "runs")
        self.assertEqual(runs[2][:2], [[1] * 5, [1201] * 5])
        # The return is a timetable entry, not an extra UI stop/demand pair.
        self.assertEqual(len(state["stops"]), 4)
        self.assertEqual(len(list(self.service._bus_pairs())), 6)

    def test_bus_starts_on_one_stop_holding_route_with_real_runs_already_queued(self):
        self.service.deploy(0)
        holding = "__transit_start__town12-loop"
        self.assertIn(("route", holding, [1], ["-524"]), self.client.commands)
        bus = next(c for c in self.client.commands if c[0] == "bus")
        self.assertEqual(bus, ("bus", holding, 2))
        self.assertLess(next(i for i, c in enumerate(self.client.commands) if c[0] == "runs"),
                        self.client.commands.index(bus))

    def test_invalid_displayed_paths_are_rejected_before_any_simulator_mutation(self):
        for links in (["unknown"], self.links[::-1], ["-524", "350"],
                      self.links[:6] + self.links[:1]):
            with self.subTest(links=links):
                plan = copy.deepcopy(self.scenario)
                plan["lines"][0]["route_links"] = links
                with self.assertRaises(ValueError):
                    self.service.set_scenario(plan)
                self.assertEqual(self.service.lines[0]["route_links"], self.links)
                self.assertFalse(self.client.commands)
                self.assertFalse(self.service.deployment_started)

    def test_missing_trace_is_computed_once_and_same_path_is_displayed_and_sent(self):
        plan = copy.deepcopy(self.scenario)
        del plan["lines"][0]["route_links"]
        state = self.service.set_scenario(plan)
        self.assertEqual(state["lines"][0]["route_links"][:2], ["-524", "-681"])
        self.service.deploy(0)
        route = next(c for c in self.client.commands if c[:2] == ("route", "town12-loop"))
        flattened = route[4][0] + [road for path in route[4][1:] for road in path[1:]]
        self.assertEqual(flattened[:-1], state["lines"][0]["route_links"])

    def test_missing_return_connection_fails_while_plan_is_editable(self):
        self.service.road_index["521"]["next"] = []
        plan = copy.deepcopy(self.scenario)
        del plan["lines"][0]["route_links"]
        with self.assertRaisesRegex(ValueError, "return leg"):
            self.service.set_scenario(plan)
        self.assertFalse(self.client.commands)

    def test_holding_route_name_collision_is_checked_before_creating_zones(self):
        self.client.query_bus_route = lambda: {"routeNames": ["__transit_start__town12-loop"]}
        with self.assertRaisesRegex(ValueError, "already contains"):
            self.service.deploy(0)
        self.assertFalse(self.client.commands)

    @unittest.skipUnless((Path(__file__).parents[3] / "data/CARLA/Town12/facility/road/Town12.net.xml").is_file(),
                         "optional Town12 map is absent")
    def test_real_town12_paths_include_every_directed_connection(self):
        network = Path(__file__).parents[3] / "data/CARLA/Town12/facility/road/Town12.net.xml"
        service = TransitService(network_file=network, fixed_routes=True)
        service.set_scenario(self.scenario)
        paths = fixed_route_paths(service.lines[0], service.stops, service.road_index)
        self.assertEqual(len(paths), 4)
        for path in paths:
            for a, b in zip(path, path[1:]):
                self.assertIn(b, service.road_index[a]["next"])


if __name__ == "__main__":
    unittest.main()
