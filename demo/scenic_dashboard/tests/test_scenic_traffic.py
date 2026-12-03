"""Offline regression tests for the Town12 traffic endpoint constraints."""
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard.support import town12_traffic as traffic


class TrafficGeometryTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "roads.net.xml"

    def write_map(self, edges):
        self.path.write_text('<net><location netOffset="100,200"/>' + edges + '</net>')

    def edge(self, road, shape, *, native=None, kind="driving", function="", lane_type="driving",
             permission="", original=None, width="3"):
        native = native or str(road)
        original = original or f"{road}_-1"
        return (f'<edge id="{native}" type="{kind}" function="{function}">'
                f'<lane id="{native}_0" type="{lane_type}" width="{width}" {permission} '
                f'shape="{shape}"><param key="origId" value="{original}"/></lane></edge>')

    def test_shifted_coordinates_inside_outside_crossing_and_split_roads(self):
        self.write_map(
            self.edge("center", "800,-4700 900,-4600")
            + self.edge("outside", "100,-4700 200,-4600")
            # Both endpoints outside; the actual lane crosses the entire box.
            + self.edge("crossing", "100,-4700 2000,-4700")
            + self.edge("split", "800,-4700 900,-4600", native="split#0")
            + self.edge("split", "100,-4700 200,-4600", native="split#1")
            # The centerline is inside but its lane extends outside the box.
            + self.edge("boundary", "601,-4700 601,-4600", width="4")
        )
        inbound = traffic.traffic_parameters(self.path, "to_city_center")
        self.assertEqual(inbound["traffic_origin_roads"], ("outside",))
        self.assertEqual(inbound["traffic_destination_roads"], ("center",))
        outbound = traffic.traffic_parameters(self.path, "from_city_center")
        self.assertEqual(outbound["traffic_origin_roads"], ("center",))
        self.assertEqual(outbound["traffic_destination_roads"], ("outside",))
        uniform = traffic.traffic_parameters(self.path, "uniform")
        self.assertEqual(uniform["traffic_origin_roads"],
                         ("boundary", "center", "crossing", "outside", "split"))
        self.assertEqual(uniform["traffic_origin_roads"], uniform["traffic_destination_roads"])

    def test_only_ordinary_passenger_driving_lanes_and_original_road_ids(self):
        shape = "800,-4700 900,-4600"
        self.write_map(
            self.edge("valid", shape, native="native#42", original="valid_-1 other_2")
            + self.edge("shoulder", shape, lane_type="shoulder")
            + self.edge("parking", shape, lane_type="parking")
            + self.edge("sidewalk", shape, kind="sidewalk")
            + self.edge("internal", shape, function="internal")
            + self.edge("colon", shape, native=":junction")
            + self.edge("bus", shape, permission='allow="bus"')
            + self.edge("denied", shape, permission='disallow="passenger"')
            + self.edge("closed", shape, permission='disallow="all"')
        )
        self.assertEqual(traffic.traffic_parameters(self.path, "uniform")["traffic_origin_roads"],
                         ("other", "valid"))

    def test_directional_pattern_requires_both_endpoint_groups(self):
        self.write_map(self.edge("outside", "100,-4700 200,-4600"))
        with self.assertRaisesRegex(ValueError, "both wholly inside and outside the central region"):
            traffic.traffic_parameters(self.path, "to_city_center")
        self.assertEqual(traffic.traffic_parameters(self.path, "uniform")["traffic_origin_roads"],
                         ("outside",))
        with self.assertRaisesRegex(ValueError, "traffic_pattern"):
            traffic.traffic_parameters(self.path, "unknown")


class DestinationRoutingTests(unittest.TestCase):
    def setUp(self):
        class SimulationCreationError(Exception):
            pass
        self.error = SimulationCreationError
        self.original = Mock(return_value=["origin", "center-native"])
        self.routing = ModuleType("scenic.simulators.metsr.routing_utils")
        self.routing.choose_destination_route = self.original
        self.routing.SimulationCreationError = self.error
        scenic = ModuleType("scenic")
        simulators = ModuleType("scenic.simulators")
        metsr = ModuleType("scenic.simulators.metsr")
        scenic.simulators, simulators.metsr, metsr.routing_utils = simulators, metsr, self.routing
        self.modules = patch.dict("sys.modules", {
            "scenic": scenic, "scenic.simulators": simulators,
            "scenic.simulators.metsr": metsr,
            "scenic.simulators.metsr.routing_utils": self.routing,
        })
        self.modules.start()
        self.addCleanup(self.modules.stop)
        self.restore = traffic.install_destination_routing()
        self.addCleanup(self.restore)
        self.center = SimpleNamespace(location="center")
        self.outside = SimpleNamespace(location="outside")
        self.unmapped = SimpleNamespace(location="unmapped")
        waypoints = {
            "center": SimpleNamespace(road_id=7, lane_id=-1),
            "outside": SimpleNamespace(road_id=8, lane_id=-1),
            "unmapped": SimpleNamespace(road_id=7, lane_id=-2),
        }
        self.simulation = SimpleNamespace(
            spawn_points=[self.outside, self.center, self.unmapped],
            map=SimpleNamespace(get_waypoint=Mock(side_effect=waypoints.get)),
            metsr_client=SimpleNamespace(query_route_between_roads=Mock()),
            metsr_state=SimpleNamespace(valid_roads=["origin", "center-native", "outside-native"],
                                       metadata=SimpleNamespace(
                lane_mapping={"7_-1": ("center-native_0",), "7_-2": (":connector_0",),
                              "8_-1": ("outside-native_0",)},
                lane_indices={"center-native_0": 0, "outside-native_0": 0},
            )),
        )
        self.obj = SimpleNamespace(name="car_0", demand_destination_roads=("7",))
        self.placement = {"route_origin": "origin", "route_query_origin": "origin"}

    def route(self):
        return self.routing.choose_destination_route(self.simulation, self.obj, self.placement)

    def test_only_selected_mapped_spawns_and_does_not_mutate_simulation(self):
        original_spawns = self.simulation.spawn_points
        self.assertEqual(self.route(), ["origin", "center-native"])
        proxy = self.original.call_args.args[0]
        self.assertEqual(proxy.spawn_points, (self.center,))
        self.assertIs(proxy.map, self.simulation.map)
        self.assertIs(self.simulation.spawn_points, original_spawns)
        self.assertEqual(len(original_spawns), 3)
        self.route()
        self.assertEqual(self.simulation.map.get_waypoint.call_count, 3)

    def test_ego_and_hazards_keep_native_routing_and_restore_is_idempotent(self):
        self.obj = SimpleNamespace(name="ego")
        self.route()
        proxy = self.original.call_args.args[0]
        self.assertIs(proxy.spawn_points, self.simulation.spawn_points)
        self.assertIs(proxy.metsr_state, self.simulation.metsr_state)
        self.restore()
        self.restore()
        self.assertIs(self.routing.choose_destination_route, self.original)

    def test_ego_receives_physical_roads_from_current_response_without_mutating_client(self):
        self.obj = SimpleNamespace(name="ego")
        response = {"status": "ok", "data": [{"segmentIds": ["origin", "opaque-connector", "center-native"]}]}
        query = self.simulation.metsr_client.query_route_between_roads
        query.return_value = response
        self.original.side_effect = lambda sim, *_args, **_kwargs: sim.metsr_client.query_route_between_roads(
            "origin", "center-native")["data"][0].get("roadIds", [])
        self.assertEqual(self.route(), ["origin", "center-native"])
        self.assertNotIn("roadIds", response["data"][0])
        self.assertIs(self.simulation.metsr_client.query_route_between_roads, query)

    def test_legacy_routes_and_query_arguments_are_preserved(self):
        response = {"data": [{"roadIds": ["origin", "center-native"]}]}
        query = self.simulation.metsr_client.query_route_between_roads
        query.return_value = response
        self.route()
        client = self.original.call_args.args[0].metsr_client
        self.assertEqual(client.query_route_between_roads("origin", "center-native", access_category="private_ev"),
                         response)
        query.assert_called_once_with("origin", "center-native", access_category="private_ev")

    def test_missing_spawns_or_unreachable_destinations_never_fall_back(self):
        self.obj.demand_destination_roads = ("missing",)
        with self.assertRaisesRegex(self.error, "No mapped CARLA destination"):
            self.route()
        self.original.assert_not_called()
        self.obj.demand_destination_roads = ("7",)
        self.original.side_effect = self.error("no route")
        with self.assertRaisesRegex(self.error, "No reachable destination.*selected"):
            self.route()
        self.assertEqual(self.original.call_count, 1)

    def test_native_route_must_end_on_selected_roads(self):
        self.original.return_value = ["origin", "outside-native"]
        with self.assertRaisesRegex(self.error, "ended outside"):
            self.route()

    def test_new_simulation_refreshes_spawn_mapping(self):
        self.route()
        self.simulation = SimpleNamespace(**vars(self.simulation))
        self.simulation.spawn_points = []
        with self.assertRaisesRegex(self.error, "No mapped CARLA destination"):
            self.route()


class NativeScenicRoutingTests(unittest.TestCase):
    def test_native_router_keeps_connector_origin_and_selected_destination(self):
        """Uses the installed router with local map/query replies; no servers."""
        try:
            import carla
            from scenic.simulators.metsr import routing_utils
        except ModuleNotFoundError as error:
            self.skipTest(f"Native Scenic/CARLA environment unavailable: {error}")
        selected = SimpleNamespace(location=carla.Location(x=1000, y=4800))
        excluded = SimpleNamespace(location=carla.Location(x=0, y=0))
        query = Mock(side_effect=lambda origin, destination: {
            "data": [{"segmentIds": [origin, "opaque-connector", destination]}],
        })
        simulation = SimpleNamespace(
            spawn_points=[excluded, selected],
            map=SimpleNamespace(get_waypoint=lambda point: SimpleNamespace(
                road_id=7 if point.x == 1000 else 8, lane_id=-1)),
            metsr_state=SimpleNamespace(valid_roads=["origin", "center", "outer", "connector-source"],
                                       metadata=SimpleNamespace(
                lane_mapping={"7_-1": ("center_0",), "8_-1": ("outer_0",)},
                lane_indices={"center_0": 0, "outer_0": 0},
            )),
            metsr_client=SimpleNamespace(query_route_between_roads=query),
        )
        obj = SimpleNamespace(name="car_0", demand_destination_roads=("7",),
                              position=SimpleNamespace(x=0, y=0))
        placement = {"route_origin": "connector-source", "route_query_origin": "origin",
                     "segment_id": "origin"}
        original = routing_utils.choose_destination_route
        restore = traffic.install_destination_routing()
        try:
            with patch.object(routing_utils, "identify_nearest_road", side_effect=(
                    lambda state, client, point, lanes: lanes[0].rsplit("_", 1)[0])):
                for unused in range(20):
                    self.assertEqual(routing_utils.choose_destination_route(simulation, obj, placement),
                                     ["connector-source", "origin", "center"])
            self.assertEqual(query.call_count, 20)
            for call in query.call_args_list:
                self.assertEqual(call.args, ("origin", "center"))
            self.assertEqual(simulation.spawn_points, [excluded, selected])
        finally:
            restore()
        self.assertIs(routing_utils.choose_destination_route, original)

    def test_reported_ego_failure_with_current_api_response(self):
        """Reproduce the reported failure in the installed Scenic router."""
        try:
            from scenic.simulators.metsr import routing_utils
        except ModuleNotFoundError as error:
            self.skipTest(f"Native Scenic/CARLA environment unavailable: {error}")
        query = Mock(return_value={"status": "ok", "data": [{
            "segmentIds": ["527", "527_528", "528"], "status": "ok",
        }]})
        simulation = SimpleNamespace(
            spawn_points=[SimpleNamespace(location=object())],
            map=SimpleNamespace(get_waypoint=lambda point: SimpleNamespace(road_id=528, lane_id=-1)),
            metsr_state=SimpleNamespace(valid_roads=["527", "528"],
                                       metadata=SimpleNamespace(lane_mapping={"528_-1": ("528_0",)})),
            metsr_client=SimpleNamespace(query_route_between_roads=query),
        )
        class Ego:
            position = SimpleNamespace(x=674.3098505417639, y=-4511.884196896574)

            def __str__(self):
                return "ego"

        obj = Ego()
        placement = dict(route_origin="527", route_query_origin="527", segment_id="527")
        with patch.object(routing_utils, "identify_nearest_road", return_value="528"), \
                patch.object(routing_utils.utils, "carlaToScenicPosition", return_value=(0, 0, 0)):
            with self.assertRaisesRegex(routing_utils.SimulationCreationError, "multi-road trajectory.*mapped segment 527"):
                routing_utils.choose_destination_route(simulation, obj, placement)
            self.assertEqual(query.call_count, 100)
            query.reset_mock()
            restore = traffic.install_destination_routing()
            try:
                self.assertEqual(routing_utils.choose_destination_route(simulation, obj, placement), ["527", "528"])
                query.assert_called_once_with("527", "528")
            finally:
                restore()


if __name__ == "__main__":
    unittest.main()
