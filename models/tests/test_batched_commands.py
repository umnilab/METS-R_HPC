"""Batch lengths, optional fields and rejected records, without a simulator server."""
import unittest
from unittest.mock import Mock

from models.control_APIs import ControlAPIs
from models.query_APIs import QueryAPIs


class Client(ControlAPIs, QueryAPIs):
    def __init__(self):
        self.send_receive_msg = Mock(side_effect=lambda message, **kwargs: {
            "messageType": message["messageType"], "status": "ok", "data": [],
        })

    def sent(self):
        return self.send_receive_msg.call_args.args[0]["data"]


class BatchedCommandTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()

    def test_scalars_apply_to_the_whole_batch(self):
        client = self.client
        for call, field, expected in (
            (lambda: client.control_vehicle([1, 2], 1.5), "acceleration", [1.5, 1.5]),
            (lambda: client.add_bus_run(["r1", "r2"], 30), "departureTicks", [30, 30]),
            (lambda: client.insert_bus_stop([1, 2], "r1", 7, "road", 0), "routeName", ["r1", "r1"]),
            (lambda: client.insert_bus_stop([1, 2], "r1", [7, 8], "road", 0), "stopZoneId", [7, 8]),
            (lambda: client.remove_bus_stop([1, 2], "r1", 3), "stopIndex", [3, 3]),
            (lambda: client.update_charging_prices([-1, -2], 1, 0.4), "price", [0.4, 0.4]),
        ):
            with self.subTest(field=field, expected=expected):
                call()
                self.assertEqual([record[field] for record in client.sent()], expected)

    def test_mismatched_batches_send_nothing(self):
        client = self.client
        pair = [1, 2]
        for name, call in {
            "accelerations": lambda: client.control_vehicle(pair, [1.0]),
            "routes": lambda: client.update_vehicle_route(pair, [["a", "b"]]),
            "one route for two vehicles": lambda: client.update_vehicle_route(pair, ["a", "b", "c"]),
            "bus routes": lambda: client.add_bus_route(["r1", "r2"], [[1, 2]], [["a", "b"]]),
            "bus paths": lambda: client.add_bus_route(
                ["r1", "r2"], [[1, 2], [3, 4]], [["a", "b"], ["c", "d"]], paths=[[["a", "b"]]]),
            "bus runs": lambda: client.add_bus_run(["r1", "r2"], [[10]]),
            "bus stops": lambda: client.insert_bus_stop(pair, "r1", [7], "road", 0),
            "removed stops": lambda: client.remove_bus_stop(pair, ["r1"], 0),
            "prices": lambda: client.update_charging_prices([-1, -2], [0], [0.4, 0.5]),
            "station transforms": lambda: client.add_charging_station(
                pair, pair, pair, pair, pair, pair, pair, z=[0, 0], transform_coord=[True]),
            "zone transforms": lambda: client.add_zone(
                pair, pair, pair, pair, z=[0, 0], transform_coord=[True]),
            "road widths": lambda: client.add_roads(
                [[[0, 0], [1, 0]], [[0, 1], [1, 1]]], "a", "b", lane_width=[3.5]),
            "queue roads": lambda: client.enter_road_from_queue(vehID=pair, roadID=["a"]),
            "taxi limits": lambda: client.add_taxi_requests_between_roads(
                ["a", "b"], ["c", "d"], [1, 1], max_waiting_time=[50]),
            "lane indices": lambda: client.query_centerline(["a", "b"], lane_index=[0]),
            "route transforms": lambda: client.query_route(
                pair, pair, pair, pair, transform_coords=[True]),
            "k values": lambda: client.query_k_routes(pair, pair, pair, pair, [3]),
            "k values between roads": lambda: client.query_k_routes_between_roads(
                ["a", "b"], ["c", "d"], [3]),
        }.items():
            with self.subTest(name), self.assertRaisesRegex((ValueError, AssertionError), "same"):
                call()
        client.send_receive_msg.assert_not_called()

    def test_one_vehicle_in_a_list_is_not_nested(self):
        self.client.enter_road_from_queue(vehID=[7], roadID=["a"], private_veh=[True])
        self.assertEqual(self.client.sent(), [{"vehicleId": 7, "roadId": "a", "isPrivate": True}])

    def test_a_road_keeps_its_list_of_neighbours(self):
        line = [[0, 0], [10, 0]]
        for centerline, neighbours in ((line, ["a", "b"]), ([line], ["a", "b"]), ([line], [["a", "b"]])):
            with self.subTest(centerline=centerline, neighbours=neighbours):
                self.client.add_roads(centerline, "u", neighbours, lane_width=[3.5])
                record, = self.client.sent()
                self.assertEqual(record["downstreamRoadIds"], ["a", "b"])
                self.assertEqual(record["laneWidth"], 3.5)

    def test_route_batches_may_be_tuples(self):
        self.client.update_vehicle_route((1, 2), (["a", "b"], ["c", "d"]), private_veh=(True, False))
        self.assertEqual(self.client.sent(), [
            {"vehicleId": 1, "routeRoadIds": ["a", "b"], "isPrivate": True},
            {"vehicleId": 2, "routeRoadIds": ["c", "d"], "isPrivate": False},
        ])


class OptionalFieldTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()

    def test_charger_type_is_sent_only_when_chosen(self):
        self.client.go_charging([1, 2], False)
        for record in self.client.sent():
            self.assertNotIn("chargerType", record)
            self.assertEqual(record["chargingStationId"], 0)
        self.client.go_charging([1, 2], True, [None, 0], [-3, 0])
        self.assertEqual(self.client.sent(), [
            {"vehicleId": 1, "isPrivate": True, "chargingStationId": -3},
            {"vehicleId": 2, "isPrivate": True, "chargingStationId": 0, "chargerType": 0},
        ])

    def test_road_level_taxi_requests_accept_a_waiting_limit(self):
        self.client.add_taxi_requests_between_roads("a", "b", 2)
        self.assertNotIn("maxWaitTicks", self.client.sent()[0])
        self.client.add_taxi_requests_between_roads(["a", "b"], ["c", "d"], [1, 2], max_waiting_time=50)
        self.assertEqual([record["maxWaitTicks"] for record in self.client.sent()], [50, 50])


class RejectedRecordTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()

    def reject(self, message_type, **fields):
        self.response = {"messageType": message_type, "status": "error", **fields}
        self.client.send_receive_msg = Mock(return_value=self.response)

    def test_rejected_cosim_poses_are_returned_with_their_reasons(self):
        self.reject("teleportCoSimVeh", data=[{
            "vehicleId": 1, "status": "error", "errorCode": "VEHICLE_NOT_FOUND"}])
        self.assertIs(self.client.teleport_cosim_vehicle(1, 0, 0, 90), self.response)

    def test_unprocessed_cosim_request_still_raises(self):
        self.reject("teleportCoSimVeh", message="malformed request")
        with self.assertRaisesRegex(AssertionError, "malformed request"):
            self.client.teleport_cosim_vehicle(1, 0, 0, 90)

    def test_rejected_digital_twin_poses_raise_with_their_reasons(self):
        self.reject("teleportDigitalTwinVeh", data=[{
            "vehicleId": 1, "status": "error", "message": "road is under co-simulation"}])
        with self.assertRaisesRegex(AssertionError, "road is under co-simulation"):
            self.client.teleport_digital_twin_vehicle(1, x=0, y=0)


class RoutingGraphTests(unittest.TestCase):
    def test_deleted_roads_leave_the_graph_in_any_letter_case(self):
        try:
            import networkx
        except ImportError:
            self.skipTest("networkx is not installed")
        for status in ("REMOVED", "removed", "DELETE", "Deleted"):
            with self.subTest(status=status):
                graph = networkx.DiGraph([("a", "b"), ("b", "c")])
                self.client = Client()
                self.client.update_routing_graph(graph, {
                    "status": "ok", "data": [{"segmentId": "b", "status": status}]})
                self.assertEqual(sorted(graph), ["a", "c"])


if __name__ == "__main__":
    unittest.main()
