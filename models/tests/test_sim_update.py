"""Contracts introduced by the December 2026 METS-R SIM update."""
import unittest
from unittest.mock import Mock

from models.control_APIs import ControlAPIs
from models.query_APIs import QueryAPIs


class Client(ControlAPIs, QueryAPIs):
    def __init__(self):
        self.send_receive_msg = Mock(side_effect=lambda message, **kwargs: {
            "messageType": message["messageType"], "status": "ok", "data": [],
        })


class SimulatorUpdateTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()

    def test_energy_parameters_are_broadcast_on_every_creation_api(self):
        calls = [
            ("generate_trip", ([1, 2], [3, 4], 5)),
            ("generate_trip_between_roads", ([1, 2], ["a", "b"], "c")),
            ("add_taxi", ([3, 4], 2)),
            ("add_bus", (["a", "b"], 2)),
            ("initialize_cosim_vehicle", ([1, 2], [10, 20], 0, 90, "c")),
        ]
        for name, args in calls:
            with self.subTest(name=name):
                getattr(self.client, name)(*args, length=5, vehicle_mass=[1500, 2000],
                    battery_capacity=80, initial_soc=[0, 1], meters_per_kwh=6000,
                    energy_parameters={"motorEfficiency": .9, "auxiliaryPower": 0})
                records = self.client.send_receive_msg.call_args.args[0]["data"]
                self.assertEqual([r["vehicleMass"] for r in records], [1500, 2000])
                self.assertEqual([r["initialSoc"] for r in records], [0, 1])
                self.assertEqual(records[1]["energyParameters"], {"motorEfficiency": .9, "auxiliaryPower": 0})
                self.assertEqual(records[0]["batteryCapacity"], 80)
                self.assertEqual(records[0]["metersPerKwh"], 6000)
                self.assertEqual(records[0]["vehicleLength"], 5)

    def test_invalid_batch_rejected_before_any_creation_request(self):
        for options in (
            {"initial_soc": 1.1}, {"initial_soc": True}, {"vehicle_mass": 0},
            {"battery_capacity": float("nan")}, {"meters_per_kwh": float("inf")},
            {"energy_parameters": {"motorEfficiency": 0}},
            {"energy_parameters": {"unknown": 1}},
            {"energy_parameters": [None, {"auxiliaryPower": -1}]},
            {"vehicle_mass": [1000]},
        ):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.client.add_taxi([1, 2], 1, **options)
        self.client.send_receive_msg.assert_not_called()

    def test_bus_service_type_is_optional_and_batched(self):
        self.client.add_bus("route", 2)
        self.assertNotIn("serviceType", self.client.send_receive_msg.call_args.args[0]["data"][0])
        self.client.add_bus(["r1", "r2"], 1, service_type=["FIXED_ROUTE", "MICROTRANSIT"])
        self.assertEqual([r["serviceType"] for r in self.client.send_receive_msg.call_args.args[0]["data"]],
                         ["FIXED_ROUTE", "MICROTRANSIT"])

    def test_lane_queries_preserve_identifiers_and_record_errors(self):
        self.client.query_lane_access()
        self.assertEqual(self.client.send_receive_msg.call_args.args[0], {"messageType": "getLaneAccess"})
        self.client.query_lane_access(["edge_0", 42, {"laneOrigId": "edge_1"}])
        self.assertEqual(self.client.send_receive_msg.call_args.args[0]["data"],
                         [{"laneOrigId": "edge_0"}, {"laneId": 42}, {"laneOrigId": "edge_1"}])
        with self.assertRaises(ValueError):
            self.client.query_lane_access({"laneId": 1, "laneOrigId": "edge_0"})

    def test_policy_replacement_keeps_closed_intervals_and_errors(self):
        policy = dict(laneOrigId="edge_0", defaultAllowedVehicles=["all"], rules=[
            dict(beginTick=10, endTick=20, allowedVehicles=[]),
        ])
        self.client.set_access_controlled_lane(policy)
        sent = self.client.send_receive_msg.call_args.args[0]
        self.assertEqual(sent["data"], [policy])
        self.assertIsNot(sent["data"][0], policy)
        self.client.send_receive_msg.side_effect = None
        error = {"messageType": "setAccessControlledLane", "status": "partial", "data": [
            {"status": "error", "errorCode": "INVALID_LANE_ACCESS"},
        ]}
        self.client.send_receive_msg.return_value = error
        self.assertEqual(self.client.set_access_controlled_lane(policy), error)
        error["messageType"] = "getLaneAccess"
        self.assertEqual(self.client.query_lane_access("missing"), error)

    def test_routing_access_category_covers_single_and_k_routes(self):
        calls = [
            ("query_route", ([0, 1], [0, 1], [10, 11], [20, 21])),
            ("query_k_routes", ([0, 1], [0, 1], [10, 11], [20, 21], 2)),
            ("query_route_between_roads", (["a", "b"], ["c", "d"])),
            ("query_k_routes_between_roads", (["a", "b"], ["c", "d"], 2)),
        ]
        for name, args in calls:
            with self.subTest(name=name):
                getattr(self.client, name)(*args, access_category=["bus", "microtransit"])
                self.assertEqual([r["accessCategory"] for r in self.client.send_receive_msg.call_args.args[0]["data"]],
                                 ["bus", "microtransit"])
        self.client.send_receive_msg.reset_mock()
        with self.assertRaises(ValueError):
            self.client.query_route_between_roads("a", "b", access_category="all")
        self.client.send_receive_msg.assert_not_called()

    def test_route_forecast_sends_vehicle_context_only_for_selected_pairs(self):
        self.client.query_route_between_roads(
            ["a", "b", "c"], "dest", vehicle_id=[0, 42, None], private_veh=[False, True, False],
            access_category=[None, None, "bus"],
        )
        self.client.send_receive_msg.assert_called_once_with({
            "messageType": "routesBwRoads",
            "data": [
                {"originRoadId": "a", "destinationRoadId": "dest", "vehicleId": 0, "isPrivate": False},
                {"originRoadId": "b", "destinationRoadId": "dest", "vehicleId": 42, "isPrivate": True},
                {"originRoadId": "c", "destinationRoadId": "dest", "accessCategory": "bus"},
            ],
        }, ignore_heartbeats=True)

    def test_route_forecast_broadcasts_vehicle_and_checks_batch_lengths(self):
        self.client.query_route_between_roads(["a", "a"], ["b", "c"], vehicle_id=42, private_veh=True)
        records = self.client.send_receive_msg.call_args.args[0]["data"]
        self.assertEqual([(r["vehicleId"], r["isPrivate"]) for r in records], [(42, True)] * 2)
        self.client.send_receive_msg.reset_mock()
        for name, value in (("vehicle_id", [42]), ("private_veh", [True])):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                self.client.query_route_between_roads(["a", "b"], "c", **{name: value})
        self.client.send_receive_msg.assert_not_called()


if __name__ == "__main__":
    unittest.main()
