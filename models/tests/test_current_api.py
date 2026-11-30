"""Current simulator API contracts without transport or simulator dependencies."""

import threading
import unittest
from unittest.mock import Mock

from models.control_APIs.control_bus import ControlBusMixin
from models.control_APIs.control_cosim import ControlCosimMixin
from models.control_APIs.control_simulation import ControlSimulationMixin
from models.control_APIs.control_taxi import ControlTaxiMixin
from models.query_APIs.query_ride_hailing import QueryRideHailingMixin
from models.query_APIs.query_routing import QueryRoutingMixin


class Client(ControlBusMixin, ControlCosimMixin, ControlSimulationMixin,
             ControlTaxiMixin, QueryRideHailingMixin, QueryRoutingMixin):
    def __init__(self):
        self.current_tick = 10
        self.timeout = 30
        self.send_receive_msg = Mock()
        self._record_server_tick_time = Mock()
        self.viz_stream_lock = threading.Lock()
        self._attack_vehicle_keys = set()
        self.sim_folder = None
        self._last_response_bytes = 1
        self.websocket_max_size = 10000

    def _update_current_tick_from_message(self, response):
        self.current_tick = response["finalTick"]

    def _client_config_value(self, name, default=None):
        return default


class CurrentApiTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()

    def test_bus_route_sends_inclusive_segment_paths_to_native_endpoint(self):
        self.client.send_receive_msg.return_value = {
            "messageType": "addBusRouteWithPath", "status": "ok", "data": [],
        }
        paths = [["a", "b", "c"], ["c", "d", "a"]]
        self.client.add_bus_route("loop", [1, 2, 1], ["a", "c", "a"], paths=paths)
        self.assertEqual(self.client.send_receive_msg.call_args.args[0], {
            "messageType": "addBusRouteWithPath",
            "data": [{"routeName": "loop", "stopZoneIds": [1, 2, 1],
                      "stopRoadIds": ["a", "c", "a"], "pathRoadIds": paths}],
        })

    def test_atomic_step_preserves_command_id_and_does_not_count_replay_twice(self):
        client = self.client
        response = {
            "messageType": "advanceAndSnapshot", "status": "ok",
            "commandId": "step-1", "finalTick": 14, "replayed": False,
        }
        client.send_receive_msg.return_value = response
        self.assertIs(client.advance_and_snapshot(
            4, taxi_ids=[7], field_mask=["state"], command_id="step-1",
        ), response)
        self.assertEqual(client.current_tick, 14)
        command = client.send_receive_msg.call_args.args[0]
        self.assertEqual(command["data"]["startTick"], 10)
        self.assertEqual(command["data"]["commandId"], "step-1")
        self.assertEqual(command["data"]["fieldMask"], ["state"])
        response["replayed"] = True
        client.advance_and_snapshot(4, command_id="step-1", starting_tick=10)
        client._record_server_tick_time.assert_called_once()

    def test_atomic_step_rejects_wrong_command_without_updating_tick(self):
        client = self.client
        client.send_receive_msg.return_value = {
            "messageType": "advanceAndSnapshot", "status": "ok",
            "commandId": "other", "finalTick": 14,
        }
        with self.assertRaisesRegex(RuntimeError, "does not match"):
            client.advance_and_snapshot(4, command_id="step-1")
        self.assertEqual(client.current_tick, 10)
        client._record_server_tick_time.assert_not_called()

    def test_unsupported_atomic_step_does_not_issue_separate_step(self):
        client = self.client
        client.send_receive_msg.return_value = {
            "messageType": "advanceAndSnapshot", "status": "error",
            "message": "Unsupported control",
        }
        client.tick = Mock()
        with self.assertRaisesRegex(RuntimeError, "rejected advanceAndSnapshot"):
            client.advance_and_snapshot()
        client.tick.assert_not_called()

    def test_topology_graph_uses_paged_current_endpoint(self):
        client = self.client
        client.send_receive_msg.side_effect = [
            {"messageType": "routingTopology", "status": "ok", "total": 2,
             "topologyVersion": 1},
            {"messageType": "routingTopology", "status": "ok", "total": 2,
             "topologyVersion": 1, "offset": 0, "count": 1,
             "schema": ["roadId", "downstreamRoadId", "length"],
             "data": [["a", ["b"], 15.0]]},
            {"messageType": "routingTopology", "status": "ok", "total": 2,
             "topologyVersion": 1, "offset": 1, "count": 1,
             "schema": ["roadId", "downstreamRoadId", "length"],
             "data": [["b", [], 20.0]]},
        ]
        graph = client.query_routing_graph(
            batch_size=1, topology_only=True, use_cache=False,
        )
        self.assertEqual(set(graph.edges), {("a", "b")})
        self.assertEqual(graph.edges["a", "b"]["length"], 15)
        self.assertEqual(client.send_receive_msg.call_count, 3)

    def test_unsupported_topology_does_not_query_full_roads(self):
        client = self.client
        client.send_receive_msg.return_value = {
            "messageType": "routingTopology", "status": "error",
            "message": "Unsupported query",
        }
        client.query_road = Mock()
        with self.assertRaisesRegex(RuntimeError, "rejected routingTopology"):
            client.query_routing_graph(topology_only=True)
        client.query_road.assert_not_called()

    def test_bus_request_creates_demand_without_unused_route_argument(self):
        client = self.client
        client.send_receive_msg.return_value = {
            "messageType": "addBusRequests", "status": "ok", "data": [],
        }
        client.add_bus_requests([1, 2], 3, [2, 4], max_waiting_time=100)
        records = client.send_receive_msg.call_args.args[0]["data"]
        self.assertEqual(records, [
            {"originZoneId": 1, "destinationZoneId": 3,
             "passengerCount": 2, "maxWaitTicks": 100},
            {"originZoneId": 2, "destinationZoneId": 3,
             "passengerCount": 4, "maxWaitTicks": 100},
        ])

    def test_cosim_mapping_and_pose_only_can_share_a_batch(self):
        client = self.client
        client.send_receive_msg.return_value = {
            "messageType": "teleportCoSimVeh", "status": "ok", "data": [],
        }
        client.teleport_cosim_vehicle(
            [7, 8], [1, 2], [3, 4], 90, pose_only=[True, False],
            segment_id=[None, "a"], lane_index=[None, 2],
        )
        first, second = client.send_receive_msg.call_args.args[0]["data"]
        self.assertTrue(first["poseOnly"])
        self.assertNotIn("segmentId", first)
        self.assertEqual(second["segmentId"], "a")
        self.assertEqual(second["laneIndex"], 2)
        self.assertNotIn("poseOnly", second)

    def test_conflicting_pose_batch_sends_no_partial_command(self):
        with self.assertRaisesRegex(ValueError, "pose_only cannot be combined"):
            self.client.teleport_cosim_vehicle(
                [7, 8], [1, 2], [3, 4], 90,
                pose_only=[False, True], segment_id=["a", "b"],
            )
        self.client.send_receive_msg.assert_not_called()

    def test_digital_twin_position_modes_remain_distinct(self):
        client = self.client
        client.send_receive_msg.return_value = {
            "messageType": "teleportDigitalTwinVeh", "status": "ok", "data": [],
        }
        client.teleport_digital_twin_vehicle(
            7, segment_id="a", lane_index=0, distance_to_segment_end=10,
        )
        record = client.send_receive_msg.call_args.args[0]["data"][0]
        self.assertEqual(record["positionType"], "segment")
        self.assertEqual(record["distanceToSegmentEnd"], 10)
        with self.assertRaisesRegex(ValueError, "cannot mix"):
            client.teleport_digital_twin_vehicle(7, segment_id="a", x=1, y=2)

    def test_cancellation_clears_only_confirmed_vehicle_namespace(self):
        client = self.client
        client._attack_vehicle_keys = {(True, "7"), (False, "7")}
        client.send_receive_msg.return_value = {
            "messageType": "cancelCoSimVeh", "status": "ok", "data": [{
                "vehicleId": 7, "isPrivate": True, "status": "ok",
                "cancelled": True, "controlMode": "native",
                "externalPoseAuthoritative": False,
            }],
        }
        client.cancel_cosim_vehicle(7, private_veh=True)
        self.assertEqual(client._attack_vehicle_keys, {(False, "7")})


if __name__ == "__main__":
    unittest.main()
