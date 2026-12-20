"""Wire contracts for vehicle positions. All geometry belongs to METS-R SIM."""

import unittest
from unittest.mock import Mock

from models.control_APIs import ControlAPIs
from models.query_APIs import QueryAPIs


class Client(ControlAPIs, QueryAPIs):
    def __init__(self):
        self.send_receive_msg = Mock()
        self.current_tick = 1
        self.timeout = 10
        self._record_server_tick_time = Mock()
        self._update_current_tick_from_message = Mock()


def response(kind, *records):
    return {"messageType": kind, "status": "ok", "data": list(records)}


class VehiclePositionTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()
        self.send = self.client.send_receive_msg

    def request(self):
        self.send.assert_called_once()
        msg = self.send.call_args.args[0]
        self.send.reset_mock()
        return msg

    def test_default_preserves_wire_and_response(self):
        reply = response("vehicle", {"vehicleId": 7, "x": 12, "y": 1})
        self.send.return_value = reply
        self.assertIs(self.client.query_vehicle(7), reply)
        self.assertEqual(self.request(), {"messageType": "vehicle", "data": [
            {"vehicleId": 7, "isPrivate": False, "transformCoordinates": False}
        ]})
        self.send.return_value = response("teleportCoSimVeh")
        self.client.teleport_cosim_vehicle(7, 1, 2, 90)
        self.assertNotIn("pos_ref", self.request()["data"][0])

    def test_vehicle_queries_forward_one_reference_per_record(self):
        row = {"x": -86.9, "y": 40.5, "prevX": -86.91, "prevY": 40.51,
               "distanceToSegmentEnd": 123, "pos_ref": "center", "vehicleLength": 6}
        refs = ["center", "rearBumper"]
        for method, kind in [(self.client.query_vehicle, "vehicle"),
                             (self.client.query_vehicle_route, "vehicleRoute")]:
            self.send.return_value = response(kind, row, {"status": "error"})
            self.assertIs(method([7, 9], [True, False], pos_ref=refs), self.send.return_value)
            data = self.request()["data"]
            self.assertEqual([r["pos_ref"] for r in data], refs)
            self.assertEqual([r["vehicleId"] for r in data], [7, 9])
            self.assertEqual(row["x"], -86.9)
            self.assertEqual(row["distanceToSegmentEnd"], 123)

    def test_flat_id_batches_and_fleet_queries(self):
        for method, kind in [(self.client.query_taxi, "taxi"), (self.client.query_bus, "bus")]:
            self.send.return_value = response(kind)
            method([5, 7], pos_ref=("center", "rearBumper"))
            self.assertEqual(self.request(), {
                "messageType": kind, "data": [5, 7], "pos_ref": ["center", "rearBumper"],
            })
        for method, kind, args in [
                (self.client.query_cosim_vehicle, "coSimVehicle", ()),
                (self.client.query_boundary_vehicle, "boundaryVehicle", ()),
                (self.client.query_available_taxis, "availableTaxis", ()),
                (self.client.query_almost_finished_taxis, "almostFinishedTaxis", ()),
                (self.client.set_cosim_road, "setCoSimRoad", (["a"],))]:
            self.send.return_value = response(kind, {"coordinateTrail": [[1, 2]]})
            reply = method(*args, pos_ref="center")
            self.assertIs(reply, self.send.return_value)
            self.assertEqual(self.request()["pos_ref"], "center")
            self.assertEqual(reply["data"][0]["coordinateTrail"], [[1, 2]])

    def test_cosim_controls_send_original_positions_and_creation_length(self):
        self.send.return_value = response("initializeCoSimVeh")
        self.client.initialize_cosim_vehicle(
            9, 10, 5, 90, destination_road_id="a", length=4.8, pos_ref="center")
        row = self.request()["data"][0]
        self.assertEqual((row["x"], row["y"], row["vehicleLength"], row["pos_ref"]),
                         (10, 5, 4.8, "center"))
        self.send.return_value = response("teleportCoSimVeh")
        self.client.teleport_cosim_vehicle(
            9, 20, 3, 90, z=2, transform_coords=True, pos_ref="rearBumper")
        row = self.request()["data"][0]
        self.assertEqual((row["x"], row["y"], row["z"], row["pos_ref"]), (20, 3, 2, "rearBumper"))
        self.assertNotIn("vehicleLength", row)

    def test_digital_twin_preserves_distance_and_optional_heading(self):
        self.send.return_value = response("teleportDigitalTwinVeh")
        self.client.teleport_digital_twin_vehicle(
            [3, 4, 5], segment_id=["s", None, None], distance_to_segment_end=[15, None, None],
            x=[None, 2, 4], y=[None, 3, 5], bearing=[None, None, 180],
            pos_ref=["rearBumper", "center", "center"])
        segment, current, explicit = self.request()["data"]
        self.assertEqual((segment["distanceToSegmentEnd"], segment["pos_ref"]), (15, "rearBumper"))
        self.assertEqual((current["x"], current["y"], current["pos_ref"]), (2, 3, "center"))
        self.assertNotIn("bearing", current)
        self.assertEqual((explicit["bearing"], explicit["x"], explicit["y"]), (180, 4, 5))

    def test_dispatch_requests_coordinates_only_if_requested(self):
        self.send.return_value = response("dispatchTaxi")
        self.client.dispatch_taxi(3, 11)
        self.assertNotIn("fields", self.request())
        self.client.dispatch_taxi(3, 11, include_state=True, pos_ref="center")
        msg = self.request()
        self.assertEqual(msg["fields"], ["state", "coordinates"])
        self.assertEqual(msg["data"][0]["pos_ref"], "center")

    def test_snapshots_forward_reference_and_preserve_server_result(self):
        row = {"taxiId": 4, "status": "ok", "x": 10, "y": 5, "pos_ref": "center"}
        self.send.side_effect = [response("taxi", row), response("availableTaxis")]
        snapshot = self.client.query_ride_hailing_snapshot([4], field_mask="coordinates", pos_ref="center")
        self.assertEqual(snapshot["taxis"], [row])
        self.assertEqual(self.send.call_args_list[0].args[0]["pos_ref"], "center")
        self.assertEqual(self.send.call_count, 2)
        self.send.reset_mock()
        self.send.side_effect = None
        self.send.return_value = {"messageType": "advanceAndSnapshot", "commandId": "a",
                                  "taxis": [row], "status": "ok", "finalTick": 2}
        result = self.client.advance_and_snapshot(
            taxi_ids=[4], field_mask="coordinates", command_id="a", pos_ref=["center"])
        self.assertIs(result, self.send.return_value)
        data = self.request()["data"]
        self.assertEqual(data["pos_ref"], ["center"])
        self.assertEqual(data["fields"], ["coordinates"])

    def test_invalid_input_is_rejected_before_sending(self):
        for call in [
                lambda: self.client.query_vehicle(1, pos_ref="left"),
                lambda: self.client.query_cosim_vehicle(pos_ref=["center"]),
                lambda: self.client.query_bus([1, 2], pos_ref=["center"]),
                lambda: self.client.advance_and_snapshot(taxi_ids=[], pos_ref="left"),
                lambda: self.client.teleport_cosim_vehicle(
                    [1, 2], 2, 3, 90, pos_ref=["center", "left"]),
                lambda: self.client.teleport_digital_twin_vehicle(
                    1, segment_id="a", distance_to_segment_end=1, bearing=90)]:
            with self.assertRaises(ValueError):
                call()
        self.send.assert_not_called()


if __name__ == "__main__":
    unittest.main()
