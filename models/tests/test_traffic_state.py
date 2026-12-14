"""Wire contracts for the native trafficState road query."""

import unittest
from unittest.mock import Mock

from models.query_APIs.query_roads import QueryRoadsMixin


class Client(QueryRoadsMixin):
    def __init__(self):
        self.send_receive_msg = Mock(return_value={
            "messageType": "trafficState", "status": "ok", "data": [],
        })


class TrafficStateTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()

    def test_default_bounds_request_the_complete_single_segment(self):
        response = self.client.send_receive_msg.return_value

        self.assertIs(self.client.query_traffic_state("-47"), response)

        self.client.send_receive_msg.assert_called_once_with({
            "messageType": "trafficState",
            "data": [{"segmentId": "-47", "startLength": 0, "endLength": 0}],
        }, ignore_heartbeats=True)

    def test_scalar_bounds_are_broadcast_over_a_list_of_segments(self):
        self.client.query_traffic_state(["b", "a"], start_length=10.5, end_length=-5)

        self.client.send_receive_msg.assert_called_once_with({
            "messageType": "trafficState",
            "data": [
                {"segmentId": "b", "startLength": 10.5, "endLength": -5},
                {"segmentId": "a", "startLength": 10.5, "endLength": -5},
            ],
        }, ignore_heartbeats=True)

    def test_tuple_segments_and_mixed_scalar_or_per_segment_bounds_keep_order(self):
        for starts, ends, expected in (
            ((-40, 5), 0, [(-40, 0), (5, 0)]),
            (-40, (0, -5), [(-40, 0), (-40, -5)]),
            ([0, -20], (50, -1), [(0, 50), (-20, -1)]),
        ):
            with self.subTest(starts=starts, ends=ends):
                self.client.send_receive_msg.reset_mock()
                self.client.query_traffic_state(("road", "road_next"), starts, ends)
                self.client.send_receive_msg.assert_called_once_with({
                    "messageType": "trafficState",
                    "data": [
                        {"segmentId": segment, "startLength": bounds[0], "endLength": bounds[1]}
                        for segment, bounds in zip(("road", "road_next"), expected)
                    ],
                }, ignore_heartbeats=True)

    def test_missing_segment_is_rejected_before_transport(self):
        with self.assertRaises(ValueError):
            self.client.query_traffic_state(None)

        self.client.send_receive_msg.assert_not_called()

    def test_mismatched_bounds_are_rejected_without_sending_a_partial_batch(self):
        for starts, ends in (([0], 0), ((0, 1, 2), 0), (0, [0]), (0, (0, 1, 2))):
            with self.subTest(starts=starts, ends=ends):
                self.client.send_receive_msg.reset_mock()
                with self.assertRaises(ValueError):
                    self.client.query_traffic_state(["a", "b"], starts, ends)
                self.client.send_receive_msg.assert_not_called()

    def test_response_retains_native_record_errors_and_zero_values(self):
        for status in ("ok", "partial"):
            with self.subTest(status=status):
                response = {
                    "messageType": "trafficState", "status": status, "tick": 0,
                    "data": [
                        {"segmentId": "road", "status": "ok", "vehicleCount": 0,
                         "laneMeters": 100.0, "density": 0.0, "averageSpeed": 0.0},
                        {"segmentId": "missing", "status": "error", "message": "Unknown segment"},
                    ],
                }
                self.client.send_receive_msg.return_value = response

                self.assertIs(self.client.query_traffic_state(["road", "missing"]), response)
                for field in ("vehicleCount", "density", "averageSpeed"):
                    self.assertEqual(response["data"][0][field], 0)
                self.assertEqual(response["data"][1]["status"], "error")

    def test_unexpected_response_type_is_not_accepted_as_traffic_state(self):
        self.client.send_receive_msg.return_value = {"messageType": "road", "data": []}

        with self.assertRaises(AssertionError):
            self.client.query_traffic_state("road")

    def test_transport_failure_propagates_without_fallback_queries(self):
        self.client.send_receive_msg.side_effect = RuntimeError("trafficState unavailable")

        with self.assertRaisesRegex(RuntimeError, "trafficState unavailable"):
            self.client.query_traffic_state("road")
        self.client.send_receive_msg.assert_called_once()


if __name__ == "__main__":
    unittest.main()
