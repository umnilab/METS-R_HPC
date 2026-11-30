"""JSON-line request and failure contracts without an OMNeT++ sidecar."""

import io
import json
import unittest
from unittest.mock import Mock

from clients.VeinsClient import VeinsClient, VeinsConnectionError, VeinsProtocolError


class VeinsRequestTests(unittest.TestCase):
    def client(self, response):
        client = VeinsClient(j2735_codec="aligned")
        client.socket = Mock()
        client.reader = io.StringIO(response)
        client.process = Mock()
        self.addCleanup(client.close)
        return client

    def test_requests_preserve_unicode_framing_and_increment_ids(self):
        responses = [{"request_id": 1, "data": ["道路"]}, {"request_id": 2, "status": "OK"}]
        client = self.client("\n".join(json.dumps(item) for item in responses) + "\n")
        for index, response in enumerate(responses, start=1):
            self.assertEqual(client.request("update_mobility", road="道路"), response)
            payload = client.socket.sendall.call_args.args[0]
            self.assertTrue(payload.endswith(b"\n"))
            self.assertEqual(json.loads(payload), {
                "type": "update_mobility", "request_id": index, "road": "道路",
            })
        self.assertEqual(client.request_id, 2)

    def test_transport_failures_close_connection_but_leave_owned_process_running(self):
        for failure in ("write", "read", "eof"):
            with self.subTest(failure=failure):
                client = self.client("")
                socket = client.socket
                if failure == "write":
                    socket.sendall.side_effect = OSError("broken pipe")
                elif failure == "read":
                    client.reader.close()
                    client.reader = Mock()
                    client.reader.readline.side_effect = OSError("connection reset")
                reader = client.reader
                with self.assertRaises(VeinsConnectionError):
                    client.ping()
                self.assertIsNone(client.socket)
                self.assertIsNone(client.reader)
                socket.close.assert_called_once_with()
                client.process.terminate.assert_not_called()
                if failure == "read":
                    reader.close.assert_called_once_with()
                else:
                    self.assertTrue(reader.closed)

    def test_eof_identifies_backend_exchange_and_town12_coordinate_ranges(self):
        client = self.client("")
        client.host, client.port = "radio-server", 9100
        client.bridge_info = {"backend_implementation": "simu5g_lte_d2d_pc5"}
        with self.assertRaises(VeinsConnectionError) as failure:
            client.sync_tick(7, [dict(vehicle_id=1, x=674.3098, y=-4511.8843, z=369.2992)],
                             bsm_messages=[], duration_s=.1)
        message = str(failure.exception)
        for expected in ("endpoint=radio-server:9100", "backend=simu5g_lte_d2d_pc5",
                         "request=sync_tick", "request_id=1", "tick=7", "vehicles=1",
                         "bsm_messages=0", "duration_s=0.1", "z=[369.299, 369.299]",
                         "OMNeT++ sidecar terminal/log", "mobility constraint-area"):
            self.assertIn(expected, message)
        self.assertNotIn("VEINS sidecar", message)
        self.assertNotIn("exceeded", message)
        self.assertIsNone(failure.exception.__cause__)

    def test_read_write_failures_preserve_cause_without_repeating_it_in_diagnostic(self):
        for operation in ("read", "write"):
            with self.subTest(operation=operation):
                client = self.client("")
                client.bridge_info = {"data": {"backendImplementation": "abstract_event_profile"}}
                cause = OSError("distinct transport failure")
                if operation == "write":
                    client.socket.sendall.side_effect = cause
                else:
                    client.reader.close()
                    client.reader = Mock()
                    client.reader.readline.side_effect = cause
                with self.assertRaises(VeinsConnectionError) as failure:
                    client.ping()
                self.assertIn(f"{operation} failed", str(failure.exception))
                self.assertIn("backend=abstract_event_profile", str(failure.exception))
                self.assertIn("request=ping", str(failure.exception))
                self.assertIs(failure.exception.__cause__, cause)
                self.assertNotIn(str(cause), str(failure.exception))

    def test_unidentified_backend_is_not_guessed_and_payload_diagnostic_stays_bounded(self):
        client = self.client("")
        vehicles = [dict(vehicle_id=index, x=index, y=-index, z=float("nan"),
                         private_field="not for diagnostic output") for index in range(1000)]
        vehicles.extend([None, dict(x=True, y="invalid", z=10**400)])
        with self.assertRaises(VeinsConnectionError) as failure:
            client.sync_tick(0, vehicles, bsm_messages=[{"content": "message content omitted"}])
        message = str(failure.exception)
        self.assertIn("backend=unknown (handshake incomplete)", message)
        self.assertIn("vehicles=1002", message)
        self.assertIn("x=[0, 999]", message)
        self.assertIn("y=[-999, 0]", message)
        self.assertNotIn("z=[", message)
        self.assertNotIn("not for diagnostic", message)
        self.assertNotIn("message content omitted", message)
        self.assertLess(len(message), 1000)

    def test_protocol_errors_do_not_silently_accept_or_disconnect(self):
        for response, error in (
            ("invalid\n", "invalid JSON"),
            ("[]\n", "must be a JSON object"),
            ('{"request_id": 99}\n', "expected 1"),
            ('{"status": "error", "message": "denied"}\n', "denied"),
        ):
            with self.subTest(response=response):
                client = self.client(response)
                with self.assertRaisesRegex(VeinsProtocolError, error):
                    client.ping()
                self.assertTrue(client.connected)
                client.socket.close.assert_not_called()


if __name__ == "__main__":
    unittest.main()
