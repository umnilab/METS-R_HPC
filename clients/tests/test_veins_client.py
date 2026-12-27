"""JSON-line request and failure contracts without an OMNeT++ sidecar."""

import io
import json
import socket
import sys
import threading
import unittest
import warnings
from unittest.mock import Mock, patch

from clients.VeinsClient import (
    VeinsClient, VeinsConnectionError, VeinsProtocolError, build_mobility_records,
)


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


class VeinsConnectionTests(unittest.TestCase):
    def client(self, port, **options):
        client = VeinsClient(
            host="127.0.0.1", port=port, j2735_codec="aligned", connect_timeout=5,
            request_timeout=5, retry_interval=0.01, **options)
        self.addCleanup(client.close)
        return client

    def listen(self):
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)
        listener.settimeout(20)
        return listener, listener.getsockname()[1]

    def test_sidecar_which_drops_the_first_handshake_is_tried_again(self):
        listener, port = self.listen()

        def serve():
            listener.accept()[0].close()
            peer = listener.accept()[0]
            with peer, peer.makefile("rw", encoding="utf-8") as stream:
                request = json.loads(stream.readline())
                stream.write(json.dumps({"request_id": request["request_id"], "status": "ok"}) + "\n")
                stream.flush()

        server = threading.Thread(target=serve, daemon=True)
        server.start()
        client = self.client(port)
        client.connect()
        self.assertEqual(client.bridge_info["status"], "ok")
        server.join(timeout=5)

    def test_socket_connected_to_itself_is_not_a_sidecar(self):
        # While nothing listens, the system can use the polled port as the
        # local port as well. The client would read back its own hello.
        itself = Mock()
        itself.getsockname.return_value = itself.getpeername.return_value = ("127.0.0.1", 9100)
        itself.makefile.side_effect = lambda *args, **kwargs: io.StringIO('{"type": "hello"}\n')
        client = self.client(9100)
        client.connect_timeout = 0.05
        with patch("clients.VeinsClient.socket.create_connection", return_value=itself):
            with self.assertRaises(VeinsConnectionError):
                client.connect()
        itself.sendall.assert_not_called()
        itself.close.assert_called()

    def test_close_also_stops_a_sidecar_started_through_a_shell(self):
        listener, port = self.listen()
        script = f"import socket, time; s = socket.create_connection(('127.0.0.1', {port})); time.sleep(20)"
        # The second command keeps the shell as the parent of the sidecar.
        client = self.client(port, command=f'"{sys.executable}" -c "{script}" && exit')
        shell = client.launch()
        sidecar = listener.accept()[0]
        self.addCleanup(sidecar.close)
        sidecar.settimeout(5)
        client.close()
        try:
            self.assertEqual(sidecar.recv(1), b"")
        except ConnectionResetError:
            pass
        shell.wait(timeout=5)

    def test_close_terminates_a_process_which_the_client_did_not_launch(self):
        client = self.client(9100)
        process = client.process = Mock()
        client.close()
        process.terminate.assert_called_once_with()
        self.assertIsNone(client.process)


class DemoInputTests(unittest.TestCase):
    def test_bridge_ids_are_positive_unique_and_kept_between_ticks(self):
        from demo.v2x_veins_example import assign_bridge_ids

        def vehicles(*keys):
            return [{"vehicleId": number, "isPrivate": private} for number, private in keys]

        ids = {}
        first = assign_bridge_ids(vehicles((5, True), (5, False), (0, False)), ids)
        numbers = [vehicle["vehicleId"] for vehicle in first]
        self.assertEqual(numbers[0], 5)
        self.assertEqual(len(set(numbers)), 3)
        self.assertGreater(min(numbers), 0)
        self.assertEqual([vehicle["metsrVehicleId"] for vehicle in first], [5, 5, 0])
        again = assign_bridge_ids(vehicles((0, False), (5, False)), ids)
        self.assertEqual([vehicle["vehicleId"] for vehicle in again], [numbers[2], numbers[1]])

    def test_metsr_positions_are_requested_in_metres_by_default(self):
        from demo.v2x_veins_example import get_arguments

        self.assertIs(get_arguments([]).metsr_transform_coords, True)
        self.assertIs(get_arguments(["--no-metsr_transform_coords"]).metsr_transform_coords, False)

    def test_vehicles_without_an_identifier_are_skipped_with_a_warning(self):
        named = {"vehicleId": 7, "x": 1.0, "y": 2.0}
        with self.assertWarnsRegex(UserWarning, "Skipped 1 of 2 vehicle records"):
            records = build_mobility_records([named, {"ID": 8, "x": 1.0, "y": 2.0}])
        self.assertEqual([record["vehicle_id"] for record in records], [7])
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            self.assertEqual(len(build_mobility_records([named, {"vehicle_id": 8}])), 2)

    def test_closing_summary_describes_the_scenario_which_ran(self):
        from demo.v2x_veins_example import get_arguments, run_summary

        rows = [{"vehicles": 4, "tx_noise_messages": 4, "latency_mean_ms": value} for value in (2.0, None)]
        links = [{"delivered": index < 20} for index in range(24)]
        self.assertEqual(
            run_summary(get_arguments([]), rows, links),
            "summary ticks=2 vehicles=4 messages=8 delivered=20/24 avg_mean_ms=2.000 worst_tick_mean_ms=2.000")
        self.assertIn("no latency values were returned for any vehicle",
                      run_summary(get_arguments([]), rows[1:], []))
        self.assertIn("target=1 senders=40 messages_per_sender=5",
                      run_summary(get_arguments(["--scenario", "noise"]), rows, links))


if __name__ == "__main__":
    unittest.main()
