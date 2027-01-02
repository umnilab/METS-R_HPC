"""Connection ownership and API contracts, without a simulator server."""

import importlib
import inspect
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from types import SimpleNamespace
from unittest import mock

try:
    import websockets.sync.client  # noqa: F401
except ModuleNotFoundError:
    websockets_module = types.ModuleType("websockets")
    sync_module = types.ModuleType("websockets.sync")
    socket_module = types.ModuleType("websockets.sync.client")
    socket_module.connect = None
    websockets_module.sync = sync_module
    sync_module.client = socket_module
    sys.modules.setdefault("websockets", websockets_module)
    sys.modules.setdefault("websockets.sync", sync_module)
    sys.modules.setdefault("websockets.sync.client", socket_module)
    InvalidMessage = None
else:
    from websockets.exceptions import InvalidMessage

client_module = importlib.import_module("clients.METSRClient")
visualization_module = importlib.import_module("utils.visualization.client")
METSRClient = client_module.METSRClient


def ready_socket(message=None):
    message = message or {"messageType": "ready", "status": "ok"}
    socket = mock.Mock()
    socket.recv.return_value = json.dumps(message)
    return socket


class ClientLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.socket = ready_socket()
        connect = mock.patch.object(client_module, "connect", return_value=self.socket)
        self.connect = connect.start()
        self.addCleanup(connect.stop)
        register = mock.patch.object(client_module, "register_metsr_client")
        self.register = register.start()
        self.addCleanup(register.stop)
        output = mock.patch("builtins.print")
        output.start()
        self.addCleanup(output.stop)

    def start(self, patcher):
        # TestCase.enterContext needs Python 3.11.
        self.addCleanup(patcher.stop)
        return patcher.start()

    def create(self, **kwargs):
        client = METSRClient("localhost", 4000, **kwargs)
        self.addCleanup(client.close)
        return client

    def test_constructor_waits_for_ready_before_registration(self):
        events = []
        self.connect.side_effect = lambda *args, **kwargs: events.append("connect") or self.socket
        self.socket.recv.side_effect = lambda **kwargs: (
            events.append("ready") or json.dumps({"messageType": "ready", "status": "ok"})
        )

        def register(client):
            self.assertEqual(client.state, "connected")
            self.assertEqual(client.current_tick, 0)
            self.assertIsNotNone(client.lock)
            events.append("registered")

        self.register.side_effect = register
        client = self.create(
            connection_open_timeout=0.2,
            config=SimpleNamespace(websocket_max_size=4096, startup_ready_timeout=2.0),
        )
        self.assertEqual(events, ["connect", "ready", "registered"])
        self.connect.assert_called_once_with(
            "ws://localhost:4000", max_size=4096,
            ping_interval=None, ping_timeout=None, open_timeout=0.2,
            **client_module.DIRECT_CONNECTION,
        )
        self.socket.recv.assert_called_once_with(timeout=2.0)
        self.register.assert_called_once_with(client)
        self.assertIs(client.ws, self.socket)
        self.assertGreaterEqual(client.startup_timings["connection_seconds"], 0)
        self.socket.close.assert_not_called()

    def test_late_connection_accepts_heartbeat_and_preserves_reported_tick(self):
        self.socket.recv.return_value = json.dumps({
            "messageType": "step", "status": "ok", "tick": 42,
        })
        client = self.create()
        self.assertEqual(client.current_tick, 42)
        self.assertEqual(client.state, "connected")
        self.register.assert_called_once_with(client)

    def test_vehicle_position_is_sent_in_one_request(self):
        client = self.create()
        self.socket.recv.return_value = json.dumps({
            "messageType": "vehicle", "status": "ok", "data": [],
        })
        client.query_vehicle(7, pos_ref="rearBumper")
        self.socket.send.assert_called_once()
        request = json.loads(self.socket.send.call_args.args[0])
        self.assertEqual(request["data"][0]["pos_ref"], "rearBumper")

    def test_ready_and_successful_query_do_not_wait_for_docker_log_diagnostics(self):
        with mock.patch.object(client_module, "read_fatal_simulator_error") as diagnostics:
            client = self.create(sim_folder="server-run")
            self.socket.recv.return_value = json.dumps({
                "messageType": "vehicle", "status": "ok", "data": [],
            })
            response = client.send_receive_msg({"messageType": "vehicle"}, True)

        self.assertEqual(response["messageType"], "vehicle")
        diagnostics.assert_not_called()
        self.assertEqual(self.socket.recv.call_count, 2)

    def test_heartbeats_reuse_slow_docker_checks_for_one_second_after_completion(self):
        from utils import simulation_diagnostics
        from utils.simulation_handles import _write_metsr_container_id

        with tempfile.TemporaryDirectory() as directory:
            _write_metsr_container_id(directory, "a" * 64)
            client = self.create(sim_folder=directory)
            step = json.dumps({"messageType": "step", "status": "ok", "tick": 1})
            reply = json.dumps({"messageType": "vehicle", "status": "ok"})
            self.socket.recv.side_effect = [step, step, reply, step, reply]

            def slow_docker(command, **kwargs):
                clock.return_value += 0.75
                output = '{"Running":true}' if "inspect" in command else ""
                return SimpleNamespace(returncode=0, stdout=output, stderr="")

            with (
                mock.patch.object(client_module.time, "monotonic", return_value=100.0) as clock,
                mock.patch.object(simulation_diagnostics.subprocess, "run", side_effect=slow_docker) as run,
            ):
                self.assertEqual(client.receive_msg(True)["messageType"], "vehicle")
                self.assertEqual(run.call_count, 2)  # One inspect and one logs call.
                clock.return_value += 1.0
                self.assertEqual(client.receive_msg(True)["messageType"], "vehicle")
                self.assertEqual(run.call_count, 4)

    def test_startup_stall_still_reports_fatal_docker_diagnostic(self):
        self.socket.recv.side_effect = TimeoutError("no ready message")
        with mock.patch.object(
                client_module, "read_fatal_simulator_error",
                return_value="Fatal JVM failure in the scoped Docker console") as diagnostics:
            with self.assertRaisesRegex(RuntimeError, "Fatal JVM failure"):
                METSRClient("localhost", 4000, sim_folder="server-run")

        diagnostics.assert_called_once_with("server-run")
        self.socket.close.assert_called_once_with()
        self.register.assert_not_called()

    def test_socket_failure_still_reports_fatal_docker_diagnostic(self):
        client = self.create(sim_folder="server-run")
        self.socket.recv.side_effect = [
            json.dumps({"messageType": "step", "status": "ok", "tick": 1}),
            OSError("socket closed"),
        ]
        with (
            mock.patch.object(client_module.time, "monotonic", return_value=100.0),
            mock.patch.object(client_module, "read_fatal_simulator_error",
                              side_effect=[None, "Fatal JVM failure in the scoped Docker console"]) as diagnostics,
        ):
            with self.assertRaisesRegex(RuntimeError, "Fatal JVM failure"):
                client.send_receive_msg({"messageType": "vehicle"}, True)

        self.assertEqual(diagnostics.call_args_list, [mock.call("server-run")] * 2)

    def test_unexpected_handshake_closes_socket_and_does_not_register(self):
        self.socket.recv.return_value = json.dumps({
            "messageType": "vehicle", "status": "ok", "data": [],
        })
        client = METSRClient.__new__(METSRClient)
        with self.assertRaisesRegex(RuntimeError, "Expected METS-R SIM ready"):
            METSRClient.__init__(client, "localhost", 4000)
        self.assertEqual(client.state, "failed")
        self.assertIsNone(client.ws)
        self.socket.close.assert_called_once_with()
        self.register.assert_not_called()

    def test_handshake_timeout_closes_socket_and_does_not_register(self):
        client = METSRClient.__new__(METSRClient)
        with mock.patch.object(METSRClient, "receive_msg", return_value=None):
            with self.assertRaisesRegex(TimeoutError, "did not report ready or step"):
                METSRClient.__init__(client, "localhost", 4000)
        self.assertEqual(client.state, "failed")
        self.assertIsNone(client.ws)
        self.socket.close.assert_called_once_with()
        self.register.assert_not_called()

    def test_socket_and_readiness_share_the_connection_budget(self):
        with mock.patch.object(client_module.time, "monotonic", side_effect=[100, 108]), \
                mock.patch.object(METSRClient, "receive_msg", return_value=None) as receive:
            with self.assertRaisesRegex(TimeoutError, "within 2.0 seconds"):
                self.create(timeout=300, max_connection_wait=10)
        self.assertEqual(receive.call_args.kwargs["timeout"], 2)
        self.socket.close.assert_called_once()

    def test_repeated_ready_messages_do_not_extend_a_request(self):
        client = self.create()
        self.socket.recv.reset_mock()
        with mock.patch.object(client_module.time, "monotonic", side_effect=[100, 100.75, 101]):
            self.assertIsNone(client.receive_msg(True, waiting_forever=False, timeout=1))
        self.assertEqual(self.socket.recv.call_args_list, [mock.call(timeout=1), mock.call(timeout=0.25)])

    def test_auto_removed_container_aborts_long_connection_wait(self):
        from utils import simulation_diagnostics
        from utils.simulation_handles import _write_metsr_container_id

        self.connect.side_effect = ConnectionRefusedError()
        with tempfile.TemporaryDirectory() as directory:
            _write_metsr_container_id(directory, "a" * 64)
            result = mock.Mock(returncode=1, stderr="Error: No such container: " + "a" * 64)
            with mock.patch.object(simulation_diagnostics.subprocess, "run", return_value=result), \
                    mock.patch.object(client_module.time, "sleep", side_effect=AssertionError("unexpected retry")):
                with self.assertRaisesRegex(RuntimeError, "container a{12} was removed"):
                    self.create(sim_folder=directory, timeout=300, max_connection_wait=300)
        self.connect.assert_called_once()
        self.register.assert_not_called()

    def test_missing_run_folder_uses_the_launchers_docker_context(self):
        from utils import simulation_diagnostics
        from utils.simulation_handles import SimulationLaunchHandle

        self.connect.side_effect = ConnectionRefusedError()
        handle = SimulationLaunchHandle(
            "docker", [], "missing-folder", container_id="b" * 64,
            docker_executable="docker-test", docker_cli_args=["--context", "test"],
        )
        config = SimpleNamespace(launch_handles=[handle])
        result = mock.Mock(returncode=1, stderr="Error: No such container")
        with mock.patch.object(simulation_diagnostics.subprocess, "run", return_value=result) as run, \
                mock.patch.object(client_module.time, "sleep", side_effect=AssertionError("unexpected retry")):
            with self.assertRaisesRegex(RuntimeError, "container b{12} was removed"):
                self.create(sim_folder=handle.sim_dir, config=config)
        command = run.call_args.args[0]
        self.assertEqual(command[:3], ["docker-test", "--context", "test"])
        self.assertEqual(command[-1], handle.container_id)

    def test_connection_failure_stops_without_registration_or_handshake(self):
        self.connect.side_effect = OSError("connection refused")
        client = METSRClient.__new__(METSRClient)
        with self.assertRaisesRegex(
                RuntimeError, "Could not connect to METS-R SIM.*larger max_connection_wait"):
            METSRClient.__init__(client, "localhost", 4000, max_connection_wait=0)
        self.assertEqual(client.state, "failed")
        self.assertIsNone(getattr(client, "ws", None))
        self.connect.assert_called_once()
        self.socket.recv.assert_not_called()
        self.register.assert_not_called()

    def test_connection_retry_registers_only_after_successful_handshake(self):
        self.connect.side_effect = [OSError("not listening yet"), self.socket]
        with mock.patch.object(client_module.time, "sleep") as sleep:
            client = self.create(connection_retry_interval=0)
        self.assertEqual(self.connect.call_count, 2)
        sleep.assert_called_once_with(0)
        self.socket.recv.assert_called_once()
        self.register.assert_called_once_with(client)

    @unittest.skipUnless(InvalidMessage, "Requires websockets")
    def test_failed_handshake_is_retried_but_programming_errors_are_not(self):
        # Docker accepts connections on a published port before METS-R listens.
        self.connect.side_effect = [InvalidMessage("no valid HTTP response"), self.socket]
        client = self.create(connection_retry_interval=0)
        self.assertEqual(self.connect.call_count, 2)
        self.assertIs(client.ws, self.socket)
        self.connect.side_effect = TypeError("unexpected keyword argument")
        with self.assertRaisesRegex(TypeError, "unexpected keyword"):
            self.create(connection_retry_interval=0)
        self.assertEqual(self.connect.call_count, 3)

    def test_fatal_simulator_error_ends_the_connection_attempts(self):
        self.connect.side_effect = OSError("connection refused")
        with mock.patch.object(
                client_module, "read_fatal_simulator_error",
                return_value="Unknown CAR_FOLLOWING_MODEL 'KRAUS'"):
            with self.assertRaisesRegex(RuntimeError, "KRAUS"):
                self.create(sim_folder="server-run", max_connection_wait=1)
        self.connect.assert_called_once()
        self.register.assert_not_called()

    def test_reconnect_clears_connection_caches_and_waits_for_new_readiness(self):
        client = self.create()
        first_profile = client.rpc_profile
        client._cached_fatal_log_error = "old failed process"
        client._last_fatal_log_check = float("inf")
        client._capabilities_cache = {"runEpoch": 1}
        self.socket.close()
        client.ws = None
        second_socket = ready_socket({"messageType": "step", "status": "ok", "tick": 17})
        self.connect.return_value = second_socket
        client._connect(connection_open_timeout=0.3)
        self.assertIs(client.ws, second_socket)
        self.assertEqual(client.state, "connected")
        self.assertEqual(client.current_tick, 17)
        self.assertIsNone(client._cached_fatal_log_error)
        self.assertIsNone(client._capabilities_cache)
        self.assertIs(client.rpc_profile, first_profile)
        second_socket.recv.assert_called_once()
        self.register.assert_called_once_with(client)
        self.assertEqual(self.connect.call_args.kwargs["open_timeout"], 0.3)

    def test_close_releases_socket_and_both_visualization_servers(self):
        client = self.create()
        client.viz_server = object()
        client.viz_stream_server = object()
        client.stop_offline_viz = mock.Mock(side_effect=lambda: setattr(client, "viz_server", None))
        client.stop_viz_stream = mock.Mock(side_effect=lambda: setattr(client, "viz_stream_server", None))
        with mock.patch("clients.METSRClient.unregister_metsr_client") as unregister:
            client.close()
        self.assertEqual(client.state, "closed")
        self.assertIsNone(client.ws)
        self.socket.close.assert_called_once_with()
        client.stop_offline_viz.assert_called_once_with()
        client.stop_viz_stream.assert_called_once_with()
        unregister.assert_called_once_with(client)

    def test_restart_ends_old_run_then_waits_for_new_ready_before_restoring_visualization(self):
        client = self.create(sim_index=1, connection_open_timeout=0.6)
        events = []
        client.current_tick = 50
        client._capabilities_cache = {"runEpoch": 1}
        client._attack_vehicle_keys.add("old-vehicle")
        client._fatal_log_error = mock.Mock(return_value=None)
        client.viz_stream_server = object()
        client.viz_stream_start_kwargs = {"server_port": 8765, "host": "127.0.0.1"}
        client.viz_server = object()
        client.offline_viz_start_kwargs = {"server_port": 8000, "prefer_binary": False}
        client.stop_viz_stream = mock.Mock(side_effect=lambda: setattr(client, "viz_stream_server", None))
        client.stop_offline_viz = mock.Mock(side_effect=lambda: setattr(client, "viz_server", None))

        def record_request(payload):
            self.assertEqual(json.loads(payload), {"messageType": "end"})
            events.append("send end")

        self.socket.send.side_effect = record_request
        self.socket.recv.side_effect = lambda **kwargs: (
            events.append("end acknowledged") or json.dumps({"messageType": "end", "status": "ok"})
        )
        self.socket.close.side_effect = lambda: events.append("close old socket")
        def port_released(address, timeout):
            self.assertEqual(address, ("127.0.0.1", 4000))
            self.assertEqual(timeout, 0.25)
            events.append("port released")
            raise ConnectionRefusedError

        second_socket = ready_socket()
        second_socket.recv.side_effect = lambda **kwargs: (
            events.append("new ready") or json.dumps({"messageType": "ready", "status": "ok"})
        )
        self.connect.side_effect = lambda *args, **kwargs: events.append("connect new") or second_socket

        def launch(config):
            self.assertIsNone(client.ws)
            self.assertEqual(client.state, "closed")
            events.append("launch new")

        def restore(name):
            def run(**kwargs):
                self.assertIs(client.ws, second_socket)
                self.assertEqual(client.current_tick, 0)
                self.assertEqual(client._attack_vehicle_keys, set())
                self.assertIsNone(client._capabilities_cache)
                events.append(name)
            return run

        client.start_viz = mock.Mock(side_effect=restore("restore live"))
        client.start_offline_viz = mock.Mock(side_effect=restore("restore offline"))
        config = SimpleNamespace(metsr_host="new-server", ports=[4100, 4200], sim_step_size=0.1)
        signature = json.dumps({"sim_step_size": 0.1})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "new-config.json"
            path.write_text(signature, encoding="utf-8")
            with (
                mock.patch.object(client_module, "read_run_config", return_value=config) as read_config,
                mock.patch.object(client_module, "prepare_sim_dirs", side_effect=lambda _: events.append("prepare") or ["run-0", "run-1"]) as prepare,
                mock.patch.object(client_module, "run_simulation_in_docker", side_effect=launch) as start,
                mock.patch.object(client_module.socket, "create_connection", side_effect=port_released) as probe,
                mock.patch.object(client_module, "time", wraps=client_module.time) as clock,
            ):
                self.assertIsNone(client.reset(path))
            clock.time.assert_not_called()
            read_config.assert_called_once_with(str(path.resolve()))

        self.assertEqual(events, [
            "prepare", "send end", "end acknowledged", "close old socket",
            "port released", "launch new", "connect new", "new ready",
            "restore live", "restore offline",
        ])
        prepare.assert_called_once_with(config)
        start.assert_called_once_with(config)
        probe.assert_called_once_with(("127.0.0.1", 4000), timeout=0.25)
        self.assertEqual(client.uri, "ws://new-server:4200")
        self.assertEqual(client.sim_folder, "run-1")
        self.assertIs(client.config, config)
        self.assertEqual(json.loads(client.config_signature), json.loads(signature))
        self.assertEqual(self.connect.call_args.args, ("ws://new-server:4200",))
        self.assertEqual(self.connect.call_args.kwargs["open_timeout"], 0.6)
        client.start_viz.assert_called_once_with(server_port=8765, host="127.0.0.1")
        client.start_offline_viz.assert_called_once_with(server_port=8000, prefer_binary=False)
        self.register.assert_called_once_with(client)

    def test_failed_restart_launch_keeps_old_socket_closed_and_does_not_reconnect(self):
        client = self.create()
        self.socket.recv.return_value = json.dumps({"messageType": "end", "status": "ok"})
        client.start_viz = mock.Mock()
        client.start_offline_viz = mock.Mock()
        config = SimpleNamespace(metsr_host="new-server", ports=[4100])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "new-config.json"
            path.write_text("{}", encoding="utf-8")
            with (
                mock.patch.object(client_module, "read_run_config", return_value=config),
                mock.patch.object(client_module, "prepare_sim_dirs", return_value=["new-run"]),
                mock.patch.object(client_module, "run_simulation_in_docker", side_effect=RuntimeError("launch failed")),
                mock.patch.object(client_module.socket, "create_connection", side_effect=ConnectionRefusedError),
            ):
                with self.assertRaisesRegex(RuntimeError, "launch failed"):
                    client.reset(path)
        self.assertIsNone(client.ws)
        self.assertEqual(client.state, "closed")
        self.socket.close.assert_called_once_with()
        self.connect.assert_called_once()  # Only the original constructor connected.
        client.start_viz.assert_not_called()
        client.start_offline_viz.assert_not_called()

    def test_reset_with_unchanged_configuration_resets_without_relaunching(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "run.json"
            path.write_text('{"sim_step_size": 0.1}', encoding="utf-8")
            client = self.create(config_json=path)
            client.current_tick = 40
            client._capabilities_cache = {"runEpoch": 1}
            client._attack_vehicle_keys.add("old-vehicle")
            self.socket.recv.return_value = json.dumps({
                "messageType": "reset", "status": "ok", "tick": 0,
            })
            config = SimpleNamespace(sim_step_size=0.1)
            with (
                mock.patch.object(client_module, "read_run_config", return_value=config),
                mock.patch.object(client_module, "prepare_sim_dirs") as prepare,
                mock.patch.object(client_module, "run_simulation_in_docker") as launch,
            ):
                self.assertIsNone(client.reset(path))

        self.assertEqual(json.loads(self.socket.send.call_args.args[0]), {"messageType": "reset"})
        self.assertEqual(client.current_tick, 0)
        self.assertIsNone(client._capabilities_cache)
        self.assertEqual(client._attack_vehicle_keys, set())
        self.assertIs(client.config, config)
        self.assertIs(client.ws, self.socket)
        self.socket.close.assert_not_called()
        prepare.assert_not_called()
        launch.assert_not_called()
        self.connect.assert_called_once()

    def test_reset_restores_offline_visualization_settings_without_extra_sleep(self):
        client = self.create()
        self.socket.recv.return_value = json.dumps({
            "messageType": "reset", "status": "ok", "tick": 0,
        })
        client.viz_server = object()
        client.viz_port = 8088
        client.offline_viz_start_kwargs = {
            "trajectory_output_dir": None, "server_port": 8088,
            "prefer_binary": False, "wait_seconds": 4,
        }
        expected = dict(client.offline_viz_start_kwargs)
        events = []

        def stopped():
            client.viz_server = None
            client.viz_port = None
            client.offline_viz_start_kwargs = None
            events.append("stopped")

        client.stop_offline_viz = mock.Mock(side_effect=stopped)
        client.start_offline_viz = mock.Mock(side_effect=lambda **kwargs: events.append("started"))
        with mock.patch.object(client_module.time, "sleep") as sleep:
            client.reset()

        self.assertEqual(events, ["stopped", "started"])
        sleep.assert_not_called()
        client.start_offline_viz.assert_called_once_with(**expected)

    def test_live_visualization_preserves_raw_restart_arguments_before_normalization(self):
        client = self.create()
        supplied = {
            "server_port": "9876", "host": "127.0.0.2", "tick_interval": 0,
            "coord_scale": 0, "link_snapshot_interval": 0,
            "link_batch_size": 0, "facility_batch_size": 0,
            "include_links": 1, "transform_coords": 1,
            "road_id_dictionary": "query", "initial_x": 2, "initial_y": -3,
        }
        expected = {
            name: parameter.default
            for name, parameter in inspect.signature(client.start_viz).parameters.items()
        }
        expected.update(supplied)
        server_module = types.ModuleType("websockets.sync.server")
        server_module.serve = mock.Mock(return_value=mock.Mock())
        self.start(mock.patch.dict(sys.modules, {server_module.__name__: server_module}))
        thread = self.start(mock.patch.object(visualization_module.threading, "Thread"))
        self.start(mock.patch.object(client, "_wait_for_viz_stream_server"))
        roads = self.start(mock.patch.object(client, "query_road", return_value={"roadIds": ["r1"]}))
        self.addCleanup(client.stop_viz_stream)

        result = client.start_viz(**supplied)

        self.assertEqual(client.viz_stream_start_kwargs, expected)
        self.assertEqual(result["port"], 9876)
        self.assertEqual(client.viz_stream_options["road_id_dictionary"], ["r1"])
        for key in ("tick_interval", "coord_scale", "link_snapshot_interval",
                    "link_batch_size", "facility_batch_size"):
            self.assertEqual(client.viz_stream_options[key], 1)
            self.assertEqual(client.viz_stream_start_kwargs[key], 0)
        for key in ("include_links", "transform_coords"):
            self.assertIs(client.viz_stream_options[key], True)
            self.assertIs(type(client.viz_stream_start_kwargs[key]), int)
        roads.assert_called_once_with()
        thread.return_value.start.assert_called_once_with()
        self.assertEqual(server_module.serve.call_args.args[1:], ("127.0.0.2", 9876))

    def test_offline_visualization_preserves_requested_directory_resolution_for_restart(self):
        client = self.create()
        supplied = {"server_port": 8088, "prefer_binary": False, "wait_seconds": 4}
        expected = {
            name: parameter.default
            for name, parameter in inspect.signature(client.start_offline_viz).parameters.items()
        }
        expected.update(supplied)
        latest = self.start(mock.patch.object(
            client, "latest_trajectory_output_dir", return_value="saved-trajectory",
        ))
        self.start(mock.patch.object(visualization_module, "_trajectory_format_name", return_value="binary"))
        server = self.start(mock.patch.object(
            visualization_module, "run_visualization_server", return_value=(mock.Mock(), mock.Mock()),
        ))
        self.start(mock.patch.object(visualization_module, "stop_visualization_server"))
        probe = self.start(mock.patch.object(visualization_module.socket, "create_connection"))
        self.addCleanup(client.stop_offline_viz)

        result = client.start_offline_viz(**supplied)

        self.assertEqual(client.offline_viz_start_kwargs, expected)
        self.assertIsNone(client.offline_viz_start_kwargs["trajectory_output_dir"])
        self.assertEqual(result["directory"], "saved-trajectory")
        latest.assert_called_once_with(trajectory_output_dir=None, prefer_binary=False, wait_seconds=4)
        server.assert_called_once_with("saved-trajectory", 8088)
        probe.assert_called_once_with(("127.0.0.1", 8088), timeout=0.5)

    def test_query_consumes_stale_snapshot_response_before_returning_its_own_response(self):
        client = self.create()
        response = {"messageType": "taxi", "status": "ok", "data": [{"taxiId": 4}]}
        stale = {"messageType": "advanceAndSnapshot", "status": "ok", "finalTick": 8}
        events = []
        responses = iter([stale, response])
        self.socket.send.side_effect = lambda payload: events.append(("send", json.loads(payload)))

        def receive(**kwargs):
            item = next(responses)
            events.append(("receive", item["messageType"]))
            return json.dumps(item)

        self.socket.recv.side_effect = receive
        self.assertEqual(client.query_taxi([4]), response)
        self.assertEqual(events, [
            ("send", {"messageType": "taxi", "data": [4]}),
            ("receive", "advanceAndSnapshot"), ("receive", "taxi"),
        ])
        self.assertEqual(client.current_tick, 8)

    def test_server_tick_profile_uses_elapsed_time(self):
        client = self.create()
        client.current_tick = 9
        with mock.patch("clients.METSRClient.time.perf_counter", return_value=12.5):
            client._record_server_tick_time(started_at=10, starting_tick=5)
        profile = client.get_rpc_profile()
        self.assertEqual(profile["server_ticks"], 4)
        self.assertEqual(profile["server_tick_time"], 2.5)

    def test_constructor_uses_json_snapshot_for_transport_readiness_and_step_size(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "run.json"
            path.write_text(json.dumps({
                "websocket_max_size": 8192, "startup_ready_timeout": 1.5,
                "sim_step_size": 0.2,
            }), encoding="utf-8")
            client = self.create(config_json=path)
        self.assertEqual(self.connect.call_args.kwargs["max_size"], 8192)
        self.socket.recv.assert_called_once_with(timeout=1.5)
        self.assertEqual(client._configured_sim_step_size(), 0.2)
        self.assertEqual(client.config_json, str(path.resolve()))
        self.assertIsNone(client.config)

    def test_remembering_without_overrides_preserves_explicit_config_precedence(self):
        config = SimpleNamespace(sim_step_size=0.4)
        client = self.create(config=config)
        client._remember_config()
        self.assertIs(client.config, config)
        self.assertEqual(client._client_config_values, {"sim_step_size": 0.4})
        client._remember_config(config_signature='{"sim_step_size": 0.1}')
        self.assertIs(client.config, config)
        self.assertEqual(client._client_config_values, {"sim_step_size": 0.1})
        self.assertEqual(client._configured_sim_step_size(), 0.4)

    def test_bounded_retries_keep_one_deadline_per_attempt_and_one_command_id(self):
        client = self.create()
        request = {"messageType": "advanceAndSnapshot", "data": {"tickCount": 1}}
        rejected = {"messageType": "advanceAndSnapshot", "status": "ok", "commandId": "stale"}
        accepted = {"messageType": "advanceAndSnapshot", "status": "ok", "commandId": "current"}
        client.send_msg = mock.Mock()
        client.receive_msg = mock.Mock(side_effect=[rejected, None, accepted])
        matcher = mock.Mock(side_effect=lambda response: response is accepted)
        with mock.patch.object(client_module.time, "monotonic", side_effect=[100, 100.25, 101.25, 200, 200.5]):
            result = client.send_receive_msg(request, True, max_attempts=2, timeout=2, response_matcher=matcher)
        self.assertIs(result, accepted)
        self.assertEqual([call.kwargs["timeout"] for call in client.receive_msg.call_args_list], [1.75, 0.75, 1.5])
        self.assertTrue(all(call.kwargs["print_timeout"] is False for call in client.receive_msg.call_args_list))
        self.assertTrue(all(call.kwargs["waiting_forever"] is False for call in client.receive_msg.call_args_list))
        self.assertEqual(matcher.call_args_list, [mock.call(rejected), mock.call(accepted)])
        self.assertEqual(client.send_msg.call_count, 2)
        first, second = [call.args[0] for call in client.send_msg.call_args_list]
        self.assertEqual(first, second)
        self.assertTrue(first["data"]["commandId"])
        self.assertNotIn("commandId", request["data"])

    def test_bounded_retry_exhaustion_releases_lock_and_reports_attempts(self):
        client = self.create()
        client.send_msg = mock.Mock()
        client.receive_msg = mock.Mock(return_value=None)
        with mock.patch.object(client_module.time, "monotonic", side_effect=[0, 0, 10, 10]):
            with self.assertRaisesRegex(TimeoutError, "after 2 attempts"):
                client.send_receive_msg({"messageType": "taxi"}, True, max_attempts=2, timeout=1)
        self.assertEqual(client.send_msg.call_count, 2)
        self.assertEqual(client.receive_msg.call_count, 2)
        self.assertTrue(client.lock.acquire(blocking=False))
        client.lock.release()

    def test_unbounded_matching_receives_without_resending_rejected_none(self):
        client = self.create()
        rejected = {"messageType": "taxi", "status": "ok", "data": []}
        accepted = {"messageType": "taxi", "status": "ok", "data": [4]}
        client.send_msg = mock.Mock()
        client.receive_msg = mock.Mock(side_effect=[None, rejected, accepted])
        matcher = mock.Mock(side_effect=lambda response: response is accepted)
        with mock.patch.object(client_module.time, "monotonic") as clock:
            result = client.send_receive_msg(
                {"messageType": "taxi"}, True, max_attempts=-1, timeout=0.05,
                return_errors=True, response_matcher=matcher,
            )
        self.assertIs(result, accepted)
        client.send_msg.assert_called_once_with({"messageType": "taxi"})
        self.assertEqual(matcher.call_args_list, [mock.call(None), mock.call(rejected), mock.call(accepted)])
        self.assertEqual(client.receive_msg.call_args_list, [mock.call(
            ignore_heartbeats=True, waiting_forever=True, timeout=0.05, return_errors=True,
        )] * 3)
        clock.assert_not_called()

    def test_unbounded_default_matcher_resends_after_none(self):
        client = self.create()
        accepted = {"messageType": "taxi", "status": "ok", "data": []}
        client.send_msg = mock.Mock()
        client.receive_msg = mock.Mock(side_effect=[None, accepted])
        result = client.send_receive_msg({"messageType": "taxi"}, True, max_attempts=0)
        self.assertIs(result, accepted)
        self.assertEqual(client.send_msg.call_count, 2)
        self.assertEqual(client.receive_msg.call_count, 2)

    def test_keyboard_interrupt_returns_none_and_releases_request_lock(self):
        client = self.create()
        client.send_msg = mock.Mock()
        client.receive_msg = mock.Mock(side_effect=KeyboardInterrupt)
        self.assertIsNone(client.send_receive_msg({"messageType": "taxi"}, True))
        client.send_msg.assert_called_once()
        self.assertTrue(client.lock.acquire(blocking=False))
        client.lock.release()


class ClientAPITests(unittest.TestCase):
    def test_core_client_workflows_are_defined_explicitly_on_the_client_class(self):
        for name in (
            "__init__", "_connect", "send_receive_msg", "reset", "close",
            "_client_config_value", "_remember_config", "get_rpc_profile",
            "list_apis",
        ):
            with self.subTest(method=name):
                self.assertIn(name, METSRClient.__dict__)
                self.assertEqual(getattr(METSRClient, name).__module__, "metsr.clients.METSRClient")

    def test_canonical_utility_helpers_preserve_conversion_and_visualization_behavior(self):
        from utils.primitives import str_list_mapper_gen
        from utils.visualization import protocol

        self.assertEqual(str_list_mapper_gen(int)(["1", "2"]), [1, 2])
        self.assertEqual(str_list_mapper_gen(float)(["1.25"]), [1.25])
        self.assertTrue(protocol._viz_stream_record({"x": 0, "y": 1}))
        self.assertFalse(protocol._viz_stream_record({"x": 0}))
        self.assertEqual(protocol._viz_int("12.5"), 12)
        self.assertEqual(protocol._viz_float("invalid", default=2), 2)
        record = {"vehicleId": 4, "vehicleClass": 3, "x": 0, "y": 1}
        groups = protocol._viz_group_vehicle_records([record])
        self.assertEqual(groups["ev_private"], [record])

    def test_catalog_is_complete_and_preserves_signatures_and_topics(self):
        with mock.patch.object(client_module, "connect", side_effect=AssertionError("must remain offline")):
            catalog = METSRClient.list_apis()
        public_names = [name for name in dir(METSRClient)
                        if not name.startswith("_") and callable(getattr(METSRClient, name))]
        self.assertEqual([entry["name"] for entry in catalog], public_names)
        entries = {entry["name"]: entry for entry in catalog}
        self.assertTrue(all(entry["description"].strip() for entry in catalog))
        self.assertEqual(entries["query_taxi"]["signature"], "(id=None, *, pos_ref='frontBumper')")
        self.assertEqual(entries["reposition_taxi"]["signature"], "(vehID, zoneID=None, roadID=None)")
        self.assertEqual(entries["query_bus"]["category"], "query")
        self.assertEqual(entries["query_bus"]["topic"], "public_vehicles")
        self.assertEqual(entries["reposition_taxi"]["topic"], "taxi")
        taxi_controls = METSRClient.list_apis(category="control", topic="taxi")
        self.assertIn(entries["add_taxi_requests"], taxi_controls)
        self.assertEqual(METSRClient.list_apis(category="control", topic="ride_hailing"), taxi_controls)
        self.assertEqual(entries["reset"]["category"], "control")
        self.assertEqual(entries["reset"]["topic"], "simulation")
        self.assertEqual(entries["reset"]["module"], "metsr.clients.METSRClient")
        for name in ("render", "start_viz", "stop_viz", "start_offline_viz", "get_trajectory_summary"):
            self.assertEqual(entries[name]["topic"], "visualization", name)
            self.assertEqual(entries[name]["module"], "metsr.utils.visualization.client", name)
            self.assertIs(getattr(METSRClient, name), getattr(visualization_module.VisualizationMixin, name))
        self.assertEqual(METSRClient.list_apis(category="query"),
                         [entry for entry in catalog if entry["category"] == "query"])
        self.assertEqual(METSRClient.list_apis(topic="missing-topic"), [])
        with self.assertRaises(ValueError):
            METSRClient.list_apis(category="missing-category")

    def test_existing_query_and_control_calls_keep_wire_contract(self):
        client = METSRClient.__new__(METSRClient)
        query_response = {"messageType": "taxi", "status": "ok", "data": []}
        control_response = {"messageType": "repositionTaxi", "status": "ok", "data": []}
        client.send_receive_msg = mock.Mock(side_effect=[query_response, control_response])
        self.assertIs(client.query_taxi([4, 5]), query_response)
        self.assertIs(client.reposition_taxi([4, 5], zoneID=3), control_response)
        self.assertEqual(client.send_receive_msg.call_args_list, [
            mock.call({"messageType": "taxi", "data": [4, 5]}, ignore_heartbeats=True),
            mock.call({"messageType": "repositionTaxi", "data": [
                {"vehicleId": 4, "zoneId": 3}, {"vehicleId": 5, "zoneId": 3},
            ]}, ignore_heartbeats=True),
        ])


if __name__ == "__main__":
    unittest.main()
