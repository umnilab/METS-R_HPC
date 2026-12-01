"""Town12 startup and the shared dashboard contract, without live simulators."""
import io
import json
import sys
import tempfile
import threading
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.request import Request, urlopen

from demo.transit_cosim import __main__ as dashboard
from demo.transit_dashboard.server import make_server, serve
from utils import configuration, simulation_launch, simulation_setup, transit_cosim
from utils.transit import TransitService


class DashboardTests(unittest.TestCase):
    def setUp(self):
        # CLI tests must never stop real simulator containers or probe their ports.
        clear_patch = patch.object(simulation_launch, "clear_all", return_value={"docker_containers": []})
        port_patch = patch.object(simulation_launch, "ensure_launch_port_available")
        self.clear = clear_patch.start()
        self.addCleanup(clear_patch.stop)
        self.check_port = port_patch.start()
        self.addCleanup(port_patch.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.scenario = json.loads((dashboard.HERE / "scenario.json").read_text(encoding="utf-8"))
        self.network = self.directory / "Town12.net.xml"
        # A small connected fixture keeps the CLI checks runnable without the
        # optional Town12 data download. It uses the supplied plan's road IDs.
        links = self.scenario["lines"][0]["route_links"]
        edges = [f'<edge id="{road}"><lane shape="{i * 30},0 {i * 30 + 30},0"/></edge>'
                 for i, road in enumerate(links)]
        connections = [f'<connection from="{a}" to="{b}"/>'
                       for a, b in zip(links, links[1:] + links[:1])]
        self.network.write_text("<net>" + "".join(edges + connections) + "</net>", encoding="utf-8")

    def test_preview_http_uses_shared_editor_and_generates_per_pair_demand(self):
        def inspect(service, *, host, server):
            worker = threading.Thread(target=serve, args=(service,),
                                      kwargs={"host": host, "server": server}, daemon=True)
            worker.start()
            base = f"http://{host}:{server.server_port}"

            def request(path, body=None):
                payload = json.dumps(body).encode() if body is not None else None
                with urlopen(Request(base + path, data=payload,
                                     headers={"Content-Type": "application/json"}), timeout=5) as response:
                    return response.read().decode("utf-8")

            try:
                html = request("/")
                for element in ("routesTab", "stopsTab", "lineStops", "demandRequests", "demandPassengers"):
                    self.assertIn(f'id="{element}"', html)
                self.assertIn("co-E3T", html)
                self.assertIn('id="carlaTab"', html)
                self.assertIn('id="busCameraGrid"', html)
                self.assertIn("function updatePreviewImage", request("/preview.js"))
                self.assertFalse(json.loads(request("/api/carla"))["available"])
                state = json.loads(request("/api/state"))
                self.assertEqual((state["city"], state["mode"], state["default_taxi_count"]),
                                 ("Town12", "preview", 300))
                self.assertEqual(len(state["stops"]), 4)
                self.assertEqual(state["refresh_interval_seconds"], 5)
                self.assertTrue(state["fixed_routes"])
                self.assertEqual(len(list(service._bus_pairs())), 6)
                request("/api/deploy", {})
                state = json.loads(request("/api/step", {"seconds": 1230}))
                # 6 forward bus pairs + 12 ordered taxi pairs; batches at 0..1200.
                self.assertEqual(state["metrics"]["generated_requests"], 21 * 18)
                self.assertEqual(state["metrics"]["generated_passengers"], 21 * 18)
                self.assertEqual(state["seconds"], 1230)
                self.assertIsNone(state["metrics"]["completed_passengers"])
                self.assertTrue(all(b["seconds"] - a["seconds"] <= 5
                                    for a, b in zip(state["history"], state["history"][1:])))
                self.assertEqual(json.loads(request("/api/step", {}))["seconds"], 1235)
            finally:
                server.shutdown()
                worker.join(timeout=5)
                self.assertFalse(worker.is_alive())

        with patch.object(dashboard, "serve", side_effect=inspect), patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(dashboard.main(["--preview", "--network", str(self.network), "--port", "0"]), 0)
        self.clear.assert_not_called()
        self.check_port.assert_not_called()

    def test_custom_fleet_and_event_demand_use_loaded_plan(self):
        # The event refers to a custom ID, so demand must be loaded after the plan.
        self.scenario["stops"][0]["id"] = "custom-origin"
        self.scenario["lines"][0]["stops"][0] = "custom-origin"
        plan = self.directory / "plan.json"
        plan.write_text(json.dumps(self.scenario), encoding="utf-8")
        demand = {"mode": "events", "events": [{"time_seconds": 30, "mode": "bus",
                  "origin": "custom-origin", "destination": "stop-2", "passengers": 3}]}
        demand_file = self.directory / "demand.json"
        demand_file.write_text(json.dumps(demand), encoding="utf-8")

        def inspect(service, **kwargs):
            self.assertEqual(service.default_taxi_count, 50)
            service.deploy()
            state = service.step(60)
            self.assertEqual(state["metrics"]["generated_requests"], 1)
            self.assertEqual(state["metrics"]["generated_passengers"], 3)

        with patch.object(dashboard, "serve", side_effect=inspect), patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(dashboard.main(["--preview", "--network", str(self.network), "--port", "0",
                                             "--plan", str(plan), "--demand", str(demand_file),
                                             "--taxi-count", "50"]), 0)

    def test_missing_network_preview_identifies_town12(self):
        def inspect(service, **kwargs):
            self.assertEqual(service.network_label, "Schematic preview: Town12 network files unavailable")

        with patch.object(dashboard, "serve", side_effect=inspect), patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(dashboard.main(["--preview", "--port", "0", "--network",
                                             str(self.directory / "missing.net.xml")]), 0)

    def test_fractional_demand_uses_cli_seed_unless_json_supplies_one(self):
        demand_file = self.directory / "fractional.json"
        for supplied_seed in (None, 0):
            with self.subTest(json_seed=supplied_seed):
                demand = {"mode": "uniform", "bus_passengers_per_od": 0.25,
                          "taxi_passengers_per_od": 0.1}
                if supplied_seed is not None:
                    demand["seed"] = supplied_seed
                demand_file.write_text(json.dumps(demand), encoding="utf-8")

                def inspect(service, **kwargs):
                    self.assertEqual(service.demand["seed"], 17 if supplied_seed is None else 0)
                    self.assertEqual(service.demand["bus_passengers_per_od"], 0.25)
                    service.deploy(0)
                    state = service.step(120)
                    self.assertEqual(state["demand_batches"], 2)
                    self.assertIsInstance(state["metrics"]["generated_passengers"], int)

                with patch.object(dashboard, "serve", side_effect=inspect), patch("sys.stdout", new_callable=io.StringIO):
                    self.assertEqual(dashboard.main(["--preview", "--network", str(self.network), "--port", "0",
                                                     "--demand", str(demand_file), "--demand-seed", "17"]), 0)

    def test_occupied_http_port_fails_before_simulator_setup(self):
        server = make_server(None, port=0)
        self.addCleanup(server.server_close)
        with patch.object(configuration, "read_run_config") as read_config, \
             patch.object(simulation_launch, "run_simulation_in_docker") as launch, \
             patch.object(transit_cosim, "connect_town12") as connect, \
             patch("sys.stdout", new_callable=io.StringIO) as output:
            result = dashboard.main(["--network", str(self.network),
                                     "--port", str(server.server_port)])
        self.assertEqual(result, 2)
        self.assertIn("Cannot bind dashboard", output.getvalue())
        self.assertIn("--port", output.getvalue())
        self.assertIn("No simulator was changed", output.getvalue())
        read_config.assert_not_called()
        self.clear.assert_not_called()
        launch.assert_not_called()
        connect.assert_not_called()

    def test_bad_input_json_releases_port_before_simulator_setup(self):
        invalid = self.directory / "invalid.json"
        invalid.write_text("{", encoding="utf-8")
        for option in ("--plan", "--demand"):
            with self.subTest(option=option):
                server = make_server(None, port=0)
                self.addCleanup(server.server_close)
                with patch.object(dashboard, "make_server", return_value=server), \
                     patch.object(configuration, "read_run_config") as read_config, \
                     patch.object(simulation_launch, "run_simulation_in_docker") as launch, \
                     patch.object(transit_cosim, "connect_town12") as connect, \
                     patch("sys.stdout", new_callable=io.StringIO):
                    self.assertEqual(dashboard.main(["--launch", "--network", str(self.network),
                                                     option, str(invalid)]), 2)
                self.assertEqual(server.socket.fileno(), -1)
                read_config.assert_not_called()
                self.clear.assert_not_called()
                launch.assert_not_called()
                connect.assert_not_called()
                replacement = make_server(None, port=server.server_port)
                replacement.server_close()

    def test_default_launch_and_attach_preserve_clock_and_owned_cleanup(self):
        # Import real utility modules before patch.dict so their cached imports
        # remain patchable across both runs; all simulator actions are mocked.
        for mode in (None, "--launch", "--attach"):
            with self.subTest(mode=mode):
                launch_requested = mode != "--attach"
                events = []
                server = make_server(None, port=0)
                self.addCleanup(server.server_close)
                config = types.SimpleNamespace(sim_step_size=0.1, thin_run_data_source=self.directory,
                                               sim_dirs=[self.temp.name])
                client, mirror, driver, handles = Mock(current_tick=0), Mock(), Mock(), Mock()
                driver.state.return_value = {"mode": "carla"}

                def record(name, result=None):
                    def action(*args, **kwargs):
                        events.append(name)
                        return result
                    return action

                def inspect(service, *, host, server):
                    events.append("serve")
                    self.assertIs(service.client, client)
                    self.assertIs(service.visualizer, driver)
                    self.assertEqual((service.mode, service.step_size, service.default_taxi_count),
                                     ("live", 0.1, 300))
                    self.assertEqual(service.lines[0]["id"], "town12-loop")
                    self.assertEqual(service.refresh_interval_seconds, 5)

                client_factory = Mock(side_effect=record("client", client))
                modules = {"scenic": types.ModuleType("scenic"), "carla": types.ModuleType("carla"),
                           "clients.METSRClient": types.SimpleNamespace(METSRClient=client_factory)}
                with patch.dict(sys.modules, modules), \
                     patch.object(dashboard, "make_server", side_effect=record("http", server)), \
                     patch.object(configuration, "read_run_config", side_effect=record("config", config)), \
                     patch.object(simulation_launch, "clear_all", side_effect=record("clear", {"docker_containers": []})) as clear, \
                     patch.object(simulation_launch, "ensure_launch_port_available", side_effect=record("port")) as check_port, \
                     patch.object(simulation_setup, "prepare_sim_dirs", side_effect=record("prepare")), \
                     patch.object(simulation_launch, "run_simulation_in_docker", side_effect=record("launch", handles)), \
                     patch.object(transit_cosim, "connect_town12", side_effect=record("mirror", mirror)) as connect, \
                     patch.object(transit_cosim, "ScenicTransitDriver", side_effect=record("driver", driver)), \
                     patch.object(dashboard, "serve", side_effect=inspect), \
                     patch("sys.stdout", new_callable=io.StringIO):
                    args = ["--network", str(self.network), "--port", "0",
                            "--metsr-host", "sim-host", "--metsr-port", "4040"]
                    if mode:
                        args.append(mode)
                    if mode == "--attach":
                        args.extend(["--camera-mode", "fixed", "--carla-load-timeout", "600"])
                    self.assertEqual(dashboard.main(args), 0)
                self.assertEqual(connect.call_args.kwargs["camera_mode"],
                                 "fixed" if mode == "--attach" else "follow")
                self.assertEqual(connect.call_args.kwargs["load_timeout"],
                                 600 if mode == "--attach" else 300)
                expected = ["http", "config"] + (["clear", "port", "prepare", "launch"] if launch_requested else [])
                self.assertEqual(events, expected + ["client", "mirror", "driver", "serve"])
                if launch_requested:
                    clear.assert_called_once_with(verbose=True)
                    check_port.assert_called_once_with("sim-host", 4040, wait_seconds=10,
                                                       port_option="--metsr-port")
                else:
                    clear.assert_not_called()
                    check_port.assert_not_called()
                self.assertEqual(server.socket.fileno(), -1)
                driver.close.assert_called_once()
                client.close.assert_called_once()
                self.assertEqual(handles.cleanup.call_count, int(launch_requested))

    def test_cleanup_or_port_failure_aborts_before_launch_and_releases_http_port(self):
        failures = (
            ({"docker_containers": [{"id": "old-sim", "returncode": 1}]}, None, None,
             "Failed to stop METS-R containers: old-sim"),
            ({"docker_containers": []}, RuntimeError("Docker unavailable"), None, "Docker unavailable"),
            ({"docker_containers": []}, None, RuntimeError("port still occupied"), "port still occupied"),
        )
        for cleanup, cleanup_error, port_error, message in failures:
            with self.subTest(message=message):
                self.clear.reset_mock()
                self.check_port.reset_mock()
                self.clear.return_value = cleanup
                self.clear.side_effect = cleanup_error
                self.check_port.side_effect = port_error
                server = make_server(None, port=0)
                self.addCleanup(server.server_close)
                config = types.SimpleNamespace(sim_step_size=0.1, thin_run_data_source=self.directory)
                client_factory = Mock()
                modules = {"scenic": types.ModuleType("scenic"), "carla": types.ModuleType("carla"),
                           "clients.METSRClient": types.SimpleNamespace(METSRClient=client_factory)}
                with patch.dict(sys.modules, modules), \
                     patch.object(dashboard, "make_server", return_value=server), \
                     patch.object(configuration, "read_run_config", return_value=config), \
                     patch.object(simulation_setup, "prepare_sim_dirs") as prepare, \
                     patch.object(simulation_launch, "run_simulation_in_docker") as launch, \
                     patch.object(transit_cosim, "connect_town12") as connect, \
                     patch("sys.stdout", new_callable=io.StringIO) as output:
                    self.assertEqual(dashboard.main(["--network", str(self.network), "--port", "0"]), 2)
                self.assertIn(message, output.getvalue())
                self.clear.assert_called_once_with(verbose=True)
                self.assertEqual(self.check_port.call_count, int(port_error is not None))
                prepare.assert_not_called()
                launch.assert_not_called()
                client_factory.assert_not_called()
                connect.assert_not_called()
                self.assertEqual(server.socket.fileno(), -1)

    def test_invalid_fleet_fails_before_reserving_port(self):
        for count in ("-1", "1001"):
            with self.subTest(count=count), patch.object(dashboard, "make_server") as bind, \
                 patch("sys.stderr", new_callable=io.StringIO):
                with self.assertRaises(SystemExit) as error:
                    dashboard.main(["--taxi-count", count])
                self.assertEqual(error.exception.code, 2)
                bind.assert_not_called()

    def test_invalid_carla_load_timeout_fails_before_reserving_port(self):
        for value in ("0", "-1", "nan", "inf"):
            with self.subTest(value=value), patch.object(dashboard, "make_server") as bind, \
                 patch("sys.stderr", new_callable=io.StringIO):
                with self.assertRaises(SystemExit) as error:
                    dashboard.main(["--carla-load-timeout", value])
                self.assertEqual(error.exception.code, 2)
                bind.assert_not_called()


class Town12NetworkTests(unittest.TestCase):
    @unittest.skipUnless(dashboard.parser().get_default("network").is_file(), "optional Town12 network is absent")
    def test_supplied_plan_uses_connected_eligible_town12_roads(self):
        service = TransitService(city="Town12", step_size=0.1, network_file=dashboard.parser().get_default("network"))
        self.addCleanup(service.close)
        service.set_scenario(json.loads((dashboard.HERE / "scenario.json").read_text(encoding="utf-8")))
        service._validate_route_connectivity()
        self.assertEqual(len(list(service._bus_pairs())), 6)
        self.assertTrue(all(service.road_index[stop["road_id"]]["stop_eligible"] for stop in service.stops))
        self.assertTrue(all(-300 < stop["x"] < 900 and -5100 < stop["y"] < -4400 for stop in service.stops))
        links = service.lines[0]["route_links"]
        for source, target in zip(links, links[1:] + links[:1]):
            self.assertIn(target, service.road_index[source]["next"])


if __name__ == "__main__":
    unittest.main()
