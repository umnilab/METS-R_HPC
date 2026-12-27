"""Exercise the interactive launcher without CARLA, Scenic, or running a simulation.

Run with: python -m unittest discover -s demo/scenic_dashboard/tests -p test_scenic_dashboard.py
"""
from copy import deepcopy
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, quote, urlsplit
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from demo.scenic_dashboard.tests._module_overrides import override_modules


_environment = patch.dict(os.environ)


def setUpModule():
    # The expected defaults and calls assume that no PCLA checkout is configured.
    _environment.start()
    os.environ.pop("PCLA_HOME", None)


def tearDownModule():
    _environment.stop()


def mock_optimization_installers(stack):
    """Keep fake Scenic modules isolated while checking batch hook cleanup."""
    hooks = []
    for module, function in (("bubble_index", "install_bubble_index"),
                             ("bubble_mapping", "install_bubble_mapping"),
                             ("network_cache", "install_network_cache"),
                             ("geometry_cache", "install_geometry_cache"),
                             ("polygon_sampling", "install_polygon_sampling")):
        restore = Mock()
        install = stack.enter_context(patch(
            f"scenic_integration.{module}.{function}", return_value=restore))
        hooks.append((install, restore))
    traffic = SimpleNamespace(
        CITY_CENTER_BOUNDS=(500.0, -5300.0, 1500.0, -4300.0),
        traffic_parameters=Mock(return_value={
            "traffic_origin_roads": ("outer-1", "outer-2"),
            "traffic_destination_roads": ("center-1",),
        }),
        install_destination_routing=Mock(return_value=Mock()),
    )
    stack.enter_context(override_modules({"demo.scenic_dashboard.support.town12_traffic": traffic}))
    map_cache = stack.enter_context(patch(
        "scenic_integration.carla_map_cache.install_carla_map_cache", return_value=Mock()))
    agent_startup = stack.enter_context(patch(
        "scenic_integration.agent_startup.install_agent_startup", return_value=Mock()))
    route_cache = stack.enter_context(patch(
        "scenic_integration.route_planner_cache.install_route_planner_cache",
        return_value=Mock()))
    return SimpleNamespace(hooks=hooks, traffic=traffic, map_cache=map_cache,
                           agent_startup=agent_startup, route_cache=route_cache)


class DashboardConfigurationTests(unittest.TestCase):
    def test_live_visuals_default_and_explicit_disable(self):
        self.assertTrue(scenic_dashboard.validate_config({})["performance"]["live_visuals"])
        config = scenic_dashboard.validate_config({"performance": {"live_visuals": False}})
        self.assertFalse(scenic_runner._arguments(config, Path("unused")).live_visuals)
        for value in ("false", 0, None):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "live_visuals must be a boolean"):
                scenic_dashboard.validate_config({"performance": {"live_visuals": value}})

    def test_cli_timeout_overrides_saved_timeout_only_when_supplied(self):
        with tempfile.TemporaryDirectory() as directory:
            config_path = Path(directory) / "config.json"
            config_path.write_text(json.dumps({"connection": {"carla_timeout_s": 60}}),
                                   encoding="utf-8")
            for options, expected in (([], 60), (["--carla-timeout-s", "600"], 600)):
                with self.subTest(options=options), \
                        patch.object(scenic_dashboard, "BatchManager") as manager, \
                        patch.object(scenic_dashboard, "make_server"), patch("builtins.print"):
                    result = scenic_dashboard.main(["--no-open-browser", "--config", str(config_path), *options])
                    self.assertEqual(result, 0)
                    config = manager.call_args.args[1]
                    self.assertEqual(config["connection"]["carla_timeout_s"], expected)

    def test_invalid_cli_timeout_fails_before_starting_dashboard(self):
        for value in ("0", "-1", "nan", "inf"):
            with self.subTest(value=value), patch.object(scenic_dashboard, "BatchManager") as manager, \
                    patch.object(scenic_dashboard, "make_server") as server, patch("sys.stderr"):
                with self.assertRaises(SystemExit) as raised:
                    scenic_dashboard.main(["--no-open-browser", "--carla-timeout-s", value])
                self.assertEqual(raised.exception.code, 2)
                manager.assert_not_called()
                server.assert_not_called()

    def test_defaults_use_town12_and_are_independent(self):
        first = scenic_dashboard.default_config()
        second = scenic_dashboard.default_config()
        self.assertIn("Town12", first["connection"]["opendrive_map"])
        self.assertIn("Town12", first["connection"]["sumo_map"])
        first["scenic"]["test_parameters"]["placement"]["gap_m"] = 75
        self.assertNotEqual(first, second)
        self.assertEqual(scenic_dashboard.default_config(), second)
        self.assertEqual(scenic_dashboard.validate_config({}), second)
        self.assertEqual(second["scenic"]["mobility_demand_rate"], 2)
        self.assertEqual(second["scenic"]["traffic_pattern"], "uniform")

    def test_weather_defaults_old_configs_to_clear_noon_and_accepts_presets(self):
        old_config = scenic_dashboard.default_config()
        del old_config["scenic"]["weather"]
        original = deepcopy(old_config)
        self.assertEqual(scenic_dashboard.validate_config(old_config)["scenic"]["weather"], "ClearNoon")
        self.assertEqual(old_config, original)
        for preset in scenic_dashboard.WEATHER_PRESETS:
            with self.subTest(preset=preset):
                self.assertEqual(
                    scenic_dashboard.validate_config({"scenic": {"weather": preset}})["scenic"]["weather"],
                    preset,
                )
        for invalid in (None, "", "Random", "clearnoon", 0, True, [], {}):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "weather must be"):
                scenic_dashboard.validate_config({"scenic": {"weather": invalid}})

    def test_traffic_patterns_accept_fractional_zero_and_large_rates(self):
        for pattern in ("to_city_center", "from_city_center", "uniform"):
            for rate in (0, .375, 25.1234):
                with self.subTest(pattern=pattern, rate=rate):
                    submitted = {"scenic": {"mobility_demand_rate": rate, "traffic_pattern": pattern}}
                    config = scenic_dashboard.validate_config(submitted)
                    self.assertEqual(config["scenic"]["mobility_demand_rate"], rate)
                    self.assertEqual(config["scenic"]["traffic_pattern"], pattern)

    def test_rejects_invalid_demand_rates_patterns_and_local_pose_overrides(self):
        for scenic in (
            {"mobility_demand_rate": -0.1}, {"mobility_demand_rate": True},
            {"mobility_demand_rate": "2"}, {"mobility_demand_rate": float("nan")},
            {"mobility_demand_rate": float("inf")},
            {"mobility_demand_rate": 1e308, "length": 1e308},
            {"traffic_pattern": "to_center"}, {"traffic_pattern": None},
            {"traffic_pattern": []},
            {"mobility_demand_rate": None, "traffic_pattern": "to_city_center"},
            {"mobility_demand_rate": 0, "local_commuter_poses": [[1, 2, 3, 4]]},
            {"mobility_demand_rate": 2, "local_commuter_poses": [[1, 2, 3, 4]]},
        ):
            with self.subTest(scenic=scenic), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({"scenic": scenic})

    def test_legacy_count_interval_configs_remain_legacy_without_mutating_input(self):
        for legacy in ({"num_commuters": 4}, {"spawn_interval_s": .125},
                       {"num_commuters": 4, "spawn_interval_s": .125,
                        "local_commuter_poses": [[1, 2, 3, 4]]}):
            with self.subTest(legacy=legacy):
                submitted = {"scenic": legacy}
                original = deepcopy(submitted)
                config = scenic_dashboard.validate_config(submitted)
                self.assertIsNone(config["scenic"]["mobility_demand_rate"])
                self.assertEqual(config["scenic"]["traffic_pattern"], "uniform")
                for key, value in legacy.items():
                    self.assertEqual(config["scenic"][key], value)
                self.assertEqual(submitted, original)
                self.assertEqual(scenic_dashboard.validate_config(config), config)

    def test_rate_derived_budget_controls_legacy_attack_target_validation(self):
        scenic = {"mobility_demand_rate": .375, "length": 10, "num_commuters": 0,
                  "attack_target": "car_3"}
        self.assertEqual(scenic_dashboard.validate_config({"scenic": scenic})["scenic"]["attack_target"], "car_3")
        for target in ("car_4", "car_100"):
            with self.subTest(target=target), self.assertRaisesRegex(ValueError, "attack_target"):
                scenic_dashboard.validate_config({"scenic": dict(scenic, attack_target=target)})
        with self.assertRaisesRegex(ValueError, "attack_target"):
            scenic_dashboard.validate_config({"scenic": {"mobility_demand_rate": 0, "attack_target": "car_0"}})

    def test_partial_template_edits_merge_without_mutating_input(self):
        submitted = {"scenic": {
            "num_commuters": 12,
            "spawn_interval_s": 0.25,
            "allow_bubble_spawns": True,
            "length": 20.0,
            "test_parameters": {"placement": {"gap_m": 40.0}},
        }, "experiment": {"stop_sign_indices": [2, 5]}}
        original = deepcopy(submitted)
        validated = scenic_dashboard.validate_config(submitted)
        self.assertEqual(submitted, original)
        self.assertEqual(validated["scenic"]["num_commuters"], 12)
        self.assertEqual(validated["scenic"]["spawn_interval_s"], 0.25)
        self.assertIs(validated["scenic"]["allow_bubble_spawns"], True)
        self.assertEqual(validated["scenic"]["test_parameters"]["placement"]["gap_m"], 40.0)
        self.assertIn("trigger", validated["scenic"]["test_parameters"])
        self.assertIn("experiment", validated)
        self.assertIn("connection", validated)
        submitted["experiment"]["stop_sign_indices"].append(7)
        self.assertEqual(validated["experiment"]["stop_sign_indices"], [2, 5])

    def test_rejects_invalid_template_numbers_and_types(self):
        for field, value in (
            ("num_commuters", -1), ("num_commuters", True),
            ("num_commuters", 1.5), ("length", 0),
            ("timestep", float("nan")), ("spawn_interval_s", float("inf")),
            ("allow_bubble_spawns", "false"),
            ("attack_duration_s", 0), ("attack_start_s", -1),
        ):
            with self.subTest(field=field, value=value):
                with self.assertRaises(ValueError):
                    scenic_dashboard.validate_config({"scenic": {field: value}})

    def test_rejects_invalid_shapes_unknown_keys_and_wrong_town(self):
        for submitted in (
            [], None, {"scenic": []}, {"experiment": "invalid"},
            {"connection": False}, {"unknown": 1},
            {"scenic": {"num_commuter": 10}},
            {"scenic": {"town": "Town05"}},
        ):
            with self.subTest(config=submitted):
                with self.assertRaises(ValueError):
                    scenic_dashboard.validate_config(submitted)

    def test_rejects_inconsistent_attacks_and_hazard_configuration(self):
        for scenic in (
            {"attack_duration_s": 6.0, "attack_period_s": 5.0},
            {"num_commuters": 1, "attack_target": "car_1"},
            {"safety_scenario": "cut_in", "bubble_size": 20.0},
            {"safety_scenario": "none", "security_scenario": "sensor_spoofing",
             "test_parameters": {"trigger": {"mode": "distance"}}},
            {"test_parameters": {"perception": {"roi": [0.9, 0.9, 0.5, 0.5]}}},
        ):
            with self.subTest(scenic=scenic):
                with self.assertRaises(ValueError):
                    scenic_dashboard.validate_config({"scenic": scenic})


    def test_pose_arrays_and_simulator_clock_are_validated(self):
        for submitted in (
            {"scenic": {"initial_pose": [1, 2]}},
            {"scenic": {"initial_pose": [1, 2, float("inf")]}},
            {"scenic": {"initial_pose": "1,2,3"}},
            {"scenic": {"local_commuter_poses": [[1, 2, 3]]}},
            {"scenic": {"local_commuter_poses": [[1, 2, 3, True]]}},
            {"scenic": {"num_commuters": 0, "local_commuter_poses": [[1, 2, 3, 4]]}},
            {"connection": {"metsr_client_timestep": 0.075}},
            {"connection": {"carla_port": 65536}},
            {"experiment": {"rounds": True}},
            {"experiment": {"stop_sign_indices": [1, 1]}},
        ):
            with self.subTest(config=submitted):
                with self.assertRaises(ValueError):
                    scenic_dashboard.validate_config(submitted)
        result = scenic_dashboard.validate_config({"scenic": {"initial_pose": [1, -2, 0.3]}})
        self.assertEqual(result["scenic"]["initial_pose"], [1, -2, 0.3])

    def test_seed_bounds_follow_rounds_not_candidate_count(self):
        scenic_dashboard.validate_config({"scenic": {"seed": 2**32 - 1}, "experiment": {"rounds": 1}})
        with self.assertRaises(ValueError):
            scenic_dashboard.validate_config({"scenic": {"seed": 2**32 - 1}, "experiment": {"rounds": 2}})


class FakeProcess:
    def __init__(self):
        self.returncode = None

    def poll(self):
        return self.returncode


class BatchLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.output_dir = Path(self.directory.name)
        self.manager = scenic_dashboard.BatchManager(self.output_dir, scenic_dashboard.default_config())

    def test_only_start_creates_a_child_and_saves_an_independent_config(self):
        process = FakeProcess()
        config = scenic_dashboard.default_config()
        config["scenic"]["num_commuters"] = 17
        with patch.object(scenic_dashboard.subprocess, "Popen", return_value=process) as popen:
            self.assertEqual(self.manager.status()["state"], "idle")
            self.assertEqual(list(self.output_dir.iterdir()), [])
            popen.assert_not_called()
            started = self.manager.start(config)
            self.assertEqual(started["state"], "running")
            popen.assert_called_once()
            command = popen.call_args.args[0]
            self.assertIn("--worker", command)
            path = Path(command[command.index("--worker") + 1])
            self.assertEqual(path.parent.name, started["session_id"])
            self.assertEqual(json.loads(path.read_text())["scenic"]["num_commuters"], 17)
            config["scenic"]["num_commuters"] = 999
            self.assertEqual(self.manager.config["scenic"]["num_commuters"], 17)
            self.assertNotIn("shell", popen.call_args.kwargs)
            with self.assertRaisesRegex(RuntimeError, "already running"):
                self.manager.start(scenic_dashboard.default_config())
            popen.assert_called_once()

    def test_progress_results_and_cancellation_follow_the_worker(self):
        process = FakeProcess()
        with patch.object(scenic_dashboard.subprocess, "Popen", return_value=process):
            started = self.manager.start({})
        session = self.output_dir / "sessions" / started["session_id"]
        (session / "progress.json").write_text(json.dumps({"completed": 1, "total": 2, "message": "Running attack"}))
        (session / "results.json").write_text(json.dumps([{"phase": "baseline", "seed": 33}]))
        (session / "analysis").mkdir()
        (session / "analysis" / "index.html").write_text("<html>Analysis</html>")
        (session / "results.csv").write_text("phase,seed\nbaseline,33\n")
        progress = self.manager.status()
        self.assertEqual((progress["completed"], progress["total"]), (1, 2))
        self.assertEqual(progress["results"][0]["phase"], "baseline")
        self.assertTrue(progress["analysis_url"].endswith("/analysis/index.html"))
        self.assertTrue(progress["results_url"].endswith("/results.csv"))
        self.assertEqual(self.manager.cancel()["state"], "cancelling")
        self.assertTrue((session / "cancel.requested").is_file())
        process.returncode = 130
        self.assertEqual(self.manager.status()["state"], "cancelled")

    def test_completed_batches_can_restart_with_a_new_session(self):
        process = FakeProcess()
        with patch.object(scenic_dashboard.subprocess, "Popen", return_value=process) as popen:
            first = self.manager.start({})
            process.returncode = 0
            self.assertEqual(self.manager.status()["state"], "completed")
            popen.return_value = FakeProcess()
            second = self.manager.start({})
        self.assertNotEqual(first["session_id"], second["session_id"])
        self.assertTrue((self.output_dir / "sessions" / first["session_id"] / "config.json").is_file())

    def test_launch_errors_are_visible_and_invalid_config_never_launches(self):
        with patch.object(scenic_dashboard.subprocess, "Popen", side_effect=OSError("Python executable unavailable")) as popen:
            with self.assertRaises(ValueError):
                self.manager.start({"experiment": {"rounds": 0}})
            popen.assert_not_called()
            with self.assertRaisesRegex(RuntimeError, "executable unavailable"):
                self.manager.start({})
            status = self.manager.status()
        self.assertEqual(status["state"], "failed")
        self.assertIn("executable unavailable", status["message"])


class CarlaConnectionPreflightTests(unittest.TestCase):
    town12 = "/Game/Carla/Maps/Town12/Town12"

    def client(self, *, error=None, maps=None):
        return SimpleNamespace(
            set_timeout=Mock(),
            get_server_version=Mock(return_value="0.9.15", side_effect=error),
            get_available_maps=Mock(return_value=[self.town12] if maps is None else maps),
            get_world=Mock(return_value=SimpleNamespace(
                get_map=lambda: SimpleNamespace(name="/Game/Carla/Maps/Town10HD_Opt"))),
        )

    def module(self, clients):
        return SimpleNamespace(Client=Mock(side_effect=lambda host, port: clients[host]))

    def test_reachable_loopback_is_preserved_for_windows_and_mirrored_wsl(self):
        for host in ("127.0.0.1", "localhost", "::1"):
            with self.subTest(host=host):
                config = scenic_dashboard.default_config()
                config["connection"]["carla_host"] = host
                client = self.client()
                module = self.module({host: client})
                detect = Mock(return_value="172.22.128.1")
                result = scenic_runner.probe_carla_connection(config, module, detect, log=Mock())
                self.assertEqual(result["resolved_host"], host)
                self.assertFalse(result["used_wsl_fallback"])
                self.assertEqual(result["town_map"], self.town12)
                self.assertEqual(result["current_map"], "/Game/Carla/Maps/Town10HD_Opt")
                module.Client.assert_called_once_with(host, 2000)
                detect.assert_not_called()
                self.assertEqual([call.args[0] for call in client.set_timeout.call_args_list], [3, 300])

    def test_failed_loopback_uses_reachable_wsl_windows_gateway(self):
        config = scenic_dashboard.default_config()
        original = deepcopy(config)
        loopback = self.client(error=RuntimeError("time-out while waiting for the simulator"))
        gateway = self.client()
        module = self.module({"127.0.0.1": loopback, "172.22.128.1": gateway})
        detect = Mock(return_value="172.22.128.1")
        result = scenic_runner.probe_carla_connection(config, module, detect, log=Mock())
        self.assertEqual(result["requested_host"], "127.0.0.1")
        self.assertEqual(result["resolved_host"], "172.22.128.1")
        self.assertTrue(result["used_wsl_fallback"])
        self.assertEqual([call.args for call in module.Client.call_args_list],
                         [("127.0.0.1", 2000), ("172.22.128.1", 2000)])
        detect.assert_called_once_with()
        loopback.get_available_maps.assert_not_called()
        gateway.get_available_maps.assert_called_once_with()
        self.assertEqual(config, original)

    def test_preflight_retains_native_handles_without_serializing_them(self):
        client = self.client()
        world = client.get_world.return_value
        world_map = world.get_map()
        world.get_map = Mock(return_value=world_map)
        handles = {}
        result = scenic_runner.probe_carla_connection(
            scenic_dashboard.default_config(), self.module({"127.0.0.1": client}), Mock(),
            log=Mock(), connection=handles)
        self.assertIs(handles["client"], client)
        self.assertIs(handles["world"], world)
        self.assertIs(handles["world_map"], world_map)
        self.assertEqual(handles["available_maps"], [self.town12])
        self.assertEqual((handles["host"], handles["port"]), ("127.0.0.1", 2000))
        client.get_world.assert_called_once_with()
        world.get_map.assert_called_once_with()
        self.assertEqual(json.loads(json.dumps(result)), result)

    def test_short_installed_map_reuses_preflight_world(self):
        from scenic_integration.carla_connection import reuse_carla_connection

        client = self.client(maps=["Town10HD_Opt", "Town12"])
        client.get_server_version.return_value = "0.9.16"
        world = SimpleNamespace(
            id=17,
            get_map=Mock(return_value=SimpleNamespace(name="Carla/Maps/Town12/Town12")),
            get_actors=Mock(return_value=[]), apply_settings=Mock(),
            reset_all_traffic_lights=Mock(), freeze_all_traffic_lights=Mock(),
        )
        client.get_world.return_value = world
        client.load_world = Mock(side_effect=RuntimeError("unnecessary map reload"))
        carla = self.module({"127.0.0.1": client})
        carla.WorldSettings = Mock(return_value=object())
        handles = {}
        result = scenic_runner.probe_carla_connection(
            scenic_dashboard.default_config(), carla, Mock(), log=Mock(), connection=handles)

        self.assertEqual(result["town_map"], "Town12")
        module = SimpleNamespace(carla=carla)
        with reuse_carla_connection(module, handles, log=Mock()):
            proxy = module.carla.Client(result["resolved_host"], result["port"])
            self.assertIs(proxy.load_world(result["town_map"]), world)
        client.load_world.assert_not_called()
        world.reset_all_traffic_lights.assert_called_once_with()
        world.get_map.assert_called_once_with()
        client.get_available_maps.assert_called_once_with()
        self.assertTrue(handles["startup"]["carla_world_reused"])

    def test_explicit_remote_failure_keeps_its_cause_and_never_tries_gateway(self):
        config = scenic_dashboard.default_config()
        config["connection"]["carla_host"] = "203.0.113.55"
        cause = RuntimeError("CARLA RPC connection timed out after 3000ms")
        module = self.module({"203.0.113.55": self.client(error=cause)})
        detect = Mock(return_value="172.22.128.1")
        with self.assertRaises(RuntimeError) as raised:
            scenic_runner.probe_carla_connection(config, module, detect, log=Mock())
        self.assertIn("203.0.113.55:2000", str(raised.exception))
        self.assertIn("timed out after 3000ms", str(raised.exception))
        self.assertIs(raised.exception.__cause__, cause)
        module.Client.assert_called_once_with("203.0.113.55", 2000)
        detect.assert_not_called()

    def test_town12_uses_the_installed_canonical_name(self):
        client = self.client(maps=["/Game/Carla/Maps/Town120", self.town12,
                                  "/Game/Carla/Maps/Town12/Town12_Opt"])
        result = scenic_runner.probe_carla_connection(
            scenic_dashboard.default_config(), self.module({"127.0.0.1": client}), Mock(), log=Mock())
        self.assertEqual(result["town_map"], "/Game/Carla/Maps/Town12/Town12")

    def test_missing_town12_reports_available_maps_without_retrying_another_server(self):
        client = self.client(maps=["/Game/Carla/Maps/Town05", "/Game/Carla/Maps/Town120"])
        module = self.module({"127.0.0.1": client})
        detect = Mock(return_value="172.22.128.1")
        with self.assertRaises(RuntimeError) as raised:
            scenic_runner.probe_carla_connection(scenic_dashboard.default_config(), module, detect, log=Mock())
        self.assertIn("Town12", str(raised.exception))
        self.assertIn("Town05", str(raised.exception))
        self.assertIn("127.0.0.1:2000", str(raised.exception))
        module.Client.assert_called_once_with("127.0.0.1", 2000)
        detect.assert_not_called()

    def test_worker_uses_resolved_host_and_canonical_map_and_preserves_load_error_cause(self):
        timeout = RuntimeError("CARLA RPC timed out after 60000ms")
        load_error = RuntimeError("Failed to load CARLA world")
        load_error.__cause__ = timeout
        message = self.check_worker_constructor_error(load_error, "failed", 1)
        self.assertIn("Failed to load CARLA world", message)
        self.assertIn("CARLA RPC timed out after 60000ms", message)

    def test_worker_preserves_cancellation_wrapped_by_scenic_load_world(self):
        load_error = RuntimeError("CARLA could not load world 'Town12'")
        load_error.__cause__ = scenic_runner.Cancelled("Cancelled during startup")
        message = self.check_worker_constructor_error(load_error, "cancelled", 130)
        self.assertEqual(message, "Cancelled during startup")

    def check_worker_constructor_error(self, load_error, expected_state, expected_code):
        from scenic_integration import controllers
        from demo.scenic_dashboard import support as dashboard_package

        constructor = Mock(side_effect=load_error)
        connection = dict(requested_host="127.0.0.1", resolved_host="172.22.128.1", port=2000,
                          server_version="0.9.15", current_map="Town10HD_Opt",
                          town_map=self.town12, used_wsl_fallback=True)
        fake_cosim_runtime = SimpleNamespace(
            RunRuntime=SimpleNamespace(_carla_module=Mock(return_value=object())),
            scenic_runtime=SimpleNamespace(wsl_windows_host=Mock()),
            _simulator_kwargs=lambda args, cls, output: dict(address=args.address, carla_map=args.town),
        )
        modules = {
            "scenic": SimpleNamespace(setDebuggingOptions=Mock()),
            "scenic.core.utils": SimpleNamespace(setSeed=Mock()),
            "scenic.simulators.cosim": SimpleNamespace(CosimSimulator=constructor, simulator=SimpleNamespace()),
        }
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            session = Path(directory)
            config = scenic_dashboard.default_config()
            for key, name in (("opendrive_map", "Town12.xodr"), ("sumo_map", "Town12.net.xml")):
                path = session / name
                path.touch()
                config["connection"][key] = str(path)
            stack.enter_context(override_modules(modules))
            stack.enter_context(patch.object(dashboard_package, "cosim_runtime", fake_cosim_runtime, create=True))
            stack.enter_context(patch.object(controllers, "_import_pcla"))
            optimization_hooks = mock_optimization_installers(stack)
            stack.enter_context(patch.object(scenic_runner, "probe_carla_connection", return_value=connection))
            stack.enter_context(patch.object(scenic_runner, "_runtime_types", return_value=(Mock(), Mock())))
            arguments = stack.enter_context(patch.object(scenic_runner, "_arguments", wraps=scenic_runner._arguments))
            stack.enter_context(patch("builtins.print"))
            self.assertEqual(scenic_runner.run_batch(config, session), expected_code)
            for install, restore in optimization_hooks.hooks:
                install.assert_called_once_with()
                restore.assert_called_once_with()
            optimization_hooks.route_cache.assert_called_once_with(
                modules["scenic.simulators.cosim"].simulator)
            optimization_hooks.route_cache.return_value.assert_called_once_with()
            optimization_hooks.map_cache.assert_not_called()
            optimization_hooks.map_cache.return_value.assert_not_called()
            optimization_hooks.agent_startup.assert_not_called()
            optimization_hooks.agent_startup.return_value.assert_not_called()
            optimization_hooks.traffic.traffic_parameters.assert_not_called()
            optimization_hooks.traffic.install_destination_routing.assert_not_called()
            constructor.assert_called_once_with(address="172.22.128.1", carla_map=self.town12)
            effective_config = arguments.call_args.args[0]
            spec = scenic_runner.build_run_specs([], effective_config)[0]
            params = scenic_runner.compile_parameters(effective_config, spec, session / "trial")
            self.assertEqual(params["address"], "172.22.128.1")
            self.assertEqual(config["connection"]["carla_host"], "127.0.0.1")
            saved_connection = json.loads((session / "connection.json").read_text())
            self.assertEqual(saved_connection["resolved_host"], "172.22.128.1")
            self.assertGreaterEqual(saved_connection["startup"]["total_connect_s"], 0)
            progress = json.loads((session / "progress.json").read_text())
            self.assertEqual(progress["state"], expected_state)
            return progress["message"]


class LegacyBoundaryClient:
    """Old Scenic client shape: boundary queries omit the now-required cutoff."""
    def __init__(self, response=None):
        if response is None:
            response = {"messageType": "boundaryVehicle", "status": "ok", "data": []}
        self.send_receive_msg = Mock(return_value=response)

    def query_boundary_vehicle(self):
        return self.send_receive_msg({"messageType": "boundaryVehicle"}, ignore_heartbeats=True)

    query_boundaryVehicle = query_boundary_vehicle
    queryBoundaryVeh = query_boundary_vehicle


class MetsrBoundaryCompatibilityTests(unittest.TestCase):
    aliases = ("query_boundary_vehicle", "query_boundaryVehicle", "queryBoundaryVeh")

    def test_preflight_and_no_argument_aliases_send_six_meter_cutoff(self):
        response = {"messageType": "boundaryVehicle", "status": "ok", "data": [{"vehicleId": 4}]}
        client = LegacyBoundaryClient(response)
        self.assertIs(scenic_runner.configure_metsr_boundary_api(client, log=Mock()), response)
        for name in self.aliases:
            with self.subTest(method=name):
                self.assertIs(getattr(client, name)(), response)
        self.assertEqual(client.send_receive_msg.call_count, 4)
        for call in client.send_receive_msg.call_args_list:
            self.assertEqual(call.args, ({"messageType": "boundaryVehicle", "boundaryDist": 6.0},))
            self.assertEqual(call.kwargs, {"ignore_heartbeats": True})

    def test_only_the_selected_instance_changes(self):
        client, unrelated = LegacyBoundaryClient(), LegacyBoundaryClient()
        originals = {name: getattr(LegacyBoundaryClient, name) for name in self.aliases}
        scenic_runner.configure_metsr_boundary_api(client, log=Mock())
        for name in self.aliases:
            with self.subTest(method=name):
                self.assertIs(getattr(LegacyBoundaryClient, name), originals[name])
                self.assertIs(getattr(unrelated, name).__func__, originals[name])
        unrelated.query_boundary_vehicle()
        unrelated.send_receive_msg.assert_called_once_with(
            {"messageType": "boundaryVehicle"}, ignore_heartbeats=True)

    def test_explicit_distances_are_preserved_and_bad_values_never_send_requests(self):
        client = LegacyBoundaryClient()
        scenic_runner.configure_metsr_boundary_api(client, log=Mock())
        for name, distance, expected in zip(self.aliases, (0, 12.5, "9.25"), (0.0, 12.5, 9.25)):
            with self.subTest(method=name, distance=distance):
                client.send_receive_msg.reset_mock()
                getattr(client, name)(boundary_dist=distance)
                client.send_receive_msg.assert_called_once_with(
                    {"messageType": "boundaryVehicle", "boundaryDist": expected}, ignore_heartbeats=True)
        client.send_receive_msg.reset_mock()
        for distance in (-1, float("nan"), float("inf"), True, False, None, "invalid", []):
            with self.subTest(distance=distance):
                with self.assertRaises(ValueError):
                    client.query_boundary_vehicle(distance)
        client.send_receive_msg.assert_not_called()

    def test_server_error_preserves_response_code_and_explanation(self):
        response = {
            "messageType": "boundaryVehicle", "status": "error", "errorCode": "INVALID_BOUNDARY_DIST",
            "message": "boundaryDist is required and must be a finite, non-negative distance in meters",
        }
        with self.assertRaises(RuntimeError) as raised:
            scenic_runner.configure_metsr_boundary_api(LegacyBoundaryClient(response), log=Mock())
        self.assertIs(raised.exception.response, response)
        self.assertIn("INVALID_BOUNDARY_DIST", str(raised.exception))
        self.assertIn("boundaryDist is required", str(raised.exception))

    def test_invalid_preflight_data_cannot_be_silently_treated_as_empty_traffic(self):
        for response in (
            {"messageType": "boundaryVehicle", "data": []},
            {"messageType": "boundaryVehicle", "status": "ok"},
            {"messageType": "boundaryVehicle", "status": "ok", "data": None},
            {"messageType": "boundaryVehicle", "status": "ok", "data": {}},
            {"messageType": "boundaryVehicle", "status": "ok", "data": "[]"},
            {"messageType": "boundaryVehicle", "status": "error", "errorCode": "QUERY_FAILED",
             "message": "Boundary query unavailable", "data": []},
        ):
            with self.subTest(response=response):
                with self.assertRaises(RuntimeError) as raised:
                    scenic_runner.configure_metsr_boundary_api(LegacyBoundaryClient(response), log=Mock())
                self.assertIs(raised.exception.response, response)

    def test_wrapped_bridge_error_displays_underlying_server_details(self):
        bridge_error = RuntimeError("boundaryVehicle response contains invalid data: None")
        bridge_error.response = {
            "messageType": "boundaryVehicle", "status": "error", "errorCode": "INVALID_BOUNDARY_DIST",
            "message": "boundaryDist is required and must be a finite, non-negative distance in meters",
        }
        outer = RuntimeError("Scenic simulation failed")
        outer.__cause__ = bridge_error
        message = scenic_runner._error_message(outer)
        self.assertIn("Scenic simulation failed", message)
        self.assertIn("INVALID_BOUNDARY_DIST", message)
        self.assertIn("boundaryDist is required", message)

    def test_v2x_wrapper_does_not_repeat_the_same_transport_diagnostic(self):
        native = OSError("Connection reset by peer")
        transport = RuntimeError("V2X sidecar response read failed. backend=simu5g_lte_d2d_pc5")
        transport.__cause__ = native
        outer = RuntimeError(f"V2X collection failed: {transport}")
        outer.__cause__ = transport
        self.assertEqual(
            scenic_runner._error_message(outer),
            f"{outer} Caused by: Connection reset by peer",
        )


class OrdinaryObserverCameraTests(unittest.TestCase):
    def test_initial_metadata_records_requested_and_actual_weather_once(self):
        original_directory = Path.cwd()
        try:
            from demo.scenic_dashboard.support import cosim_runtime
        finally:
            os.chdir(original_directory)
        _, Observer = scenic_runner._runtime_types(cosim_runtime)
        point = SimpleNamespace(x=1., y=2., z=3.)
        actor = Mock(type_id="vehicle.lincoln.mkz_2017")
        actor.get_transform.return_value = SimpleNamespace(
            location=point, rotation=SimpleNamespace(yaw=45.))
        world = Mock()
        world.get_settings.return_value = SimpleNamespace(fixed_delta_seconds=.05)
        world.get_weather.return_value = SimpleNamespace(
            cloudiness=10., precipitation=0., wetness=0., sun_altitude_angle=75.,
            sun_azimuth_angle=0., dust_storm=0.)
        runtime = SimpleNamespace(
            _ego=lambda: (SimpleNamespace(), actor), initial_actor_pose=None, tap=None,
            simulation=SimpleNamespace(carla_world=world), args=SimpleNamespace(weather="ClearNoon"),
        )
        Observer._ensure_controller(runtime)
        world.get_weather.return_value.sun_altitude_angle = 5.
        Observer._ensure_controller(runtime)
        world.get_weather.assert_called_once()
        metadata = json.loads(json.dumps(runtime.initial_actor_pose))
        self.assertEqual(metadata["weather_preset"], "ClearNoon")
        self.assertEqual(metadata["carla_weather"], dict(
            cloudiness=10., precipitation=0., wetness=0., sun_altitude_angle=75.,
            sun_azimuth_angle=0., dust_storm=0.))
        self.assertEqual(metadata["carla_fixed_delta_seconds"], .05)

    def test_known_ego_is_reused_without_enumerating_world_actors(self):
        original_directory = Path.cwd()
        try:
            from demo.scenic_dashboard.support import cosim_runtime
        finally:
            os.chdir(original_directory)
        _, Observer = scenic_runner._runtime_types(cosim_runtime)
        actor = SimpleNamespace(id=77, is_alive=True)
        world = Mock()
        world.get_actors.side_effect = AssertionError("Camera updates must not enumerate all world actors")
        panel = Mock()
        panel.latest_camera_snapshot = None
        panel.camera_png.return_value = b"overhead image"
        tap = Mock()
        tap.snapshots.return_value = {"front": ("front", b"policy image", 7)}
        runtime = SimpleNamespace(
            spec=SimpleNamespace(candidate=None), panel=None,
            simulation=SimpleNamespace(carla_world=world), tap=tap,
            args=SimpleNamespace(carla_camera_z=85.0), _carla_module=Mock(return_value=object()),
        )
        with patch.object(cosim_runtime, "CarlaSensorPanel", return_value=panel) as create:
            Observer._update_camera(runtime, actor)
            Observer._update_camera(runtime, actor)
        create.assert_called_once()
        self.assertIs(create.call_args.args[0], world)
        self.assertEqual(create.call_args.kwargs, {
            "vehicle_camera_enabled": False, "lidar_enabled": False,
            "camera_sensor_tick": 0.0,
        })
        panel.spawn_overhead_camera.assert_called_once_with(z=85.0, target_actor=actor)
        self.assertEqual(panel.ensure_sensors.call_count, 2)
        for call in panel.ensure_sensors.call_args_list:
            self.assertEqual(call.args[0].active_vehicles, {"77": actor})
            self.assertEqual(call.kwargs, {"preferred_vehicle_ids": ["77"]})
        world.get_actors.assert_not_called()
        self.assertEqual(runtime.overhead_png, b"overhead image")
        self.assertIs(runtime.camera_views, tap.snapshots.return_value)
        self.assertEqual(tap.snapshots.call_count, 2)


class RealDashboardWorkerTests(unittest.TestCase):
    @staticmethod
    def offroad_failure():
        from scenic_integration.ego_departure import EgoOffRoad

        return EgoOffRoad(dict(
            sim_time_s=55.4, drivable_distance_m=100.16, bubble_radius_m=100.,
            original_error="The ego's CARLA road is absent from the Scenic bubble: road=135",
        ))

    def test_offroad_baseline_preserves_evidence_and_continues_remaining_pairs(self):
        failure = self.offroad_failure()
        result = self.run_trial(simulation_error=failure)
        self.assertEqual([row["status"] for row in result["rows"]],
                         ["offroad", "finished", "finished", "finished"])
        self.assertEqual([row["phase"] for row in result["rows"]],
                         ["baseline", "attack", "baseline", "attack"])
        self.assertEqual(result["rows"][0]["ego_departure"], failure.diagnostics)
        self.assertEqual(result["rows"][0]["error"], str(failure))
        self.assertTrue(all(row["rank"] is None and row["attack_delta_s"] is None
                            for row in result["rows"][:2]))
        self.assertEqual([row["rank"] for row in result["rows"][2:]], [1, 1])
        self.assertEqual(result["progress"]["state"], "completed")
        self.assertIn("1 run(s) ended off road", result["progress"]["message"])
        self.assertNotIn("lacked sufficient patch evidence", result["progress"]["message"])
        self.assertIn(str(failure), result["traceback"])
        self.assertEqual(result["record_calls"][0].args[0], result["partial_records"])
        self.assertTrue(str(result["record_calls"][0].args[1]).endswith(
            "run_0001_round_1_baseline_trajectory.csv"))
        self.assertEqual(len(result["record_calls"]), 4)

    def test_generic_bubble_failure_still_stops_the_batch(self):
        failure = RuntimeError("The ego's CARLA road is absent from the Scenic bubble: road=135")
        result = self.run_trial(simulation_error=failure)
        self.assertEqual([row["status"] for row in result["rows"]], ["failed"])
        self.assertEqual(result["progress"]["state"], "failed")
        self.assertEqual(result["progress"]["message"], str(failure))
        self.assertNotIn("ego_departure", result["rows"][0])

    def test_offroad_cleanup_failure_preserves_row_and_stops_the_batch(self):
        result = self.run_trial(simulation_error=self.offroad_failure(), departure_cleanup_failure=True)
        self.assertEqual([row["status"] for row in result["rows"]], ["offroad"])
        self.assertEqual(result["progress"]["state"], "failed")
        self.assertIn("cleanup failed", result["progress"]["message"])
        self.assertIn("METS-R reset failed", result["progress"]["message"])
        self.assertEqual(result["rows"][0]["ego_departure"]["cleanup_errors"],
                         [dict(action="resetting METS-R", error="METS-R reset failed")])

    def test_one_trial_publishes_startup_and_completion_through_real_dashboard(self):
        self.run_trial()

    def test_no_visuals_runs_and_saves_results_without_starting_any_viewer(self):
        self.run_trial(live_visuals=False)

    def test_failing_runtime_close_still_restores_all_hooks_and_destroys_simulator(self):
        self.run_trial(close_error=RuntimeError("Camera cleanup failed"))

    def test_carl_map_is_prepared_before_simulation_and_forwarded_to_runtime(self):
        self.run_trial(agent_type="carl_carl_0")

    def test_zero_demand_skips_road_selection_destination_hooks_and_local_traffic(self):
        self.run_trial(mobility_rate=0, traffic_pattern="to_city_center")

    def test_fractional_demand_forwards_requested_pattern_and_road_sets(self):
        self.run_trial(mobility_rate=.375, traffic_pattern="from_city_center")

    def test_legacy_demand_preserves_local_traffic_without_new_routing_hooks(self):
        self.run_trial(mobility_rate=None)

    def test_explicit_initial_pose_does_not_enable_stop_spawn_override(self):
        for pose in ((0., 0., -math.pi / 2), (12., -24., .3)):
            with self.subTest(initial_pose=pose):
                self.run_trial(initial_pose=pose)

    def test_safety_encounter_does_not_enable_stop_spawn_override(self):
        for safety_scenario in ("cut_in", "sudden_braking"):
            with self.subTest(safety_scenario=safety_scenario):
                self.run_trial(safety_scenario=safety_scenario)

    def run_trial(self, close_error=None, agent_type=None, mobility_rate=2, traffic_pattern="uniform",
                  initial_pose=None, safety_scenario="none", simulation_error=None,
                  departure_cleanup_failure=False, live_visuals=True):
        # Use real dashboard methods: a plain Mock previously hid a missing
        # required telemetry keyword until the user connected real simulators.
        original_directory = Path.cwd()
        try:
            from demo.scenic_dashboard.support import cosim_runtime
        finally:
            os.chdir(original_directory)
        from scenic_integration import controllers
        from scenic_integration.ego_departure import EgoOffRoad
        from utils import cosim_support

        FileDashboard, _ = scenic_runner._runtime_types(cosim_runtime)
        point = SimpleNamespace(x=0.0, y=0.0, z=0.0)
        candidate = cosim_runtime.StopSignCandidate(
            index=0, actor_id="stop-0", route_location=point, visual_location=point,
            visual_extent_m=.65, source="test", road_id=1, route_is_junction=False,
            approach_transform=SimpleNamespace(location=point, rotation=SimpleNamespace(yaw=0)), approach_distance_m=35,
            same_road_distance_m=35, visual_id="mesh-0", visual_name="BP_Stop",
        )
        scene = object()
        scenario = SimpleNamespace(generate=Mock(return_value=(scene, 1)))
        boundary_client = LegacyBoundaryClient()
        world_map, local_network, local_helper = object(), object(), object()
        local_poses = tuple((-20. - 10 * (i % 4), 10. * (i // 4), 0., -math.pi / 2, 1, -1)
                            for i in range(8))
        load_local_network = Mock(return_value=local_network)
        prepare_agent_map = Mock()
        observer_map_dirs = []
        observers = []
        partial_records = {"all_positions": [(0, {"ego": (1., 2., 3.)})]}
        automatic_stop_pose = initial_pose is None and safety_scenario == "none"

        def simulate_trial(scene):
            # Scenic's stepping code keeps its old no-argument call shape.
            self.assertEqual(boundary_client.query_boundary_vehicle()["data"], [])
            self.assertEqual(len(observers), simulator.simulate.call_count)
            self.assertIs(
                observers[-1].initial_carla_transform,
                candidate.approach_transform if automatic_stop_pose else None,
            )
            if agent_type is not None:
                prepare_agent_map.assert_called_once()
                self.assertEqual(observer_map_dirs, [prepare_agent_map.return_value])
            if simulation_error is not None and len(observers) == 1:
                observers[-1].interrupted_records = partial_records
                if departure_cleanup_failure:
                    observers[-1].departure_cleanup_errors = [
                        dict(action="resetting METS-R", error="METS-R reset failed")]
                raise simulation_error
            return SimpleNamespace(result=SimpleNamespace(records={}))

        simulator = SimpleNamespace(
            world=SimpleNamespace(get_map=Mock(return_value=world_map)), metsr_client=boundary_client,
            simulate=Mock(side_effect=simulate_trial),
            destroy=Mock(),
        )

        class TrialObserver:
            def __init__(self, args, spec, dashboard, best_provider, cancel_path, progress):
                self.spec = spec
                self.summary = None
                observer_map_dirs.append(args.agent_map_dir)
                observers.append(self)

            def finish(self, status="finished", error=""):
                if self.summary is None:
                    spec = self.spec
                    self.summary = dict(
                        run=spec.run_number, round=spec.round_number, seed=spec.seed,
                        phase=spec.phase, candidate_index=spec.candidate.index,
                        safety_scenario=spec.safety_scenario, security_scenario=spec.security_scenario,
                        status=status, error=error, patch_requested=True, patched_frames=3,
                        congestion_score_s=12.0,
                    )
                return self.summary

            def close(self):
                if close_error is not None:
                    raise close_error

        def discover(world, carla, approach_distance_m, *, progress):
            progress("Matched one Town12 stop sign")
            return [candidate]

        def compile_scenario(**kwargs):
            self.assertEqual(boundary_client.send_receive_msg.call_count, len(observers))
            return scenario

        compiler = Mock(side_effect=compile_scenario)
        modules = {
            "scenic": SimpleNamespace(setDebuggingOptions=Mock(), scenarioFromFile=compiler),
            "scenic.core.utils": SimpleNamespace(setSeed=Mock()),
            "scenic.domains.driving.roads": SimpleNamespace(Network=SimpleNamespace(fromFile=load_local_network)),
            "scenic.simulators.cosim": SimpleNamespace(
                CosimSimulator=Mock(return_value=simulator),
                simulator=SimpleNamespace(CosimSimulation=object(), runtime_utils=object())),
        }

        def import_policy(pcla_dir):
            self.assertEqual(os.environ.get("WANDB_MODE"), "disabled")
            modules["scenic.simulators.cosim"].CosimSimulator.assert_not_called()
            return SimpleNamespace(__file__=str(session / "pcla" / "PCLA.py"))

        connection = dict(resolved_host="127.0.0.1", town_map="/Game/Carla/Maps/Town12/Town12")
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ))
            os.environ.pop("WANDB_MODE", None)
            session = Path(directory)
            config = scenic_dashboard.default_config()
            config["performance"]["live_visuals"] = live_visuals
            config["scenic"].update(
                ego_controller="pcla", security_scenario="stop_sign_patch",
                mobility_demand_rate=mobility_rate, traffic_pattern=traffic_pattern,
                initial_pose=initial_pose, safety_scenario=safety_scenario,
            )
            config["experiment"]["paired"] = simulation_error is not None
            config["experiment"]["rounds"] = 2 if simulation_error is not None else 1
            config["connection"]["pcla_dir"] = ""
            if agent_type is not None:
                config["scenic"]["pcla_agent"] = agent_type
                prepare_agent_map.return_value = session / "generated_bev"
                stack.enter_context(patch("scenic_integration.agent_maps.prepare_agent_map", prepare_agent_map))
            for key, name in (("opendrive_map", "Town12.xodr"), ("sumo_map", "Town12.net.xml")):
                path = session / name
                path.touch()
                config["connection"][key] = str(path)
            stack.enter_context(override_modules(modules))
            import_pcla = stack.enter_context(patch.object(controllers, "_import_pcla", side_effect=import_policy))
            optimization_hooks = mock_optimization_installers(stack)
            stack.enter_context(patch.object(cosim_runtime.RunRuntime, "_carla_module", return_value=object()))
            stack.enter_context(patch.object(cosim_runtime, "_verify_carla_opendrive"))
            start_stream = stack.enter_context(patch.object(cosim_runtime, "_start_stream", return_value="ws://127.0.0.1:8769"))
            prepare_viewer = stack.enter_context(patch.object(
                cosim_support, "prepare_local_metsr_vis", return_value={
                    "url": "metsr_vis/index.html", "status": "Local viewer ready",
                    "resource_info": {"missing": []},
                }))
            stack.enter_context(patch.object(cosim_runtime, "discover_stop_signs", side_effect=discover))
            local_factory = stack.enter_context(patch.object(cosim_runtime, "_local_traffic_helper", return_value=local_helper))
            place_local = stack.enter_context(patch.object(cosim_runtime, "_local_commuter_poses", return_value=local_poses))
            write_records = stack.enter_context(patch.object(cosim_runtime.scenic_runtime, "write_scenic_records"))
            stack.enter_context(patch.object(scenic_runner, "probe_carla_connection", return_value=connection))
            stack.enter_context(patch.object(scenic_runner, "_runtime_types", return_value=(FileDashboard, TrialObserver)))
            restore_native = Mock()
            install_native = stack.enter_context(patch.object(
                scenic_runner, "_install_native_hooks", return_value=restore_native))
            publish = stack.enter_context(patch.object(
                FileDashboard, "publish", autospec=True, side_effect=FileDashboard.publish))
            stack.enter_context(patch("builtins.print"))

            if close_error is None:
                recoverable = isinstance(simulation_error, EgoOffRoad) and not departure_cleanup_failure
                expected_exit = 1 if simulation_error is not None and not recoverable else 0
                self.assertEqual(scenic_runner.run_batch(config, session), expected_exit)
            else:
                with self.assertRaises(RuntimeError) as raised:
                    scenic_runner.run_batch(config, session)
                self.assertIs(raised.exception, close_error)
            for install, restore in optimization_hooks.hooks:
                install.assert_called_once_with()
                restore.assert_called_once_with()
            optimization_hooks.route_cache.assert_called_once_with(
                modules["scenic.simulators.cosim"].simulator)
            optimization_hooks.route_cache.return_value.assert_called_once_with()
            optimization_hooks.map_cache.assert_called_once()
            self.assertIs(optimization_hooks.map_cache.call_args.kwargs["world"], simulator.world)
            self.assertIsNone(optimization_hooks.map_cache.call_args.kwargs["world_map"])
            optimization_hooks.map_cache.return_value.assert_called_once_with()
            optimization_hooks.agent_startup.assert_called_once()
            self.assertTrue(callable(optimization_hooks.agent_startup.call_args.kwargs["progress"]))
            optimization_hooks.agent_startup.return_value.assert_called_once_with()
            traffic_hooks = optimization_hooks.traffic
            traffic_hooks.install_destination_routing.assert_called_once_with()
            traffic_hooks.install_destination_routing.return_value.assert_called_once_with()
            if mobility_rate:
                traffic_hooks.traffic_parameters.assert_called_once_with(
                    config["connection"]["sumo_map"], traffic_pattern)
                traffic_data = json.loads((session / "traffic.json").read_text())
                self.assertEqual(traffic_data["pattern"], traffic_pattern)
                self.assertEqual(traffic_data["mobility_demand_rate"], mobility_rate)
                self.assertEqual(traffic_data["city_center_bounds"], list(traffic_hooks.CITY_CENTER_BOUNDS))
                for key, road_ids in traffic_hooks.traffic_parameters.return_value.items():
                    self.assertEqual(compiler.call_args.kwargs["params"][key], road_ids)
                    self.assertEqual(traffic_data[key], list(road_ids))
            else:
                traffic_hooks.traffic_parameters.assert_not_called()
                self.assertFalse((session / "traffic.json").exists())
            restore_native.assert_called_once_with()
            install_native.assert_called_once()
            self.assertEqual(install_native.call_args.kwargs, {
                "spawn_utils": modules["scenic.simulators.cosim"].simulator.runtime_utils,
            })
            import_pcla.assert_called_once_with(None)
            if simulation_error is not None:
                expected_runs = 4 if recoverable else 1
                self.assertEqual(simulator.simulate.call_count, expected_runs)
                self.assertEqual(compiler.call_count, expected_runs)
                simulator.destroy.assert_called_once_with()
                return dict(
                    rows=json.loads((session / "results.json").read_text()),
                    progress=json.loads((session / "progress.json").read_text()),
                    traceback=(session / "runs" / "run_0001_round_1_baseline_traceback.txt").read_text(),
                    record_calls=write_records.call_args_list,
                    partial_records=partial_records,
                )
            if agent_type is not None:
                self.assertEqual(prepare_agent_map.call_args.args, (
                    session / "pcla", agent_type, world_map, session.parent.parent / "_agent_map_cache"))
            self.assertEqual(boundary_client.send_receive_msg.call_count, 2)
            for query in boundary_client.send_receive_msg.call_args_list:
                self.assertEqual(query.args, ({"messageType": "boundaryVehicle", "boundaryDist": 6.0},))
                self.assertEqual(query.kwargs, {"ignore_heartbeats": True})
            simulator.simulate.assert_called_once_with(scene)
            simulator.destroy.assert_called_once_with()
            compiler.assert_called_once()
            if mobility_rate is None and automatic_stop_pose:
                load_local_network.assert_called_once_with(config["connection"]["opendrive_map"], writeCache=False)
                local_factory.assert_called_once_with(local_network, config["connection"]["sumo_map"])
                place_local.assert_called_once_with(world_map, local_helper, candidate, 8, 33, 100)
                self.assertEqual(compiler.call_args.kwargs["params"]["local_commuter_poses"], local_poses)
                self.assertEqual(compiler.call_args.kwargs["params"]["num_commuters"], 100)
            else:
                load_local_network.assert_not_called()
                local_factory.assert_not_called()
                place_local.assert_not_called()
                self.assertEqual(compiler.call_args.kwargs["params"]["local_commuter_poses"], ()
                                 if mobility_rate is not None else [])
                expected_commuters = (100 if mobility_rate is None else
                                      math.ceil(mobility_rate * config["scenic"]["length"]))
                self.assertEqual(compiler.call_args.kwargs["params"]["num_commuters"], expected_commuters)
            self.assertEqual(compiler.call_args.kwargs["params"]["initial_pose"],
                             (0., 0., -math.pi / 2) if automatic_stop_pose else initial_pose)
            calls = [call.kwargs for call in publish.call_args_list]
            if not live_visuals:
                start_stream.assert_not_called()
                prepare_viewer.assert_not_called()
                publish.assert_not_called()
                self.assertFalse((session / "analysis").exists())
                self.assertTrue((session / "results.csv").is_file())
                self.assertEqual(json.loads((session / "progress.json").read_text())["state"], "completed")
                return
            if close_error is not None:
                self.assertEqual(calls[-1]["telemetry"]["state"], "failed")
                progress = json.loads((session / "progress.json").read_text())
                self.assertEqual(progress["state"], "failed")
                self.assertIn(str(close_error), progress["message"])
                return
            startup = [call for call in calls if call["telemetry"].get("state") == "initializing"]
            for stage in ("verifying", "visualization stream", "Discovering", "Matched one",
                          "compiling Scenic", "sampling vehicle positions",
                          "initializing simulation vehicles"):
                self.assertTrue(any(stage in call["status"] for call in startup), stage)
            self.assertEqual(any("placing nearby traffic" in call["status"] for call in startup),
                             mobility_rate is None and automatic_stop_pose)
            self.assertEqual(any("requested traffic pattern" in call["status"] for call in startup), bool(mobility_rate))
            for call in startup:
                self.assertEqual(call["telemetry"]["completed"], 0)
                self.assertIn(call["telemetry"]["total"], (0, 1))
            compile_stage = next(call for call in startup if "compiling Scenic" in call["status"])
            self.assertEqual(compile_stage["telemetry"], dict(
                state="initializing", completed=0, total=1, run=1, round=1, phase="attack", seed=33))
            self.assertEqual(calls[-1]["telemetry"]["state"], "completed")
            self.assertEqual((calls[-1]["telemetry"]["completed"], calls[-1]["telemetry"]["total"]), (1, 1))
            self.assertTrue((session / "analysis" / "index.html").is_file())
            self.assertTrue((session / "analysis" / "state.json").is_file())
            prepare_viewer.assert_called_once_with(
                str(session / "analysis"), config["connection"]["viz_url"],
                "ws://127.0.0.1:8769", follow_vehicle=True, zoom=15.5, smooth_motion=True,
                cache_dir=str(session.parent / "_viewer_cache"))
            dashboard_state = json.loads((session / "analysis" / "state.json").read_text())
            frame_url = urlsplit(dashboard_state["metsr_vis_frame_url"])
            self.assertEqual(frame_url.path, "metsr_vis/index.html")
            self.assertFalse(frame_url.netloc)
            self.assertEqual(parse_qs(frame_url.query)["Map"], ["14"])
            self.assertEqual(dashboard_state["metsr_vis_map"], "14")
            self.assertEqual(json.loads((session / "progress.json").read_text())["state"], "completed")
            self.assertEqual(json.loads((session / "results.json").read_text())[0]["status"], "finished")


class WorkerParameterTests(unittest.TestCase):
    def test_weather_preset_is_saved_unchanged_for_both_phases(self):
        for preset in ("ClearNoon", "WetCloudySunset"):
            with self.subTest(preset=preset):
                config = scenic_dashboard.validate_config({"scenic": {
                    "weather": preset, "ego_controller": "pcla", "security_scenario": "stop_sign_patch"},
                    "experiment": {"paired": True}})
                original = deepcopy(config)
                specs = scenic_runner.build_run_specs([], config)
                self.assertEqual([spec.phase for spec in specs], ["baseline", "attack"])
                for spec in specs:
                    params = scenic_runner.compile_parameters(config, spec, Path("output/run"))
                    saved = json.loads(json.dumps(params))
                    self.assertEqual(saved["weather"], preset)
                self.assertEqual(config, original)

    def test_agent_vehicle_profile_is_saved_for_both_phases_without_mutating_config(self):
        for selector, expected in (
            ("lmdrive_llama", "vehicle.lincoln.mkz_2017"),
            ("lmdrive_llava", "vehicle.lincoln.mkz_2017"),
            ("simlingo_simlingo", "vehicle.lincoln.mkz_2020"),
            ("tfv6_visiononly", "vehicle.lincoln.mkz_2020"),
            ("minddrive_05b", "vehicle.lincoln.mkz_2020"),
            ("minddrive_3b", "vehicle.lincoln.mkz_2020"),
            ("custom_private_7", None),
        ):
            with self.subTest(selector=selector):
                config = scenic_dashboard.validate_config({"scenic": {
                    "ego_controller": "pcla", "pcla_agent": selector, "security_scenario": "stop_sign_patch"},
                    "experiment": {"paired": True}})
                original = deepcopy(config)
                for spec in scenic_runner.build_run_specs([], config):
                    params = scenic_runner.compile_parameters(config, spec, Path("output/run"))
                    saved = json.loads(json.dumps(params))
                    self.assertEqual(saved["ego_blueprint"], expected)
                self.assertEqual(config, original)

    def test_rate_compilation_forwards_road_sets_and_derives_full_trial_budget(self):
        config = scenic_dashboard.validate_config({"scenic": {
            "mobility_demand_rate": .375, "traffic_pattern": "to_city_center",
            "num_commuters": 1, "spawn_interval_s": 99, "length": 10,
        }})
        original = deepcopy(config)
        traffic = {"traffic_origin_roads": ["outer-1", "outer-2"],
                   "traffic_destination_roads": ["center-1"]}
        spec = scenic_runner.build_run_specs([], config)[0]
        params = scenic_runner.compile_parameters(
            config, spec, Path("output/run"), local_poses=[[1, 2, 3, 4]], traffic=traffic)
        self.assertEqual(params["mobility_demand_rate"], .375)
        self.assertEqual(params["traffic_pattern"], "to_city_center")
        self.assertEqual(params["num_commuters"], 4)
        self.assertEqual(params["local_commuter_poses"], ())
        self.assertEqual(params["traffic_origin_roads"], ["outer-1", "outer-2"])
        self.assertEqual(params["traffic_destination_roads"], ["center-1"])
        args = scenic_runner._arguments(config, Path("output"))
        self.assertEqual(args.num_commuters, 4)
        self.assertEqual(args.local_commuters, 0)
        params["traffic_origin_roads"].append("changed")
        self.assertEqual(traffic["traffic_origin_roads"], ["outer-1", "outer-2"])
        self.assertEqual(config, original)

    def test_zero_rate_overrides_hidden_count_and_nearby_commuters(self):
        config = scenic_dashboard.validate_config({"scenic": {"mobility_demand_rate": 0, "num_commuters": 999}})
        spec = scenic_runner.build_run_specs([], config)[0]
        params = scenic_runner.compile_parameters(config, spec, Path("output/run"))
        self.assertEqual(params["num_commuters"], 0)
        self.assertEqual(params["local_commuter_poses"], ())
        args = scenic_runner._arguments(config, Path("output"))
        self.assertEqual(args.num_commuters, 0)
        self.assertEqual(args.local_commuters, 0)

    def test_legacy_rate_preserves_budget_interval_and_local_pose_forwarding(self):
        config = scenic_dashboard.validate_config({"scenic": {"num_commuters": 12, "spawn_interval_s": .25}})
        spec = scenic_runner.build_run_specs([], config)[0]
        local_poses = [[1, 2, 3, 4]]
        params = scenic_runner.compile_parameters(config, spec, Path("output/run"), local_poses=local_poses)
        self.assertIsNone(params["mobility_demand_rate"])
        self.assertEqual(params["num_commuters"], 12)
        self.assertEqual(params["spawn_interval_s"], .25)
        self.assertEqual(params["local_commuter_poses"], ((1, 2, 3, 4),))
        args = scenic_runner._arguments(config, Path("output"))
        self.assertEqual(args.num_commuters, 12)
        self.assertEqual(args.local_commuters, config["experiment"]["local_commuters"])

    def config(self):
        return {
            "scenic": {
                "seed": 33, "safety_scenario": "cut_in",
                "security_scenario": "stop_sign_patch",
                "attack_behavior": "periodic_brake", "attack_target": "car_0",
                "num_commuters": 12, "length": 18.0, "timestep": 0.05,
                "spawn_interval_s": 0.25, "allow_bubble_spawns": True,
                "bubble_size": 120, "pcla_agent": "lav_fast",
                "test_parameters": {
                    "placement": {"gap_m": 40.0},
                    "stop_sign": {"index": 99, "enabled": True},
                },
            },
            "experiment": {"rounds": 2, "paired": True},
            "connection": {
                "carla_host": "192.0.2.1",
                "opendrive_map": "Town12.xodr",
                "sumo_map": "Town12.net.xml",
            },
        }

    def test_rounds_compare_each_candidate_using_the_same_seed(self):
        config = self.config()
        candidates = [SimpleNamespace(index=2), SimpleNamespace(index=5)]
        specs = scenic_runner.build_run_specs(candidates, config)
        self.assertEqual(len(specs), 8)
        self.assertEqual([spec.run_number for spec in specs], list(range(1, 9)))
        for round_number in (1, 2):
            for candidate in candidates:
                pair = [spec for spec in specs
                        if spec.round_number == round_number and spec.candidate.index == candidate.index]
                self.assertEqual([spec.phase for spec in pair], ["baseline", "attack"])
                self.assertEqual([spec.attack_enabled for spec in pair], [False, True])
                self.assertEqual({spec.seed for spec in pair}, {32 + round_number})

    def test_no_attack_uses_one_scenario_run_per_round(self):
        config = self.config()
        config["scenic"].update(security_scenario="none", attack_behavior="none")
        specs = scenic_runner.build_run_specs([], config)
        self.assertEqual(len(specs), 2)
        self.assertEqual([spec.phase for spec in specs], ["scenario", "scenario"])
        self.assertEqual([spec.seed for spec in specs], [33, 34])
        self.assertTrue(all(spec.candidate is None for spec in specs))
        self.assertTrue(all(spec.safety_scenario == "cut_in" for spec in specs))

    def test_disabled_stop_patch_uses_one_scenario_run_per_round(self):
        config = self.config()
        config["scenic"]["attack_behavior"] = "none"
        config["scenic"]["test_parameters"]["stop_sign"]["enabled"] = False
        specs = scenic_runner.build_run_specs([SimpleNamespace(index=5)], config)
        self.assertEqual([spec.phase for spec in specs], ["scenario", "scenario"])
        self.assertTrue(all(not spec.attack_enabled for spec in specs))
        params = scenic_runner.compile_parameters(config, specs[0], Path("output/scenario"))
        self.assertIs(params["test_parameters"]["stop_sign"]["enabled"], False)

    def test_disabled_patch_still_pairs_and_ranks_periodic_braking(self):
        config = self.config()
        config["scenic"]["test_parameters"]["stop_sign"]["enabled"] = False
        specs = scenic_runner.build_run_specs([SimpleNamespace(index=5)], config)
        self.assertEqual([spec.phase for spec in specs], ["baseline", "attack", "baseline", "attack"])
        attack = scenic_runner.compile_parameters(config, specs[1], Path("output/braking"))
        self.assertEqual(attack["attack_behavior"], "periodic_brake")
        self.assertIs(attack["test_parameters"]["stop_sign"]["enabled"], False)
        rows = [dict(round=spec.round_number, seed=spec.seed, candidate_index=spec.candidate.index,
                     safety_scenario=spec.safety_scenario, security_scenario=spec.security_scenario,
                     phase=spec.phase, status="finished", patch_requested=False, patched_frames=0,
                     congestion_score_s=score)
                for spec, score in zip(specs[:2], (4, 11))]
        scenic_runner.update_rankings(rows, paired=True)
        self.assertEqual([row["attack_delta_s"] for row in rows], [7, 7])
        self.assertEqual([row["rank"] for row in rows], [1, 1])

    def test_template_edits_reach_the_compiler_and_baseline_keeps_safety(self):
        config = self.config()
        original = deepcopy(config)
        baseline, attack = scenic_runner.build_run_specs([SimpleNamespace(index=5)], config)[:2]
        params = scenic_runner.compile_parameters(config, attack, Path("output/run_2"))
        for key in ("num_commuters", "length", "timestep", "spawn_interval_s",
                    "allow_bubble_spawns", "bubble_size", "pcla_agent", "attack_target"):
            self.assertEqual(params[key], config["scenic"][key])
        self.assertEqual(params["town"], "Town12")
        self.assertEqual(params["backend"], "cosim")
        self.assertEqual(params["ego_controller"], "pcla")
        self.assertEqual(params["address"], "192.0.2.1")
        self.assertEqual(str(params["map"]), "Town12.xodr")
        self.assertEqual(str(params["xml_map"]), "Town12.net.xml")
        self.assertEqual(params["test_parameters"]["stop_sign"]["index"], 5)
        self.assertIs(params["test_parameters"]["stop_sign"]["enabled"], True)
        before = scenic_runner.compile_parameters(config, baseline, Path("output/run_1"))
        self.assertEqual(before["security_scenario"], "none")
        self.assertEqual(before["attack_behavior"], "none")
        self.assertIs(before["test_parameters"]["stop_sign"]["enabled"], False)
        self.assertEqual(before["safety_scenario"], "cut_in")
        self.assertEqual(before["test_parameters"]["placement"]["gap_m"], 40.0)
        self.assertEqual(before["seed"], params["seed"])
        self.assertEqual(config, original)

    def test_rankings_pair_by_round_and_exclude_unapplied_stop_patches(self):
        def row(round_number, phase, score, *, frames=5):
            return dict(round=round_number, seed=32 + round_number, candidate_index=2,
                        safety_scenario="none", security_scenario="stop_sign_patch",
                        status="finished", phase=phase, congestion_score_s=score,
                        patched_frames=frames, rank=99, attack_delta_s=99)

        rows = [row(1, "baseline", 2), row(2, "baseline", 999),
                row(1, "attack", 10), row(2, "attack", 1000),
                row(3, "attack", 10000),  # No matching baseline for this seed.
                row(4, "baseline", 0), row(4, "attack", 10000, frames=0)]
        scenic_runner.update_rankings(rows, paired=True)
        self.assertEqual([entry["attack_delta_s"] for entry in rows[:4]], [8, 1, 8, 1])
        self.assertEqual([entry["rank"] for entry in rows[:4]], [1, 2, 1, 2])
        self.assertTrue(all(entry["rank"] is None for entry in rows[4:]))
        self.assertTrue(all(entry["attack_delta_s"] is None for entry in rows[4:]))

    def test_missing_maps_report_actionable_worker_failure_without_simulators(self):
        with tempfile.TemporaryDirectory() as directory:
            session = Path(directory)
            config = self.config()
            config["connection"]["opendrive_map"] = str(session / "missing-Town12.xodr")
            with patch("builtins.print"):
                self.assertEqual(scenic_runner.run_batch(config, session), 1)
            progress = json.loads((session / "progress.json").read_text())
            self.assertEqual(progress["state"], "failed")
            self.assertIn("OpenDRIVE map is missing", progress["message"])
            self.assertEqual(json.loads((session / "results.json").read_text()), [])
            self.assertTrue((session / "results.csv").is_file())

    def test_native_hooks_observe_steps_and_restore_controller_factory(self):
        events = []

        class Simulation:
            def step(self):
                events.append("step")
                return "step-result"

        def factory(simulation, ego, agent, route, output):
            events.append(("factory", agent, output))
            return "controller-result"

        original_step = Simulation.step
        controllers = SimpleNamespace(create_scenic_pcla=factory)
        with tempfile.TemporaryDirectory() as directory:
            runtime = SimpleNamespace(
                spec=SimpleNamespace(run_number=3, candidate=None),
                cancel_path=Path(directory) / "cancel.requested",
                attach=lambda simulation: events.append("attach"),
                before_step=lambda: events.append("before"),
                after_step=lambda: events.append("after"),
            )
            restore = scenic_runner._install_native_hooks(
                Simulation, controllers, SimpleNamespace(current=runtime),
                SimpleNamespace(route_output_dir=directory), SimpleNamespace(),
            )
            try:
                self.assertEqual(Simulation().step(), "step-result")
                self.assertEqual(events, ["attach", "before", "step", "after"])
                result = controllers.create_scenic_pcla(None, None, "lav_fast", None, "unused.xml")
                self.assertEqual(result, "controller-result")
                self.assertEqual(runtime.route_path, Path(directory) / "run_0003.xml")
                self.assertEqual(events[-1], ("factory", "lav_fast", str(runtime.route_path)))
            finally:
                restore()
        self.assertIs(Simulation.step, original_step)
        self.assertIs(controllers.create_scenic_pcla, factory)

    def test_native_hook_cleanup_preserves_cancellation_error(self):
        events = []

        class Simulation:
            def step(self):
                events.append("unexpected-step")

        def before_step():
            raise scenic_runner.Cancelled("User cancelled the batch")

        def close():
            events.append("closed")
            raise RuntimeError("Cleanup failure must not replace cancellation")

        runtime = SimpleNamespace(attach=lambda simulation: None, before_step=before_step,
                                  after_step=lambda: None, close=close)
        controllers = SimpleNamespace(create_scenic_pcla=lambda *args: None)
        restore = scenic_runner._install_native_hooks(
            Simulation, controllers, SimpleNamespace(current=runtime),
            SimpleNamespace(), SimpleNamespace(),
        )
        try:
            with self.assertRaisesRegex(scenic_runner.Cancelled, "User cancelled"):
                Simulation().step()
        finally:
            restore()
        self.assertEqual(events, ["closed"])

    def test_native_hook_preserves_offroad_records_and_reports_cleanup_failures(self):
        for observer_cleanup_fails in (False, True):
            with self.subTest(observer_cleanup_fails=observer_cleanup_fails):
                departure = RealDashboardWorkerTests.offroad_failure()
                original_error = RuntimeError(departure.diagnostics["original_error"])
                events = []

                class Simulation:
                    def step(self):
                        raise original_error

                simulation = Simulation()
                simulation.records = {"all_positions": [(0, {"ego": (1., 2., 3.)})]}
                expected_records = {"all_positions": [(0, {"ego": (1., 2., 3.)})]}

                def classify(active_simulation, error):
                    self.assertIs(active_simulation, simulation)
                    self.assertIs(error, original_error)
                    self.assertEqual(simulation.records, expected_records)
                    events.append("classified")
                    return departure

                def close():
                    events.append("closed")
                    simulation.records["all_positions"].clear()
                    if observer_cleanup_fails:
                        raise RuntimeError("Observer close failed")

                runtime = SimpleNamespace(attach=Mock(), before_step=Mock(),
                                          after_step=Mock(), close=close)
                factory, spawn, reporter = Mock(), Mock(), Mock()
                controllers = SimpleNamespace(create_scenic_pcla=factory)
                native = SimpleNamespace(prepare_carla_spawn=spawn,
                                         report_cleanup_failure=reporter)
                original_step = Simulation.step
                restore = scenic_runner._install_native_hooks(
                    Simulation, controllers, SimpleNamespace(current=runtime),
                    SimpleNamespace(), SimpleNamespace(), spawn_utils=native,
                )
                try:
                    with patch("scenic_integration.ego_departure.classify_bubble_departure",
                               side_effect=classify):
                        with self.assertRaises(type(departure)) as caught:
                            simulation.step()
                    self.assertIs(caught.exception, departure)
                    self.assertIs(departure.__cause__, original_error)
                    self.assertIs(runtime.pending_departure, departure)
                    self.assertEqual(events, ["classified", "closed"])
                    self.assertEqual(runtime.interrupted_records, expected_records)
                    runtime.after_step.assert_not_called()
                    cleanup_error = RuntimeError("METS-R reset failed")
                    native.report_cleanup_failure("resetting METS-R", cleanup_error)
                    reporter.assert_called_once_with("resetting METS-R", cleanup_error)
                    expected_errors = [
                        {"action": "resetting METS-R", "error": "METS-R reset failed"},
                    ]
                    if observer_cleanup_fails:
                        observer_error = runtime.departure_cleanup_errors[0]
                        self.assertEqual(observer_error["action"], "closing the run observer")
                        self.assertTrue(observer_error["error"].startswith("Observer close failed"))
                        self.assertEqual(runtime.departure_cleanup_errors[1:], expected_errors)
                    else:
                        self.assertEqual(runtime.departure_cleanup_errors, expected_errors)
                finally:
                    restore()
                self.assertIs(Simulation.step, original_step)
                self.assertIs(controllers.create_scenic_pcla, factory)
                self.assertIs(native.prepare_carla_spawn, spawn)
                self.assertIs(native.report_cleanup_failure, reporter)

    def test_native_factory_routes_via_selected_stop_and_preserves_explicit_route(self):
        class Simulation:
            def step(self):
                pass

        factory = Mock(return_value="native-controller")
        imported_pcla = object()
        controllers = SimpleNamespace(create_scenic_pcla=factory,
                                      _import_pcla=Mock(return_value=imported_pcla))
        route_generator = Mock(return_value="generated-stop-route.xml")
        candidate, client, actor, planner = object(), object(), object(), object()
        with tempfile.TemporaryDirectory() as directory:
            runtime = SimpleNamespace(spec=SimpleNamespace(run_number=4, candidate=candidate, safety_scenario="none"),
                                      cancel_path=Path(directory) / "cancel.requested")
            args = SimpleNamespace(route_output_dir=directory, pcla_dir="pcla-home", route_min_distance_m=250)
            restore = scenic_runner._install_native_hooks(
                Simulation, controllers, SimpleNamespace(current=runtime), args,
                SimpleNamespace(generate_route_via_stop=route_generator),
            )
            simulation, ego = SimpleNamespace(carla_client=client, grp=planner), SimpleNamespace(carlaActor=actor)
            try:
                output = Path(directory) / "run_0004.xml"
                self.assertEqual(controllers.create_scenic_pcla(simulation, ego, "lav_fast", None, "unused"),
                                 "native-controller")
                route_generator.assert_called_once_with(
                    imported_pcla, client, actor, candidate, output, 250, route_planner=planner)
                self.assertEqual(factory.call_args.args[3:], ("generated-stop-route.xml", str(output)))
                controllers.create_scenic_pcla(simulation, ego, "lav_fast", "user-route.xml", "unused")
                self.assertEqual(route_generator.call_count, 1)
                self.assertEqual(factory.call_args.args[3:], ("user-route.xml", str(output)))
                self.assertEqual(runtime.route_path, Path("user-route.xml"))
            finally:
                restore()

    def test_vehicle_encounter_keeps_authoritative_route_despite_selected_stop(self):
        class Simulation:
            def step(self):
                pass

        factory = Mock(return_value="native-controller")
        controllers = SimpleNamespace(create_scenic_pcla=factory, _import_pcla=Mock())
        route_generator = Mock()
        authoritative_route = [101, 102, 103]
        simulation = SimpleNamespace(carla_client=object(), grp=object())
        ego = SimpleNamespace(carlaActor=object(), route=authoritative_route)
        with tempfile.TemporaryDirectory() as directory:
            runtime = SimpleNamespace(
                spec=SimpleNamespace(run_number=7, candidate=object(), safety_scenario="cut_in"),
                cancel_path=Path(directory) / "cancel.requested",
            )
            restore = scenic_runner._install_native_hooks(
                Simulation, controllers, SimpleNamespace(current=runtime),
                SimpleNamespace(route_output_dir=directory, pcla_dir="pcla-home", route_min_distance_m=250),
                SimpleNamespace(generate_route_via_stop=route_generator),
            )
            try:
                self.assertEqual(controllers.create_scenic_pcla(simulation, ego, "lav_fast", None, "unused"),
                                 "native-controller")
                output = Path(directory) / "run_0007.xml"
                factory.assert_called_once_with(simulation, ego, "lav_fast", None, str(output))
                self.assertEqual(runtime.route_path, output)
                self.assertIs(ego.route, authoritative_route)
                route_generator.assert_not_called()
                controllers._import_pcla.assert_not_called()
            finally:
                restore()


class DashboardHTTPTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.manager = scenic_dashboard.BatchManager(Path(self.directory.name), scenic_dashboard.default_config())
        self.server = scenic_dashboard.make_server(self.manager, port=0)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.stop_server)
        self.base_url = "http://127.0.0.1:" + str(self.server.server_address[1])
        status, config = self.request("/api/config")
        self.assertEqual(status, 200)
        self.token = config["token"]

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)

    def request(self, path, body=None, *, token=None, raw=None):
        headers = {}
        data = raw
        if body is not None:
            data = json.dumps(body).encode("utf-8")
        if data is not None:
            headers["Content-Type"] = "application/json"
        if token is not None:
            headers["X-Scenic-Token"] = token
        request = Request(self.base_url + path, data=data, headers=headers)
        try:
            response = urlopen(request, timeout=3)
        except HTTPError as error:
            response = error
        with response:
            payload = response.read().decode("utf-8")
            if "application/json" in response.headers.get("Content-Type", ""):
                payload = json.loads(payload)
            return response.status, payload

    def test_opening_dashboard_and_reading_status_does_not_launch_simulation(self):
        with patch.object(self.manager, "start") as start:
            status, html = self.request("/")
            self.assertEqual(status, 200)
            self.assertIn("Town12", html)
            self.assertEqual(self.request("/api/status")[0], 200)
            _, response = self.request("/api/config")
            self.assertIn("Town12", response["config"]["connection"]["opendrive_map"])
            self.assertIn("cut_in", response["safety_scenarios"])
            self.assertIn("stop_sign_patch", response["security_scenarios"])
            start.assert_not_called()

    def test_start_requires_token_and_explicit_boolean_confirmation(self):
        with patch.object(self.manager, "start", return_value={"state": "running"}) as start:
            for token in (None, "incorrect-token"):
                with self.subTest(token=token):
                    status, _ = self.request("/api/start", {"config": {}, "confirmed": True}, token=token)
                    self.assertEqual(status, 403)
            for confirmation in (None, False, "true", "yes", 1, []):
                with self.subTest(confirmed=confirmation):
                    status, _ = self.request("/api/start", {"config": {}, "confirmed": confirmation},
                                             token=self.token)
                    self.assertEqual(status, 400)
            start.assert_not_called()
            status, _ = self.request("/api/start", {"config": {}, "confirmed": True}, token=self.token)
            self.assertEqual(status, 200)
            start.assert_called_once_with({})

    def test_malformed_json_and_nonobject_bodies_are_rejected(self):
        with patch.object(self.manager, "start") as start:
            for raw in (b"not-json", b"[1, 2]", b"null", b"true", b'"configuration"'):
                with self.subTest(raw=raw):
                    status, _ = self.request("/api/start", token=self.token, raw=raw)
                    self.assertEqual(status, 400)
            start.assert_not_called()

    def test_duplicate_start_reports_conflict(self):
        with patch.object(self.manager, "start", side_effect=RuntimeError("A batch is already running")):
            status, payload = self.request("/api/start", {"config": {}, "confirmed": True}, token=self.token)
            self.assertEqual(status, 409)
            self.assertIn("already running", payload["error"])

    def test_cancellation_also_requires_the_session_token(self):
        with patch.object(self.manager, "cancel", return_value={"state": "cancelled"}) as cancel:
            self.assertEqual(self.request("/api/cancel", {})[0], 403)
            cancel.assert_not_called()
            self.assertEqual(self.request("/api/cancel", {}, token=self.token)[0], 200)
            cancel.assert_called_once_with()

    def test_analysis_is_served_but_paths_outside_session_directory_are_denied(self):
        root = Path(self.directory.name)
        analysis = root / "sessions" / "example" / "analysis"
        analysis.mkdir(parents=True)
        (analysis / "index.html").write_text("<html>Saved analysis</html>")
        (root / "private.txt").write_text("not a dashboard artifact")
        status, html = self.request("/sessions/example/analysis/index.html")
        self.assertEqual(status, 200)
        self.assertIn("Saved analysis", html)
        for path in ("/sessions/../private.txt", "/sessions/%2e%2e/private.txt",
                     "/sessions/%2e%2e%5cprivate.txt", "/private.txt"):
            with self.subTest(path=path):
                status, _ = self.request(path)
                self.assertIn(status, (403, 404))
        for path in ("/sessions/C:/Windows/win.ini", "/sessions/" + quote(str(root / "private.txt"))):
            with self.subTest(path=path):
                status, _ = self.request(path)
                self.assertIn(status, (403, 404))

    def test_unread_input_is_read_before_closing(self):
        # Otherwise Windows resets the connection and can drop the answer.
        connection = Mock(**{"recv.side_effect": [b"unread", b""]})
        self.server.close_request(connection)
        self.assertEqual([call[0] for call in connection.method_calls], ["settimeout", "recv", "recv", "close"])

    def test_network_session_paths_are_denied_without_opening_them(self):
        # Windows contacts the server while resolving such a path.
        original, opened = Path.resolve, []

        def resolve(path, *args, **kwargs):
            if "share" in path.parts or "share" in str(path):
                opened.append(path)
                return path
            return original(path, *args, **kwargs)

        with patch.object(Path, "resolve", resolve):
            for path in ("/sessions/%5C%5Chost%5Cshare%5Cx", "/sessions///host/share/x"):
                with self.subTest(path=path):
                    status, _ = self.request(path)
                    self.assertIn(status, (403, 404))
        self.assertEqual(opened if os.name == "nt" else [], [])


if __name__ == "__main__":
    unittest.main()
