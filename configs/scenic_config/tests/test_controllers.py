"""Offline checks for the reusable PCLA adapter's ownership contract."""

from pathlib import Path
import subprocess
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scenic_integration import controllers


class VehicleControlNormalizationTests(unittest.TestCase):
    def test_saturates_all_actuators_in_place_without_changing_flags(self):
        for raw, expected in (
            ((1.4, -.3, 2.0), (1.0, 0.0, 1.0)),
            ((-2.0, 4.0, -3.0), (0.0, 1.0, -1.0)),
        ):
            with self.subTest(raw=raw):
                control = SimpleNamespace(
                    throttle=raw[0], brake=raw[1], steer=raw[2],
                    hand_brake=True, reverse=False, manual_gear_shift=True, gear=-1,
                )
                self.assertIs(controllers.normalize_vehicle_control(control), True)
                self.assertEqual((control.throttle, control.brake, control.steer), expected)
                self.assertIs(control.hand_brake, True)
                self.assertIs(control.reverse, False)
                self.assertIs(control.manual_gear_shift, True)
                self.assertEqual(control.gear, -1)
                self.assertIs(controllers.normalize_vehicle_control(control), False)

    def test_valid_boundaries_and_fractional_commands_are_preserved(self):
        for values in ((0.0, 1.0, -1.0), (1.0, 0.0, 1.0), (.1234, .375, -.15)):
            with self.subTest(values=values):
                control = SimpleNamespace(throttle=values[0], brake=values[1], steer=values[2])
                self.assertIs(controllers.normalize_vehicle_control(control), False)
                self.assertEqual((control.throttle, control.brake, control.steer), values)

    def test_nonfinite_commands_fail_before_mutating_any_actuator(self):
        class ObservedControl(SimpleNamespace):
            def __setattr__(self, name, value):
                writes.append((name, value))
                super().__setattr__(name, value)

        for name in ("throttle", "brake", "steer"):
            for invalid in (float("nan"), float("inf"), float("-inf")):
                with self.subTest(actuator=name, value=invalid):
                    values = dict(throttle=2.0, brake=-1.0, steer=3.0)
                    values[name] = invalid
                    writes = []
                    control = ObservedControl(**values)
                    writes.clear()
                    with self.assertRaisesRegex(ValueError, f"PCLA returned non-finite {name}"):
                        controllers.normalize_vehicle_control(control)
                    self.assertEqual(writes, [])
                    for field, original in values.items():
                        self.assertIs(getattr(control, field), original)


class PCLAControllerTests(unittest.TestCase):
    def make_controller(self, *, tap_factory=None):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        route = Path(temporary.name) / "route.xml"
        route.write_text("<routes/>", encoding="utf-8")
        actor = Mock()
        pcla = SimpleNamespace(get_action=Mock(return_value=object()), cleanup=Mock())
        args = SimpleNamespace(pcla_dir=None, pcla_route=str(route), pcla_agent="test")
        module = SimpleNamespace(PCLA=Mock(return_value=pcla))
        with patch.object(controllers, "_import_pcla", return_value=module):
            controller = controllers.PCLAController(
                args,
                SimpleNamespace(VehicleControl=Mock(return_value=object())),
                object(),
                actor,
                tap_factory=tap_factory,
            )
        self.addCleanup(controller.close)
        actor.apply_control.reset_mock()  # Ignore the setup brake command.
        return controller, actor, pcla

    def test_module_import_needs_no_optional_dependencies_or_dashboard(self):
        root = Path(__file__).resolve().parents[3]
        script = """
import os
import sys
before = os.getcwd()
from scenic_integration.controllers import PCLAController
assert os.getcwd() == before
for module in ('PCLA', 'carla', 'numpy', 'omegaconf'):
    assert module not in sys.modules, module
assert not any(name.startswith(('demo.', 'utils.dashboard')) for name in sys.modules)
"""
        result = subprocess.run(
            [sys.executable, "-S", "-c", script], cwd=root,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_repeated_tick_only_infers_and_applies_once(self):
        controller, actor, pcla = self.make_controller()
        first = controller.step(tick=0)
        self.assertIs(controller.step(tick=0), first)
        pcla.get_action.assert_called_once_with()
        actor.apply_control.assert_called_once_with(first)
        controller.step(tick=1)
        self.assertEqual(pcla.get_action.call_count, 2)
        self.assertEqual(actor.apply_control.call_count, 2)

    def test_scenic_get_action_does_not_apply_control(self):
        controller, actor, pcla = self.make_controller()
        control = controller.get_action()
        pcla.get_action.assert_called_once_with()
        self.assertIs(control, pcla.get_action.return_value)
        actor.apply_control.assert_not_called()
        self.assertEqual(controller.camera_snapshots(), {})

    def test_default_cleanup_preserves_vehicle_and_is_idempotent(self):
        events = []
        tap = SimpleNamespace(close=Mock(side_effect=lambda: events.append("tap")))
        controller, actor, pcla = self.make_controller(tap_factory=lambda _: tap)
        pcla.cleanup.side_effect = lambda **kwargs: events.append("sensors")
        controller.close()
        controller.close()
        self.assertEqual(events, ["tap", "sensors"])
        pcla.cleanup.assert_called_once_with(destroy_vehicle=False)
        actor.destroy.assert_not_called()
        with self.assertRaisesRegex(RuntimeError, "closed"):
            controller.step(tick=0)

    def test_tap_cleanup_failure_still_cleans_pcla_sensors(self):
        tap = SimpleNamespace(close=Mock(side_effect=RuntimeError("tap failure")))
        controller, _, pcla = self.make_controller(tap_factory=lambda _: tap)
        with patch("builtins.print"):
            controller.close()
        pcla.cleanup.assert_called_once_with(destroy_vehicle=False)

    def test_tap_install_failure_cleans_sensors_before_reraising(self):
        with tempfile.TemporaryDirectory() as directory:
            route = Path(directory) / "route.xml"
            route.write_text("<routes/>", encoding="utf-8")
            pcla = SimpleNamespace(cleanup=Mock())
            args = SimpleNamespace(pcla_dir=None, pcla_route=str(route), pcla_agent="test")
            with patch.object(controllers, "_import_pcla", return_value=SimpleNamespace(PCLA=Mock(return_value=pcla))):
                with self.assertRaisesRegex(RuntimeError, "cannot install"):
                    controllers.PCLAController(
                        args, SimpleNamespace(VehicleControl=Mock()), object(), Mock(),
                        tap_factory=Mock(side_effect=RuntimeError("cannot install")),
                    )
            pcla.cleanup.assert_called_once_with(destroy_vehicle=False)

    def test_pcla_loader_restores_callers_utils_modules(self):
        repo_utils = ModuleType("utils")
        repo_helper = ModuleType("utils.helper")
        alien_utils = ModuleType("utils")

        def load_pcla(*_):
            sys.modules.pop("utils.helper", None)
            sys.modules["utils"] = alien_utils
            sys.modules["utils.pcla_only"] = ModuleType("utils.pcla_only")
            return SimpleNamespace(cleanup=Mock())

        with tempfile.TemporaryDirectory() as directory:
            route = Path(directory) / "route.xml"
            route.write_text("<routes/>", encoding="utf-8")
            args = SimpleNamespace(pcla_dir=None, pcla_route=str(route), pcla_agent="test")
            with patch.dict(sys.modules, {"utils": repo_utils, "utils.helper": repo_helper}):
                with patch.object(controllers, "_import_pcla", return_value=SimpleNamespace(PCLA=load_pcla)):
                    controller = controllers.PCLAController(
                        args, SimpleNamespace(VehicleControl=Mock()), object(), Mock()
                    )
                self.addCleanup(controller.close)
                self.assertIs(sys.modules["utils"], repo_utils)
                self.assertIs(sys.modules["utils.helper"], repo_helper)
                self.assertNotIn("utils.pcla_only", sys.modules)


class GeneratedPCLARouteTests(unittest.TestCase):
    def test_generated_route_keeps_destination_without_exporting_dense_turn_samples(self):
        def location(x, y=0):
            return SimpleNamespace(x=float(x), y=float(y), z=0.0)

        start = location(0)
        spawn_points = [
            SimpleNamespace(location=location(40, 40)),
            SimpleNamespace(location=location(400, 40)),
        ]
        world = SimpleNamespace(get_map=lambda: SimpleNamespace(get_spawn_points=lambda: spawn_points))
        client = SimpleNamespace(get_world=lambda: world)
        actor = SimpleNamespace(get_location=lambda: start)
        for end_index, expected in ((None, spawn_points[1]), (0, spawn_points[0])):
            with self.subTest(end_spawn_index=end_index), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "routes" / "generated.xml"
                dense = [
                    SimpleNamespace(transform=SimpleNamespace(location=pose))
                    for pose in (start, location(20), location(20, 2), expected.location)
                ]
                pcla = SimpleNamespace(
                    location_to_waypoint=Mock(return_value=dense),
                    route_maker=Mock(side_effect=lambda points, path: Path(path).write_text("<route/>")),
                )
                self.assertEqual(
                    controllers._generate_pcla_route(pcla, client, actor, output, end_index, 250),
                    output,
                )
                pcla.location_to_waypoint.assert_called_once_with(client, start, expected.location)
                pcla.route_maker.assert_called_once_with([dense[0], dense[-1]], str(output))
                self.assertTrue(output.is_file())


class NativeScenicControllerTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.route_output = Path(temporary.name) / "routes" / "native.xml"
        self.actor = Mock()
        self.ego = SimpleNamespace(carlaActor=self.actor, route=["road-a", "road-b"])
        self.simulation = SimpleNamespace(
            carla_client=object(),
            map=SimpleNamespace(get_waypoint=Mock()),
            step=Mock(),
            _install_carla_destination_path=Mock(),
        )
        self.policy = object()
        self.construct = Mock(return_value=self.policy)
        self.route_maker = Mock()
        pcla = ModuleType("PCLA")
        pcla.PCLA = self.construct
        functions = ModuleType("pcla_functions")
        functions.__path__ = []
        route_maker = ModuleType("pcla_functions.route_maker")
        route_maker.route_maker = self.route_maker
        routing = ModuleType("scenic.simulators.metsr.routing_utils")
        self.generate = routing.generate_carla_destination_trajectory = Mock()
        modules = patch.dict(sys.modules, {
            "PCLA": pcla,
            "pcla_functions": functions,
            "pcla_functions.route_maker": route_maker,
            routing.__name__: routing,
        })
        modules.start()
        self.addCleanup(modules.stop)
        environment = patch.dict(controllers.os.environ, {"PCLA_HOME": ""})
        environment.start()
        self.addCleanup(environment.stop)

    def create(self, route=None):
        return controllers.create_scenic_pcla(
            self.simulation, self.ego, "test-agent", route, self.route_output,
        )

    def test_explicit_route_constructs_policy_without_changing_actor_or_stepping(self):
        route = Path("provided-route.xml")
        self.assertIs(self.create(route), self.policy)
        self.construct.assert_called_once_with(
            "test-agent", self.actor, str(route), self.simulation.carla_client,
        )
        self.route_maker.assert_not_called()
        self.generate.assert_not_called()
        self.simulation.map.get_waypoint.assert_not_called()
        self.simulation._install_carla_destination_path.assert_not_called()
        self.assertEqual(self.actor.method_calls, [])
        self.simulation.step.assert_not_called()

    def test_generated_route_keeps_metsr_destination_without_dense_intermediate_anchors(self):
        locations = [object() for _ in range(5)]
        first, intermediate, exit_point, last = (object() for _ in range(4))
        self.generate.return_value = locations
        self.simulation.map.get_waypoint.side_effect = [first, intermediate, None, exit_point, last]
        original_route = list(self.ego.route)
        self.assertIs(self.create(), self.policy)
        self.generate.assert_called_once_with(self.simulation, original_route[-1], self.ego)
        self.assertEqual(self.ego.route, original_route)
        self.assertEqual([call.args[0] for call in self.simulation.map.get_waypoint.call_args_list], locations)
        self.route_maker.assert_called_once_with([first, last], savePath=str(self.route_output))
        self.assertTrue(self.route_output.parent.is_dir())
        self.construct.assert_called_once_with(
            "test-agent", self.actor, str(self.route_output), self.simulation.carla_client,
        )
        self.simulation._install_carla_destination_path.assert_not_called()
        self.assertEqual(self.actor.method_calls, [])
        self.simulation.step.assert_not_called()

    def test_planner_failure_is_not_hidden_by_a_different_route(self):
        failure = RuntimeError("No CARLA path to the authoritative METS-R destination")
        self.generate.side_effect = failure
        with self.assertRaises(RuntimeError) as raised:
            self.create()
        self.assertIs(raised.exception, failure)
        self.simulation.map.get_waypoint.assert_not_called()
        self.route_maker.assert_not_called()
        self.construct.assert_not_called()

    def test_missing_destination_planner_reports_required_api(self):
        module = ModuleType("scenic.simulators.metsr.routing_utils")
        with patch.dict(sys.modules, {module.__name__: module}):
            with self.assertRaisesRegex(ImportError, "generate_carla_destination_trajectory"):
                self.create()
        self.route_maker.assert_not_called()
        self.construct.assert_not_called()

    def test_missing_authoritative_route_fails_without_creating_policy(self):
        self.ego.route = None
        with self.assertRaisesRegex(RuntimeError, "Missing authoritative METS-R ego route"):
            self.create()
        self.generate.assert_not_called()
        self.route_maker.assert_not_called()
        self.construct.assert_not_called()

    def test_insufficient_mapped_waypoints_fails_without_writing_route(self):
        self.generate.return_value = [object(), object()]
        self.simulation.map.get_waypoint.side_effect = [None, object()]
        with self.assertRaisesRegex(RuntimeError, "at least two road waypoints"):
            self.create()
        self.route_maker.assert_not_called()
        self.construct.assert_not_called()

    def test_missing_carla_actor_fails_without_creating_policy(self):
        self.ego.carlaActor = None
        with self.assertRaisesRegex(RuntimeError, "CARLA actor"):
            self.create("provided-route.xml")
        self.construct.assert_not_called()

    def test_constructor_failure_restores_callers_utils_modules(self):
        repo_utils = ModuleType("utils")
        helper = ModuleType("utils.helper")

        def fail_load(*_):
            sys.modules.pop("utils.helper", None)
            sys.modules["utils"] = ModuleType("utils")
            sys.modules["utils.pcla_only"] = ModuleType("utils.pcla_only")
            raise RuntimeError("model failed to load")

        self.construct.side_effect = fail_load
        with patch.dict(sys.modules, {"utils": repo_utils, "utils.helper": helper}):
            with self.assertRaisesRegex(RuntimeError, "model failed to load"):
                self.create("provided-route.xml")
            self.assertIs(sys.modules["utils"], repo_utils)
            self.assertIs(sys.modules["utils.helper"], helper)
            self.assertNotIn("utils.pcla_only", sys.modules)


class PolicyInputInstallationTests(unittest.TestCase):
    def test_alignment_failure_releases_owned_sensors_without_destroying_ego(self):
        failure = RuntimeError("unsupported sensor rate")
        host = SimpleNamespace(cleanup=Mock(side_effect=RuntimeError("cleanup failed")))
        with patch("scenic_integration.agent_contracts.install_provider_tick"), \
                patch("scenic_integration.agent_sensor_sync.install_sensor_alignment",
                      side_effect=failure), \
                patch("scenic_integration.agent_sensor_audit.install_sensor_audit") as audit:
            with self.assertRaises(RuntimeError) as raised:
                controllers._install_policy_inputs(host, {"fixed_delta_seconds": .05})
        self.assertIs(raised.exception, failure)
        host.cleanup.assert_called_once_with(destroy_vehicle=False)
        audit.assert_not_called()

    def test_impromptu_alignment_uses_actual_step_without_imposing_native_clock(self):
        host = SimpleNamespace(world=SimpleNamespace(get_settings=Mock(
            return_value=SimpleNamespace(fixed_delta_seconds=.1))), cleanup=Mock())
        contract = {"selector": "impromptu_vla", "status": "unverified"}
        with patch("scenic_integration.agent_contracts.validate_world_contract",
                   return_value=contract), \
                patch("scenic_integration.impromptu_vla.create_impromptu_pcla",
                      return_value=host), \
                patch.object(controllers, "_install_policy_inputs") as install:
            result = controllers._construct_pcla(object, "impromptu_vla", object(), "route.xml", object())
        self.assertIs(result, host)
        install.assert_called_once_with(host, contract, timestep_s=.1)
        host.world.get_settings.assert_called_once_with()
        host.cleanup.assert_not_called()


if __name__ == "__main__":
    unittest.main()
