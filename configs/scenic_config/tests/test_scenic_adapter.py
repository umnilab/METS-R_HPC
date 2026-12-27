"""Optional real Scenic compilation/behavior checks; no simulator servers needed.

Run in the PCLA environment with CARLA's Python API and the METSR2 branch of the
Scenic fork installed. These checks deliberately skip when those dependencies are absent.
"""
import importlib.util
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[3]
SCENARIOS = ROOT / "configs/scenic_config" / "scenarios"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scenic_integration.integration import install_runtime_hook
from scenic_integration import controllers


def _scenic_dependencies_available():
    try:
        return all(importlib.util.find_spec(name) is not None for name in
                   ("carla", "scenic", "scenic.simulators.cosim"))
    except (ImportError, ValueError):
        return False


@unittest.skipUnless(_scenic_dependencies_available(),
                     "Requires CARLA Python API and the METSR2 branch of the Scenic fork")
class ScenicAdapterTests(unittest.TestCase):
    def setUp(self):
        original_cwd = os.getcwd()
        self.addCleanup(os.chdir, original_cwd)

    def compile(self, filename="traffic_template.scenic", **overrides):
        import scenic
        from scenic.core.utils import setSeed

        params = dict(num_commuters=0, length=.3, timestep=.1, spawn_interval_s=.1,
                      allow_bubble_spawns=True)
        params.update(overrides)
        setSeed(33)
        return scenic.scenarioFromFile(str(SCENARIOS / filename), mode2D=True, params=params)

    def scene(self, scenario):
        from scenic.core.utils import setSeed

        setSeed(33)
        scene, _ = scenario.generate(maxIterations=200)
        return scene

    def test_zero_demand_skips_spawn_preparation_and_keeps_ego_simulation_running(self):
        from scenic.core.simulators import DummySimulator

        for overrides in (dict(num_commuters=0),
                          dict(num_commuters=100, mobility_demand_rate=0)):
            with self.subTest(overrides=overrides), patch(
                "scenic_integration.demand.prepare_spawn_roads",
                side_effect=AssertionError("Zero demand must not prepare unused spawn roads"),
            ) as prepare:
                scenario = self.compile(ego_controller="autopilot", **overrides)
                run = DummySimulator().simulate(self.scene(scenario), maxSteps=6,
                    timestep=scenario.params["timestep"], verbosity=0)
                self.assertIsNotNone(run)
                self.assertGreater(run.currentTime, 0)
                self.assertEqual({obj.name for obj in run.objects}, {"ego"})
                prepare.assert_not_called()

    def test_fixed_ego_blueprint_is_used_without_changing_default_sampling(self):
        from scenic.simulators.carla import blueprints

        default = self.scene(self.compile())
        explicit_default = self.scene(self.compile(ego_blueprint=None))
        ego = lambda scene: next(obj for obj in scene.objects if obj.name == "ego")
        self.assertEqual(ego(default).blueprint, ego(explicit_default).blueprint)
        for blueprint in ("vehicle.lincoln.mkz_2017", "vehicle.lincoln.mkz_2020"):
            with self.subTest(blueprint=blueprint):
                self.assertIn(blueprint, blueprints.carModels)
                scenario = self.compile(ego_blueprint=blueprint)
                self.assertEqual(scenario.params["ego_blueprint"], blueprint)
                self.assertEqual(ego(self.scene(scenario)).blueprint, blueprint)

    def test_background_tracking_frequency_preserves_full_records_and_critical_actors(self):
        from scenic.core.simulators import DummySimulator

        for frequency in (-1, .01, 1.0, 10.0):
            with self.subTest(frequency=frequency):
                scenario = self.compile(ego_controller="autopilot", num_commuters=2,
                    attack_target="car_1", background_tracking_hz=frequency)
                self.assertEqual(scenario.params["background_tracking_hz"], frequency)
                run = DummySimulator().simulate(self.scene(scenario), maxSteps=6,
                    timestep=scenario.params["timestep"], verbosity=0)
                self.assertIsNotNone(run)
                marked = {obj.name: getattr(obj, "cosim_background", False) for obj in run.objects}
                self.assertEqual(marked, {"ego": False, "car_0": True, "car_1": False})
                # Non-co-simulation test adapters still record their full object set.
                records = run.result.records
                for key in ("all_positions", "all_velocities", "background_observation_times_s",
                            "background_observation_ages_s"):
                    self.assertEqual(set(records[key][-1][1]), set(marked))
                self.assertEqual(set(records["background_observation_ages_s"][-1][1].values()), {0.0})
                self.assertEqual(set(records["background_observation_times_s"][-1][1].values()),
                                 {run.currentTime * run.timestep})

    def test_template_rejects_invalid_background_tracking_frequency(self):
        for frequency in (False, 0, -2, -.5, float("nan"), float("inf"), "1", 10.1):
            with self.subTest(frequency=frequency), self.assertRaisesRegex(
                    ValueError, "background_tracking_hz"):
                self.compile(ego_controller="autopilot", background_tracking_hz=frequency)

    def test_real_external_behavior_attaches_before_steps_and_controls_afterward(self):
        from scenic.core.simulators import DummySimulation, DummySimulator

        events = []

        class Runtime:
            simulation = None
            closed = False

            def attach(self, simulation):
                self.simulation = simulation
                events.append("attach")

            def before_step(self):
                if self.closed:
                    raise RuntimeError("Runtime closed before stepping")
                events.append("before")

            def apply_control(self):
                events.append("control")

            def after_step(self):
                events.append("after")

            def close(self):
                if not self.closed:
                    self.closed = True
                    events.append("close")

        class ObservedSimulation(DummySimulation):
            def step(self):
                events.append("simulation start")
                result = super().step()
                events.append("simulation end")
                return result

            def destroy(self):
                events.append("destroy actors")
                return super().destroy()

        class ObservedSimulator(DummySimulator):
            def createSimulation(self, scene, **kwargs):
                return ObservedSimulation(scene, **kwargs)

        scenario = self.compile(ego_controller="external", security_scenario="none")
        runtime = Runtime()
        simulator = ObservedSimulator()
        uninstall = install_runtime_hook(simulator, SimpleNamespace(current=runtime))
        self.addCleanup(uninstall)
        simulation = simulator.simulate(self.scene(scenario), maxSteps=10,
                                        timestep=scenario.params["timestep"], verbosity=0)
        self.assertIsNotNone(simulation)
        self.assertIs(runtime.simulation, simulation)
        steps = events.count("simulation start")
        self.assertGreater(steps, 0)
        self.assertEqual(events, ["attach"] +
                         ["before", "simulation start", "simulation end", "control", "after"] * steps +
                         ["close", "destroy actors"])
        self.assertTrue(runtime.closed)
        self.assertNotIn("step", vars(simulation))

    def test_real_external_behavior_reports_missing_runtime_provider(self):
        from scenic.core.simulators import DummySimulator

        scenario = self.compile(ego_controller="external", security_scenario="none")
        with self.assertRaisesRegex(RuntimeError, "requires an attached experiment runtime"):
            DummySimulator().simulate(self.scene(scenario), maxSteps=10,
                                      timestep=scenario.params["timestep"], verbosity=0)

    def test_native_policy_saturates_before_attack_and_emits_valid_scenic_actions(self):
        from scenic.core.simulators import DummySimulation, DummySimulator
        from scenic.domains.driving.actions import SetBrakeAction, SetThrottleAction, SetSteerAction

        commands = Mock(spec=["setThrottle", "setBraking", "setSteering"])
        events = []
        action_batches = []

        def infer():
            events.append("infer")
            return SimpleNamespace(throttle=1.4, brake=-.2, steer=2.0)

        policy = SimpleNamespace(get_action=Mock(side_effect=infer))

        class ObservedSimulation(DummySimulation):
            def executeActions(self, allActions):
                events.append("actions")
                for actions in allActions.values():
                    if actions:
                        action_batches.append(actions)
                        for action in actions:
                            action.applyTo(commands, self)

            def step(self):
                events.append("step")
                return super().step()

        class ObservedSimulator(DummySimulator):
            def createSimulation(self, scene, **kwargs):
                return ObservedSimulation(scene, **kwargs)

        with patch.object(controllers, "create_scenic_pcla", return_value=policy) as create:
            scenario = self.compile(
                town="Town05", ego_controller="pcla", security_scenario="adversarial_driving",
                test_parameters={"trigger": {"start_s": 0}, "event": {"duration_s": 1},
                                 "driving": {"mode": "steering_bias", "steer_bias": -.15}},
            )
            simulation = ObservedSimulator().simulate(
                self.scene(scenario), maxSteps=10, timestep=scenario.params["timestep"], verbosity=0,
            )

        self.assertIsNotNone(simulation)
        create.assert_called_once()
        self.assertGreater(len(action_batches), 0)
        self.assertEqual(policy.get_action.call_count, len(action_batches))
        self.assertEqual(events, ["infer", "actions", "step"] * len(action_batches))
        for actions in action_batches:
            self.assertEqual(tuple(type(action) for action in actions),
                             (SetBrakeAction, SetThrottleAction, SetSteerAction))
            self.assertEqual(actions[0].brake, 0.0)
            self.assertEqual(actions[1].throttle, 1.0)
            # Clamp raw steer=2 to 1 first, then apply the configured -0.15 bias.
            self.assertAlmostEqual(actions[2].steer, .85)
        for method, expected in ((commands.setBraking, 0.0), (commands.setThrottle, 1.0),
                                 (commands.setSteering, .85)):
            self.assertEqual(method.call_count, len(action_batches))
            for call in method.call_args_list:
                self.assertAlmostEqual(call.args[0], expected)

    def test_native_policy_rejects_nonfinite_input_before_brake_attack_can_mask_it(self):
        from scenic.core.simulators import DummySimulation, DummySimulator

        raw = SimpleNamespace(throttle=float("nan"), brake=.2, steer=.1)
        policy = SimpleNamespace(get_action=Mock(return_value=raw))
        with patch.object(controllers, "create_scenic_pcla", return_value=policy):
            scenario = self.compile(
                town="Town05", ego_controller="pcla", security_scenario="adversarial_driving",
                test_parameters={"trigger": {"start_s": 0}, "event": {"duration_s": 1},
                                 "driving": {"mode": "brake_check"}},
            )
            with patch.object(DummySimulation, "step") as step:
                with self.assertRaisesRegex(ValueError, "PCLA returned non-finite throttle"):
                    DummySimulator().simulate(
                        self.scene(scenario), maxSteps=10,
                        timestep=scenario.params["timestep"], verbosity=0,
                    )
                step.assert_not_called()
        policy.get_action.assert_called_once_with()
        self.assertEqual(raw.brake, .2)
        self.assertEqual(raw.steer, .1)

    def test_stop_preset_carries_selected_index_flag_and_schedule_without_pcla(self):
        for enabled in (False, True):
            with self.subTest(enabled=enabled), patch.dict(sys.modules, {"PCLA": None}):
                scenario = self.compile("town05_stop_sign_patch.scenic",
                                        attack_stop_index=4, attack_enabled=enabled)
                self.assertEqual(scenario.params["ego_controller"], "external")
                self.assertEqual(scenario.params["security_scenario"], "stop_sign_patch")
                config = scenario.params["test_parameters"]
                self.assertEqual(config["stop_sign"]["index"], 4)
                self.assertIs(config["stop_sign"]["enabled"], enabled)
                self.assertEqual(config["trigger"]["start_s"], 0)
                self.assertAlmostEqual(config["event"]["duration_s"], .4)

    def test_native_merge_and_stop_profile_generates_without_loading_pcla(self):
        with patch.dict(sys.modules, {"PCLA": None}):
            scenario = self.compile(town="Town05", ego_controller="pcla",
                                    safety_scenario="merge", security_scenario="stop_sign_patch",
                                    test_parameters={"stop_sign": {"index": 2, "enabled": True},
                                                     "trigger": {"mode": "distance"}})
            scene = self.scene(scenario)
        self.assertEqual(scenario.params["safety_scenario"], "merge")
        self.assertEqual(scenario.params["security_scenario"], "stop_sign_patch")
        self.assertEqual(scenario.params["test_parameters"]["stop_sign"]["index"], 2)
        self.assertEqual({obj.name for obj in scene.objects}, {"ego", "hazard_0"})
        self.assertIsNotNone(scene.objects[0].test_site_id)

    def test_sampled_cosim_ego_is_hero_for_all_placement_branches(self):
        # Inspect sampled objects, not the Scenic source text. Reuse an actual
        # valid sampled pose to exercise explicit placement on the same map.
        with patch.dict(sys.modules, {"PCLA": None}):
            default_scene = self.scene(self.compile(town="Town05", ego_controller="pcla"))
            default_ego = next(obj for obj in default_scene.objects if obj.name == "ego")
            pose = (float(default_ego.position[0]), float(default_ego.position[1]), float(default_ego.heading))
            for branch, overrides in (
                ("default", None),
                ("explicit pose", {"initial_pose": pose}),
                ("safety encounter", {"safety_scenario": "merge"}),
            ):
                with self.subTest(placement=branch):
                    scene = default_scene if overrides is None else self.scene(self.compile(
                        town="Town05", ego_controller="pcla", **overrides))
                    ego = next(obj for obj in scene.objects if obj.name == "ego")
                    self.assertEqual(ego.rolename, "hero")
                    self.assertEqual(sum(getattr(obj, "rolename", None) == "hero"
                                         for obj in scene.objects), 1)

    def test_network_cache_preserves_seeded_scenes_across_different_compilations(self):
        from scenic.core.utils import setSeed
        from scenic.domains.driving.roads import Network
        from scenic_integration.network_cache import install_network_cache

        def sampled_signature(seed, safety):
            scenario = self.compile(town="Town05", ego_controller="pcla", seed=seed,
                                    safety_scenario=safety, security_scenario="none")
            setSeed(seed)
            scene, _ = scenario.generate(maxIterations=200)
            return tuple((obj.name, tuple(float(value) for value in obj.position),
                          float(obj.heading), obj.blueprint, tuple(getattr(obj, "route", ()) or ()),
                          getattr(obj, "rolename", None), getattr(obj, "test_site_id", None))
                         for obj in scene.objects)

        cases = ((33, "none"), (34, "merge"))
        expected = [sampled_signature(*case) for case in cases]
        original_descriptor = vars(Network)["fromFile"]
        loads = []

        def load(cls, *args, **kwargs):
            loads.append((args, kwargs))
            return original_descriptor.__func__(cls, *args, **kwargs)

        with patch.object(Network, "fromFile", classmethod(load)):
            restore = install_network_cache(Network)
            try:
                for case, reference in zip(cases, expected):
                    with self.subTest(seed=case[0], positioning=case[1]):
                        self.assertEqual(sampled_signature(*case), reference)
                # Sampling a different positioning profile must not contaminate
                # a later same-seed scene sharing the cached static road network.
                self.assertEqual(sampled_signature(*cases[0]), expected[0])
                self.assertEqual(len(loads), 1, "Repeated compilation should reuse the static network")
            finally:
                restore()
        self.assertIs(vars(Network)["fromFile"], original_descriptor)


if __name__ == "__main__":
    unittest.main()
