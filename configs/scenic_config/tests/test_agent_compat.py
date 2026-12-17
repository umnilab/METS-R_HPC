"""Scenic dashboard compatibility adapters without models, CARLA, or simulator ticks."""

import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scenic_integration.agent_compat import configure_agent


class FakeLMDrive:
    def __init__(self):
        self.initialized = False
        self.active_misleading_instruction = False
        self.remaining_misleading_frames = 0
        self.curr_instruction = "Drive safely."
        self.init_calls = []

    def _init(self, vehicle, *, sentinel=None):
        self.init_calls.append((vehicle, sentinel))
        self._instruction_planner = SimpleNamespace(command2mislead=Mock(return_value="Turn left"))
        self.initialized = True
        return sentinel


class FakeSimLingo:
    def __init__(self, delay=3):
        self.config = SimpleNamespace(inital_frames_delay=delay)
        self.step = -1
        self.calls = []
        self.model_control = SimpleNamespace(steer=0.3, throttle=0.6, brake=0.0)
        # Like the installed agent, self.control does not exist until run_step.

    def run_step(self, inputs, timestamp, *, vehicle=None):
        self.calls.append((inputs, timestamp, vehicle))
        self.step += 1
        if self.step < self.config.inital_frames_delay:
            self.control = SimpleNamespace(steer=0.0, throttle=0.0, brake=1.0)
        else:
            self.control = self.model_control
        return self.model_control


class AgentCompatibilityTests(unittest.TestCase):
    def test_lmdrive_direct_runner_and_dashboard_share_the_navigation_filter(self):
        from scenic_integration.controllers import _install_policy_inputs

        agent = FakeLMDrive()
        agent.controller_mode = "upstream"
        host = SimpleNamespace(agent_instance=agent)
        contract = {"selector": "lmdrive_llava"}
        _install_policy_inputs(host, contract)
        self.assertEqual(contract["lmdrive"]["controller_mode"], "upstream")
        direct_init = agent._init
        agent._init(object())
        self.assertEqual(agent._instruction_planner.command2mislead(), "")
        self.assertEqual(configure_agent(agent, contract["selector"]), contract["lmdrive"])
        self.assertIs(agent._init, direct_init)

    def test_lmdrive_overlay_is_instance_local_and_does_not_change_commands(self):
        class Swapped(FakeLMDrive):
            def run_step(self, control):
                display_data = {}
                display_data["meta_control"] = "Throttle: %.2f. Steer: %.2f. Brake: %.2f" % (
                    control.steer, control.throttle, control.brake
                )
                self._hic.run_interface(display_data)
                return control

        class Fixed(FakeLMDrive):
            def run_step(self, control):
                display_data = {}
                display_data["meta_control"] = "Throttle: %.2f. Steer: %.2f. Brake: %.2f" % (
                    control.throttle, control.steer, control.brake
                )
                self._hic.run_interface(display_data)
                return control

        for cls in (Swapped, Fixed):
            with self.subTest(cls=cls):
                agent = cls()
                render = Mock()
                agent._hic = SimpleNamespace(run_interface=render)
                profile = configure_agent(agent, "lmdrive_llava")
                self.assertEqual(profile["control_overlay_corrected"], cls is Swapped)
                self.assertEqual(profile, configure_agent(agent, "lmdrive_llava"))
                cmd = SimpleNamespace(steer=-.12, throttle=.45, brake=0.)
                self.assertIs(agent.run_step(cmd), cmd)
                render.assert_called_once_with({"meta_control": "Throttle: 0.45. Steer: -0.12. Brake: 0.00"})
                self.assertEqual((cmd.steer, cmd.throttle, cmd.brake), (-.12, .45, 0.))
                label = {"meta_control": "unrecognized"}
                agent._hic.run_interface(label)
                self.assertIs(render.call_args.args[0], label)

    def tfv4(self, *, detects=False, direct=1, trained_direct=False):
        agent = FakeSimLingo()
        agent.config.detect_boxes = detects
        agent.config.use_wp_gru = True
        agent.config.use_controller_input_prediction = trained_direct
        agent.config.inference_direct_controller = direct
        agent.stop_sign_controller = 0
        agent.bb_buffer = []
        agent.stop_sign_controller_step = Mock(return_value=False)
        return agent

    def test_aim_uses_trained_waypoint_output_without_inventing_detector(self):
        agent = self.tfv4()
        profile = configure_agent(agent, "tfv4_aim_1")
        self.assertEqual(agent.config.inference_direct_controller, 0)
        self.assertEqual(agent.stop_sign_controller, 0)
        self.assertFalse(profile["native_stop_sign_controller"])
        self.assertIn("no trained stop-sign detection head", profile["warning"])
        self.assertFalse(hasattr(agent, "stop_sign_buffer"))
        for step in range(5):
            result = agent.run_step({}, step * .05)
            self.assertIs(result, agent.control)
            if step >= 3:
                self.assertIs(result, agent.model_control)
        agent.stop_sign_controller_step.assert_not_called()

    def test_detector_equipped_tfv4_uses_existing_stop_sign_controller(self):
        agent = self.tfv4(detects=True, trained_direct=True)
        native_step = agent.stop_sign_controller_step
        profile = configure_agent(agent, "tfv4_lav_1")
        self.assertTrue(profile["native_stop_sign_controller"])
        self.assertEqual(agent.stop_sign_buffer.maxlen, 1)
        self.assertIs(agent.stop_sign_controller_step, native_step)
        agent.stop_sign_buffer.append("learned-box")
        configure_agent(agent, "tfv4_lav_1")
        self.assertEqual(list(agent.stop_sign_buffer), ["learned-box"])

    def test_tfv6_verifies_construction_time_precision(self):
        agent = SimpleNamespace(training_config=SimpleNamespace(torch_float_type="torch.float16"))
        self.assertEqual(configure_agent(agent, "tfv6_visiononly")["inference_dtype"], "float16")
        with self.assertRaisesRegex(RuntimeError, "construction-time float16"):
            configure_agent(SimpleNamespace(training_config=SimpleNamespace(torch_float_type="torch.bfloat16")),
                            "tfv6_visiononly")

    def test_tfv5_preserves_detector_state_and_returns_the_filter_startup_control(self):
        for selector in ("tfv5_alltowns", "tfv5_notown13"):
            with self.subTest(selector=selector):
                agent = self.tfv4(detects=True, trained_direct=True, direct=0)
                agent.config.use_wp_gru = False
                agent.config.inital_frames_delay = 40
                agent.stop_sign_controller = 1
                agent.stop_sign_buffer = ["existing detected sign"]
                agent.clear_stop_sign = 9
                profile = configure_agent(agent, selector)
                self.assertEqual(profile["control_output"], "path_and_speed")
                self.assertTrue(profile["startup_control_synchronized"])
                self.assertEqual(agent.stop_sign_buffer, ["existing detected sign"])
                self.assertEqual(agent.clear_stop_sign, 9)
                for step in range(42):
                    result = agent.run_step({}, step * .05)
                    self.assertIs(result, agent.control)
                    self.assertEqual(result.brake, 1.0 if step < 40 else 0.0)
                self.assertEqual(len(agent.calls), 42)
                self.assertIs(result, agent.model_control)

    def test_unrelated_selectors_do_not_even_inspect_agent(self):
        class Opaque:
            def __getattribute__(self, name):
                raise AssertionError(f"Unexpected inspection: {name}")

        self.assertEqual(configure_agent(Opaque(), "carl_carl_0"), {})
        self.assertEqual(configure_agent(Opaque(), "lbc_lbc"), {})

    def test_plant_route_adjustment_is_scoped_to_plant_selectors(self):
        for selector in ("carl_plant", "carl_plant_0"):
            with self.subTest(selector=selector):
                agent = SimpleNamespace()
                metadata = {"plant_target_route_frame": "carla_world"}
                with patch("scenic_integration.plant_setup.configure_plant_world_route",
                           return_value=metadata) as configure:
                    profile = configure_agent(agent, selector)
                    self.assertEqual(profile["plant_target_route_frame"], "carla_world")
                    self.assertEqual(configure_agent(agent, selector), profile)
                configure.assert_called_once_with(agent)

    def test_lmdrive_delayed_initialization_disables_only_instance_navigation_noise(self):
        agent, other = FakeLMDrive(), FakeLMDrive()
        original_class_init = FakeLMDrive._init
        profile = configure_agent(agent, "lmdrive_llava")
        self.assertFalse(agent.initialized)
        self.assertEqual(agent.init_calls, [])
        self.assertTrue(profile["misleading_navigation_disabled"])
        json.dumps(profile)

        vehicle, result = object(), object()
        self.assertIs(agent._init(vehicle, sentinel=result), result)
        self.assertEqual(agent.init_calls, [(vehicle, result)])
        self.assertEqual(agent._instruction_planner.command2mislead("Town12", tick_data={}), "")
        self.assertIs(FakeLMDrive._init, original_class_init)
        other._init(vehicle)
        self.assertEqual(other._instruction_planner.command2mislead(), "Turn left")

    def test_lmdrive_already_initialized_and_reinitialized_agents_clear_active_noise(self):
        agent = FakeLMDrive()
        agent._init(object())
        agent.active_misleading_instruction = True
        agent.remaining_misleading_frames = 17
        agent.curr_instruction = "Turn left"
        configure_agent(agent, "lmdrive_vicuna")
        self.assertFalse(agent.active_misleading_instruction)
        self.assertEqual(agent.remaining_misleading_frames, 0)
        self.assertEqual(agent.curr_instruction, "")
        self.assertEqual(agent._instruction_planner.command2mislead(), "")
        agent._init(object())
        self.assertEqual(agent._instruction_planner.command2mislead(), "")

    def test_repeated_configuration_is_idempotent_and_metadata_is_not_shared(self):
        for agent, selector, method in (
            (FakeLMDrive(), "lmdrive_llama", "_init"),
            (FakeSimLingo(), "simlingo_simlingo", "run_step"),
        ):
            with self.subTest(selector=selector):
                metadata = configure_agent(agent, selector)
                wrapped = getattr(agent, method)
                metadata["selector"] = "changed by caller"
                self.assertEqual(configure_agent(agent, selector)["selector"], selector)
                self.assertIs(getattr(agent, method), wrapped)

    def test_simlingo_startup_control_matches_filter_without_skipping_inference(self):
        agent, other = FakeSimLingo(), FakeSimLingo()
        original_class_step = FakeSimLingo.run_step
        profile = configure_agent(agent, "simlingo_simlingo")
        self.assertTrue(profile["startup_control_synchronized"])
        self.assertEqual(agent.calls, [])
        json.dumps(profile)
        inputs, vehicle = object(), object()
        for step in range(5):
            result = agent.run_step(inputs, step * 0.05, vehicle=vehicle)
            self.assertEqual(agent.step, step)
            self.assertIs(result, agent.control)
            self.assertEqual(result.brake, 1.0 if step < 3 else 0.0)
            if step >= 3:
                self.assertIs(result, agent.model_control)
        self.assertEqual(agent.calls, [(inputs, step * 0.05, vehicle) for step in range(5)])
        self.assertIs(FakeSimLingo.run_step, original_class_step)
        self.assertIs(other.run_step(inputs, 0), other.model_control)

    def test_simlingo_with_no_startup_delay_preserves_native_return(self):
        agent = FakeSimLingo(delay=0)
        configure_agent(agent, "simlingo_simlingo")
        self.assertIs(agent.run_step({}, 0), agent.model_control)

    def test_native_exceptions_are_preserved(self):
        failure = ValueError("native inference failed")
        agent = FakeSimLingo()
        agent.run_step = Mock(side_effect=failure)
        configure_agent(agent, "simlingo_simlingo")
        with self.assertRaises(ValueError) as raised:
            agent.run_step({}, 1)
        self.assertIs(raised.exception, failure)
        agent.run_step.__wrapped__.assert_called_once_with({}, 1)

    def test_changed_known_contracts_fail_explicitly(self):
        for selector in ("lmdrive_llava", "simlingo_simlingo"):
            with self.subTest(selector=selector):
                with self.assertRaisesRegex(RuntimeError, "Review the installed agent contract"):
                    configure_agent(SimpleNamespace(), selector)
        for delay in (None, -1, float("nan"), float("inf"), True):
            with self.subTest(delay=delay):
                with self.assertRaisesRegex(RuntimeError, "inital_frames_delay"):
                    configure_agent(FakeSimLingo(delay), "simlingo_simlingo")

        agent = FakeLMDrive()
        agent._init = lambda *args, **kwargs: None
        configure_agent(agent, "lmdrive_llava")
        with self.assertRaisesRegex(RuntimeError, "command2mislead"):
            agent._init(object())

    def test_changed_simlingo_startup_control_fails_instead_of_using_unknown_behavior(self):
        for control in (None, SimpleNamespace(steer=0, throttle=0.5, brake=0)):
            agent = FakeSimLingo()

            def changed_step(*args, **kwargs):
                agent.step += 1
                agent.control = control
                return agent.model_control

            agent.run_step = changed_step
            configure_agent(agent, "simlingo_simlingo")
            with self.assertRaisesRegex(RuntimeError, "startup self.control"):
                agent.run_step({}, 0)

    def test_reconfiguring_instance_for_different_variant_is_rejected(self):
        agent = FakeLMDrive()
        configure_agent(agent, "lmdrive_llava")
        with self.assertRaisesRegex(RuntimeError, "different compatibility profile"):
            configure_agent(agent, "lmdrive_vicuna")


if __name__ == "__main__":
    unittest.main()
