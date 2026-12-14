"""Verify Scenic dashboard applies agent adjustments before Scenic starts inference."""
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard.support import experiment_runner as scenic_runner


class AgentCompatibilityHookTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.runtime = SimpleNamespace(
            spec=SimpleNamespace(run_number=1, candidate=None),
            cancel_path=Path(directory.name) / "cancel.requested",
        )
        self.policy = SimpleNamespace(agent_instance=object(), cleanup=Mock())
        self.factory = Mock(return_value=self.policy)
        self.controllers = SimpleNamespace(create_scenic_pcla=self.factory)
        simulation_cls = type("Simulation", (), {"step": lambda self: None})
        restore = scenic_runner._install_native_hooks(
            simulation_cls, self.controllers, SimpleNamespace(current=self.runtime),
            SimpleNamespace(route_output_dir=directory.name), SimpleNamespace(),
        )
        self.addCleanup(restore)

    def create(self, selector):
        return self.controllers.create_scenic_pcla(None, None, selector, None, "unused.xml")

    def test_adjustments_are_applied_and_recorded_for_all_affected_families(self):
        for selector in ("lmdrive_llama", "simlingo_simlingo", "tfv4_aim_1",
                         "tfv5_alltowns", "tfv5_notown13", "tfv6_visiononly",
                         "carl_plant", "carl_plant_0"):
            with self.subTest(selector=selector):
                metadata = {"profile": selector}
                with patch("scenic_integration.agent_compat.configure_agent", return_value=metadata) as configure:
                    with patch("builtins.print"):
                        self.assertIs(self.create(selector), self.policy)
                configure.assert_called_once_with(self.policy.agent_instance, selector)
                self.assertEqual(self.runtime.agent_compatibility, metadata)
        self.policy.cleanup.assert_not_called()

    def test_unrelated_agent_does_not_receive_adjustments(self):
        with patch("scenic_integration.agent_compat.configure_agent") as configure:
            self.assertIs(self.create("lbc_lb"), self.policy)
        configure.assert_not_called()
        self.assertFalse(hasattr(self.runtime, "agent_compatibility"))

    def test_runtime_retains_live_sensor_audit_counters_until_trial_end(self):
        contract = {"fixed_delta_seconds": .05, "sensor_frames": {"batch_count": 0}}
        self.policy._pcla_input_contract = contract
        self.create("custom_agent")
        contract["sensor_frames"]["batch_count"] = 12
        self.assertIs(self.runtime.agent_input_contract, contract)
        self.assertEqual(self.runtime.agent_input_contract["sensor_frames"]["batch_count"], 12)

    def test_runtime_records_controller_startup_durations(self):
        self.policy._pcla_startup_timings = {"setup_agent": 2.5, "setup_route": .1, "setup_sensors": .4}
        self.create("custom_agent")
        self.assertEqual(self.runtime.agent_startup_seconds, self.policy._pcla_startup_timings)
        self.assertIsNot(self.runtime.agent_startup_seconds, self.policy._pcla_startup_timings)

    def test_successful_factory_replaces_sensor_setup_status_before_first_action(self):
        self.runtime.startup_progress = Mock()

        def construct(*args):
            self.runtime.startup_progress("Attaching AV sensors and waiting for initial frames")
            return self.policy

        self.factory.side_effect = construct
        self.create("custom_agent")
        self.assertEqual([call.args[0] for call in self.runtime.startup_progress.call_args_list], [
            "Initializing AV agent custom_agent and its sensors",
            "Attaching AV sensors and waiting for initial frames",
            "AV model and sensors ready; starting the first action",
        ])
        self.policy.cleanup.assert_not_called()

    def test_failed_factory_does_not_claim_sensors_are_ready(self):
        self.runtime.startup_progress = Mock()
        failure = RuntimeError("sensor setup failed")
        self.factory.side_effect = failure
        with self.assertRaises(RuntimeError) as raised:
            self.create("custom_agent")
        self.assertIs(raised.exception, failure)
        self.runtime.startup_progress.assert_called_once_with(
            "Initializing AV agent custom_agent and its sensors")

    def test_unsupported_contract_cleans_sensors_and_preserves_the_error(self):
        failure = RuntimeError("Unsupported installed agent contract")
        self.policy.cleanup.side_effect = RuntimeError("Sensor cleanup also failed")
        with patch("scenic_integration.agent_compat.configure_agent", side_effect=failure):
            with self.assertRaises(RuntimeError) as raised:
                self.create("lmdrive_llama")
        self.assertIs(raised.exception, failure)
        self.policy.cleanup.assert_called_once_with(destroy_vehicle=False)


if __name__ == "__main__":
    unittest.main()
