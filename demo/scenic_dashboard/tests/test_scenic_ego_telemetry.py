"""Live ego displays must not mislabel controls or serialize model inputs."""
import json
import math
import os
from pathlib import Path
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from scenic_integration.controllers import _construct_pcla
from scenic_integration.agent_startup import install_agent_startup
from utils.dashboard.telemetry import (
    MAX_GENERATED_TEXT_CHARS, ego_telemetry, filter_ego_telemetry,
)


def ego_for(agent):
    return SimpleNamespace(pcla=SimpleNamespace(agent_instance=agent))


class EgoControlTelemetryTests(unittest.TestCase):
    def test_autopilot_reports_current_applied_commands_without_inventing_requested_commands(self):
        actor = Mock()
        actor.get_control.return_value = SimpleNamespace(throttle=.234, brake=0., steer=-.456)
        self.assertEqual(ego_telemetry(actor), {
            "applied_throttle": .234, "applied_brake": 0., "applied_steer": -.456,
        })
        self.assertEqual(actor.mock_calls, [unittest.mock.call.get_control()])

    def test_missing_actor_control_remains_unavailable_instead_of_zero_or_stale(self):
        actor = Mock()
        actor.get_control.side_effect = RuntimeError("Actor was destroyed")
        self.assertEqual(ego_telemetry(actor), {
            "applied_throttle": None, "applied_brake": None, "applied_steer": None,
        })

    def test_current_plan_and_command_are_separate_from_applied_steering_and_text(self):
        actor = Mock()
        actor.get_control.return_value = SimpleNamespace(throttle=.1, brake=0., steer=-.2)
        tracking = dict(prediction_frame=42729, control_frame=42738, plan_age_s=.45,
                        target_forward_m=6.5, target_right_m=-.28,
                        path_ego_m=[[6.5, -.28], [14.7, 23.7]], navigation="Turn right in 12m",
                        navigation_status="approaching", status="tracking")
        agent = SimpleNamespace(latest_tracking=dict(tracking, requested_steer=.07, prompt="hidden"),
                                latest_generated_text="Turn right.", model=Mock())
        ego = ego_for(agent)
        ego.pcla._pcla_input_contract = {"last_carla_frame": 42738}
        output = ego_telemetry(actor, ego)
        self.assertEqual(output["tracking"], tracking)
        self.assertEqual(output["requested_steer"], .07)
        self.assertEqual(output["applied_steer"], -.2)
        self.assertEqual(output["generated_text"], "Turn right.")
        self.assertEqual(filter_ego_telemetry(output), output)
        self.assertEqual(actor.mock_calls, [unittest.mock.call.get_control()])
        agent.model.assert_not_called()
        ego.pcla._pcla_input_contract["last_carla_frame"] += 1
        output = ego_telemetry(actor, ego)
        self.assertNotIn("tracking", output)
        self.assertNotIn("requested_steer", output)
        agent.latest_tracking = None
        ego.pcla.latest_requested_steer = 0.
        output = ego_telemetry(actor, ego)
        self.assertEqual(output["requested_steer"], 0.)
        self.assertNotIn("tracking", output)

    def test_partial_tracking_does_not_invent_a_target_or_bridge_an_invalid_point(self):
        for path in ([], [[1, 2]] * 65, [[1, 2], [3, math.nan], [4, 5]], [[0, 1], None]):
            with self.subTest(path=path):
                tracking = dict(path_ego_m=path, plan_age_s=-.1, prediction_frame=True,
                                target_forward_m=3., target_right_m=math.inf, status="warmup",
                                navigation=dict(prompt="unavailable"))
                payload = filter_ego_telemetry({"tracking": tracking})
                self.assertEqual(payload, {"tracking": {"status": "warmup"}})
                json.dumps(payload, allow_nan=False)

    def test_tracking_speed_and_brake_reason_are_bounded(self):
        tracking = dict(target_speed_mps=.083, route_error_m=3.51, brake_reason="Target speed below 0.10 m/s")
        self.assertEqual(filter_ego_telemetry({"tracking": tracking}), {"tracking": tracking})
        for invalid in (math.inf, math.nan, -1, True, "2.0"):
            data = dict(target_speed_mps=invalid, route_error_m=invalid, brake_reason=object())
            self.assertEqual(filter_ego_telemetry({"tracking": data}), {})

    def test_tracking_does_not_coerce_model_objects_while_publishing(self):
        class ModelValue:
            def __float__(self):
                raise AssertionError("Unexpected device transfer")

        tracking = dict(path_ego_m=[[1, 0], [2, ModelValue()]], target_right_m=ModelValue(),
                        target_forward_m=1., plan_age_s=ModelValue())
        self.assertEqual(filter_ego_telemetry({"tracking": tracking}), {})

    def test_filter_excludes_run_network_attack_and_prompt_fields(self):
        filtered = filter_ego_telemetry(dict(
            run=2, phase="attack", congestion_score_s=10, network_speed_kmh=12,
            applied_throttle="0.750", applied_brake=math.nan, applied_steer=math.inf,
            requested_throttle=True, requested_brake="n/a", prompt="Private input",
            generated_text="Yield to the crossing pedestrian.", generated_text_source="SimLingo",
        ))
        self.assertEqual(filtered, {
            "applied_throttle": .75, "applied_brake": None, "applied_steer": None,
            "requested_throttle": None, "requested_brake": None,
            "generated_text": "Yield to the crossing pedestrian.", "generated_text_source": "SimLingo",
        })
        json.dumps(filtered, allow_nan=False)

    def test_generated_output_comes_from_public_completion_without_model_calls(self):
        actor = Mock()
        agent = SimpleNamespace(latest_generated_text="<PLANNING>[(1,0)]</PLANNING>\nWait.",
                                latest_generated_text_source="Impromptu-VLA", model=Mock(),
                                prompt="Do not show input", curr_instruction="Turn left")
        payload = ego_telemetry(actor, ego_for(agent), agent_name="impromptu_vla")
        self.assertEqual(payload["generated_text"], agent.latest_generated_text)
        self.assertEqual(payload["generated_text_source"], "Impromptu-VLA")
        self.assertNotIn("prompt", payload)
        agent.model.assert_not_called()

    def test_legacy_impromptu_success_is_supported_but_explicitly_cleared_output_stays_clear(self):
        actor = Mock()
        agent = SimpleNamespace(last_prediction={"response": "Previous prediction", "prompt": "Hidden"})
        self.assertEqual(ego_telemetry(actor, ego_for(agent), agent_name="impromptu_vla")["generated_text"],
                         "Previous prediction")
        agent.latest_generated_text = None
        self.assertNotIn("generated_text", ego_telemetry(actor, ego_for(agent)))
        agent.latest_generated_text = ""
        self.assertNotIn("generated_text", ego_telemetry(actor, ego_for(agent)))

    def test_model_inputs_and_structured_objects_are_not_mislabeled_generated_text(self):
        actor = Mock()
        for agent in (
            SimpleNamespace(curr_instruction="Turn left", prompt="Say something"),
            SimpleNamespace(latest_generated_text={"prompt": "Input", "Q": "Secret"}),
            SimpleNamespace(latest_generated_text=["A", "B"]),
        ):
            with self.subTest(agent=agent):
                payload = ego_telemetry(actor, ego_for(agent), agent_name="lmdrive_lmdrive")
                self.assertNotIn("generated_text", payload)
                self.assertNotIn("generated_text_source", payload)

    def test_unavailable_diagnostic_property_cannot_stop_live_controls(self):
        class Agent:
            @property
            def latest_generated_text(self):
                raise RuntimeError("Agent no longer available")

        actor = Mock()
        actor.get_control.return_value = SimpleNamespace(throttle=0, brake=1, steer=0)
        self.assertEqual(ego_telemetry(actor, ego_for(Agent())), {
            "applied_throttle": 0., "applied_brake": 1., "applied_steer": 0.,
        })

    def test_oversized_model_output_has_an_explicit_bounded_preview(self):
        result = filter_ego_telemetry({"generated_text": "x" * (MAX_GENERATED_TEXT_CHARS + 500),
                                       "generated_text_source": "M" * 500})
        self.assertTrue(result["generated_text"].startswith("x" * MAX_GENERATED_TEXT_CHARS))
        self.assertTrue(result["generated_text"].endswith("[Generated text preview truncated]"))
        self.assertLess(len(result["generated_text"]), MAX_GENERATED_TEXT_CHARS + 100)
        self.assertEqual(len(result["generated_text_source"]), 120)


class DashboardStartupImportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        previous = Path.cwd()
        try:
            from demo.scenic_dashboard.support import cosim_runtime
            cls.FileDashboard, _ = scenic_runner._runtime_types(cosim_runtime)
        finally:
            os.chdir(previous)

    def publish_during_agent_imports(self, *, fail=False):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        directory = Path(temporary.name)
        dashboard = self.FileDashboard(directory, 0, "https://viz.invalid/", "", False, "Town12")
        dashboard.start()
        # Exercise the real inherited state serializer and the local viewer
        # branch used by scenic_dashboard, rather than replacing the dashboard's base class.
        prepare = patch("utils.cosim_support.prepare_local_metsr_vis", return_value={
            "url": "metsr_vis/index.html", "status": "Local viewer ready",
        })
        prepare.start()
        self.addCleanup(prepare.stop)
        dashboard.configure_viewer("ws://127.0.0.1:8769")
        dashboard.external_min_update_interval_s = 0
        dashboard._pending_camera_specs = [{"id": "front", "yaw": 0}]
        host_utils = {name: module for name, module in sys.modules.copy().items()
                      if name == "utils" or name.startswith("utils.")}
        agent_utils = ModuleType("utils")  # An agent's utils.py is not a package.
        failure = RuntimeError("agent initialization failed")
        stages = []

        def progress(label):
            self.assertNotIn("utils.dashboard.telemetry", sys.modules)
            self.assertNotIn("utils.util", sys.modules)
            self.assertIs(sys.modules["utils"], agent_utils)
            index = len(stages)
            dashboard.publish(status=label, telemetry={
                    "applied_throttle": .25, "run": 1, "prompt": "Do not display",
                    "generated_text": "Wait for the pedestrian.",
                }, ego_vehicle_id=42 + index,
                camera_views={"front": ("Front camera", b"\xff\xd8\xffpreview", index)})
            state = json.loads((directory / "state.json").read_text(encoding="utf-8"))
            self.assertEqual(state["status"], label)
            self.assertEqual(state["telemetry"], {
                "applied_throttle": .25, "generated_text": "Wait for the pedestrian.",
            })
            viewer = urlsplit(state["metsr_vis_frame_url"])
            query = parse_qs(viewer.query)
            self.assertEqual(viewer.path, "metsr_vis/index.html")
            self.assertEqual(query["Map"], ["14"])
            self.assertEqual(query["StreamURL"], ["ws://127.0.0.1:8769"])
            self.assertEqual(query["VehicleID"], [str(42 + index)])
            self.assertEqual(state["camera_views"][0]["frame"], index)
            self.assertTrue(state["camera_views"][0]["png"].startswith("data:image/jpeg;base64,"))
            self.assertIs(sys.modules["utils"], agent_utils)
            self.assertNotIn("utils.util", sys.modules)
            self.assertNotIn("utils.dashboard.telemetry", sys.modules)
            stages.append(label)

        class Policy:
            def __init__(self, *args):
                # Model loading can own a utils.py throughout all three stages.
                sys.modules["utils"] = agent_utils
                self.setup_agent()
                self.setup_route()
                self.setup_sensors()

            def setup_agent(self):
                pass

            def setup_route(self):
                if fail:
                    raise failure

            def setup_sensors(self):
                pass

        restore = install_agent_startup(SimpleNamespace(PCLA=Policy), object(), progress=progress)
        self.addCleanup(restore)

        if fail:
            with self.assertRaises(RuntimeError) as raised:
                _construct_pcla(Policy, "test_agent", object(), "route.xml", object())
            self.assertIs(raised.exception, failure)
        else:
            _construct_pcla(Policy, "test_agent", object(), "route.xml", object())
        expected = ["Loading AV model weights and policy", "Preparing AV route and navigation commands",
                    "Attaching AV sensors and waiting for initial frames"]
        self.assertEqual(stages, expected[:2] if fail else expected)
        for name, module in host_utils.items():
            self.assertIs(sys.modules[name], module, name)

    def test_startup_publish_works_while_agent_owns_utils(self):
        self.publish_during_agent_imports()

    def test_startup_publish_does_not_mask_agent_initialization_error(self):
        self.publish_during_agent_imports(fail=True)


class ObserverEgoTelemetryTests(unittest.TestCase):
    def test_native_path_uses_only_enabled_current_diagnostics_with_known_model_axes(self):
        Observer = scenic_runner._runtime_types(SimpleNamespace(ScenicDashboard=object, RunRuntime=object))[1]
        runtime = object.__new__(Observer)
        runtime.args = SimpleNamespace(pcla_agent="lmdrive_llava")
        actor = Mock()
        actor.get_control.return_value = SimpleNamespace(throttle=.5, brake=0., steer=.1)
        ego = ego_for(SimpleNamespace(latest_tracking={"status": "do not use agent data"}))
        ego.pcla._pcla_input_contract = {"last_carla_frame": 101}
        runtime._ego = lambda: (ego, actor)
        self.assertNotIn("tracking", runtime._telemetry(actor))
        tracking = dict(frame="model_reference", axes=["right", "backward"], source="lmdrive.waypoints",
                        path_native_m=[[.2, -1.], [.3, -3.]], aim_native_m=[.25, 2.], aim_axes=["right", "forward"],
                        prediction_frame=100, control_frame=101, reused_previous_control=True,
                        instruction_input="Take the first right.")
        runtime.driving_diagnostics = SimpleNamespace(latest_tracking=tracking)
        payload = runtime._telemetry(actor)
        self.assertEqual(payload["tracking"], tracking)
        self.assertEqual(filter_ego_telemetry(payload), payload)
        for invalid in (dict(control_frame=102), dict(reused_previous_control=False), dict(axes=["right", "forward"])):
            runtime.driving_diagnostics.latest_tracking = dict(tracking, **invalid)
            self.assertNotIn("tracking", runtime._telemetry(actor))

    def test_native_navigation_only_for_its_source_and_valid_cues(self):
        tracking = dict(frame="model_reference", axes=["right", "backward"], source="lmdrive.waypoints",
                        path_native_m=[[.2, -1.], [.3, -3.]], prediction_frame=10, control_frame=10,
                        instruction_input="L" * 800, command_curr=4., command_near=2.,
                        navigation={"prompt": "hidden"})
        def snapshot(**values):
            return filter_ego_telemetry({"tracking": dict(tracking, **values)})["tracking"]

        lm = snapshot()
        self.assertEqual(lm["instruction_input"], "L" * 512)
        for key in ("command_curr", "command_near", "navigation"):
            self.assertNotIn(key, lm)
        self.assertNotIn("instruction_input", snapshot(instruction_input=" "))
        tracking.update(source="minddrive.path_waypoint", axes=["right", "forward"])
        mind = snapshot()
        self.assertEqual((mind["command_curr"], mind["command_near"]), (4, 2))
        self.assertNotIn("instruction_input", mind)
        self.assertNotIn("navigation", mind)
        for invalid in (None, True, 0, 2.5, 7, "2", math.nan):
            partial = snapshot(command_near=invalid)
            self.assertEqual(partial["command_curr"], 4)
            self.assertNotIn("command_near", partial)

    def test_live_analysis_no_longer_samples_network_or_trial_metadata(self):
        class BaseRuntime:
            def _telemetry(self, actor):
                raise AssertionError("Must not build old metadata payload")

        Observer = scenic_runner._runtime_types(SimpleNamespace(
            ScenicDashboard=object, RunRuntime=BaseRuntime))[1]
        runtime = object.__new__(Observer)
        actor = Mock()
        actor.get_control.return_value = SimpleNamespace(throttle=.5, brake=.1, steer=-.2)
        agent = SimpleNamespace(latest_generated_text="Stop here.")
        runtime._ego = lambda: (ego_for(agent), actor)
        runtime.args = SimpleNamespace(pcla_agent="impromptu_vla")
        runtime.spec = SimpleNamespace(candidate=object())
        runtime.last_control = SimpleNamespace(throttle=1, brake=0, steer=1)
        runtime.trial_metrics = Mock()
        runtime.trial_metrics.summary.side_effect = AssertionError("Do not resample metrics")
        runtime.v2x_collector = Mock()
        runtime.v2x_collector.summary.side_effect = AssertionError("Do not resample V2X")
        self.assertEqual(runtime._telemetry(actor), {
            "applied_throttle": .5, "applied_brake": .1, "applied_steer": -.2,
            "generated_text": "Stop here.", "generated_text_source": "impromptu_vla",
        })
        runtime.trial_metrics.summary.assert_not_called()
        runtime.v2x_collector.summary.assert_not_called()


if __name__ == "__main__":
    unittest.main()
