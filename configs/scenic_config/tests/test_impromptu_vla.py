"""Offline contract tests, including the real JSON/image HTTP boundary."""
import base64
import io
import json
import math
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread
from types import ModuleType, SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch

from scenic_integration import controllers
from scenic_integration import impromptu_vla as bridge


TRAJECTORY = "<PLANNING>[[1, 0], [2, 0], [3, 0], [4, 0], [5, 0], [6, 0]]</PLANNING>"


class SettingsTests(unittest.TestCase):
    def test_validation_and_nested_worker_scopes(self):
        self.assertEqual(bridge.validate_settings({}), bridge.DEFAULT_SETTINGS)
        outer = bridge.install_settings({"model": "outer"})
        inner = bridge.install_settings({"model": "inner"})
        self.assertEqual(bridge._settings.get()["model"], "inner")
        inner()
        inner()
        self.assertEqual(bridge._settings.get()["model"], "outer")
        outer()
        self.assertIsNone(bridge._settings.get())

    def test_rejects_invalid_configuration_without_network_or_optional_imports(self):
        bad = [{"extra": 2}, {"endpoint": "file:///tmp/model"},
               {"endpoint": "http://name:secret@localhost/v1"},
               {"endpoint": "http://localhost/v1?key=secret"},
               {"endpoint": "http://localhost/v1#fragment"},
               {"endpoint": "http://localhost:999999/v1"}, {"model": " "},
               {"max_new_tokens": True}, {"max_new_tokens": 1.5},
               {"request_timeout_s": float("nan")}, {"inference_interval_s": .01},
               {"inference_interval_s": 4}, {"max_speed_mps": 0},
               {"cruise_speed_mps": 0}, {"cruise_speed_mps": float("nan")},
               {"cruise_speed_mps": True}]
        for item in bad:
            with self.subTest(item=item), self.assertRaises(ValueError):
                bridge.validate_settings(item)
        root = Path(__file__).resolve().parents[3]
        script = "from scenic_integration import impromptu_vla; import sys; assert not {'torch','carla','numpy','PIL'} & set(sys.modules)"
        result = subprocess.run([sys.executable, "-S", "-c", script], cwd=root,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


class NavigationTests(unittest.TestCase):
    @staticmethod
    def make_agent(mode):
        with patch.dict(os.environ, {"METSR_IMPROMPTU_NAVIGATION": mode}):
            return bridge.ImpromptuAgent({}, NS(), NS(), NS())

    def test_default_control_and_invalid_profile_are_explicit(self):
        with patch.dict(os.environ):
            os.environ.pop("METSR_IMPROMPTU_NAVIGATION", None)
            self.assertEqual(bridge.navigation_mode(), "native")
        with patch.dict(os.environ, {"METSR_IMPROMPTU_NAVIGATION": "typo"}):
            with self.assertRaisesRegex(ValueError, "METSR_IMPROMPTU_NAVIGATION"):
                bridge.ImpromptuAgent({}, NS(), NS(), NS())

    def test_only_lane_follow_wording_changes_and_mode_is_fixed_at_construction(self):
        expected = {"LEFT": "Turn left", "RIGHT": "Turn right", "STRAIGHT": "Go straight",
                    "CHANGELANELEFT": "Change lane left", "CHANGELANERIGHT": "Change lane right",
                    "UNKNOWN": "Go straight", "VOID": "Go straight"}
        for mode in ("native", "lane_follow"):
            agent = self.make_agent(mode)
            with patch.dict(os.environ, {"METSR_IMPROMPTU_NAVIGATION": "changed-after-construction"}):
                for name in (*expected, "LANEFOLLOW"):
                    # Exercise both RoadOption-like enum objects and strings.
                    for command in (NS(name=name), name.lower()):
                        with self.subTest(mode=mode, command=command):
                            agent.set_global_plan([], [(NS(location=NS(x=x, y=0.)), command)
                                                       for x in (10., 20.)])
                            text = agent._route_instruction(NS(x=0., y=0.))
                            wanted = ("Follow the current lane and its curvature"
                                      if mode == "lane_follow" and name == "LANEFOLLOW"
                                      else expected.get(name, "Go straight"))
                            self.assertEqual(text, wanted)
                            self.assertEqual(agent._route_cursor, 0)
            self.assertEqual(agent.input_calibration["navigation_profile"], mode)

    def test_curved_route_progression_and_distant_crossing_are_profile_independent(self):
        # A 2 m sampled curve, followed by a distant route point near the ego.
        route = [(NS(location=NS(x=2. * i, y=.08 * i ** 2)), NS(name="LANEFOLLOW"))
                 for i in range(30)]
        route += [(NS(location=NS(x=12., y=3.)), NS(name="LEFT"))]
        agents = [self.make_agent(mode) for mode in ("native", "lane_follow")]
        for agent in agents:
            agent.set_global_plan([], route)
        for x, y in ((0., 0.), (12., 2.88), (22., 9.68), (24., 11.52)):
            instructions = [agent._route_instruction(NS(x=x, y=y)) for agent in agents]
            self.assertEqual(agents[0]._route_cursor, agents[1]._route_cursor)
            self.assertLess(agents[0]._route_cursor, 20)
            self.assertEqual(instructions, ["Go straight", "Follow the current lane and its curvature"])
        self.assertGreater(agents[0]._route_cursor, 10)

    def test_prompt_diff_is_only_lane_follow_text_with_identical_motion_and_goal(self):
        control, clarified = (self.make_agent(mode) for mode in ("native", "lane_follow"))
        earlier = bridge._State(time=0., x=10., y=20., yaw=0., speed=2.,
                                     acceleration_forward=.1, acceleration_left=-.2)
        current = bridge._State(time=.5, x=11., y=20.2, yaw=.1, speed=2.4,
                                     acceleration_forward=.3, acceleration_left=.4)
        for agent in (control, clarified):
            agent._history.extend([earlier, current])
            agent.set_global_plan([], [(NS(location=NS(x=x, y=22.)), NS(name="LANEFOLLOW"))
                                       for x in (20., 30.)])
        prompts = [agent._prompt(current, agent._route_instruction(NS(x=11., y=20.2)))
                   for agent in (control, clarified)]
        self.assertEqual(prompts[1], prompts[0].replace(
            "Navigation instruction: Go straight.",
            "Navigation instruction: Follow the current lane and its curvature."))
        self.assertEqual(prompts[0].count("Navigation instruction: Go straight."), 1)
        self.assertEqual(control._prompt(current, "Turn left"), clarified._prompt(current, "Turn left"))


class InputProfileTests(unittest.TestCase):
    def test_profile_default_validation_and_real_pose_history(self):
        with patch.dict(os.environ):
            os.environ.pop("METSR_IMPROMPTU_INPUT", None)
            self.assertEqual(bridge.input_mode(), "bridge_three")
        with patch.dict(os.environ, {"METSR_IMPROMPTU_INPUT": "unknown"}):
            with self.assertRaisesRegex(ValueError, "METSR_IMPROMPTU_INPUT"):
                bridge.ImpromptuAgent({}, NS(), NS(), NS())
        with patch.dict(os.environ, {"METSR_IMPROMPTU_INPUT": "released_front_positions"}):
            agent = bridge.ImpromptuAgent({}, NS(), NS(), NS())
        earlier = bridge._State(time=1., x=10., y=20., yaw=0., speed=2.,
                                acceleration_forward=-6., acceleration_left=1.)
        current = bridge._State(time=1.5, x=11., y=20., yaw=0., speed=0.,
                                acceleration_forward=-6., acceleration_left=1.)
        agent._history.append(earlier)
        prompt = agent._prompt(current, "Turn right")
        self.assertRegex(prompt, r"\(t-0\.5s\) \[-1\.0, -?0\.0\], \(t-0\.0s\) \[0\.0, 0\.0\]")
        self.assertEqual(prompt.count("<image>"), 1)
        self.assertEqual(prompt.count("(t-"), 2)
        for absent in ("Acceleration", "Velocity", "Turn right", "Driving goal"):
            self.assertNotIn(absent, prompt)
        self.assertLess(prompt.index("<image>"), prompt.index("Your task"))
        self.assertFalse(agent.input_calibration["navigation_in_prompt"])
        self.assertEqual(agent.input_calibration["model_camera_ids"], ["CAM_FRONT"])
        self.assertEqual(list(agent._history), [earlier])

    def test_released_history_keeps_seven_real_half_second_observations(self):
        with patch.dict(os.environ, {"METSR_IMPROMPTU_INPUT": "released_front_positions"}):
            agent = bridge.ImpromptuAgent({}, NS(), NS(), NS())
        for index in range(8):
            state = bridge._State(time=index * .5, x=float(index), y=0., yaw=0.,
                                  speed=2., acceleration_forward=0., acceleration_left=0.)
            agent._history.append(state)
        prompt = agent._prompt(state, "Go straight")
        self.assertEqual(prompt.count("(t-"), 7)
        self.assertIn("over the last 3.0 seconds", prompt)
        self.assertIn("(t-3.0s) [-6.0,", prompt)
        self.assertNotIn("(t-3.5s)", prompt)
        self.assertEqual(agent.input_calibration["history_capacity_samples"], 7)

    def test_position_only_history_preserves_slow_motion_and_small_curvature(self):
        with patch.dict(os.environ, {"METSR_IMPROMPTU_INPUT": "released_front_positions"}):
            agent = bridge.ImpromptuAgent({}, NS(), NS(), NS())
        earlier = bridge._State(time=0., x=0., y=-.01, yaw=0., speed=.08,
                                acceleration_forward=0., acceleration_left=0.)
        current = bridge._State(time=.5, x=.04, y=0., yaw=0., speed=.08,
                                acceleration_forward=0., acceleration_left=0.)
        agent._history.append(earlier)
        prompt = agent._prompt(current, "Go straight")
        self.assertIn("(t-0.5s) [-0.04, 0.01]", prompt)
        self.assertNotIn("Velocity", prompt)
        self.assertEqual(agent.input_calibration["history_position_precision_decimals"], 2)


class TrajectoryTests(unittest.TestCase):
    def test_accepts_released_training_answer_preamble_with_prose_parentheses(self):
        preamble = (
            "Predicted future movement details for the next 3 seconds "
            "(sampled at 0.5-second intervals), including BEV location in x and y directions "
            "(in meters). Positive x means forward direction while positive y means leftwards. "
            "The output is formatted as [x, y]: "
        )
        answer = "<PLANNING>" + preamble + "[1,0], [2,0], [3,0], [4,0], [5,0], [6,0]</PLANNING>"
        self.assertEqual(bridge.parse_trajectory(answer), [(i, 0) for i in range(1, 7)])
        # Exact output form observed in the real model's stationary-image probe.
        # These zeros are accepted only because the model explicitly returned all
        # six positions; empty output remains an error, never a synthetic stop.
        observed = "<PLANNING>" + preamble + ", ".join(["[0.0, 0.0]"] * 6) + "</PLANNING>"
        self.assertEqual(bridge.parse_trajectory(observed), [(0.0, 0.0)] * 6)

    def test_empty_and_count_failures_are_format_errors_with_specific_diagnostics(self):
        with self.assertRaisesRegex(bridge.TrajectoryFormatError, "empty <PLANNING>.*no waypoints"):
            bridge.parse_trajectory("<PLANNING></PLANNING>")
        with self.assertRaisesRegex(bridge.TrajectoryFormatError, "found 2 coordinate pairs"):
            bridge.parse_trajectory("<PLANNING>[1,0], [2,0]</PLANNING>")
        with self.assertRaises(bridge.TrajectoryFormatError):
            bridge.parse_trajectory("<PLANNING>[1,0]")

    def test_nonfinite_and_implausible_predictions_are_not_format_retry_errors(self):
        for invalid in ("[NaN, 0]", "[Infinity, 0]", "[1e999, 0]", "[90, 0]", "[-9, 0]"):
            with self.subTest(invalid=invalid):
                with self.assertRaises(RuntimeError) as caught:
                    bridge.parse_trajectory(TRAJECTORY.replace("[6, 0]", invalid))
                self.assertNotIsInstance(caught.exception, bridge.TrajectoryFormatError)

    def test_saved_reverse_prediction_reports_exact_position_separately_from_jump(self):
        # Actual failed run_0004 response at 20.65 s, 20261025T015638Z.
        answer = "<PLANNING>[-0.58,0],[-1.42,0],[-2.26,0],[-3.06,0],[-3.66,0],[-4.06,0]</PLANNING>"
        with self.assertRaisesRegex(bridge.TrajectoryValidationError, "waypoint 1.*forward=-0.58") as caught:
            bridge.parse_trajectory(answer)
        evidence = caught.exception.diagnostics
        self.assertEqual(evidence["reason"], "reverse")
        self.assertEqual(evidence["future_time_s"], .5)
        self.assertEqual(evidence["waypoints"][-1], (-4.06, 0))
        with self.assertRaisesRegex(bridge.TrajectoryValidationError, "jumps 85 m") as caught:
            bridge.parse_trajectory(TRAJECTORY.replace("[6, 0]", "[90, 0]"))
        self.assertEqual(caught.exception.diagnostics["reason"], "half_second_jump")
        self.assertEqual(caught.exception.diagnostics["segment_speed_mps"], 170)

    def test_short_reverse_is_rejected_without_rejecting_rounding_or_normal_curves(self):
        for values in ("[-0.1,0]", "[0,0],[-0.1,0]"):
            points = values.split("],[")
            answer = "<PLANNING>" + values + "," + ",".join(["[0,0]"] * (6 - len(points))) + "</PLANNING>"
            with self.subTest(answer=answer), self.assertRaises(bridge.TrajectoryValidationError):
                bridge.parse_trajectory(answer)
        self.assertEqual(bridge.parse_trajectory("<PLANNING>" + ",".join(["[-0.01,0]"] * 6) + "</PLANNING>"),
                         [(-.01, 0)] * 6)
        curve = "<PLANNING>[1,0],[2,1],[3,3],[3,5],[2,7],[0,8]</PLANNING>"
        self.assertEqual(bridge.parse_trajectory(curve)[-1], (0, 8))

    def test_different_action_labels_and_arbitrary_parentheses_remain_rejected(self):
        for label in ("[displacement, theta]: ", "[x, y, theta]: ",
                      "(displacement, theta): ", "(1, unknown), ", "(sampled at NaN, 0), "):
            with self.subTest(label=label), self.assertRaises(bridge.TrajectoryFormatError):
                bridge.parse_trajectory(TRAJECTORY.replace("<PLANNING>", "<PLANNING>" + label))

    def test_only_planning_section_is_executed(self):
        result = bridge.parse_trajectory("History [100, 100]. " + TRAJECTORY + " Reasoning (900, 900)")
        self.assertEqual(result, [(i, 0) for i in range(1, 7)])
        tuples = "<PLANNING>(1, 0), (2, 0), (3, 0), (4, 0), (5, 0), (6, 0)</PLANNING>"
        self.assertEqual(bridge.parse_trajectory(tuples), result)
        training = "<PLANNING>Predicted future movement details [x, y]: [1, 0], [2, 0], [3, 0], [4, 0], [5, 0], [6, 0]</PLANNING>"
        self.assertEqual(bridge.parse_trajectory(training), result)
        labeled_list = TRAJECTORY.replace("<PLANNING>", "<PLANNING>Predicted movement [x, y]: ")
        self.assertEqual(bridge.parse_trajectory(labeled_list), result)

    def test_rejects_malformed_coordinate_prefix_before_six_valid_positions(self):
        for prefix in ("[NaN, 0], ", "[Infinity, 0], ", "[0, NaN], ",
                       "(NaN, 0), ", "[bad, 0], ", "[1, 2, 3], ",
                       "[x, y]: [NaN, 0], ", "[", "]", "("):
            text = TRAJECTORY.replace("<PLANNING>", "<PLANNING>" + prefix)
            with self.subTest(prefix=prefix), self.assertRaisesRegex(RuntimeError, "exactly six finite"):
                bridge.parse_trajectory(text)
        extra_close = TRAJECTORY.replace("]]", "]]]")
        with self.assertRaisesRegex(RuntimeError, "exactly six finite"):
            bridge.parse_trajectory(extra_close)

    def test_rejects_ambiguous_truncated_or_implausible_predictions(self):
        for text in ("[[1,0]]", TRAJECTORY.replace("</PLANNING>", ""),
                     TRAJECTORY + TRAJECTORY, TRAJECTORY.replace("[6, 0]", "[nan, 0]"),
                     TRAJECTORY.replace("[6, 0]", "[1e999, 0]"),
                     TRAJECTORY.replace("[6, 0]", "[90, 0]"),
                     TRAJECTORY.replace("[6, 0]", "[-9, 0]"),
                     TRAJECTORY.replace(", [6, 0]", ""),
                     TRAJECTORY.replace("[6, 0]", "[6, 0], [7, 0]")):
            with self.subTest(text=text), self.assertRaises(RuntimeError):
                bridge.parse_trajectory(text)

    def test_forward_left_mapping_and_round_trip_for_rotated_ego(self):
        self.assertEqual(bridge.local_to_world((10, 2), (100, 200, 0)), (110, 198))
        actual = bridge.local_to_world((10, 2), (100, 200, math.pi / 2))
        self.assertAlmostEqual(actual[0], 102)
        self.assertAlmostEqual(actual[1], 210)
        for yaw in (0, math.pi / 2, -math.pi / 3, math.pi):
            pose = (33, -92, yaw)
            point = bridge.world_to_local(bridge.local_to_world((10, -3), pose), pose)
            self.assertAlmostEqual(point[0], 10)
            self.assertAlmostEqual(point[1], -3)


class HTTPFixture:
    def __enter__(self):
        self.requests = []
        self.answer = {"choices": [{"message": {"content": TRAJECTORY}, "finish_reason": "stop"}]}
        self.post_status = 200
        self.models = [{"id": "impromptu-vla-3b"}]
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                fixture.requests.append((self.path, dict(self.headers), None))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"data": fixture.models}).encode())

            def do_POST(self):
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fixture.requests.append((self.path, dict(self.headers), payload))
                self.send_response(fixture.post_status)
                self.end_headers()
                self.wfile.write(json.dumps(fixture.answer).encode())

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.settings = bridge.validate_settings({"endpoint": f"http://127.0.0.1:{self.server.server_port}/v1"})
        return self

    def __exit__(self, *args):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class InferenceTests(unittest.TestCase):
    @staticmethod
    def make_agent(settings=None, *, startup_profile="spike_only"):
        try:
            import numpy as np
        except ImportError:
            raise unittest.SkipTest("numpy is required for sensor payload checks")
        colors = [(1, 2, 240), (1, 230, 2), (220, 1, 2)]
        batch = {key: (42, np.tile(np.array(color + (255,) if isinstance(color, tuple) else [*color, 255], dtype=np.uint8), (10, 12, 1)))
                 for key, color in zip(bridge._CAMERA_IDS, colors)}
        batch["speed"] = (42, {"speed": 2.0})
        batch["imu"] = (42, [1.0, -2.0, 0, 0, 0, 0, 0])
        interface = NS(get_data=Mock(return_value=batch))
        clock = NS(now=0.0)
        clock.get_time = lambda: clock.now
        carla = NS(VehicleControl=lambda **kw: NS(**kw), Location=lambda **kw: NS(**kw))
        pid = NS(run_step=Mock(return_value=NS(steer=.1, throttle=.2, brake=0)))
        factory = Mock(return_value=pid)
        # Most inference tests exercise an already usable sensor stream. Select
        # the legacy startup control explicitly; settling has dedicated tests.
        with patch.dict(os.environ, {"METSR_IMPROMPTU_STARTUP": startup_profile}):
            agent = bridge.ImpromptuAgent(settings or {}, interface, carla, clock, pid_factory=factory)
        pose = NS(location=NS(x=10., y=20., z=1.), rotation=NS(yaw=0., pitch=0., roll=0.))
        actor = NS(get_transform=lambda: pose, apply_control=Mock(),
                   get_world=lambda: NS(get_settings=lambda: NS(fixed_delta_seconds=.05)))
        route = [(NS(location=NS(x=10. + i * 2, y=20.)), NS(name="LANEFOLLOW")) for i in range(100)]
        agent.set_global_plan([], route)
        return agent, interface, batch, clock, pose, actor, pid, factory

    def test_real_http_model_preflight_and_separate_post_attack_camera_images(self):
        from PIL import Image
        with HTTPFixture() as server:
            with patch.dict(os.environ, {"IMPROMPTU_API_KEY": "test-only-key"}):
                self.assertEqual(bridge.preflight(server.settings)["status"], "ready")
                with self.assertRaisesRegex(RuntimeError, "does not advertise"):
                    bridge.preflight({**server.settings, "model": "different-model"})
                agent, interface, batch, clock, pose, actor, pid, factory = self.make_agent(server.settings)
                # Simulate a sensor-attack wrapper replacing the batch at ingress.
                attacked = dict(batch)
                attacked["CAM_FRONT"] = (43, batch["CAM_FRONT"][1].copy())
                attacked["CAM_FRONT"][1][:, :, :3] = [190, 180, 20]
                interface.get_data.side_effect = lambda: attacked
                agent(vehicle=actor)
            path, headers, body = server.requests[-1]
            self.assertEqual(path, "/v1/chat/completions")
            self.assertEqual(headers["Authorization"], "Bearer test-only-key")
            self.assertEqual(body["model"], "impromptu-vla-3b")
            self.assertNotIn("input_profile", body)
            images = [part["image_url"]["url"] for part in body["messages"][0]["content"] if part["type"] == "image_url"]
            self.assertEqual(len(images), 3)
            decoded = Image.open(io.BytesIO(base64.b64decode(images[0].split(",", 1)[1])))
            rgb = decoded.getpixel((3, 3))
            self.assertLess(abs(rgb[0] - 20), 3)
            self.assertLess(abs(rgb[1] - 180), 3)
            self.assertLess(abs(rgb[2] - 190), 3)
            self.assertEqual(len(set(images)), 3)
            prompt = body["messages"][0]["content"][0]["text"]
            self.assertNotIn("<PLANNING>", prompt)
            self.assertIn("over the next 3 seconds", prompt)
            self.assertIn("over the last 0.0 seconds", prompt)
            self.assertEqual(prompt.count("(t-"), 1)  # No invented startup history.
            self.assertIn("Navigation instruction: Go straight.", prompt)
            self.assertIn("Desired cruising speed is 5.0 m/s; obey stop signs", prompt)
            self.assertEqual(agent.last_prediction["prompt"], prompt)
            self.assertEqual(agent.last_prediction["waypoints"], [(i, 0) for i in range(1, 7)])
            self.assertNotIn("test-only-key", json.dumps(agent.last_prediction))
            request_count = len(server.requests)
            self.assertEqual(agent.latest_generated_text, TRAJECTORY)
            self.assertEqual(len(server.requests), request_count)
            self.assertNotEqual(agent.latest_generated_text, prompt)

    def test_precision_metadata_is_archived_without_arbitrary_server_fields(self):
        with HTTPFixture() as server:
            server.models[0]["metadata"] = {"dtype": "bfloat16", "quantization": "none", "extra": "secret"}
            ready = bridge.preflight(server.settings)
            self.assertEqual(ready["inference_metadata"], {"dtype": "bfloat16", "quantization": "none"})
            self.assertNotIn("secret", json.dumps(ready))

    def test_repetitive_token_limit_failure_reports_actual_problem_and_preserves_evidence(self):
        with HTTPFixture() as server, tempfile.TemporaryDirectory() as directory:
            server.answer = {"choices": [{"message": {"content": "!" * 768}, "finish_reason": "length"}],
                             "usage": {"prompt_tokens": 1200, "completion_tokens": 768, "total_tokens": 1968}}
            agent, _, _, _, _, actor, pid, _ = self.make_agent(server.settings)
            destination = Path(directory) / "inference.jsonl"
            agent.set_audit_path(destination)
            with self.assertRaisesRegex(bridge.TrajectoryFormatError, "repetitive text with no trajectory"):
                agent(vehicle=actor)
            pid.run_step.assert_not_called()
            self.assertIsNone(agent._trajectory)
            self.assertEqual(agent.latest_generated_text, "!" * 768)
            audit = json.loads(destination.read_text())
            self.assertEqual(audit["response"], "!" * 768)
            self.assertEqual(audit["generation"], {"requested_max_tokens": 768, "finish_reason": "length",
                                                 "prompt_tokens": 1200, "completion_tokens": 768, "total_tokens": 1968})

    def test_genuine_length_stop_rejects_even_a_complete_looking_partial_response(self):
        with HTTPFixture() as server:
            for content in ("<PLANNING>[1,0]", TRAJECTORY):
                with self.subTest(content=content):
                    server.answer["choices"][0] = {"message": {"content": content}, "finish_reason": "length"}
                    agent, _, _, _, _, actor, pid, _ = self.make_agent(server.settings)
                    with self.assertRaisesRegex(RuntimeError, "768-token output limit"):
                        agent(vehicle=actor)
                    pid.run_step.assert_not_called()

    def test_nonfinite_server_generation_error_is_actionable_and_not_a_completion(self):
        with HTTPFixture() as server:
            server.post_status = 500
            server.answer = {"error": {"type": "generation_error", "code": "nonfinite_logits",
                                       "message": "Do not reflect arbitrary server text or credentials"}}
            agent, _, _, _, _, actor, pid, _ = self.make_agent(server.settings)
            with self.assertRaisesRegex(RuntimeError, "non-finite generation scores") as caught:
                agent(vehicle=actor)
            self.assertIn("--dtype auto", str(caught.exception))
            self.assertNotIn("credentials", str(caught.exception))
            pid.run_step.assert_not_called()
            self.assertIsNone(agent.last_prediction)
            self.assertIsNone(agent.latest_generated_text)
            server.answer = {"error": {"message": "untrusted details", "code": "unknown"}}
            with self.assertRaisesRegex(RuntimeError, "HTTP 500") as caught:
                agent(vehicle=actor)
            self.assertNotIn("untrusted details", str(caught.exception))

    def test_driving_goal_is_separate_from_actual_stationary_observations_and_obeys_cap(self):
        agent, _, batch, _, _, actor, _, _ = self.make_agent({"max_speed_mps": 3.0})
        batch["speed"] = (42, {"speed": -0.0})
        with patch.object(agent, "_infer", return_value=([(0., 0.)] * 6, "answer")):
            control = agent(vehicle=actor)
        prompt = agent._prompt(agent._history[-1], "Turn right")
        self.assertIn("Velocity: 0.00 m/s", prompt)
        self.assertNotIn("Velocity: 3.00", prompt)
        self.assertIn("Navigation instruction: Turn right.", prompt)
        self.assertIn("Desired cruising speed is 3.0 m/s; obey stop signs", prompt)
        self.assertEqual(prompt.count("(t-"), 1)
        self.assertEqual(control.throttle, 0)
        self.assertEqual(control.brake, 1)  # A desired speed never overrides a stop.

    def test_startup_transient_is_audited_and_not_inserted_into_model_history(self):
        agent, interface, batch, clock, _, actor, _, _ = self.make_agent()
        batch["imu"] = (42, [-74843.04, -266371.25, 0, 0, 0, 0, 0])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "audit.jsonl"
            agent.set_audit_path(path)
            with patch.object(agent, "_infer", return_value=([(i, 0) for i in range(1, 7)], "answer")) as infer:
                with self.assertWarnsRegex(RuntimeWarning, "startup IMU transient"):
                    control = agent(vehicle=actor)
                self.assertEqual(control.brake, 1)
                self.assertEqual(list(agent._history), [])
                self.assertIsNone(agent.last_prediction)
                infer.assert_not_called()
                clock.now = .1
                batch["imu"] = (43, [.37, 0., 0, 0, 0, 0, 0])
                batch["speed"] = (43, {"speed": -.08})
                agent(vehicle=actor)
                self.assertEqual(agent._history[0].time, .1)
                self.assertEqual(agent._history[0].speed, .08)
                self.assertEqual(infer.call_count, 1)
                self.assertEqual(interface.get_data.call_count, 2)
                # Once initialized, even a large IMU attack reaches the model.
                clock.now = .6
                batch["imu"] = (44, [999., 0., 0, 0, 0, 0, 0])
                agent(vehicle=actor)
                self.assertEqual(infer.call_count, 2)
                self.assertEqual(agent._history[-1].acceleration_forward, 999.)
            records = [json.loads(line) for line in path.read_text().splitlines()]
            self.assertEqual([r["status"] for r in records], ["startup_sensor_wait", "ok", "ok"])
            self.assertEqual(records[0]["ego_state"]["acceleration_forward_mps2"], -74843.04)

    def test_startup_sensor_timeout_uses_elapsed_simulation_time(self):
        agent, _, batch, clock, _, actor, _, _ = self.make_agent()
        batch["imu"] = (42, [1e5, 0, 0, 0, 0, 0, 0])
        clock.now = 100.0  # The host may already have advanced warm-up ticks.
        with patch.object(agent, "_infer") as infer, patch.object(agent, "_audit") as audit:
            with self.assertWarns(RuntimeWarning):
                agent(vehicle=actor)
            clock.now = 101.9
            self.assertEqual(agent(vehicle=actor).brake, 1)
            clock.now = 102.
            with self.assertRaisesRegex(RuntimeError, "did not settle within 2 simulation seconds"):
                agent(vehicle=actor)
            infer.assert_not_called()
            self.assertEqual(audit.call_args.args[0]["status"], "failed")

    def test_repeated_stationary_model_predictions_are_reported_without_forcing_motion(self):
        agent, _, batch, clock, _, actor, pid, _ = self.make_agent()
        batch["speed"] = (42, {"speed": 0.0})
        with patch.object(agent, "_infer", return_value=([(0., 0.)] * 6, "six explicit zero positions")):
            for index in range(10):
                clock.now = index * .5
                self.assertEqual(agent(vehicle=actor).brake, 1)
            clock.now = 5.
            with self.assertWarnsRegex(RuntimeWarning, "predicted no movement"):
                self.assertEqual(agent(vehicle=actor).throttle, 0)
            pid.run_step.assert_not_called()
            self.assertEqual(agent.last_prediction["target_speed_mps"], 0.)
            self.assertTrue(agent.last_prediction["stationary_prediction"])
            self.assertEqual(agent.last_prediction["stationary_duration_s"], 5.)
        # The observed generated response from the same stationary cameras with
        # a driving goal must produce throttle through the ordinary PID path.
        moving = [(.26, 0), (.84, -.01), (1.90, -.02), (3.32, -.04), (5.10, -.06), (7.24, -.08)]
        clock.now = 5.5
        with patch.object(agent, "_infer", return_value=(moving, "moving response")):
            self.assertGreater(agent(vehicle=actor).throttle, 0)
        self.assertFalse(agent.last_prediction["stationary_prediction"])
        self.assertEqual(agent.last_prediction["stationary_duration_s"], 0.)
        self.assertAlmostEqual(pid.run_step.call_args.args[0], .52 * 3.6)

    def test_simulation_cadence_drains_every_tick_and_anchors_trajectory_in_world(self):
        agent, interface, batch, clock, pose, actor, pid, factory = self.make_agent()
        with patch.object(agent, "_infer", return_value=([(i, 1) for i in range(1, 7)], "answer")) as infer:
            agent(vehicle=actor)
            first_target = pid.run_step.call_args.args[1].transform.location
            self.assertEqual((first_target.x, first_target.y), (11, 19))
            pose.location.x = 10.5
            clock.now = .1
            agent(vehicle=actor)
            second_target = pid.run_step.call_args.args[1].transform.location
            self.assertEqual((second_target.x, second_target.y), (11, 19))
            clock.now = .499
            agent(vehicle=actor)
            self.assertEqual(infer.call_count, 1)
            clock.now = .5
            agent(vehicle=actor)
            self.assertEqual(infer.call_count, 2)
            self.assertEqual(interface.get_data.call_count, 4)
            self.assertEqual(len(agent._history), 2)
            factory.assert_called_once()
            self.assertEqual(factory.call_args.kwargs["args_lateral"]["dt"], .05)
            self.assertEqual(agent._history[-1].acceleration_left, 2)

    def test_history_keeps_latest_six_real_samples_and_pairs_their_status(self):
        agent, _, batch, clock, pose, actor, _, _ = self.make_agent()
        with patch.object(agent, "_infer", return_value=([(i, 0) for i in range(1, 7)], "answer")):
            for index in range(9):
                clock.now = index * .5
                pose.location.x = 10 + index
                batch["speed"] = (index, {"speed": float(index)})
                agent(vehicle=actor)
        self.assertEqual([s.speed for s in agent._history], [3, 4, 5, 6, 7, 8])
        prompt = agent._prompt(agent._history[-1], "Go straight")
        self.assertRegex(prompt, r"\(t-2\.5s\) \[-5\.0, -?0\.0\], Acceleration: X 1\.00, Y 2\.00 m/s\^2, Velocity: 3\.00")
        current = bridge._State(4.1, 18.2, 20, 0, 9, 2, 1)
        self.assertIn("Velocity: 9.00 m/s", agent._prompt(current, "Go straight"))

    def test_route_end_brakes_and_destroy_prevents_more_inference(self):
        agent, _, _, clock, pose, actor, pid, _ = self.make_agent()
        agent._route_cursor = len(agent._route) - 1
        pose.location.x = agent._route[-1][0].location.x
        with patch.object(agent, "_infer") as infer:
            control = agent(vehicle=actor)
            self.assertEqual(control.brake, 1)
            infer.assert_not_called()
            pid.run_step.assert_not_called()
        agent.destroy()
        agent.destroy()
        with self.assertRaisesRegex(RuntimeError, "closed"):
            agent(vehicle=actor)

    def test_inference_errors_never_fall_back_to_autopilot(self):
        agent, _, _, _, _, actor, pid, _ = self.make_agent()
        with patch.object(agent, "_infer", side_effect=RuntimeError("unavailable")):
            with self.assertRaisesRegex(RuntimeError, "unavailable"):
                agent(vehicle=actor)
            pid.run_step.assert_not_called()

    def test_invalid_prediction_brakes_discards_old_plan_and_audits_motion_and_reason(self):
        with HTTPFixture() as server, tempfile.TemporaryDirectory() as directory:
            agent, _, _, clock, _, actor, pid, _ = self.make_agent(server.settings)
            path = Path(directory) / "audit.jsonl"
            agent.set_audit_path(path)
            agent(vehicle=actor)
            previous_calls = pid.run_step.call_count
            clock.now = .5
            server.answer["choices"][0]["message"]["content"] = (
                "<PLANNING>[-0.58,0],[-1.42,0],[-2.26,0],[-3.06,0],[-3.66,0],[-4.06,0]</PLANNING>")
            with self.assertRaises(bridge.TrajectoryValidationError):
                agent(vehicle=actor)
            self.assertIsNone(agent._trajectory)
            self.assertEqual(pid.run_step.call_count, previous_calls)
            control = actor.apply_control.call_args.args[0]
            self.assertEqual((control.throttle, control.brake), (0., 1.))
            failure = json.loads(path.read_text().splitlines()[-1])
            self.assertEqual(failure["trajectory_validation"]["reason"], "reverse")
            self.assertEqual(failure["ego_state"]["speed_mps"], 2.)
            self.assertEqual(failure["failure_control"], "full_brake")
            self.assertIn("do not request reversing", failure["prompt"])

    def test_route_cursor_recovers_a_passed_point_without_skipping_a_distant_crossing(self):
        agent, _, _, _, pose, _, _, _ = self.make_agent()
        pose.location.x = 22.0
        self.assertEqual(agent._route_cursor, 0)
        agent._route_instruction(pose.location)
        self.assertGreaterEqual(agent._route_cursor, 6)
        self.assertLess(agent._route_cursor, 10)
        agent._route[-1] = (NS(location=NS(x=22., y=20.)), NS(name="LEFT"))
        agent._route_instruction(pose.location)
        self.assertLess(agent._route_cursor, 10)

    def test_jsonl_audit_records_success_and_original_invalid_model_response(self):
        with HTTPFixture() as server, tempfile.TemporaryDirectory() as directory:
            agent, _, _, clock, _, actor, _, _ = self.make_agent(server.settings)
            path = Path(directory) / "audit.jsonl"
            agent.set_audit_path(path)
            agent(vehicle=actor)
            server.answer["choices"][0]["message"]["content"] = "truncated <PLANNING>[1, 2]"
            clock.now = .5
            with self.assertRaisesRegex(RuntimeError, "complete <PLANNING>"):
                agent(vehicle=actor)
            records = [json.loads(line) for line in path.read_text().splitlines()]
            self.assertEqual([entry["status"] for entry in records], ["ok", "failed"])
            self.assertEqual(records[-1]["response"], "truncated <PLANNING>[1, 2]")
            self.assertIn("over the last 0.5 seconds", records[-1]["prompt"])
            self.assertNotIn("<PLANNING>", records[-1]["prompt"])
            with patch.object(agent, "_audit", side_effect=OSError("disk full")):
                with self.assertWarnsRegex(RuntimeWarning, "preserving the inference error"):
                    with self.assertRaisesRegex(RuntimeError, "complete <PLANNING>"):
                        agent(vehicle=actor)

    def test_navigation_profile_is_recorded_for_success_and_rejection(self):
        for mode in ("native", "lane_follow"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                with patch.dict(os.environ, {"METSR_IMPROMPTU_NAVIGATION": mode}):
                    agent, _, _, clock, _, actor, _, _ = self.make_agent()
                path = Path(directory) / "audit.jsonl"
                agent.set_audit_path(path)
                with patch.object(agent, "_infer", return_value=([(i, 0) for i in range(1, 7)], "answer")):
                    agent(vehicle=actor)
                clock.now = .5
                with patch.object(agent, "_infer", side_effect=bridge.TrajectoryFormatError("invalid")):
                    with self.assertRaisesRegex(bridge.TrajectoryFormatError, "invalid"):
                        agent(vehicle=actor)
                records = [json.loads(line) for line in path.read_text().splitlines()]
                self.assertEqual([entry["status"] for entry in records], ["ok", "failed"])
                self.assertEqual([entry["navigation_profile"] for entry in records], [mode, mode])
                self.assertEqual(agent.last_prediction["navigation_profile"], mode)
                self.assertEqual(records[0]["instruction"], records[1]["instruction"])
                self.assertEqual(agent.input_calibration["navigation_profile"], mode)


class HostLifecycleTests(unittest.TestCase):
    def test_calibration_failure_cleans_host_and_preserves_original_error(self):
        sensor = ModuleType("leaderboard_codes.sensor_interface")
        sensor.SensorInterface = Mock(return_value=NS())
        timer = ModuleType("leaderboard_codes.timer")
        timer.GameTime = NS(restart=Mock())
        carla = ModuleType("carla")
        cleanups = []

        class Host:
            def __init__(self, agent, actor, route, client):
                self._watchdog = NS(start=Mock(), stop=Mock())
                self.setup_agent(agent)

            def cleanup(self, destroy_vehicle=True):
                cleanups.append(destroy_vehicle)
                raise RuntimeError("secondary cleanup error")

        with patch.dict(sys.modules, {"carla": carla, sensor.__name__: sensor, timer.__name__: timer}), \
                patch.object(bridge, "camera_input_calibration", side_effect=[{}, ValueError("audit failed")]):
            with self.assertRaisesRegex(ValueError, "audit failed"):
                bridge.create_impromptu_pcla(Host, "actor", "route.xml", "client")
        self.assertEqual(cleanups, [False])

    def test_builtin_selector_reuses_pcla_host_without_registry_or_dependency_changes(self):
        sensor = ModuleType("leaderboard_codes.sensor_interface")
        sensor.SensorInterface = Mock(return_value=NS())
        timer = ModuleType("leaderboard_codes.timer")
        timer.GameTime = NS(restart=Mock())
        carla = ModuleType("carla")
        events = []

        class Host:
            def __init__(self, agent, actor, route, client):
                events.append(("host", agent, actor, route, client))
                self._watchdog = NS(start=Mock(), stop=Mock())
                self.setup_agent(agent)

            def cleanup(self, destroy_vehicle=True):
                events.append(("cleanup", destroy_vehicle))
                self.agent_instance.destroy()

        restore = bridge.install_settings({"model": "scoped-model"})
        self.addCleanup(restore)
        with patch.dict(sys.modules, {"carla": carla, sensor.__name__: sensor, timer.__name__: timer}), \
                patch.dict(os.environ, {"METSR_IMPROMPTU_NAVIGATION": "lane_follow",
                                        "METSR_IMPROMPTU_STARTUP": "settled"}):
            policy = controllers._construct_pcla(Host, "impromptu_vla", "actor", "route.xml", "client")
        self.assertIsInstance(policy, Host)
        self.assertEqual(policy.agent_instance.settings["model"], "scoped-model")
        self.assertEqual(len(policy.agent_instance.sensors()), 5)
        self.assertEqual(policy.agent_instance.input_calibration["navigation_profile"], "lane_follow")
        self.assertEqual(policy.agent_instance.input_calibration["startup_profile"], "settled")
        self.assertEqual(policy.agent_instance.input_calibration["startup_settling_thresholds"][
            "required_consecutive_samples"], 3)
        timer.GameTime.restart.assert_called_once()
        policy._watchdog.start.assert_called_once()
        policy._watchdog.stop.assert_called_once()
        policy.cleanup(destroy_vehicle=False)
        self.assertEqual(events[-1], ("cleanup", False))


if __name__ == "__main__":
    unittest.main()
