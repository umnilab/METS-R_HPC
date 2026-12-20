"""Native policy observations preserve execution and bound copied predictions."""
import ast
from collections import deque
from contextlib import nullcontext
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from scenic_integration.policy_diagnostics import install_policy_diagnostics


def control(throttle=.4, brake=0, steer=.2):
    return SimpleNamespace(throttle=throttle, brake=brake, steer=steer)


class Array:
    """Array/tensor probe that rejects an unbounded host transfer."""
    def __init__(self, data, events=None):
        self.data = data
        self.events = events if events is not None else []
        def shape(value):
            return (len(value), *shape(value[0])) if isinstance(value, list) and value else ()
        self.shape = shape(data)

    def __getitem__(self, key):
        if isinstance(key, tuple):
            return Array([row[key[1]] for row in self.data[key[0]]], self.events)
        return Array(self.data[key], self.events)

    def detach(self):
        self.events.append("detach")
        return self

    def cpu(self):
        bounded_vector = len(self.shape) == 1 and self.shape[0] <= 64
        bounded_points = len(self.shape) == 2 and self.shape[0] <= 64 and self.shape[1] <= 2
        if not (bounded_vector or bounded_points):
            raise AssertionError("Unbounded tensor copy")
        self.events.append(("cpu", self.shape))
        return self

    def tolist(self):
        return self.data


class PolicyDiagnosticsTests(unittest.TestCase):
    def test_unknown_policy_keeps_action_identity_and_reports_no_predictions(self):
        result = control()
        original = Mock(return_value=result)
        host = SimpleNamespace(get_action=original, agent_instance=SimpleNamespace(step=3),
                               _pcla_input_contract={"last_carla_frame": 127})
        records = []
        restore = install_policy_diagnostics(host, "custom_agent", records.append)
        self.assertIs(host.get_action("argument", flag=True), result)
        original.assert_called_once_with("argument", flag=True)
        self.assertEqual(records[0]["carla_frame"], 127)
        self.assertEqual(records[0]["prediction_status"], "unavailable_this_action")
        self.assertEqual(records[0]["requested_control"], dict(throttle=.4, brake=0, steer=.2))
        json.dumps(records, allow_nan=False)
        restore()
        restore()
        self.assertIs(host.get_action, original)

    def test_native_exception_is_not_replaced_by_sink_failure(self):
        failure = RuntimeError("native policy failed")
        original = Mock(side_effect=failure)
        host = SimpleNamespace(get_action=original, agent_instance=SimpleNamespace())
        captured = []
        def sink(record):
            captured.append(record)
            raise OSError("full disk")
        restore = install_policy_diagnostics(host, "custom_agent", sink)
        with self.assertRaises(RuntimeError) as raised:
            host.get_action()
        self.assertIs(raised.exception, failure)
        self.assertEqual(captured[0]["policy_error"]["type"], "RuntimeError")
        self.assertIsNone(captured[0]["requested_control"])
        restore()

    def test_sink_failure_does_not_replace_successful_control(self):
        result = control()
        host = SimpleNamespace(get_action=lambda: result, agent_instance=SimpleNamespace())
        restore = install_policy_diagnostics(host, "custom", Mock(side_effect=OSError))
        self.assertIs(host.get_action(), result)
        restore()

    def test_tfv6_observes_model_and_each_heuristic_without_mutating_them(self):
        result = control(throttle=.6, brake=0)
        result.pred_route = [[[2.0, .3], [3.0, .5]]]
        result.pred_future_waypoints = [[[1.0, 0], [2.0, 0]]]
        result.pred_target_speed_scalar = 3.0
        inference = SimpleNamespace(forward=Mock(return_value=result))
        creep = SimpleNamespace(stuck_detector=0, force_move=0)
        stop = SimpleNamespace(clear_stop_sign_cool_down=0, stop_sign_buffer=deque())
        def creep_adjust(ego_speed, current_throttle, current_brake):
            creep.stuck_detector += 1
            return current_throttle, current_brake
        def stop_adjust(ego_speed, current_throttle, current_brake):
            stop.clear_stop_sign_cool_down = 120
            return 0.0, 1.0
        creep.adjust, stop.adjust = creep_adjust, stop_adjust
        agent = SimpleNamespace(closed_loop_inference=inference, force_move_post_processor=creep,
                                stop_sign_post_processor=stop)
        def action():
            prediction = inference.forward(data={"irrelevant": "unchanged"})
            prediction.throttle, prediction.brake = creep.adjust(0.0, prediction.throttle, prediction.brake)
            prediction.throttle, prediction.brake = stop.adjust(0.0, prediction.throttle, prediction.brake)
            return prediction
        host = SimpleNamespace(agent_instance=agent, get_action=action)
        records = []
        restore = install_policy_diagnostics(host, "tfv6_visiononly", records.append)
        self.assertIs(host.get_action(), result)
        entry = records[0]
        self.assertEqual([row["stage"] for row in entry["stages"]], ["model_control", "creep", "stop_sign"])
        self.assertEqual(entry["stages"][0]["control"]["throttle"], .6)
        self.assertEqual(entry["requested_control"]["brake"], 1.0)
        self.assertEqual(entry["stages"][1]["before"]["stuck_detector"], 0)
        self.assertEqual(entry["stages"][1]["after"]["stuck_detector"], 1)
        result.pred_route[0][0][0] = 999
        self.assertEqual(entry["predictions"][0]["points"][0], [2.0, .3])
        inference.forward.__wrapped__.assert_called_once_with(data={"irrelevant": "unchanged"})
        restore()
        self.assertIs(creep.adjust, creep_adjust)
        self.assertIs(stop.adjust, stop_adjust)

    def test_tfv6_integer_stop_class_is_captured_before_postprocessing(self):
        result = control()
        box = SimpleNamespace(clazz=3, x=2., y=.2, w=1.5, h=1.5, norm=2.01)
        result.pred_bounding_box_vehicle_system = [box, SimpleNamespace(clazz=0)]
        inference = SimpleNamespace(forward=lambda: result)
        host = SimpleNamespace(agent_instance=SimpleNamespace(closed_loop_inference=inference),
                               get_action=lambda: inference.forward())
        records = []
        restore = install_policy_diagnostics(host, "tfv6_visiononly", records.append)
        self.addCleanup(restore)
        self.assertIs(host.get_action(), result)
        box.x = 999.
        model = records[0]["stages"][0]
        self.assertEqual(model["predicted_box_count"], 2)
        self.assertEqual(len(model["predicted_stop_boxes"]), 1)
        self.assertEqual(model["predicted_stop_boxes"][0]["x"], 2.)

    def test_tfv6_navigation_copies_only_small_inputs_before_native_inference(self):
        result = control()
        data = dict(command=Array([[0., 1., 0., 0., 0., 0.]]),
                    next_command=Array([[1., 0., 0., 0., 0., 0.]]),
                    target_point_previous=Array([[-2., .1]]),
                    target_point=Array([[4., -1.]]), target_point_next=Array([[9., -3.]]),
                    rgb=Array([[[0.] * 100] * 100]))
        inputs = dict(data)
        def native_forward(*args, **kwargs):
            actual = kwargs.get("data", args[0] if args else None)
            self.assertIs(actual, data)
            for key, value in inputs.items():
                self.assertIs(actual[key], value)
            # Evidence is copied at the call boundary, not read after inference.
            actual["target_point"].data[0][0] = 123.
            return result
        original = Mock(side_effect=native_forward)
        inference = SimpleNamespace(forward=original)
        positional = False
        host = SimpleNamespace(agent_instance=SimpleNamespace(closed_loop_inference=inference),
                               get_action=lambda: inference.forward(data) if positional else inference.forward(data=data),
                               _pcla_input_contract={"last_carla_frame": 42})
        records = []
        restore = install_policy_diagnostics(host, "tfv6_visiononly", records.append)
        try:
            self.assertIs(host.get_action(), result)
            positional = True
            self.assertIs(host.get_action(), result)
        finally:
            restore()
        navigation = records[0]["navigation"]
        self.assertEqual(records[0]["carla_frame"], 42)
        self.assertEqual((navigation["command_curr"], navigation["command_next"]), (2, 1))
        self.assertEqual(navigation["target_point_native"], [4., -1.])
        self.assertEqual(navigation["target_point_previous_native"], [-2., .1])
        self.assertEqual(navigation["target_point_next_native"], [9., -3.])
        self.assertEqual(navigation["target_axes"], ["forward", "right"])
        self.assertIn("GNSS/Kalman", navigation["target_frame"])
        self.assertEqual(records[1]["navigation"]["target_point_native"], [123., -1.])
        self.assertEqual(original.call_count, 2)
        self.assertEqual(data["rgb"].events, [])
        self.assertIn(("cpu", (6,)), data["command"].events)
        self.assertIn(("cpu", (2,)), data["target_point"].events)
        self.assertIs(inference.forward, original)
        json.dumps(records, allow_nan=False)

    def test_tfv6_navigation_rejects_unbounded_and_invalid_inputs_without_changing_control(self):
        for command in (Array([[1.] * 10000]), Array([[1., 0., 0., 0., 0., 0.]] * 2),
                        [[float("nan"), 0., 0., 0., 0., 0.]], [[1., 1., 0., 0., 0., 0.]],
                        [[0.] * 6], [[True, 0., 0., 0., 0., 0.]]):
            with self.subTest(command=type(command).__name__):
                data = dict(command=command, target_point=Array([[1., 2., 3.]]),
                            target_point_next=[[float("inf"), 1.]])
                result = control()
                original = Mock(return_value=result)
                inference = SimpleNamespace(forward=original)
                host = SimpleNamespace(agent_instance=SimpleNamespace(closed_loop_inference=inference),
                                       get_action=lambda: inference.forward(data=data))
                records = []
                restore = install_policy_diagnostics(host, "tfv6_visiononly", records.append)
                try:
                    self.assertIs(host.get_action(), result)
                finally:
                    restore()
                self.assertIs(original.call_args.kwargs["data"], data)
                self.assertIsNone(records[0]["navigation"]["command_curr"])
                self.assertIsNone(records[0]["navigation"]["target_point_native"])
                self.assertIsNone(records[0]["navigation"]["target_point_next_native"])
                if isinstance(command, Array):
                    self.assertEqual(command.events, [])  # Reject shape before transfer.
                self.assertEqual(data["target_point"].events, [])
                json.dumps(records, allow_nan=False)

    def test_tfv6_navigation_is_fresh_and_native_forward_failure_is_preserved(self):
        result = control()
        failure = RuntimeError("native inference failed")
        original = Mock(return_value=result)
        inference = SimpleNamespace(forward=original)
        call = 0
        def action():
            nonlocal call
            call += 1
            if call == 2:
                return result  # A repeated native action does not invoke inference.
            if call == 3:
                return inference.forward(data={"irrelevant": 1})
            return inference.forward(data={"command": [[0., 0., 0., 1., 0., 0.]]})
        host = SimpleNamespace(agent_instance=SimpleNamespace(closed_loop_inference=inference), get_action=action)
        records = []
        restore = install_policy_diagnostics(host, "tfv6_visiononly", records.append)
        try:
            for _ in range(3):
                self.assertIs(host.get_action(), result)
            original.side_effect = failure
            with self.assertRaises(RuntimeError) as raised:
                host.get_action()
            self.assertIs(raised.exception, failure)
        finally:
            restore()
        self.assertEqual(records[0]["navigation"]["command_curr"], 4)
        self.assertNotIn("navigation", records[1])
        self.assertNotIn("navigation", records[2])
        self.assertEqual(records[3]["navigation"]["command_curr"], 4)
        self.assertEqual(records[3]["policy_error"]["type"], "RuntimeError")
        self.assertEqual(original.call_count, 3)

    def test_tfv6_speed_probabilities_are_bounded_and_preserve_native_result(self):
        result = control(throttle=0, brake=1)
        result.pred_target_speed_scalar = 0.
        distribution = Array([[.95] + [.05 / 9999] * 9999])
        result.pred_target_speed_distribution = distribution
        original_forward = Mock(return_value=result)
        inference = SimpleNamespace(forward=original_forward,
                                    config_open_loop=SimpleNamespace(brake_threshold=.975))
        host = SimpleNamespace(agent_instance=SimpleNamespace(closed_loop_inference=inference),
                               get_action=lambda: inference.forward(data="native inputs"))
        records = []
        restore = install_policy_diagnostics(host, "tfv6_visiononly", records.append)
        self.addCleanup(restore)
        self.assertIs(host.get_action(), result)
        original_forward.assert_called_once_with(data="native inputs")
        self.assertEqual((result.throttle, result.brake), (0, 1))
        model = records[0]["stages"][0]
        self.assertEqual(model["target_speed_mps"], 0)
        self.assertEqual(model["target_speed_stage"], "decoded_after_native_brake_gate")
        # Preserve the actual configured threshold; do not infer gate activation
        # from a decoded zero target or substitute the native default of 0.9.
        self.assertEqual(model["brake_threshold"], .975)
        observed = model["target_speed_distribution"]
        self.assertEqual(observed["total_classes"], 10000)
        self.assertTrue(observed["truncated"])
        self.assertEqual(len(observed["probabilities"]), 64)
        self.assertIn(("cpu", (64,)), distribution.events)
        distribution.data[0][0] = .1
        self.assertEqual(observed["probabilities"][0], .95)
        result.pred_target_speed_distribution = None
        del inference.config_open_loop
        self.assertIs(host.get_action(), result)
        self.assertIsNone(records[1]["stages"][0]["target_speed_distribution"])
        self.assertIsNone(records[1]["stages"][0]["brake_threshold"])
        self.assertEqual(original_forward.call_count, 2)
        json.dumps(records, allow_nan=False)

    def test_tfv6_bad_distribution_does_not_change_native_control(self):
        for distribution in ([[.9, .1]], [[.9, .1], [.8, .2]], [[float("nan"), 1.]]):
            with self.subTest(distribution=distribution):
                result = control()
                result.pred_target_speed_distribution = distribution
                native = Mock(return_value=result)
                inference = SimpleNamespace(forward=native)
                host = SimpleNamespace(agent_instance=SimpleNamespace(closed_loop_inference=inference),
                                       get_action=lambda: inference.forward())
                records = []
                restore = install_policy_diagnostics(host, "tfv6_visiononly", records.append)
                try:
                    self.assertIs(host.get_action(), result)
                finally:
                    restore()
                native.assert_called_once()
                captured = records[0]["stages"][0]["target_speed_distribution"]
                if len(distribution) == 1 and distribution[0][0] == .9:
                    self.assertEqual(captured["probabilities"], [.9, .1])
                    self.assertFalse(captured["truncated"])
                else:
                    self.assertIsNone(captured)
                json.dumps(records, allow_nan=False)

    def test_tensor_is_sliced_before_transfer_and_each_action_is_fresh(self):
        tensor = Array([[[float(i), .2, 0] for i in range(10000)]])
        agent = SimpleNamespace(control_pid=Mock(return_value=(.1, .3, 0)), stuck_detector=0, force_move=0)
        def action():
            agent.control_pid(tensor, .2, tensor)
            return control()
        host = SimpleNamespace(get_action=action, agent_instance=agent)
        records = []
        restore = install_policy_diagnostics(host, "simlingo_simlingo", records.append)
        host.get_action()
        self.assertIn(("cpu", (64, 2)), tensor.events)
        self.assertEqual(len(records[0]["predictions"][0]["points"]), 64)
        self.assertEqual(records[0]["predictions"][0]["total_points"], 10000)
        self.assertTrue(records[0]["predictions"][0]["truncated"])
        # A native repeated action does not execute its PID again.
        agent.control_pid = lambda *args, **kwargs: (.1, .3, 0)
        host.get_action()
        self.assertEqual(records[1]["predictions"], [])
        self.assertEqual(records[1]["action_index"], 2)
        restore()
        self.assertEqual(agent.control_pid(None), (.1, .3, 0))  # Preserve later wrapper.

    def test_bad_prediction_inspection_cannot_skip_native_pid(self):
        class Broken:
            @property
            def shape(self):
                raise RuntimeError("unsupported array")
        native_pid = Mock(return_value=(.1, .2, 0, {"desired_speed": 2}))
        agent = SimpleNamespace(pidcontroller=SimpleNamespace(control_pid=native_pid))
        result = control()
        def action():
            agent.pidcontroller.control_pid(Broken(), [], 0, [0, 1])
            return result
        host = SimpleNamespace(get_action=action, agent_instance=agent)
        records = []
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        self.assertIs(host.get_action(), result)
        native_pid.assert_called_once()
        self.assertEqual(records[0]["stages"][0]["target_speed_mps"], 2)
        self.assertIn("unsupported array", records[0]["diagnostic_errors"][0])
        restore()

    def test_impromptu_retains_world_frame_and_prediction_time(self):
        agent = SimpleNamespace(_trajectory=[[50, 60], [52, 61]], _prediction_time=1.5)
        host = SimpleNamespace(agent_instance=agent, get_action=lambda: control())
        records = []
        restore = install_policy_diagnostics(host, "impromptu_vla", records.append)
        host.get_action()
        prediction = records[0]["predictions"][0]
        self.assertEqual(prediction["frame"], "carla_world")
        self.assertEqual(prediction["axes"], ["x", "y"])
        self.assertEqual(prediction["prediction_time_s"], 1.5)
        self.assertEqual(prediction["points"], [[50, 60], [52, 61]])
        restore()

    def test_alpamayo_tracks_an_older_world_plan_against_current_route_and_control(self):
        navigation = dict(status="approaching", progress_m=18., route_error_m=.6, heading_error_deg=-7.,
                          maneuver="RIGHT", distance_to_maneuver_m=14.)
        tracking = dict(prediction_frame=100, control_frame=104, plan_age_s=.2, target_forward_m=6.,
                        target_speed_mps=7.5, navigation_status="approaching",
                        target_right_m=-.4, requested_steer=-.08, status="tracking", navigation="Turn right in 16m")
        contract = {"last_carla_frame": 104}
        agent = SimpleNamespace(_trajectory=[[10., 25.], [15., 26.]], _prediction_time=5.,
                                navigation_diagnostics=dict(navigation),
                                latest_tracking=dict(tracking, path_ego_m=object()))
        request = control(steer=-.08)
        host = SimpleNamespace(agent_instance=agent, get_action=lambda: request, _pcla_input_contract=contract)
        records = []
        restore = install_policy_diagnostics(host, "alpamayo2_edge", records.append)
        try:
            self.assertIs(host.get_action(), request)
            contract["last_carla_frame"] = 105
            agent.navigation_diagnostics.update(status="off_route", distance_to_maneuver_m=None)
            agent.latest_tracking.update(requested_steer=.7)
            host.get_action()  # Previous tracking data must not appear as a new control.
            contract["last_carla_frame"] = 106
            agent.latest_tracking.update(control_frame=106, steering_mode="curvature", pursuit_steer=-.055)
            host.get_action()
            contract["last_carla_frame"] = 107
            agent.latest_tracking.update(control_frame=107, status="braking", target_speed_mps=.083,
                                         brake_reason="Target speed below 0.10 m/s")
            host.get_action()
            contract["last_carla_frame"] = 108
            agent.latest_tracking = agent._trajectory = None
            agent.navigation_diagnostics = {"status": "finished", "route_error_m": float("nan")}
            host.get_action()
        finally:
            restore()
        first, stale, curvature, braking, finished = records
        self.assertEqual(braking["stages"][0]["brake_reason"], "Target speed below 0.10 m/s")
        self.assertEqual(curvature["stages"][0]["steering_mode"], "curvature")
        self.assertEqual(curvature["stages"][0]["pursuit_steer"], -.055)
        self.assertEqual(first["navigation"], navigation)
        self.assertEqual(first["stages"], [dict(stage="trajectory_tracking", **tracking)])
        self.assertIsInstance(first["stages"][0]["control_frame"], int)
        self.assertEqual(first["requested_control"]["steer"], -.08)
        self.assertEqual(first["predictions"][0]["frame"], "carla_world")
        self.assertEqual(first["predictions"][0]["points"], [[10., 25.], [15., 26.]])
        self.assertEqual(stale["navigation"]["status"], "off_route")
        self.assertIsNone(stale["navigation"]["distance_to_maneuver_m"])
        self.assertEqual(stale["stages"], [])
        self.assertEqual(finished["navigation"]["status"], "finished")
        self.assertIsNone(finished["navigation"]["route_error_m"])
        self.assertEqual(finished["predictions"], [])
        self.assertEqual(finished["stages"], [])
        json.dumps(records, allow_nan=False)

    def test_lmdrive_records_navigation_during_reuse_without_repeating_model_output(self):
        shared = control(steer=.16)
        tick = Mock(side_effect=[dict(next_command=2, target_point=[1, -4]),
                                 dict(next_command=4, target_point=[0, -5]), {}])
        metadata = dict(angle=.1, aim=(.5, 2), speed=.05, desired_speed=2.,
                        raw_desired_speed=.02, speed_boost_applied=True, controller_mode="pcla")
        pid = Mock(return_value=(.2, .4, 0, metadata))
        agent = SimpleNamespace(tick=tick, control_pid=pid, curr_instruction="Turn right")
        contract = {"last_carla_frame": 100}

        def action():
            agent.tick()
            if contract["last_carla_frame"] == 100:
                agent.control_pid(waypoints=Array([[.25, -1], [.75, -3]]), velocity=.05)
            return shared if contract["last_carla_frame"] < 102 else control(steer=.16)

        records = []
        host = SimpleNamespace(agent_instance=agent, get_action=action, _pcla_input_contract=contract)
        restore = install_policy_diagnostics(host, "lmdrive_llama", records.append)
        try:
            for frame in (100, 101, 102):
                contract["last_carla_frame"] = frame
                if frame < 102:
                    self.assertIs(host.get_action(), shared)
                else:
                    self.assertIsNot(host.get_action(), shared)
        finally:
            restore()
        first, held, equal_but_new = records
        self.assertEqual(first["navigation"]["instruction_input"], "Turn right")
        self.assertEqual(first["navigation"]["target_point_native"], [1, -4])
        self.assertEqual(first["predictions"][0]["axes"], ["right", "backward"])
        self.assertEqual(first["predictions"][0]["points"], [[.25, -1], [.75, -3]])
        stage = first["stages"][0]
        self.assertEqual(stage["aim_axes"], ["right", "forward"])
        self.assertEqual(stage["raw_target_speed_mps"], .02)
        self.assertTrue(stage["speed_boost_applied"])
        self.assertEqual(stage["controller_mode"], "pcla")
        self.assertEqual(stage["output"]["steer"], .2)
        self.assertEqual(first["requested_control"]["steer"], .16)
        self.assertEqual(held["navigation"]["command_next"], 4)
        self.assertNotIn("instruction_input", held["navigation"])
        self.assertEqual(held["predictions"], [])
        self.assertEqual(held["stages"], [])
        self.assertTrue(held["reused_previous_control"])
        self.assertEqual(held["control_prediction_frame"], 100)
        self.assertFalse(equal_but_new["reused_previous_control"])
        self.assertIsNone(equal_but_new["control_prediction_frame"])
        self.assertIs(agent.tick, tick)
        self.assertIs(agent.control_pid, pid)
        pid.assert_called_once()
        json.dumps(records, allow_nan=False)

    def test_minddrive_pid_metadata_retains_native_units_and_speed_error(self):
        metadata = dict(desired_speed=4., speed=1.5, delta=.25,
                        angle=.2, angle_target=-.3, angle_final=.2, angle_last=.1,
                        aim=(.5, 3.5), target=(-2., 8.))
        native_result = (.4, .75, 0., metadata)
        native_pid = Mock(return_value=native_result)
        agent = SimpleNamespace(pidcontroller=SimpleNamespace(control_pid=native_pid))
        result = control()
        def action():
            self.assertIs(agent.pidcontroller.control_pid([[0, 1], [.5, 2]],
                          [[0, 2], [0, 4]], 1.5, [-2., 8.]), native_result)
            return result
        host = SimpleNamespace(get_action=action, agent_instance=agent)
        records = []
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        try:
            self.assertIs(host.get_action(), result)
        finally:
            restore()
        stage = records[0]["stages"][0]
        self.assertEqual(stage["native_angle_units"], "signed degrees / 90")
        self.assertEqual(stage["native_angles"], dict(angle=.2, angle_target=-.3,
                                                    angle_final=.2, angle_last=.1))
        self.assertEqual(stage["input_speed_mps"], 1.5)
        self.assertEqual(stage["target_speed_mps"], 4.)
        self.assertEqual(stage["clipped_speed_error_mps"], .25)
        self.assertEqual(stage["aim_native"], [.5, 3.5])
        self.assertEqual(stage["aim_axes"], ["right", "forward"])
        self.assertEqual(stage["target_native"], [-2., 8.])
        native_pid.assert_called_once()

    def test_restore_removes_instance_shadow_of_class_methods(self):
        class Agent:
            def control_pid(self, *args):
                return .1, .2, 0
        class Host:
            agent_instance = Agent()
            def get_action(self):
                self.agent_instance.control_pid([], 0, [])
                return control()
        host = Host()
        restore = install_policy_diagnostics(host, "simlingo_simlingo", lambda event: None)
        host.get_action()
        self.assertIn("control_pid", vars(host.agent_instance))
        restore()
        self.assertNotIn("get_action", vars(host))
        self.assertNotIn("control_pid", vars(host.agent_instance))

    def test_minddrive_navigation_is_fresh_and_missing_near_command_is_explicit(self):
        native_pid = Mock(return_value=(.4, .75, 0.))
        agent = SimpleNamespace(pidcontroller=SimpleNamespace(control_pid=native_pid),
                                pid_metadata=dict(command=1, command_near_xy=[5., -4.]))
        action_count = 0
        failure = RuntimeError("failed after PID")
        def action():
            nonlocal action_count
            action_count += 1
            if action_count != 2:  # Native repeated control skips inference/PID.
                agent.pidcontroller.control_pid([[0, 1], [.5, 2]],
                                                [[0, 2], [0, 4]], 1.5, [2., 8.])
                if action_count == 3:
                    raise failure  # Previous metadata must not be reused either.
                agent.pid_metadata = dict(command=2, command_near_xy=[20., -3.])
            return control()
        host = SimpleNamespace(get_action=action, agent_instance=agent)
        records = []
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        try:
            host.get_action()
            host.get_action()
            with self.assertRaises(RuntimeError) as raised:
                host.get_action()
            self.assertIs(raised.exception, failure)
        finally:
            restore()
        navigation = records[0]["navigation"]
        self.assertEqual(navigation["command_encoding"], "CARLA RoadOption value")
        self.assertEqual(navigation["command_curr"], 2)
        self.assertIsNone(navigation["command_near"])
        self.assertEqual(navigation["command_near_status"], "unavailable_in_native_pid_metadata")
        self.assertEqual(navigation["command_near_xy_native"], [20., -3.])
        self.assertEqual(navigation["command_near_xy_axes"], ["native planner dx", "negative native planner dy"])
        self.assertNotIn("navigation", records[1])
        self.assertNotIn("navigation", records[2])

    def test_pose_evidence_survives_later_policy_failure_without_replaying_stale_observation(self):
        agent = SimpleNamespace(step=-1)
        audit = dict(mode="gnss_lidar_origin", status="installed", corrected_calls=0, failed_calls=0)
        count = 0
        failure = RuntimeError("model failed after preprocessing")
        def tick():
            agent.step += 1
            return dict(pos=[10., 20.], gps=[1., 2.], command_curr=4, command_near=2,
                        command_near_xy=[11., 20.], compass=0.)
        agent.tick = tick
        def action():
            nonlocal count
            count += 1
            if count != 2:
                agent.tick()
            if count == 1:
                audit.update(status="corrected", corrected_calls=1, last_observation=dict(
                    agent_step=agent.step, native_lidar_translation=[1., 2., 3.],
                    corrected_lidar_translation=[2.4, 2., 3.], world_correction_xyz_m=[1.4, 0., 0.]))
                raise failure
            return control()
        host = SimpleNamespace(agent_instance=agent, get_action=action,
                               _pcla_input_contract={"minddrive_pose": audit})
        records = []
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        try:
            with self.assertRaises(RuntimeError) as raised:
                host.get_action()
            self.assertIs(raised.exception, failure)
            host.get_action()  # No tick; the previous correction is not fresh.
            host.get_action()  # New tick, but no new pipeline correction.
        finally:
            restore()
        self.assertTrue(records[0]["model_pose"]["observation_current"])
        self.assertEqual(records[0]["model_pose"]["world_correction_xyz_m"], [1.4, 0., 0.])
        for record in records[1:]:
            self.assertFalse(record["model_pose"]["observation_current"])
            self.assertNotIn("world_correction_xyz_m", record["model_pose"])
        self.assertEqual(audit["last_observation"]["native_lidar_translation"], [1., 2., 3.])

    def test_minddrive_tick_copies_fresh_navigation_and_plans_once_without_rpc(self):
        def route_point(index, command=4):
            transform = SimpleNamespace(location=SimpleNamespace(x=index, y=2., z=3.),
                                        rotation=SimpleNamespace(yaw=8.))
            return transform, SimpleNamespace(value=command)
        tick_result = dict(gps=[42.1, 2.1], pos=[100., 200.], compass=1.7,
                           command_curr=2, command_near=4, command_near_xy=[110., 208.])
        original_tick = Mock(return_value=tick_result)
        planner = SimpleNamespace(route=deque([([105., 201.], SimpleNamespace(value=2)),
                                                ([110., 208.], SimpleNamespace(value=4))]),
                                  min_distance=4., max_distance=50.)
        agent = SimpleNamespace(tick=original_tick, _route_planner=planner,
                                dense_global_plan_world_coord=[route_point(i) for i in range(1200)],
                                _global_plan_world_coord=[route_point(i, 2) for i in range(300)])
        result = control()
        invoke_tick = True
        def action():
            if invoke_tick:
                self.assertIs(agent.tick("unaltered batch"), tick_result)
            return result
        host = SimpleNamespace(get_action=action, agent_instance=agent,
                               world=Mock(side_effect=AssertionError("no RPC")))
        records = []
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        self.assertIs(host.get_action(), result)
        original_tick.assert_called_once_with("unaltered batch")
        navigation = records[0]["navigation"]
        self.assertEqual(navigation["command_curr"], 2)
        self.assertEqual(navigation["command_near"], 4)
        self.assertEqual(navigation["position_native_xy_m"], [100., 200.])
        self.assertEqual(navigation["position_frame"], "native_gnss_planner")
        self.assertEqual(navigation["planner_after_tick"]["nodes"][0]["command"], 2)
        self.assertEqual(len(planner.route), 2)
        snapshot = records[0]["route_plan_snapshot"]
        self.assertEqual(snapshot["dense"]["total_points"], 1200)
        self.assertEqual(len(snapshot["dense"]["points"]), 1024)
        self.assertTrue(snapshot["dense"]["truncated"])
        self.assertEqual(len(snapshot["downsampled"]["points"]), 256)
        self.assertTrue(snapshot["downsampled"]["truncated"])
        tick_result["pos"][0] = 999.
        planner.route[0][0][0] = 999.
        agent.dense_global_plan_world_coord[0][0].location.x = 999.
        self.assertEqual(navigation["position_native_xy_m"][0], 100.)
        self.assertEqual(navigation["planner_after_tick"]["nodes"][0]["native_xy_m"][0], 105.)
        self.assertEqual(snapshot["dense"]["points"][0]["x"], 0.)
        host.get_action()
        self.assertNotIn("route_plan_snapshot", records[1])
        self.assertEqual(records[1]["navigation"]["position_native_xy_m"][0], 999.)
        invoke_tick = False
        host.get_action()
        self.assertNotIn("navigation", records[2])
        self.assertNotIn("route_plan_snapshot", records[2])
        json.dumps(records, allow_nan=False)
        host.world.assert_not_called()
        restore()
        self.assertIs(agent.tick, original_tick)

    def test_minddrive_tick_inspection_failure_preserves_return_and_native_exception(self):
        class BrokenCoordinate:
            def __len__(self):
                raise RuntimeError("diagnostic coordinate failed")
        tick_result = dict(pos=BrokenCoordinate())
        original_tick = Mock(return_value=tick_result)
        agent = SimpleNamespace(tick=original_tick)
        host = SimpleNamespace(agent_instance=agent, get_action=lambda: agent.tick())
        records = []
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        try:
            self.assertIs(host.get_action(), tick_result)
            self.assertIn("diagnostic coordinate failed", records[0]["diagnostic_errors"][0])
            error = RuntimeError("native tick failure")
            original_tick.side_effect = error
            with self.assertRaises(RuntimeError) as raised:
                host.get_action()
            self.assertIs(raised.exception, error)
            self.assertNotIn("navigation", records[1])
        finally:
            restore()


_NATIVE_ROOTS = [Path(value) for value in (os.environ.get("PCLA_HOME"),
                                         "D:/git/PCLA", "/mnt/d/git/PCLA") if value]
_LMDRIVE_AGENT = next(
    (root / "pcla_agents/lmdrive/lmdriver_agent.py" for root in _NATIVE_ROOTS
     if (root / "pcla_agents/lmdrive/lmdriver_agent.py").is_file()),
    Path("missing-native-lmdrive-agent"),
)
_MINDDRIVE_PID = next(
    (root / "pcla_agents/minddrive/team_code/pid_controller_de.py" for root in _NATIVE_ROOTS
     if (root / "pcla_agents/minddrive/team_code/pid_controller_de.py").is_file()),
    Path("missing-native-minddrive-pid"),
)
_TFV6_UTILS = next(
    (root / "pcla_agents/transfuserv6/lead/data_loader/carla_dataset_utils.py" for root in _NATIVE_ROOTS
     if (root / "pcla_agents/transfuserv6/lead/data_loader/carla_dataset_utils.py").is_file()),
    Path("missing-native-tfv6-utils"),
)


def _load_native_definitions(path, namespace, names, owner=None):
    """Exercise installed CPU control code without importing a GPU model stack."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    if owner:
        tree = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == owner)
    definitions = [n for n in tree.body if isinstance(n, (ast.ClassDef, ast.FunctionDef)) and n.name in names]
    for node in definitions:
        node.decorator_list = []
    exec(compile(ast.Module(body=definitions, type_ignores=[]), str(path), "exec"), namespace)


@unittest.skipUnless(_LMDRIVE_AGENT.is_file() and importlib.util.find_spec("numpy"),
                     "Installed LMDrive source and NumPy are needed")
class InstalledLMDriveDiagnosticsTests(unittest.TestCase):
    def test_native_run_step_reflects_forward_axis_scales_steering_and_holds_odd_frames(self):
        import numpy as np
        from scenic_integration.agent_compat import configure_agent

        # Replace only the model, sensors, display and tensor transport. The
        # installed run_step, both PIDs and their config determine the actions.
        torch = Mock()
        torch.cuda.amp.autocast.return_value = nullcontext()
        namespace = dict(np=np, deque=deque, torch=torch, carla=SimpleNamespace(VehicleControl=control),
                         cv2=Mock(), Image=Mock(), SAVE_PATH=None)
        _load_native_definitions(_LMDRIVE_AGENT, namespace, ("run_step", "control_pid"), "LMDriveAgent")
        _load_native_definitions(_LMDRIVE_AGENT.parent / "pid_controller.py", namespace, ("PIDController",))
        _load_native_definitions(_LMDRIVE_AGENT.parent / "lmdriver_config_llava.py", namespace, ("GlobalConfig",))
        config = namespace["GlobalConfig"]()
        pid = namespace["PIDController"]
        image = np.zeros((1, 1, 3), dtype=np.uint8)
        tick = dict(speed=np.float64(1.), next_command=2, target_point=[1., -10.], lidar=None, num_points=0,
                    rgb_front=image, rgb_left=image, rgb_right=image, rgb_rear=image)
        planner = SimpleNamespace(command2instruct=Mock(return_value="Turn right"), command2mislead=Mock(return_value=""),
                                  pos2notice=Mock(return_value=""), traffic_notice=Mock(return_value=""))
        agent = SimpleNamespace(initialized=True, step=18, tick=Mock(return_value=tick), config=config,
                                turn_controller=pid(config.turn_KP, config.turn_KI, config.turn_KD, config.turn_n),
                                speed_controller=pid(config.speed_KP, config.speed_KI, config.speed_KD, config.speed_n),
                                _instruction_planner=planner, _route_planner=SimpleNamespace(route=[]),
                                curr_instruction="", remaining_misleading_frames=0, agent_use_notice=False,
                                rgb_front_transform=Mock(), rgb_center_transform=Mock(), rgb_right_transform=Mock(),
                                rgb_left_transform=Mock(), _hic=Mock(), net=Mock(), update_and_collect=Mock(),
                                softmax=Mock(return_value=[[1., 0.]]), _record_diagnostics=Mock())
        agent.control_pid = lambda *args: namespace["control_pid"](agent, *args)
        agent.run_step = namespace["run_step"]
        agent._init = Mock()
        agent.active_misleading_instruction = False
        render = agent._hic.run_interface
        configure_agent(agent, "lmdrive_llava")

        def model_output(sign):
            values = np.array([[sign * .2 * i, -i] for i in range(1, 6)])
            tensor = Mock(shape=values.shape)
            tensor.view.return_value = tensor
            tensor.size.return_value = 5
            tensor.data.cpu.return_value.numpy.return_value = values
            tensor.detach.return_value = values
            tensor.__getitem__ = Mock(side_effect=values.__getitem__)
            return [tensor], None

        agent.net.side_effect = [model_output(1), model_output(-1)]
        contract = {}
        host = SimpleNamespace(agent_instance=agent, _pcla_input_contract=contract,
                               get_action=lambda: namespace["run_step"](agent, {}, agent.step * .05))
        records, controls = [], []
        restore = install_policy_diagnostics(host, "lmdrive_llava", records.append)
        try:
            for frame in range(119, 123):
                contract["last_carla_frame"] = frame
                controls.append(host.get_action())
        finally:
            restore()
        self.assertEqual(controls[0].brake, 1.)
        self.assertIsNone(records[0]["control_prediction_frame"])
        self.assertIs(controls[1], controls[2])
        self.assertEqual(records[2]["control_prediction_frame"], 120)
        self.assertEqual(agent.net.call_count, 2)
        self.assertEqual(render.call_count, 2)
        for call, cmd in zip(render.call_args_list, (controls[1], controls[3])):
            self.assertEqual(call.args[0]["meta_control"],
                             f"Throttle: {cmd.throttle:.2f}. Steer: {cmd.steer:.2f}. Brake: {cmd.brake:.2f}")
        for sign, index in ((1, 1), (-1, 3)):
            record = records[index]
            self.assertEqual(record["diagnostic_errors"], [])
            self.assertEqual(record["predictions"][0]["points"][0], [sign * .2, -1.])
            stage = record["stages"][0]
            self.assertAlmostEqual(stage["aim_native"][0], sign * .3)
            self.assertAlmostEqual(stage["aim_native"][1], 1.5)
            self.assertGreater(sign * controls[index].steer, 0.)
            terms = stage["steer_terms_before_clip"]
            self.assertEqual(terms["window_samples"], config.turn_n)
            self.assertAlmostEqual(sum(terms[key] for key in ("proportional", "integral", "derivative")),
                                   stage["output"]["steer"])
            self.assertAlmostEqual(controls[index].steer, .8 * stage["output"]["steer"])


@unittest.skipUnless(_TFV6_UTILS.is_file() and importlib.util.find_spec("numpy"),
                     "Installed TFv6 source and NumPy are needed")
class InstalledTFv6DiagnosticsTests(unittest.TestCase):
    def test_actual_native_command_encoder_and_target_input_shapes_are_observed(self):
        import numpy as np
        tree = ast.parse(_TFV6_UTILS.read_text(encoding="utf-8"))
        node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "command_to_one_hot")
        node.decorator_list = []
        node.returns = None
        for argument in node.args.args:
            argument.annotation = None
        namespace = {"np": np}
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(_TFV6_UTILS), "exec"), namespace)
        encode = namespace["command_to_one_hot"]
        result = control()
        data = {}
        original = Mock(return_value=result)
        inference = SimpleNamespace(forward=original)
        host = SimpleNamespace(agent_instance=SimpleNamespace(closed_loop_inference=inference),
                               get_action=lambda: inference.forward(data=data))
        records = []
        restore = install_policy_diagnostics(host, "tfv6_visiononly", records.append)
        try:
            for value in (1, 2, 3, 4, 5, 6, -1, 0, 7):
                data["command"] = encode(value).astype(np.float32).reshape(1, 6)
                data["target_point"] = np.asarray([[5., -2.]], dtype=np.float32)
                self.assertIs(host.get_action(), result)
                self.assertIs(original.call_args.kwargs["data"], data)
        finally:
            restore()
        self.assertEqual([record["navigation"]["command_curr"] for record in records],
                         [1, 2, 3, 4, 5, 6, 4, 4, 4])
        self.assertTrue(all(record["navigation"]["target_point_native"] == [5., -2.] for record in records))
        self.assertEqual(original.call_count, 9)
        json.dumps(records, allow_nan=False)


@unittest.skipUnless(_MINDDRIVE_PID.is_file() and importlib.util.find_spec("numpy"),
                     "Installed MindDrive source and NumPy are needed")
class InstalledMindDriveDiagnosticsTests(unittest.TestCase):
    def test_native_road_options_select_the_training_path_heads(self):
        import warnings
        import numpy as np
        root = _MINDDRIVE_PID.parent.parent
        detector = root / "mmcv/models/detectors/minddrive.py"
        training = root / "mmcv/datasets/pipelines/transforms_3d.py"
        if not detector.is_file() or not training.is_file():
            self.skipTest("MindDrive model and training mappings are needed")

        def mapping(path, name):
            # Python 3.12 warns on an unrelated regex in the training pipeline.
            with warnings.catch_warnings():
                warnings.filterwarnings("ignore", message="invalid escape sequence", category=SyntaxWarning)
                tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            return next(ast.literal_eval(node.value) for node in ast.walk(tree)
                        if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == name)

        road_tokens = mapping(detector, "PATH_MAPPING")
        path_heads = mapping(detector, "self.PA_MAPPING")
        training_heads = mapping(training, "self.PATH_MAPPING")
        namespace = dict(np=np)
        _load_native_definitions(root / "minddrive_agent.py", namespace, ("command2hot",))
        encode_road = namespace["command2hot"]
        _load_native_definitions(detector, namespace, ("command2hot",), "Minddrive")
        for command, token in enumerate(("<turn_left>", "<turn_right>", "<straight>", "<lanefollow>",
                                         "<change_lane_left>", "<change_lane_right>"), start=1):
            # RoadOption and path-head indices follow different orders.
            decoded = road_tokens[int(np.argmax(encode_road(command)))]
            self.assertEqual(decoded, token)
            selected = namespace["command2hot"](None, path_heads[decoded])
            np.testing.assert_array_equal(selected, np.eye(6)[training_heads[token]])

    def test_native_turn_encoders_and_path_sign_with_opposing_navigation_and_speed_targets(self):
        import numpy as np
        namespace = dict(np=np, deque=deque)
        _load_native_definitions(_MINDDRIVE_PID, namespace, ("PID", "PIDController"))
        _load_native_definitions(_MINDDRIVE_PID.parent.parent / "minddrive_agent.py", namespace,
                                 ("command2nohot", "command2hot"))
        for sign, command in ((-1, 1), (1, 2)):
            self.assertEqual(namespace["command2nohot"](command), command - 1)
            np.testing.assert_array_equal(namespace["command2hot"](command), np.eye(6)[command - 1])
            path = np.array([[sign * .2 * i, i] for i in range(1, 7)])
            speed = path * [-1., 1.]
            target = np.array([-sign * 3., 8.])
            pid = namespace["PIDController"]()
            steer, throttle, brake, metadata = pid.control_pid(path, speed, 1., target)
            self.assertGreater(sign * steer, 0.)
            self.assertLess(sign * metadata["angle_target"], 0.)
            self.assertEqual(metadata["angle_final"], metadata["angle"])
            self.assertAlmostEqual(metadata["desired_speed"], 2 * np.hypot(.2, 1.))
            self.assertGreater(throttle, 0.)
            self.assertFalse(brake)

    def test_native_minddrive_pid_memory_can_oppose_a_small_rightward_aim(self):
        import numpy as np
        namespace = dict(np=np, deque=deque)
        _load_native_definitions(_MINDDRIVE_PID, namespace, ("PID", "PIDController"))
        pid = namespace["PIDController"]()
        speed = np.array([[0., 1.], [0., 2.]])
        target = np.array([0., 8.])
        left = np.array([[-.3 * i, i] for i in range(1, 7)])
        right = np.array([[.01 * i, i] for i in range(1, 7)])
        for _ in range(40):
            pid.control_pid(left, speed, 1., target)

        def action():
            steer, throttle, brake, _ = pid.control_pid(right, speed, 1., target)
            return control(steer=steer, throttle=throttle, brake=brake)

        records = []
        host = SimpleNamespace(get_action=action, agent_instance=SimpleNamespace(pidcontroller=pid))
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        try:
            host.get_action()
            request = host.get_action()
        finally:
            restore()
        stage = records[-1]["stages"][0]
        terms = stage["steer_terms_before_clip"]
        self.assertGreater(stage["aim_native"][0], 0.)
        self.assertGreater(terms["proportional"], 0.)
        self.assertLess(terms["integral"], -terms["proportional"])
        self.assertAlmostEqual(terms["derivative"], 0.)
        self.assertLess(request.steer, 0.)
        self.assertAlmostEqual(terms["proportional"] + terms["integral"], request.steer)

    def test_actual_native_tick_and_planner_keep_current_and_near_commands_distinct(self):
        import math
        import numpy as np
        root = _MINDDRIVE_PID.parent.parent
        namespace = dict(np=np, math=math, EARTH_RADIUS_EQUA=6378137.,
                         cv2=SimpleNamespace(IMWRITE_JPEG_QUALITY=1, IMREAD_COLOR=1,
                                             imencode=lambda ext, img, opts: (True, img),
                                             imdecode=lambda img, mode: img))

        def method(path, cls_name, method_name):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == cls_name)
            node = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == method_name)
            exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
            return namespace[method_name]

        tick = method(root / "minddrive_agent.py", "MinddriveAgent", "tick")
        gps_to_location = method(root / "minddrive_agent.py", "MinddriveAgent", "gps_to_location")
        run_step = method(root / "team_code/planner.py", "RoutePlanner", "run_step")
        lane, right = SimpleNamespace(value=4), SimpleNamespace(value=2)
        planner = SimpleNamespace(route=deque([(np.array([-10., 0.]), lane),
                                               (np.array([3., 0.]), right),
                                               (np.array([10., 10.]), lane)]),
                                  min_distance=4., max_distance=50.,
                                  debug=SimpleNamespace(clear=lambda: None, dot=lambda *a: None,
                                                        show=lambda: None))
        planner.run_step = lambda pos: run_step(planner, pos)
        agent = SimpleNamespace(step=-1, lat_ref=42., lon_ref=2., _route_planner=planner,
                                _gnss_guard=SimpleNamespace(calibrated=True, apply=lambda gps: gps))
        agent.gps_to_location = lambda gps: gps_to_location(agent, gps)
        batches = {cam: (7, np.zeros((2, 3, 4), dtype=np.uint8)) for cam in
                   ("CAM_FRONT", "CAM_FRONT_LEFT", "CAM_FRONT_RIGHT", "CAM_BACK", "CAM_BACK_LEFT", "CAM_BACK_RIGHT")}
        batches.update(GPS=(7, np.array([42., 2., 0.])),
                       IMU=(7, np.array([0., 0., 9.81, 0., 0., 0., np.pi / 2])),
                       SPEED=(7, {"speed": .5}))
        returned = []
        def native_tick(data):
            result = tick(agent, data)
            returned.append(result)
            return result
        agent.tick = native_tick
        result = control()
        def action():
            observed = agent.tick(batches)
            self.assertIs(observed, returned[-1])
            return result
        host = SimpleNamespace(agent_instance=agent, get_action=action)
        records = []
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        try:
            self.assertIs(host.get_action(), result)
        finally:
            restore()
        self.assertEqual(agent.step, 0)
        self.assertEqual(len(planner.route), 2)
        self.assertEqual(returned[0]["command_curr"], 2)
        self.assertEqual(returned[0]["command_near"], 4)
        navigation = records[0]["navigation"]
        self.assertEqual(navigation["command_curr"], 2)
        self.assertEqual(navigation["command_near"], 4)
        self.assertEqual(navigation["command_near_native_xy_m"], [10., 10.])
        self.assertEqual(navigation["planner_after_tick"]["nodes"][0]["native_xy_m"], [3., 0.])
        self.assertIs(agent.tick, native_tick)

    def test_actual_native_pid_path_speed_and_steering_are_observed_unchanged(self):
        import numpy as np
        tree = ast.parse(_MINDDRIVE_PID.read_text(encoding="utf-8"))
        cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "PIDController")
        method = next(node for node in cls.body if isinstance(node, ast.FunctionDef) and node.name == "control_pid")
        namespace = {"np": np}
        exec(compile(ast.Module(body=[method], type_ignores=[]), str(_MINDDRIVE_PID), "exec"), namespace)
        pid = SimpleNamespace(aim_dist=4, turn_controller=SimpleNamespace(step=lambda angle: angle),
                              speed_controller=SimpleNamespace(step=lambda delta: delta), brake_speed=.1,
                              brake_ratio=1.1, clip_delta=.25, max_throttle=.75)
        native = namespace["control_pid"]
        pid.control_pid = lambda *args: native(pid, *args)
        path = np.array([[.5, 2], [1, 4], [1.2, 6], [1.5, 8]])
        waypoints = np.array([[.1, 1], [.2, 2], [.3, 3], [.4, 4]])
        target = np.array([0, 20])
        expected = pid.control_pid(path, waypoints, 1.0, target)
        agent = SimpleNamespace(pidcontroller=pid)
        outputs = []
        def action():
            result = pid.control_pid(path, waypoints, 1.0, target)
            outputs.append(result)
            return control(throttle=result[1], brake=result[2], steer=result[0])
        host = SimpleNamespace(get_action=action, agent_instance=agent)
        records = []
        restore = install_policy_diagnostics(host, "minddrive_3b", records.append)
        try:
            host.get_action()
        finally:
            restore()
        self.assertEqual(outputs[0], expected)
        self.assertEqual(records[0]["predictions"][0]["points"], path.tolist())
        self.assertEqual(records[0]["predictions"][0]["axes"], ["right", "forward"])
        self.assertEqual(records[0]["stages"][0]["target_speed_mps"], expected[3]["desired_speed"])
        stage = records[0]["stages"][0]
        self.assertEqual(stage["native_angle_units"], "signed degrees / 90")
        self.assertEqual(stage["input_speed_mps"], expected[3]["speed"])
        self.assertEqual(stage["clipped_speed_error_mps"], expected[3]["delta"])
        self.assertEqual(stage["native_angles"]["angle_last"], expected[3]["angle_last"])
        self.assertEqual(stage["native_angles"]["angle_target"], 0.)
        self.assertEqual(stage["native_angles"]["angle_final"], expected[3]["angle"])
        self.assertGreater(stage["native_angles"]["angle_final"], 0.)
        np.testing.assert_array_equal(path, [[.5, 2], [1, 4], [1.2, 6], [1.5, 8]])


if __name__ == "__main__":
    unittest.main()
