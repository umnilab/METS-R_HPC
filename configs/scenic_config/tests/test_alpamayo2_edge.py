"""Drive the PCLA adapter against the real HTTP codec with a CPU test backend."""
import json
import math
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch

import numpy as np

from demo.scenic_dashboard.serve_alpamayo2_edge import AlpamayoServer
from scenic_integration import alpamayo2_edge as edge
from scenic_integration import controllers


def transform(x=0., y=0., yaw=0.):
    pose = np.eye(4)
    pose[:2, 3] = (x, y)
    c, s = math.cos(math.radians(yaw)), math.sin(math.radians(yaw))
    pose[:2, :2] = ((c, -s), (s, c))
    return NS(location=NS(x=x, y=y, z=0.), get_matrix=lambda: pose,
              get_forward_vector=lambda: NS(x=c, y=s))


class HostTests(unittest.TestCase):
    def test_builtin_host_uses_pcla_sensors_clock_and_scoped_settings(self):
        class Host:
            def __init__(self, selector, actor, route, client):
                self.world = client.get_world()
                self.setup_agent(selector)

        world = Mock()
        world.get_settings.return_value = NS(synchronous_mode=True, fixed_delta_seconds=.05)
        clock, interface = Mock(), Mock()
        stubs = {"carla": Mock(), "leaderboard_codes.sensor_interface": NS(SensorInterface=interface),
                 "leaderboard_codes.timer": NS(GameTime=clock)}
        restore = edge.install_settings({"max_speed_mps": 7})
        self.addCleanup(restore)
        with patch.dict(sys.modules, stubs), patch.object(controllers, "_install_policy_inputs") as inputs:
            host = controllers._construct_pcla(Host, "alpamayo2_edge", object(), "route.xml",
                                               NS(get_world=lambda: world))
        inputs.assert_called_once_with(host, host._pcla_input_contract, timestep_s=.05)
        clock.restart.assert_called_once_with()
        self.assertEqual(len(host.agent_instance.sensors()), 6)
        self.assertEqual(host.agent_instance.settings["max_speed_mps"], 7)
        self.assertIs(host.agent_instance.sensor_interface, interface.return_value)
        self.assertEqual(host._pcla_input_contract["input_calibration"]["history_samples"], 20)


class AgentTests(unittest.TestCase):
    def setUp(self):
        self.backend = Mock(metadata={"seed": 43})
        self.backend.predict.return_value = {
            "trajectory": [[i * .5, i * .1, 0.] for i in range(1, 65)],
            "reasoning": "Follow the bend.",
        }
        server = AlpamayoServer(("127.0.0.1", 0), self.backend)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.settings = {"endpoint": f"http://127.0.0.1:{server.server_port}/v1", "max_speed_mps": 3.}
        self.frame = 0
        self.vehicle = Mock()
        self.vehicle.get_physics_control.return_value = NS(wheels=[
            NS(position=NS(x=x, y=y, z=35.), radius=35.)
            for x in (-150., 125.) for y in (-80., 80.)
        ])
        self.clock = NS(get_frame=lambda: 120 + self.frame, get_time=lambda: self.frame * .05)
        self.sensors = Mock()
        self.pid = Mock()
        self.pid.return_value.run_step.return_value = NS(brake=0., steer=-.1, throttle=.2)
        self.agent = edge.AlpamayoAgent(self.settings, self.sensors, NS(VehicleControl=NS, Location=NS),
                                        self.clock, .05, pid_factory=self.pid)
        self.agent.set_global_plan([], [(transform(i), "LANEFOLLOW" if i < 40 else "LEFT") for i in range(80)])
        self.addCleanup(self.agent.destroy)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.audit = Path(directory.name) / "run_alpamayo2_edge.jsonl"
        self.agent.set_audit_path(self.audit)

    def tick(self, frame, *, stale=False, x=None, y=0., yaw=0.):
        self.frame = frame
        self.vehicle.get_transform.return_value = transform(frame * .25 if x is None else x, y, yaw)
        batch = {}
        for i, spec in enumerate(self.agent.sensors()):
            pixels = np.full((18, 32, 4), [i * 35, 0, frame * 4, 255], dtype=np.uint8)
            batch[spec["id"]] = (120 + frame, pixels)
        if stale:
            batch["CAM_FRONT"] = (119 + frame, pixels)
        self.sensors.get_data.return_value = batch
        return self.agent(vehicle=self.vehicle)

    def test_six_at_ten_hz_after_extended_history_uses_matching_text_and_rotations(self):
        self.settings.update(num_trajectory_samples=6, warmup_duration_s=2.2, inference_interval_s=.1)
        with self.assertRaisesRegex(RuntimeError, "updated"):
            edge.preflight(self.settings)
        self.backend.metadata.update(trajectory_sample_counts=[1, 6])
        self.assertEqual(edge.preflight(self.settings)["num_trajectory_samples"], 6)
        self.agent = edge.AlpamayoAgent(self.settings, self.sensors, NS(VehicleControl=NS),
                                       self.clock, .05, pid_factory=self.pid)
        self.agent.set_global_plan([], [(transform(i), "LANEFOLLOW") for i in range(80)])
        self.agent.set_audit_path(self.audit)
        self.addCleanup(self.agent.destroy)
        rotations = [np.eye(3).tolist()] * 64
        def candidate(y, text):
            return dict(trajectory=[[i * .5, y, 0.] for i in range(1, 65)],
                        rotations=rotations, reasoning=text)
        plans = [candidate(.5, "left")] + [candidate(-.5, "right")] * 5
        self.backend.predict.side_effect = [
            {"candidates": plans}, {"candidates": plans[::-1]}]
        for frame in range(44):
            self.assertEqual(self.tick(frame).brake, 1.)
        self.backend.predict.assert_not_called()
        for frame in range(44, 47):
            self.tick(frame)
        calls = self.backend.predict.call_args_list
        self.assertEqual([c.kwargs["num_trajectory_samples"] for c in calls], [6, 6])
        for i, call in enumerate(calls):
            front = call.args[0]["image_frames"][3:8, 0, 0, 0, 0]
            np.testing.assert_allclose(front, np.array([16, 96, 136, 168, 176]) + 8*i, atol=3)
        rows = [json.loads(line) for line in self.audit.read_text().splitlines()]
        self.assertEqual([r["selected_index"] for r in rows], [0, 5])
        self.assertEqual(rows[1]["rotations"], rotations)
        self.assertEqual(rows[1]["candidates"], plans[::-1])
        self.assertEqual(self.agent.latest_generated_text, "left")
        self.assertAlmostEqual(self.agent.latest_tracking["target_right_m"], -.5)

    def test_full_observation_control_and_cadence(self):
        self.backend.metadata["seed_schedule"] = "fixed"
        self.backend.predict.return_value["sample_seed"] = 43
        info = edge.preflight(self.settings)
        self.assertEqual(info["model"], edge.MODEL_ID)
        self.assertEqual(info["inference_metadata"], {"seed": 43, "seed_schedule": "fixed"})
        self.assertEqual([sensor["fov"] for sensor in self.agent.sensors()], [120, 30, 120, 120, 70, 70])
        for frame in range(40):
            self.assertEqual(self.tick(frame).brake, 1.)
        self.backend.predict.assert_not_called()
        self.assertEqual(self.tick(40).throttle, .2)
        self.assertEqual(self.agent.latest_generated_text, "Follow the bend.")
        sample, = self.backend.predict.call_args.args
        self.assertEqual(sample["nav_text"], ["Turn left in 30m"])
        np.testing.assert_allclose(sample["ego_history_xyz"][0, :, 0], np.arange(-19, 1) * .5)
        np.testing.assert_array_equal(sample["ego_history_rot"][0, -1], np.eye(3))
        # Red encodes the CARLA frame and blue the sensor index (± JPEG rounding).
        rgb = sample["image_frames"][:, 0, :, 0, 0]
        np.testing.assert_allclose(rgb[3:8, 0], [0, 80, 120, 152, 160], atol=3)
        np.testing.assert_allclose(rgb[0:3, 0], [80, 152, 160], atol=3)
        np.testing.assert_allclose(rgb[:, 2], np.repeat([70, 0, 105, 140, 175, 35], [3, 5, 3, 3, 3, 5]), atol=3)
        speed, bearing = self.pid.return_value.run_step.call_args.args
        self.assertAlmostEqual(speed, 3 * 3.6)
        self.assertAlmostEqual(bearing, math.atan2(-.8, 4))
        self.assertTrue(self.pid.return_value.run_step.call_args.kwargs["new_plan"])
        self.assertEqual(self.agent._trajectory[7], [12.5, -.8])
        self.assertEqual(self.agent.latest_tracking["path_ego_m"][7], [4., -.8])
        self.assertEqual(self.agent.latest_tracking["requested_steer"], -.1)
        self.assertEqual(self.agent.latest_tracking["control_frame"], 160)
        for frame in range(41, 50):
            self.tick(frame)
            self.assertFalse(self.pid.return_value.run_step.call_args.kwargs["new_plan"])
            tracking = self.agent.latest_tracking
            self.assertEqual(tracking["prediction_frame"], 160)
            self.assertAlmostEqual(tracking["plan_age_s"], (frame-40)*.05)
            self.assertAlmostEqual(tracking["target_forward_m"], 4.)
            self.assertAlmostEqual(tracking["target_right_m"], -.8 - (frame-40)*.05)
        self.assertEqual(self.backend.predict.call_count, 1)
        self.tick(50)
        self.assertTrue(self.pid.return_value.run_step.call_args.kwargs["new_plan"])
        self.vehicle.get_physics_control.assert_called_once_with()
        self.pid.assert_called_once()
        self.assertEqual(self.backend.predict.call_count, 2)
        self.assertEqual(self.sensors.get_data.call_count, 51)
        self.assertEqual(self.pid.return_value.run_step.call_count, 11)
        self.assertEqual(len(self.agent._history), 21)
        rows = [json.loads(row) for row in self.audit.read_text().splitlines()]
        self.assertEqual([row["carla_frame"] for row in rows], [160, 170])
        self.assertEqual([row["prediction_index"] for row in rows], [0, 1])
        self.assertEqual([row["sample_seed"] for row in rows], [43, 43])
        self.assertGreater(rows[0]["request_wall_s"], 0)
        self.assertNotIn("images", rows[0])
        self.assertEqual(len(rows[0]["world_waypoints"]), 64)
        self.assertEqual(rows[0]["actor_to_rig_m"], [-1.5, 0., 0.])
        self.assertEqual(rows[0]["rig_world_xyz"], [8.5, 0., 0.])
        self.assertEqual(rows[0]["navigation_diagnostics"]["status"], "approaching")
        self.agent.destroy()
        self.assertFalse(self.agent._history)
        with self.assertRaisesRegex(RuntimeError, "closed"):
            self.tick(51)

    def test_no_plan_reuse_on_invalid_server_output(self):
        for frame in range(50):
            self.tick(frame)
        self.backend.predict.return_value = {"trajectory": [[0, 0, 0]] * 63}
        with self.assertRaisesRegex(RuntimeError, "64 finite"):
            self.tick(50)
        self.assertIsNone(self.agent._trajectory)
        self.assertIsNone(self.agent.latest_tracking)
        self.assertEqual(self.vehicle.apply_control.call_args.args[0].brake, 1.)
        self.assertEqual(json.loads(self.audit.read_text().splitlines()[-1])["status"], "failed")

    def test_curvature_calibration_is_vehicle_specific_and_logged(self):
        self.agent.settings["steering_mode"] = "curvature"
        self.vehicle.type_id = "vehicle.mini.cooper_s_2021"
        for wheel in self.vehicle.get_physics_control.return_value.wheels:
            wheel.max_steer_angle = 70. if wheel.position.x > 0 else 0.
        for frame in range(41):
            self.tick(frame)
        self.vehicle.get_physics_control.assert_called_once_with()
        record = json.loads(self.audit.read_text())
        self.assertEqual(record["steering_mode"], "curvature")
        self.assertEqual(record["steering_geometry"]["steering_response"], .95)
        self.assertEqual(record["steering_geometry"]["wheelbase_m"], 2.75)
        self.assertLess(self.pid.return_value.run_step.call_args.kwargs["pursuit"], 0.)

    def test_missing_steering_limits_abort_curvature_mode(self):
        self.agent.settings["steering_mode"] = "curvature"
        with self.assertRaisesRegex(ValueError, "wheel steering limits"):
            self.tick(0)
        self.assertEqual(self.vehicle.apply_control.call_args.args[0].brake, 1.)

    def test_rolling_start_is_capped_and_never_overrides_a_model_stop(self):
        self.agent = edge.AlpamayoAgent({**self.settings, "warmup_speed_mps": 5}, self.sensors,
                                        NS(VehicleControl=NS, Location=NS), self.clock, .05, pid_factory=self.pid)
        self.addCleanup(self.agent.destroy)
        self.agent.set_global_plan([], [(transform(i), "LANEFOLLOW") for i in range(80)])
        self.backend.predict.return_value = {"trajectory": [[0, 0, 0]] * 64}
        for frame in range(40):
            self.assertEqual(self.tick(frame).throttle, .2)
        self.backend.predict.assert_not_called()
        self.assertEqual(self.pid.return_value.run_step.call_args.args[0], 3 * 3.6)
        self.assertEqual(self.agent.input_calibration["warmup_target_mps"], 3.)
        for frame in range(40, 52):
            self.assertEqual(self.tick(frame).brake, 1.)
        self.assertEqual(self.pid.return_value.run_step.call_count, 40)
        self.assertEqual(self.backend.predict.call_count, 2)

    def test_non_default_interval_samples_history_across_queries(self):
        self.agent = edge.AlpamayoAgent({**self.settings, "inference_interval_s": .3}, self.sensors,
                                        NS(VehicleControl=NS, Location=NS), self.clock, .05, pid_factory=self.pid)
        self.addCleanup(self.agent.destroy)
        self.agent.set_global_plan([], [(transform(i), "LANEFOLLOW") for i in range(80)])
        for frame in range(53):
            self.tick(frame)
        self.assertEqual(self.backend.predict.call_count, 3)
        self.assertEqual([c.kwargs["prediction_index"] for c in self.backend.predict.call_args_list], [0, 1, 2])
        sample, = self.backend.predict.call_args.args
        rgb = sample["image_frames"][:, 0, :, 0, 0]
        np.testing.assert_allclose(rgb[3:8, 0], [48, 128, 168, 200, 208], atol=3)
        np.testing.assert_allclose(rgb[:3, 0], [128, 200, 208], atol=3)

    def settled_agent(self, *, speed=3., turn=40):
        settings = dict(self.settings, warmup_speed_mps=speed, warmup_mode="settled",
                        inference_interval_s=.3)
        self.agent = edge.AlpamayoAgent(settings, self.sensors, NS(VehicleControl=NS),
                                       self.clock, .05, pid_factory=self.pid)
        self.addCleanup(self.agent.destroy)
        self.agent.set_global_plan([], [(transform(i), "LANEFOLLOW" if i < turn else "RIGHT")
                                        for i in range(80)])
        self.agent.set_audit_path(self.audit)

    def test_settled_start_uses_latest_real_history_and_rebases_cadence(self):
        self.settled_agent()
        self.backend.predict.return_value = {"trajectory": [[0., 0., 0.]] * 64}
        for i in range(50):
            self.tick(i, x=max(i - 10, 0) * .15)
        self.backend.predict.assert_not_called()
        for i in range(50, 57):
            self.assertEqual(self.tick(i, x=6.).brake, 1.)
        self.assertEqual(self.pid.return_value.run_step.call_count, 50)
        self.assertEqual(self.backend.predict.call_count, 2)
        for j, call in enumerate(self.backend.predict.call_args_list):
            self.assertEqual(call.kwargs["prediction_index"], j)
            rgb = call.args[0]["image_frames"][:, 0, :, 0, 0]
            np.testing.assert_allclose(rgb[3:8, 0], np.array([40, 120, 160, 192, 200]) + 24*j, atol=3)
            np.testing.assert_allclose(rgb[0:3, 0], np.array([120, 192, 200]) + 24*j, atol=3)
        first = self.backend.predict.call_args_list[0].args[0]
        np.testing.assert_allclose(first["ego_history_xyz"][0, :, 0], np.arange(-19, 1)*.3, atol=1e-6)
        rows = [json.loads(line) for line in self.audit.read_text().splitlines()]
        self.assertEqual([r["carla_frame"] for r in rows], [170, 176])
        self.assertEqual(rows[0]["handoff"]["reason"], "settled")
        self.assertEqual(rows[0]["handoff"]["warmup_s"], 2.5)

    def test_settled_start_releases_if_stopped_or_near_a_turn(self):
        for speed, turn, reason in ((0., 40, "speed_limit"), (3., 15, "route_limit")):
            with self.subTest(reason=reason):
                self.settled_agent(turn=turn)
                self.backend.predict.reset_mock()
                for i in range(41):
                    self.tick(i, x=i * .05 * speed if speed else min(.15 * i, 2.))
                self.backend.predict.assert_called_once()
                self.assertEqual(self.agent.input_calibration["handoff"]["reason"], reason)

    def test_settled_start_bounds_wait_on_persistent_error(self):
        self.settled_agent()
        for i in range(100):
            self.tick(i, x=i * .15, y=min(i * .025, .25))
        self.backend.predict.assert_not_called()
        self.tick(100, x=15., y=.25)
        self.backend.predict.assert_called_once()
        self.assertEqual(self.agent.input_calibration["handoff"]["reason"], "timeout")

    def test_settled_start_waits_for_heading_even_when_position_and_speed_match(self):
        self.settled_agent()
        for i in range(42):
            self.tick(i, x=i * .15, yaw=2.)
        self.backend.predict.assert_not_called()
        self.tick(42, x=6.3)
        self.backend.predict.assert_called_once()
        self.assertEqual(self.agent.input_calibration["handoff"]["reason"], "settled")

    def test_settled_start_does_not_count_rollback_as_forward_speed(self):
        self.settled_agent()
        for i in range(39):
            self.tick(i, x=i * .15)
        self.tick(39, x=5.55)
        self.tick(40, x=5.4)
        self.backend.predict.assert_called_once()
        decision = self.agent.input_calibration["handoff"]
        self.assertEqual(decision["reason"], "speed_limit")
        self.assertAlmostEqual(decision["min_speed_mps"], -3.)

    def test_settled_zero_speed_keeps_stationary_start(self):
        self.settled_agent(speed=0.)
        for i in range(40):
            self.assertEqual(self.tick(i, x=0.).brake, 1.)
        self.pid.assert_not_called()
        self.tick(40, x=0.)
        self.backend.predict.assert_called_once()
        with self.assertRaisesRegex(ValueError, "warmup_mode"):
            edge.validate_settings({"warmup_mode": "unknown"})

    def test_stale_camera_fails_closed(self):
        self.tick(0)
        with self.assertRaisesRegex(RuntimeError, "CAM_FRONT"):
            self.tick(1, stale=True)
        self.assertEqual(self.vehicle.apply_control.call_args.args[0].brake, 1.)
        self.backend.predict.assert_not_called()

    def test_frame_jump_is_not_retimestamped(self):
        self.tick(0)
        with self.assertRaisesRegex(RuntimeError, "consecutive"):
            self.tick(2)

    def test_stationary_prediction_remains_braked(self):
        self.backend.predict.return_value = {"trajectory": [[0, 0, 0]] * 64}
        for frame in range(41):
            self.assertEqual(self.tick(frame).brake, 1.)
        self.pid.assert_not_called()

    def test_route_end_brakes_and_latches_even_if_the_car_rolls(self):
        self.agent.set_global_plan([], [(transform(0), "LANEFOLLOW"), (transform(1), "LEFT")])
        for frame in range(42):
            self.assertEqual(self.tick(frame).brake, 1.)
        self.backend.predict.assert_not_called()

    def test_clockwise_yaw_and_nonplanar_history(self):
        poses = np.repeat(np.eye(4)[None], 20, axis=0)
        poses[-1, :3, 3] = (10., 5., 2.)
        poses[-1, :3, :3] = [[0, -1, 0], [1, 0, 0], [0, 0, 1]]
        history = edge._history_inputs(poses)
        np.testing.assert_allclose(history["ego_history_xyz"][0], [-5, -10, -2])
        np.testing.assert_allclose(history["ego_history_rot"][0], [[0, -1, 0], [1, 0, 0], [0, 0, 1]])
        np.testing.assert_allclose(history["ego_history_rot"][-1], np.eye(3))
        world = edge._world_plan({"trajectory": [[1, .5, 0]] * 64}, poses[-1])
        np.testing.assert_allclose(world[0], [10.5, 6.])

    def test_bad_trajectory_and_unavailable_endpoint(self):
        for x in (True, "1", float("nan"), float("inf"), 9.):
            with self.subTest(x=x), self.assertRaises(RuntimeError):
                edge._world_plan({"trajectory": [[x, 0., 0.]] * 64}, np.eye(4))
        with (patch.object(edge, "urlopen", side_effect=TimeoutError),
              self.assertRaisesRegex(RuntimeError, "timed out")):
            edge.preflight(self.settings)


if __name__ == "__main__":
    unittest.main()
