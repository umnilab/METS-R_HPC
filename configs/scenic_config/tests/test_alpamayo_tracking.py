"""Test the real lateral controller without GPU, simulator or PCLA imports."""
import math
import sys
import unittest
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch

import numpy as np

from scenic_integration.alpamayo2_edge import AlpamayoAgent, _history_inputs, _world_plan
from scenic_integration.alpamayo_tracking import (
    TrajectoryPID, calibrate_steering, pursuit_steer, rear_axle_offset, sample_path,
)


def actor_pose(yaw):
    c, s = math.cos(yaw), math.sin(yaw)
    return np.array([[c, -s, 0., -1173.], [s, c, 0., 3666.],
                     [0., 0., 1., 353.], [0., 0., 0., 1.]])


class TrackingTests(unittest.TestCase):
    def setUp(self):
        self.speed = Mock()
        self.speed.return_value.run_step.return_value = .25
        stub = NS(PIDLongitudinalController=self.speed)
        modules = patch.dict(sys.modules, {"leaderboard_codes.controller": stub})
        modules.start()
        self.addCleanup(modules.stop)
        self.carla = NS(VehicleControl=NS)
        self.vehicle = NS(get_control=lambda: NS(steer=0.))

    def test_rear_axle_from_world_centimetres_rotates_with_actor(self):
        poses = []
        for angle in (0., .51, math.pi / 2):
            pose = actor_pose(angle)
            wheels = []
            for x, y in ((1.37, .9), (-1.64, -.9), (-1.64, .9), (1.37, -.9)):
                xyz = (pose @ [x, y, .375, 1.])[:3] * 100
                wheels.append(NS(position=NS(x=xyz[0], y=xyz[1], z=xyz[2]), radius=37.5))
            offset = rear_axle_offset(wheels, pose)
            np.testing.assert_allclose(offset, [-1.64, 0., 0.], atol=1e-9)
            pose[:3, 3] += pose[:3, :3] @ offset
            poses.append(pose)
        # A quarter turn around a stationary actor origin moves the rear axle.
        history = _history_inputs(np.stack(poses))
        np.testing.assert_allclose(history["ego_history_xyz"][0], [1.64, -1.64, 0.], atol=1e-9)
        with self.assertRaises(ValueError):
            rear_axle_offset(wheels[:2], pose)
        wheels[0].position.x = float("nan")
        with self.assertRaises(ValueError):
            rear_axle_offset(wheels, pose)

    def test_town12_hero_rebased_wheels(self):
        # Lincoln MKZ at the start of the real Town12 stop-sign approach.
        pose = actor_pose(math.radians(29.202688))
        pose[:3, 3] = [-1173.376343, 3665.987061, 352.599487]
        pitch = math.radians(2.222762)
        c, s = math.cos(pitch), math.sin(pitch)
        pose[:3, :3] = pose[:3, :3] @ [[c, 0., -s], [0., 1., 0.], [s, 0., c]]
        wheels = [NS(position=NS(x=x, y=y, z=z), radius=35.) for x, y, z in (
            (-17171.793, 66600.180, 35306.703), (-17249.508, 66739.227, 35306.586),
            (-17421.299, 66460.719, 35295.715), (-17499.021, 66599.758, 35295.820))]
        calibration = {}
        offset = rear_axle_offset(wheels, pose, calibration=calibration)
        self.assertEqual(calibration["wheel_origin_xy_m"], [-1000., 3000.])
        np.testing.assert_allclose(offset[:2], [-1.389, 0.], atol=.005)
        for wheel in wheels:
            wheel.position.y += 12500.
        with self.assertRaisesRegex(ValueError, "wheel geometry"):
            rear_axle_offset(wheels, pose)

    def test_mirrored_predictions_at_rotated_headings(self):
        for yaw in (0., .51, -1.57, math.pi):
            for sign in (-1, 1):
                with self.subTest(yaw=yaw, sign=sign):
                    pose = actor_pose(yaw)
                    agent = AlpamayoAgent({}, None, self.carla, None, .05)
                    agent._origin = pose[:2, 3].tolist()
                    points = [[.5*i, sign*.05*i, 0.] for i in range(1, 65)]
                    agent._trajectory = _world_plan({"trajectory": points}, pose)
                    action = agent._track(self.vehicle, pose, 0)
                    self.assertAlmostEqual(action.steer, -sign*.1)
                    self.assertAlmostEqual(agent.latest_tracking["target_right_m"], -sign*.4)
                    self.assertAlmostEqual(agent.latest_tracking["target_forward_m"], 4.)
                    self.assertAlmostEqual(self.speed.return_value.run_step.call_args.args[0],
                                           math.hypot(5., .5)*3.6)

    def test_fractional_sample_starts_at_query_origin(self):
        points = [[11., 2.], [13., 1.]]
        self.assertEqual(sample_path([10., 0.], points, .25), (10.25, .5))
        self.assertEqual(sample_path([10., 0.], points, 1.5), (12., 1.5))
        self.assertEqual(sample_path([10., 0.], points, 2.), points[-1])

    def test_pursuit_uses_inner_wheel_and_measured_geometry_at_rotated_pose(self):
        pose = actor_pose(1.2)
        wheels = []
        for x, y in ((1.37, .9), (-1.64, -.9), (-1.64, .9), (1.37, -.9)):
            xyz = (pose @ [x, y, .375, 1.])[:3] * 100
            wheels.append(NS(position=NS(x=xyz[0], y=xyz[1], z=xyz[2]), radius=37.5,
                             max_steer_angle=70. if x > 0 else 0.))
        geometry = {}
        rear_axle_offset(wheels, pose, calibration=geometry)
        calibrate_steering(geometry, "vehicle.unknown")
        self.assertEqual(geometry["steering_response"], 1.)
        calibrate_steering(geometry, "vehicle.mini.cooper_s_2021")
        self.assertAlmostEqual(geometry["front_track_m"], 1.8)
        self.assertAlmostEqual(geometry["wheelbase_m"], 3.01)
        for radius in (6., 9., 25.):
            angle = 2. / radius
            x, y = radius * math.sin(angle), radius * (1. - math.cos(angle))
            expected = math.degrees(math.atan(3.01 / (radius - .9))) / (70. * .95)
            for sign in (-1, 1):
                self.assertAlmostEqual(pursuit_steer(x, sign * y, geometry), sign * expected)
        self.assertEqual(pursuit_steer(2., 0., geometry), 0.)
        self.assertLess(abs(pursuit_steer(.05, .002, geometry)), .01)

    def test_pursuit_blends_to_bearing_and_obeys_limits(self):
        for speed, expected in ((2., .08), (3., .08), (4., .05), (5., .02), (11., .02)):
            pid = TrajectoryPID(self.vehicle, self.carla, .05)
            output = pid.run_step(speed * 3.6, .016, new_plan=True, pursuit=.08)
            self.assertAlmostEqual(output.steer, expected)
        pid = TrajectoryPID(self.vehicle, self.carla, .05)
        for i in range(10):
            output = pid.run_step(7., 0., new_plan=i == 0, pursuit=-1.5)
            self.assertAlmostEqual(output.steer, max(-.8, -(i+1)*.1))
        with self.assertRaisesRegex(ValueError, "steering"):
            pid.run_step(7., 0., new_plan=False, pursuit=float("nan"))

    def test_curvature_agent_mirrored_bends_at_low_speed_and_stop(self):
        for sign in (-1, 1):
            pose = actor_pose(.72)
            agent = AlpamayoAgent({"steering_mode": "curvature"}, None, self.carla, None, .05)
            agent.input_calibration.update(wheelbase_m=3., front_track_m=1.8, front_steer_limit_deg=70.,
                                           steering_response=.95)
            agent._origin = pose[:2, 3].tolist()
            # Radius 8 m at 2 m/s. Repeating the same geometry allows the slew limit to settle.
            points = [[8*math.sin(i/40), -sign*8*(1.-math.cos(i/40)), 0.] for i in range(1, 65)]
            agent._trajectory = _world_plan({"trajectory": points}, pose)
            for _ in range(5):
                control = agent._track(self.vehicle, pose, 0)
            self.assertAlmostEqual(control.steer, sign * math.degrees(math.atan(3./7.1))/(70.*.95))
            self.assertEqual(agent.latest_tracking["steering_mode"], "curvature")
            agent._trajectory = np.tile(agent._origin, (64, 1))
            self.assertEqual(agent._track(self.vehicle, pose, 0).brake, 1.)

    def test_brake_reason_distinguishes_stationary_plan_from_target_behind(self):
        pose = actor_pose(0.)
        agent = AlpamayoAgent({}, None, self.carla, None, .05)
        agent._origin = pose[:2, 3].tolist()
        for speed, expected in [(.083, "Target speed below 0.10 m/s"),
                                (-1., "Target behind the car"),
                                (.235, None)]:
            with self.subTest(speed=speed):
                points = [[speed * i / 10., 0., 0.] for i in range(1, 65)]
                agent._trajectory = _world_plan({"trajectory": points}, pose)
                control = agent._track(self.vehicle, pose, 0)
                self.assertEqual(agent.latest_tracking["brake_reason"], expected)
                self.assertAlmostEqual(agent.latest_tracking["target_speed_mps"], abs(speed))
                self.assertEqual(control.brake, 1. if expected else 0.)

    def test_town12_plan_change_suppresses_derivative_only_for_one_tick(self):
        pid = TrajectoryPID(self.vehicle, self.carla, .05)
        pid.run_step(18., .09918, new_plan=True)
        # Recorded right-bearing jump at frame 42759 used to yield left steer.
        action = pid.run_step(18., .04160, new_plan=True)
        self.assertAlmostEqual(action.steer, 1.25 * .04160)
        action = pid.run_step(18., .03160, new_plan=False)
        self.assertAlmostEqual(action.steer, 1.25 * .03160 - .2 * .01 / .05)
        self.speed.assert_called_once()
        self.assertEqual(self.speed.return_value.run_step.call_count, 3)

    def test_replan_keeps_slew_limit_and_clamps_actuators(self):
        pid = TrajectoryPID(self.vehicle, self.carla, .05)
        self.speed.return_value.run_step.return_value = 1.
        for i in range(10):
            action = pid.run_step(18., 1., new_plan=True)
        self.assertEqual((action.steer, action.throttle, action.brake), (.8, .75, 0.))
        self.speed.return_value.run_step.return_value = -1.
        action = pid.run_step(0., -1., new_plan=True)
        self.assertAlmostEqual(action.steer, .7)
        self.assertEqual((action.throttle, action.brake), (0., 1.))
        self.speed.return_value.run_step.return_value = float("nan")
        with self.assertRaises(ValueError):
            pid.run_step(0., 0., new_plan=False)
