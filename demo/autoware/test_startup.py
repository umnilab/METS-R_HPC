"""Run with python -m unittest discover -s demo/autoware. No ROS or CARLA required."""
from contextlib import redirect_stdout
import io
import math
from types import SimpleNamespace as NS
import struct
import unittest
from unittest.mock import MagicMock, patch

from demo.autoware import ros_startup
from demo.autoware.ros_startup import check_lidar, fresh, matches, pose_error
from demo.autoware.run import map_pose, stopped_at_goal, wait_until_settled


def pose(x, y, degrees):
    angle = math.radians(degrees) / 2
    return NS(position=NS(x=x, y=y), orientation=NS(x=0, y=0, z=math.sin(angle), w=math.cos(angle)))


class IdleAutoware:
    """Enough ROS for the startup client. Each spin is one 50 ms tick of a parked, localized car."""

    def __init__(self, engage_codes):
        self.codes = list(engage_codes)
        self.requested_at, self.callbacks = [], {}
        self.now, self.routed, self.engaged = 100.0, False, False

    def reply(self, service):
        code = 0
        if service.endswith('set_route_points'):
            self.routed = True
        elif service.endswith('change_to_autonomous'):
            self.requested_at.append(self.now)
            code = self.codes.pop(0)
            self.engaged = code == 0
        return NS(done=lambda: True, result=lambda: NS(status=NS(success=code == 0, code=code, message='')))

    def spin_once(self, node, timeout_sec):
        self.now += 0.05
        stamp = NS(sec=int(self.now), nanosec=int(self.now % 1 * 1e9))
        states = {'/api/localization/initialization_state': 3, '/api/routing/state': 2 if self.routed else 1}
        for topic, callback in self.callbacks.items():
            if self.routed or topic not in ('/planning/mission_planning/route', '/planning/trajectory'):
                callback(NS(header=NS(stamp=stamp, frame_id='map'), clock=stamp, state=states.get(topic),
                            width=1, points=[1], segments=[1], longitudinal_velocity=0.0,
                            pose=NS(pose=pose(0, 0, 0)), start_pose=pose(0, 0, 0), goal_pose=pose(60, 0, 0),
                            mode=2 if self.engaged else 1, is_autonomous_mode_available=True,
                            is_autoware_control_enabled=True, is_in_transition=False))

    def start(self):
        node = MagicMock()
        node.create_subscription.side_effect = lambda kind, topic, callback, qos: self.callbacks.update({topic: callback})
        node.create_client.side_effect = lambda kind, name: NS(
            srv_name=name, service_is_ready=lambda: True, call_async=lambda request: self.reply(name))
        modules = {name: MagicMock() for name in (
            'rclpy.qos', 'autoware_planning_msgs.msg', 'autoware_vehicle_msgs.msg', 'geometry_msgs.msg',
            'nav_msgs.msg', 'rosgraph_msgs.msg')}
        modules['rclpy'] = MagicMock(create_node=lambda name: node, spin_once=self.spin_once)
        modules['sensor_msgs.msg'] = NS(PointCloud2=NS)
        modules['autoware_adapi_v1_msgs.msg'] = NS(
            LocalizationInitializationState=NS(INITIALIZING=2, INITIALIZED=3),
            OperationModeState=NS(STOP=1, AUTONOMOUS=2), RouteState=NS(UNSET=1, SET=2))
        modules['autoware_adapi_v1_msgs.srv'] = NS(
            InitializeLocalization=NS(Request=MagicMock, Response=NS(ERROR_UNSAFE=1)),
            SetRoutePoints=NS(Request=MagicMock),
            ChangeOperationMode=NS(Request=MagicMock, Response=NS(ERROR_NOT_AVAILABLE=1)))
        with (patch.dict('sys.modules', modules), patch.object(ros_startup, 'check_lidar', return_value={}),
              patch.object(ros_startup.select, 'select', return_value=([], [], [])),
              redirect_stdout(io.StringIO()) as log):
            ros_startup.main(dict(start=[0, 0, 0, 0], goal=[60, 0, 0, 0], time=100.0, timeout=20))
        return log.getvalue()


class TestStartup(unittest.TestCase):
    def test_engagement_waits_out_a_diagnostic_dropout(self):
        stack = IdleAutoware([1, 1, 0])
        self.assertIn('"event": "engaged"', stack.start())
        self.assertEqual(len(stack.requested_at), 3)
        for earlier, later in zip(stack.requested_at, stack.requested_at[1:]):
            self.assertGreater(later - earlier, 0.49)

    def test_other_engagement_errors_still_end_the_trial(self):
        stack = IdleAutoware([2, 0])
        with self.assertRaisesRegex(RuntimeError, r'change_to_autonomous.*\(2\)'):
            stack.start()
        self.assertEqual(len(stack.requested_at), 1)

    def test_cutoff_is_not_arrival(self):
        samples = [dict(goal_m=0.75, v=0.69, autonomous_confirmed=True)] + [
            dict(goal_m=0.51, v=0.0, autonomous_confirmed=True)] * 39
        self.assertFalse(stopped_at_goal(samples))
        self.assertTrue(stopped_at_goal(samples + [samples[-1]]))
        self.assertFalse(stopped_at_goal(samples + [dict(goal_m=2.8, v=0.0, autonomous_confirmed=True)]))
        self.assertFalse(stopped_at_goal(samples + [dict(goal_m=0.1, v=0.0, autonomous_confirmed=False)]))

    def test_settle_resets_on_motion(self):
        history = iter([0.0] * 8 + [0.3] + [0.0] * 10)
        ego = NS(get_velocity=lambda: NS(length=lambda: next(history)))
        ticks = []
        wait_until_settled(NS(wait_for_tick=ticks.append), ego)
        self.assertEqual(len(ticks), 19)

    def test_frame_and_units(self):
        start = NS(location=NS(x=299.4, y=133.24, z=0.03), rotation=NS(yaw=90))
        self.assertEqual(map_pose(start), [299.4, -133.24, 0.03, -math.pi/2])

    def test_respawn(self):
        expected = [299.4, -133.24, 0, 0]
        self.assertFalse(matches(pose(235.64, -129.47, 180), expected))
        self.assertFalse(matches(pose(299.4, -133.24, 180), expected))
        self.assertFalse(matches(pose(299.4, -129.84, 0), expected))
        self.assertTrue(matches(pose(299.45, -133.25, -0.04), expected))

    def test_heading_wrap_and_quaternion(self):
        expected = [0, 0, 0, math.radians(-179)]
        estimated = pose(0, 0, 179)
        self.assertAlmostEqual(pose_error(estimated, expected)[1], 2)
        estimated.orientation.z = estimated.orientation.w = 0
        self.assertFalse(matches(estimated, expected))

    def test_use_new_sim_time_samples(self):
        self.assertTrue(fresh(100, 99.95, 99))
        self.assertFalse(fresh(100, 99.95, 100))
        self.assertFalse(fresh(100, 98, 92))
        self.assertFalse(fresh(100, 101, 92))

    def test_pointxyzirc_payload(self):
        names = ['x', 'y', 'z', 'intensity', 'return_type', 'channel']
        fields = [NS(name=n, offset=o, datatype=d, count=1)
                  for n, o, d in zip(names, [0, 4, 8, 12, 13, 14], [7, 7, 7, 2, 2, 4])]
        cloud = NS(header=NS(frame_id='velodyne_top_base_link'), fields=fields, width=1,
                   height=1, is_bigendian=False, point_step=16, row_step=16,
                   data=struct.pack('<fffBBH', 1, 2, 3, 201, 1, 63))
        self.assertEqual(check_lidar(cloud)['intensity'], [201, 201])
        for bad in [struct.pack('<ffff', 1, 2, 3, 0.85),
                    struct.pack('<fffBBH', 1, 2, 3, 201, 1, 64), b'']:
            cloud.data = bad
            with self.assertRaises(ValueError):
                check_lidar(cloud)


if __name__ == '__main__':
    unittest.main()
