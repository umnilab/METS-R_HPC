"""Run with python -m unittest discover -s demo/autoware. No ROS or CARLA required."""
import math
from types import SimpleNamespace as NS
import struct
import unittest

from demo.autoware.ros_startup import check_lidar, fresh, matches, pose_error
from demo.autoware.run import map_pose, stopped_at_goal, wait_until_settled


def pose(x, y, degrees):
    angle = math.radians(degrees) / 2
    return NS(position=NS(x=x, y=y), orientation=NS(x=0, y=0, z=math.sin(angle), w=math.cos(angle)))


class TestStartup(unittest.TestCase):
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
