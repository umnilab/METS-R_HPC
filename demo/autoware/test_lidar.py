"""Physical sensor timing, cleanup and timestamp alignment on the CARLA route."""
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock

from demo.autoware.lidar import LidarPlan, RoofLidar, assess_lidar


class TestLidar(unittest.TestCase):
    def setUp(self):
        self.plan = LidarPlan("attack", .3, 6, 6, 0)
        self.samples = [dict(frame=i, t=t, autonomous_confirmed=True, lidar_window=True,
                             lidar_offset_m=.3, lidar_command_m=.3, x=i, y=5)
                        for i, t in enumerate((6.05, 6.1, 6.15, 6.2))]
        self.events = [dict(event="ndt_scan", stamp=s["t"]+100) for s in self.samples]
        self.events += [dict(event="estimate", stamp=106.075 + i*.05, x=i+.5, y=-4.8)
                        for i in range(3)]

    def assess(self):
        return assess_lidar(self.plan, self.samples, self.events, 100)

    def test_measures_scans_and_interpolates_ros_position_in_carla_axes(self):
        result = self.assess()
        self.assertTrue(result["lidar_verified"])
        self.assertEqual(result["lidar_confirmed_frames"], 4)
        self.assertEqual(result["localization_samples"], 3)
        self.assertAlmostEqual(result["localization_mean_m"], .2)
        self.assertAlmostEqual(result["localization_peak_m"], .2)

    def test_absent_or_wrong_stamp_mount_and_duplicate_scans_do_not_count(self):
        self.events[0]["stamp"] += .02
        self.samples[1]["lidar_offset_m"] = 0
        self.events += self.events * 3
        result = self.assess()
        self.assertFalse(result["lidar_verified"])
        self.assertEqual(result["lidar_confirmed_frames"], 2)
        self.assertEqual(result["localization_samples"], 1)
        self.samples[2]["lidar_window"] = False
        self.assertIsNone(self.assess()["localization_mean_m"])

    def test_move_only_attached_sensor_and_restore_on_interruption(self):
        carla = NS(Transform=lambda loc, rot: loc, Location=NS, Rotation=NS)
        ego = Mock(id=1)
        sensor = NS(id=2, type_id="sensor.lidar.ray_cast", attributes={"role_name":"top"},
                    parent=ego, set_transform=Mock())
        delta = Mock()
        delta.dot.side_effect = lambda axis: {"up":2.4, "right":0, "forward":0}[axis]
        snapshot = Mock()
        center = NS(location=0, rotation=NS(yaw=0), get_up_vector=lambda: "up",
                    get_forward_vector=lambda: "forward", get_right_vector=lambda: "right")
        roof = NS(location=Mock(__sub__=Mock(return_value=delta)), rotation=NS(yaw=-90))
        snapshot.find.side_effect = lambda i: NS(get_transform=lambda: center if i == 1 else roof)
        controller = RoofLidar(carla, [sensor], ego, self.plan)
        for t in (None, 0, 5.95):
            controller.advance(t, snapshot)
        sensor.set_transform.assert_not_called()
        self.assertFalse(controller.advance(6, snapshot)["security_active"])
        self.assertTrue(controller.advance(6.05, snapshot)["security_active"])
        controller.restore()
        self.assertEqual([call.args[0].y for call in sensor.set_transform.call_args_list], [.3, 0])
        ego.set_transform.assert_not_called()
