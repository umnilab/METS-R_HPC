"""Duckietown pose conversion and rejected poses, without robots or a simulator."""
import unittest
from unittest.mock import Mock

from utils import duckie_util


class HeadingTests(unittest.TestCase):
    def test_mirrored_y_axis_also_mirrors_a_counterclockwise_yaw(self):
        # A yaw of 90 degrees points to +y, which is north, or south when mirrored.
        for invert_y, expected in ((False, 0.0), (True, 180.0)):
            with self.subTest(invert_y=invert_y):
                pose = {"x": 1.0, "y": 2.0, "yaw": 90.0}
                state = duckie_util.normalize_vehicle_state(
                    pose, robot_id="duck", yaw_is_bearing=False, invert_y=invert_y)
                self.assertAlmostEqual(state["bearing"], expected)

    def test_heading_is_converted_like_any_other_yaw(self):
        state = duckie_util.normalize_vehicle_state(
            {"x": 0.0, "y": 0.0, "heading": 1.5707963267948966},
            robot_id="duck", angle_unit="radian", yaw_is_bearing=False)
        self.assertAlmostEqual(state["bearing"], 0.0)

    def test_compass_bearing_does_not_depend_on_the_axes(self):
        for field in ("bearing", "yaw"):
            state = duckie_util.normalize_vehicle_state(
                {"x": 0.0, "y": 0.0, field: 30.0}, robot_id="duck", invert_y=True)
            self.assertAlmostEqual(state["bearing"], 30.0)


class PoseUpdateTests(unittest.TestCase):
    def test_rejected_pose_is_not_reported_as_success(self):
        metsr = Mock()
        metsr.teleport_cosim_vehicle.side_effect = [
            {"status": "ok", "data": [{"status": "ok"}]},
            {"status": "error", "data": [{"status": "error", "message": "vehicle not found"}]},
        ]
        poses = [{"robot_id": name, "x": 0.0, "y": 0.0} for name in ("a", "b")]
        results = duckie_util.sync_duckietown_to_metsr(
            metsr, poses, vehicle_map={"a": {"vehID": 1}, "b": {"vehID": 2}})
        self.assertEqual([result["STATUS"] for result in results], ["OK", "ERROR"])
        self.assertEqual(results[1]["reason"], "vehicle not found")
        # The robot reports no road, so METS-R has to find it from the pose.
        self.assertEqual(
            metsr.teleport_cosim_vehicle.call_args.kwargs["segment_resolution"], "routeProjection")


if __name__ == "__main__":
    unittest.main()
