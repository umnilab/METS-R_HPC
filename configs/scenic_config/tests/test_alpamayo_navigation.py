"""Offline navigation tests, using CARLA's positive-right yaw convention."""
import math
from types import SimpleNamespace as NS
import unittest

from scenic_integration.alpamayo2_edge import AlpamayoAgent
from scenic_integration.alpamayo_navigation import RouteNavigation


def waypoint(x, y, command="LANEFOLLOW"):
    return NS(location=NS(x=x, y=y)), NS(name=command)


def pose(x, y, yaw=0.):
    return NS(x=x, y=y), NS(x=math.cos(math.radians(yaw)), y=math.sin(math.radians(yaw)))


class NavigationTests(unittest.TestCase):
    def setUp(self):
        self.route = [waypoint(0, 0), waypoint(20, 0), waypoint(20, 0, "RIGHT"),
                      waypoint(20, 5, "RIGHT"), waypoint(20, 5), waypoint(20, 35)]
        self.nav = RouteNavigation(self.route)

    def test_distance_along_route_excludes_offset_and_never_grows_on_rollback(self):
        self.assertEqual(self.nav.update(*pose(7.2, -2.)), "Turn right in 13m")
        self.assertAlmostEqual(self.nav.diagnostics["distance_to_maneuver_m"], 12.8)
        self.assertAlmostEqual(self.nav.diagnostics["route_error_m"], 2.)
        self.assertEqual(self.nav.update(*pose(6., 1.)), "Turn right in 13m")
        self.assertAlmostEqual(self.nav.diagnostics["progress_m"], 7.2)

    def test_rear_guide_interpolates_across_duplicates_without_advancing_navigation(self):
        self.nav.update(*pose(19, 0))
        before = self.nav.cursor, self.nav.diagnostics.copy()
        # A rear axle left of the lane needs positive rightward correction.
        self.assertEqual(self.nav.warmup_reference(18, -.25, 1, 0, 2), (2., .25, .25, 0., 37.))
        self.assertEqual(self.nav.warmup_reference(18, 0, 1, 0, 3)[:2], (2., 1.))
        yaw = math.radians(-2.)
        guide = self.nav.warmup_reference(18, 0, math.cos(yaw), math.sin(yaw), 3)
        self.assertAlmostEqual(guide[3], -2.)
        self.assertEqual((self.nav.cursor, self.nav.diagnostics), before)

    def test_rear_guide_cannot_confirm_alignment_on_collapsed_route(self):
        nav = RouteNavigation([waypoint(0, 0)] * 3)
        self.assertEqual(nav.warmup_reference(0, 0, 1, 0, 3), (0., 0., 0., None, 0.))

    def test_turn_has_no_countdown_and_duplicate_boundaries_are_safe(self):
        self.assertEqual(self.nav.update(*pose(15, 0)), "Turn right in 5m")
        for position in ((18, 0, 0), (20, 0, 0), (20, 0, 90), (20, 3, 90), (20, 5, 90)):
            self.assertEqual(self.nav.update(*pose(*position)), "Turn right")
            self.assertEqual(self.nav.diagnostics["status"], "maneuver")
            self.assertIsNone(self.nav.diagnostics["distance_to_maneuver_m"])
        self.assertEqual(self.nav.update(*pose(20, 6, 90)), "Follow the current lane")
        self.assertEqual(self.nav.diagnostics["status"], "following")
        self.assertIsNone(self.nav.update(*pose(20, 34, 90)))
        self.assertEqual(self.nav.diagnostics["status"], "finished")

    def test_town12_junction_seam_cannot_reverse_the_route_heading(self):
        # Connector 1544. Two copies of the same physical boundary differ by
        # 61 micrometers in X. The real approach heads west, the gap points east.
        points = [
            (794.5574951171875, 3910.340576171875, 182.6283416748047),
            (793.5487670898438, 3910.29541015625, 182.5137481689453),
            (792.4894409179688, 3910.25, 182.3934326171875),
            (792.489501953125, 3910.25, 182.3934326171875),
            (791.6529541015625, 3910.190185546875, -172.26773071289062),
        ]
        route = [waypoint(x, y, "RIGHT" if i >= 3 else "LANEFOLLOW")
                 for i, (x, y, _) in enumerate(points)]
        nav = RouteNavigation(route + [waypoint(786., 3905., "RIGHT"), waypoint(786., 3880.)])
        for point in points:
            self.assertEqual(nav.update(*pose(*point)), "Turn right")
            self.assertEqual(nav.diagnostics["status"], "maneuver")
            self.assertLess(abs(nav.diagnostics["heading_error_deg"]), 6.)
        self.assertEqual(nav.update(*pose(792.48944, 3910.25, 2.4)), "Route guidance unavailable")
        self.assertEqual(nav.diagnostics["status"], "off_route")

    def test_nonfinite_route_cannot_generate_a_navigation_prompt(self):
        with self.assertRaisesRegex(ValueError, "finite"):
            RouteNavigation([waypoint(0., 0.), waypoint(math.nan, 1., "LEFT")])

    def test_reject_opposing_heading_and_reacquire_after_missing_turn(self):
        self.nav.update(*pose(5, 0))
        for position, status in [((7, 0, 180), "off_route"), ((10, 5, 0), "off_route"),
                                 ((26, 0, 0), "missed_turn")]:
            self.assertEqual(self.nav.update(*pose(*position)), "Route guidance unavailable")
            self.assertEqual(self.nav.diagnostics["status"], status)
            self.assertIsNone(self.nav.diagnostics["distance_to_maneuver_m"])
            self.assertAlmostEqual(self.nav.diagnostics["progress_m"], 5.)
        self.assertEqual(self.nav.update(*pose(20, 8, 90)), "Follow the current lane")
        self.assertEqual(self.nav.diagnostics["status"], "following")

    def test_aligned_turn_keeps_instruction_across_small_offset_variations(self):
        self.assertEqual(self.nav.update(*pose(19, 0)), "Turn right")
        self.assertEqual(self.nav.update(*pose(23.6, 2, 90)), "Turn right")
        self.assertEqual(self.nav.update(*pose(23.6, 3, 0)), "Route guidance unavailable")
        self.assertEqual(self.nav.diagnostics["status"], "missed_turn")

    def test_nearby_crossing_and_endpoint_do_not_advance_the_cursor(self):
        nav = RouteNavigation([waypoint(0, 0), waypoint(10, 0, "LEFT"), waypoint(10, -8),
                               waypoint(0, -8), waypoint(0, .5)])
        self.assertEqual(nav.update(*pose(0, .5)), "Turn left in 10m")
        self.assertEqual(nav.cursor, 0)

    def test_town12_missed_right_does_not_reissue_an_increasing_distance(self):
        # Reduced Town12 road 808 PCLA centerline, including its duplicated
        # junction entry, and recorded validation poses (CARLA frames below).
        route = [waypoint(x, y) for x, y in [
            (-1173.41, 3665.97), (-1168.90, 3668.31), (-1164.25, 3670.38),
            (-1159.49, 3672.16), (-1154.63, 3673.64), (-1149.68, 3674.82),
            (-1144.68, 3675.70), (-1139.63, 3676.27), (-1136.58, 3676.46)]]
        route.extend([waypoint(-1136.58, 3676.46, "RIGHT"), waypoint(-1133.45, 3677.37, "RIGHT"),
                      waypoint(-1131.22, 3679.72, "RIGHT"), waypoint(-1130.49, 3682.85, "RIGHT"),
                      waypoint(-1130.49, 3700.)])
        agent = AlpamayoAgent({}, None, None, None, .05)
        agent.set_global_plan([], route)
        self.assertEqual(agent._navigation(*pose(-1173.381, 3665.984, 29.203)), "Turn right in 39m")
        self.assertEqual(agent._navigation(*pose(-1152.393, 3671.614, 1.870)), "Turn right in 17m")
        self.assertEqual(agent.navigation_status, "approaching")
        self.assertGreater(agent._cursor, 0)
        for frame, position, expected in [
            (42719, (-1147.718, 3671.543, -1.311), "off_route"),
            (42749, (-1136.416, 3670.705, -2.461), "off_route"),
            (42769, (-1131.120, 3671.015, 5.905), "missed_turn"),
            (42819, (-1123.674, 3670.805, -4.717), "missed_turn"),
        ]:
            with self.subTest(frame=frame):
                self.assertEqual(agent._navigation(*pose(*position)), "Route guidance unavailable")
                self.assertEqual(agent.navigation_status, expected)
                self.assertIsNone(agent.navigation_diagnostics["distance_to_maneuver_m"])


if __name__ == "__main__":
    unittest.main()
