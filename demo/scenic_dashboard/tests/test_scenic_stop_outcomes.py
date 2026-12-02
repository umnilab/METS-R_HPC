"""Exercise Scenic dashboard's actual observer for blocked and ordered stop encounters."""
import os
from pathlib import Path
from types import SimpleNamespace
import unittest

from demo.scenic_dashboard.support import experiment_runner


class StopObserverOutcomeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        previous = Path.cwd()
        try:
            from demo.scenic_dashboard.support import cosim_runtime
            cls.cosim_runtime = cosim_runtime
            _, cls.Observer = experiment_runner._runtime_types(cosim_runtime)
        finally:
            os.chdir(previous)

    def setUp(self):
        point = SimpleNamespace(x=0.0, y=0.0, z=0.0)
        waypoint = SimpleNamespace(
            transform=SimpleNamespace(location=point, rotation=SimpleNamespace(yaw=0)),
            lane_width=3.5,
        )
        self.runtime = object.__new__(self.Observer)
        self.runtime.stats = self.cosim_runtime.RunStats()
        self.runtime.args = SimpleNamespace(timestep=.05, attack_max_distance_m=90)
        self.runtime.spec = SimpleNamespace(
            candidate=SimpleNamespace(route_waypoint=waypoint, route_location=point),
            attack_enabled=True,
        )
        # Baseline stop encounters can keep the stop-sign scenario selected
        # while deliberately disabling its camera perturbation.
        self.runtime.patch_requested = False
        self.runtime.tap = None
        self.runtime.driving_diagnostics = None

    def sample(self, progress, speed_mps, *, lateral=0.0):
        self.runtime.stats.steps += 1
        actor = SimpleNamespace(
            get_location=lambda: SimpleNamespace(x=progress, y=lateral, z=0.0),
            get_velocity=lambda: SimpleNamespace(x=speed_mps, y=0.0, z=0.0),
        )
        self.runtime._observe_stop(actor)

    def test_crossing_then_stationary_matches_reported_minddrive_failure(self):
        self.sample(-4, 5)
        self.sample(1, 1)
        for _ in range(980):
            self.sample(3, 0, lateral=3)
        stats = self.runtime.stats
        self.assertTrue(stats.crossed_stop)
        self.assertTrue(stats.stopped_at_target)
        self.assertFalse(stats.resumed_after_stop)
        self.assertAlmostEqual(stats.stop_zone_stopped_s, 49)
        self.assertLess(stats.first_crossing_time_s, stats.first_stop_time_s)
        self.assertEqual(self.runtime._outcome(), "crossed_then_stopped")

    def test_disabled_patch_still_records_a_valid_stop_then_slow_crossing(self):
        self.sample(-1, 0)
        self.sample(-.3, .2)
        self.sample(.3, .2)
        self.assertTrue(self.runtime.stats.resumed_after_stop)
        self.assertLess(self.runtime.stats.first_stop_time_s,
                        self.runtime.stats.first_crossing_time_s)
        self.assertEqual(self.runtime._outcome(), "stopped_then_resumed")

    def test_crossing_frame_brake_does_not_invent_a_prior_stop(self):
        self.sample(-1, 4)
        self.sample(.1, 0)
        self.assertEqual(self.runtime.stats.first_stop_time_s,
                         self.runtime.stats.first_crossing_time_s)
        self.assertEqual(self.runtime._outcome(), "crossed_then_stopped")

    def test_explicit_collision_blockage_overrides_prior_success_and_patch_branch(self):
        self.sample(-2, 0)
        self.sample(2, 2)
        self.assertEqual(self.runtime._outcome(), "stopped_then_resumed")
        for patch_requested in (False, True):
            with self.subTest(patch_requested=patch_requested):
                self.runtime.patch_requested = patch_requested
                self.runtime.driving_diagnostics = SimpleNamespace(collision_blocked=True)
                self.assertEqual(self.runtime._outcome(), "collision_blocked")
        self.runtime.patch_requested = False
        self.runtime.driving_diagnostics.collision_blocked = False
        self.assertEqual(self.runtime._outcome(), "stopped_then_resumed")

    def test_unobserved_target_does_not_become_a_stop_or_collision(self):
        self.sample(-20, 0)
        self.assertEqual(self.runtime._outcome(), "missed_target")
        self.assertFalse(self.runtime.stats.stopped_at_target)


if __name__ == "__main__":
    unittest.main()
