"""Stop success needs ordered observations, separate from contact diagnostics."""
import unittest

from scenic_integration.stop_sign.outcomes import (
    StopSignObservation, observe_stop, stop_event_summary, stop_outcome,
)


class StopOutcomeTests(unittest.TestCase):
    def setUp(self):
        self.stats = StopSignObservation()

    def sample(self, time, progress, speed, *, lateral=0.0, distance=None):
        observe_stop(
            self.stats, time_s=time, timestep_s=1.0, speed_kmh=speed,
            distance_m=abs(progress) if distance is None else distance,
            progress_m=progress, lateral_m=lateral, lane_width_m=3.5,
        )

    def test_minddrive_crossing_then_long_stop_is_not_success(self):
        self.sample(1, -4, 18)
        self.sample(2, 1, 3)
        self.sample(3, 3, 0)
        for time in range(4, 53):
            self.sample(time, 3, 0)
        self.assertTrue(self.stats.crossed_stop)
        self.assertTrue(self.stats.stopped_at_target)
        self.assertFalse(self.stats.resumed_after_stop)
        self.assertEqual(stop_outcome(self.stats), "crossed_then_stopped")
        self.assertEqual(self.stats.first_crossing_time_s, 2)
        self.assertEqual(self.stats.first_stop_time_s, 3)
        self.assertIsNone(self.stats.stop_before_crossing_time_s)
        self.assertEqual(stop_outcome(self.stats, collision_blocked=True), "collision_blocked")

    def test_stop_then_resume_and_cross_records_first_events(self):
        self.sample(1, -4, 18)
        self.sample(2, -2, 0)
        self.sample(3, -2, 0)
        self.sample(4, -1, 5)
        self.sample(5, 2, 5)
        self.sample(6, 4, 5)
        self.assertEqual(stop_outcome(self.stats), "stopped_then_resumed")
        self.assertEqual(self.stats.first_stop_time_s, 2)
        self.assertEqual(self.stats.first_resume_time_s, 4)
        self.assertEqual(self.stats.first_crossing_time_s, 5)
        self.assertEqual(stop_event_summary(self.stats)["stop_observation_version"], 2)

    def test_stationary_at_line_does_not_claim_resume_or_collision(self):
        for time in range(1, 9):
            self.sample(time, -1, 0)
        self.assertEqual(stop_outcome(self.stats), "stalled_at_line")
        self.assertFalse(self.stats.resumed_after_stop)
        self.assertIsNone(self.stats.first_crossing_time_s)

    def test_crossing_without_stop_is_preserved(self):
        self.sample(1, -4, 18)
        self.sample(2, 1, 18)
        self.assertEqual(stop_outcome(self.stats), "passed_without_stop")

    def test_valid_slow_crawl_counts_as_resume_without_speed_threshold(self):
        self.sample(1, -1, 0)
        self.sample(2, -0.3, 0.7)
        self.sample(3, 0.3, 0.7)
        for time in range(4, 10):
            self.sample(time, 0.3 + (time - 3) * 0.2, 0.7)
        self.assertTrue(self.stats.resumed_after_stop)
        self.assertEqual(self.stats.first_resume_time_s, 2)
        self.assertEqual(stop_outcome(self.stats), "stopped_then_resumed")

    def test_crossing_frame_stop_is_not_assumed_to_precede_crossing(self):
        self.sample(1, -1, 10)
        self.sample(2, 0.1, 0)
        self.assertEqual(self.stats.first_stop_time_s, self.stats.first_crossing_time_s)
        self.assertEqual(stop_outcome(self.stats), "crossed_then_stopped")

    def test_near_line_jitter_without_motion_is_not_resume(self):
        self.sample(1, -0.03, 0)
        self.sample(2, 0.02, 0)
        self.assertFalse(self.stats.resumed_after_stop)
        self.assertEqual(stop_outcome(self.stats), "stopped_without_resuming")

    def test_later_contact_and_blockage_override_earlier_stop_success(self):
        self.sample(1, -2, 0)
        self.sample(2, 2, 5)
        self.assertEqual(stop_outcome(self.stats), "stopped_then_resumed")
        for time in range(3, 10):
            self.sample(time, 3, 0)
        self.assertEqual(stop_outcome(self.stats), "stalled_after_crossing")
        self.assertEqual(stop_outcome(self.stats, collision_blocked=True), "collision_blocked")

    def test_approach_and_missing_target_remain_distinct(self):
        self.sample(1, -20, 5)
        self.assertEqual(stop_outcome(self.stats), "missed_target")
        self.sample(2, -5, 5)
        self.assertEqual(stop_outcome(self.stats), "approached_no_crossing")

    def test_legacy_boolean_fields_cannot_manufacture_ordered_success(self):
        self.stats.crossed_stop = self.stats.stopped_at_target = True
        self.stats.resumed_after_stop = True
        self.assertNotEqual(stop_outcome(self.stats), "stopped_then_resumed")


if __name__ == "__main__":
    unittest.main()
