"""Whole-loop timing must exclude setup and preserve failure/restoration paths."""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from utils.dashboard.performance import RunPerformance, observer_camera_interval
from demo.scenic_dashboard.support.experiment_runner import _install_native_hooks


class PerformanceTests(unittest.TestCase):
    def test_clock_excludes_time_before_start_and_after_stop(self):
        clock = Mock(side_effect=[100., 150.])
        timer = RunPerformance(clock=clock)
        self.assertIsNone(timer.summary(60)["simulation_real_time_factor"])
        clock.assert_not_called()
        timer.start()
        timer.stop()
        timer.stop()
        row = timer.summary(60)
        self.assertEqual(row["simulation_wall_time_s"], 50.)
        self.assertEqual(row["simulation_real_time_factor"], 1.2)
        self.assertTrue(row["simulation_real_time_target_met"])
        self.assertEqual(clock.call_count, 2)
        self.assertFalse(timer.summary(60, requested_seconds=120)["simulation_real_time_target_met"])
        self.assertFalse(timer.summary(60, completed=False)["simulation_real_time_target_met"])

    def test_inherited_run_is_timed_even_on_failure_and_restored(self):
        class Base:
            def _run(self):
                raise RuntimeError("simulation failed")

            def step(self):
                pass

        class Simulation(Base):
            pass

        timer = RunPerformance(clock=Mock(side_effect=[20., 100.]))
        runtime = SimpleNamespace(performance=timer)
        controllers = SimpleNamespace(create_scenic_pcla=Mock())
        restore = _install_native_hooks(Simulation, controllers,
            SimpleNamespace(current=runtime), SimpleNamespace(), SimpleNamespace())
        try:
            with self.assertRaisesRegex(RuntimeError, "simulation failed"):
                Simulation()._run()
            self.assertEqual(timer.summary(60)["simulation_wall_time_s"], 80.)
            self.assertFalse(timer.summary(60)["simulation_real_time_target_met"])
        finally:
            restore()
        self.assertNotIn("_run", vars(Simulation))
        self.assertIs(Simulation._run, Base._run)

    def test_tick_aggregation_and_new_loop_reset(self):
        timer = RunPerformance(clock=Mock(side_effect=[10., 11.]))
        row = timer.summary(0)
        self.assertEqual(row["carla_tick_calls"], 0)
        self.assertIsNone(row["carla_tick_mean_s"])
        self.assertIsNone(row["carla_tick_max_s"])
        timer.record_carla_tick(9.)  # A setup call must not leak into loop statistics.
        timer.start()
        for seconds in (.2, .5, .3):
            timer.record_carla_tick(seconds)
        timer.stop()
        row = timer.summary(1)
        self.assertEqual(row["carla_tick_calls"], 3)
        self.assertAlmostEqual(row["carla_tick_wall_time_s"], 1.)
        self.assertAlmostEqual(row["carla_tick_mean_s"], 1. / 3)
        self.assertAlmostEqual(row["carla_tick_max_s"], .5)

    def test_inherited_tick_is_timed_and_original_result_and_arguments_are_preserved(self):
        class Base:
            def step(self):
                pass

            def tick_carla(self, count, *, label):
                return count, label

        class Simulation(Base):
            pass

        timer = RunPerformance()
        restore = _install_native_hooks(Simulation, SimpleNamespace(create_scenic_pcla=Mock()),
            SimpleNamespace(current=SimpleNamespace(performance=timer)),
            SimpleNamespace(), SimpleNamespace())
        try:
            with patch("demo.scenic_dashboard.support.experiment_runner.time.perf_counter",
                       side_effect=[5., 5.025]):
                self.assertEqual(Simulation().tick_carla(2, label="current"), (2, "current"))
            self.assertEqual(timer.summary(0)["carla_tick_calls"], 1)
            self.assertAlmostEqual(timer.summary(0)["carla_tick_wall_time_s"], .025)
        finally:
            restore()
        self.assertNotIn("tick_carla", vars(Simulation))
        self.assertIs(Simulation.tick_carla, Base.tick_carla)

    def test_failed_tick_is_counted_once_and_owned_method_is_restored(self):
        class Simulation:
            def step(self):
                pass

            def tick_carla(self):
                raise RuntimeError("CARLA timeout")

        original = Simulation.tick_carla
        timer = RunPerformance()
        restore = _install_native_hooks(Simulation, SimpleNamespace(create_scenic_pcla=Mock()),
            SimpleNamespace(current=SimpleNamespace(performance=timer)),
            SimpleNamespace(), SimpleNamespace())
        try:
            with patch("demo.scenic_dashboard.support.experiment_runner.time.perf_counter",
                       side_effect=[1., 1.04]), self.assertRaisesRegex(RuntimeError, "CARLA timeout"):
                Simulation().tick_carla()
            row = timer.summary(0)
            self.assertEqual(row["carla_tick_calls"], 1)
            self.assertAlmostEqual(row["carla_tick_max_s"], .04)
        finally:
            restore()
            restore()
        self.assertIs(Simulation.tick_carla, original)

    def test_no_timer_bypasses_clock_and_restore_preserves_a_later_hook(self):
        class Simulation:
            def step(self):
                pass

            def tick_carla(self):
                return "native"

        restore = _install_native_hooks(Simulation, SimpleNamespace(create_scenic_pcla=Mock()),
            SimpleNamespace(current=None), SimpleNamespace(), SimpleNamespace())
        try:
            with patch("demo.scenic_dashboard.support.experiment_runner.time.perf_counter",
                       side_effect=AssertionError("Timer should be inactive")):
                self.assertEqual(Simulation().tick_carla(), "native")
            later = lambda self: "later owner"
            Simulation.tick_carla = later
        finally:
            restore()
        self.assertIs(Simulation.tick_carla, later)


class ObserverCameraIntervalTests(unittest.TestCase):
    def test_preview_only_sensor_cadence_matches_requested_display_ticks(self):
        self.assertEqual(observer_camera_interval(SimpleNamespace(
            timestep=.05, camera_every=10, recording={"enabled": False})), .5)
        self.assertEqual(observer_camera_interval(SimpleNamespace(timestep=.05)), .05)

    def test_faster_recording_or_preview_wins_without_changing_recording_rate(self):
        args = SimpleNamespace(timestep=.05, camera_every=10,
                               recording={"enabled": True, "fps": 10.})
        self.assertEqual(observer_camera_interval(args), .1)
        self.assertEqual(args.recording["fps"], 10.)
        args.camera_every = 1
        self.assertEqual(observer_camera_interval(args), .05)

    def test_nondivisible_recording_rate_rounds_toward_faster_capture(self):
        for timestep, fps, expected in ((.05, 7., .1), (.03, 7., .12), (.05, 100., .05)):
            with self.subTest(timestep=timestep, fps=fps):
                interval = observer_camera_interval(SimpleNamespace(
                    timestep=timestep, camera_every=100,
                    recording={"enabled": True, "fps": fps}))
                self.assertAlmostEqual(interval, expected)
                self.assertLessEqual(interval, max(timestep, 1. / fps))

    def test_legacy_caller_without_timestep_keeps_every_tick_sensor_capture(self):
        self.assertEqual(observer_camera_interval(SimpleNamespace()), 0.)
        self.assertEqual(observer_camera_interval(SimpleNamespace(
            camera_every=10, recording={"enabled": True})), 0.)


if __name__ == "__main__":
    unittest.main()
