"""Independent camera/display cadence must preserve metrics, controls and V2X."""
import io
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from utils.dashboard.metrics import NetworkMetricsSampler
from utils.dashboard.recording import RunVideoRecorder
from demo.scenic_dashboard.tests import test_scenic_fleet as fleet_fixtures


class _BaseRuntime:
    def __init__(self, *args):
        pass


class CadenceTests(unittest.TestCase):
    def arguments(self, timestep=.05):
        config = scenic_dashboard.default_config()
        config["scenic"].update(timestep=timestep, ego_controller="autopilot")
        config["experiment"]["free_flow_speed_mps"] = 10
        # Exercise the legacy 10 Hz display workload explicitly; new sessions
        # default to 2 Hz without changing formal metric observations.
        config["performance"]["display_hz"] = 10
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        return scenic_runner._arguments(config, Path(directory.name))

    def runtime(self, *, visible=True, v2x=False):
        runtime = fleet_fixtures.FleetSharingTests.runtime(None, visible=visible)
        runtime.args = self.arguments()
        runtime.args.v2x["every_n_steps"] = 2
        # Use the actual Observer initialization, so the chart cadence is not
        # duplicated as an independently hardcoded test-only setting.
        Observer = scenic_runner._runtime_types(SimpleNamespace(
            ScenicDashboard=object, RunRuntime=_BaseRuntime))[1]
        configured = Observer(runtime.args, runtime.spec, Mock(), Mock(), Path("unused"), Mock())
        runtime._metrics_every = configured._metrics_every
        client = runtime.simulation.metsr_client
        client.render = Mock()
        runtime.network_metrics = Mock(wraps=NetworkMetricsSampler())
        runtime.network_metrics.sample(client, 0)
        if not v2x:
            runtime.v2x_collector = None
        client.reset_mock()
        return runtime

    @staticmethod
    def steps(runtime, count):
        for _ in range(count):
            runtime.after_step()

    @staticmethod
    def chart_times(runtime):
        return [round(call.args[1], 8) for call in runtime.network_metrics.sample.call_args_list]

    def test_intervals_round_up_from_timestep(self):
        for timestep, display, chart in ((.05, 2, 100), (.1, 1, 50), (.03, 4, 167), (.3, 1, 17), (2., 1, 3)):
            with self.subTest(timestep=timestep):
                args = self.arguments(timestep)
                self.assertEqual((args.dashboard_every, args.render_every), (display, display))
                self.assertEqual(args.network_metrics_every, chart)
                self.assertEqual(args.camera_every, display)
                self.assertEqual(args.trial_metrics_every, display)
                self.assertGreaterEqual(display * timestep, .1)
                self.assertGreaterEqual(chart * timestep, 5)

    def test_two_hz_display_keeps_full_metric_and_control_cadence(self):
        runtime = self.runtime()
        config = scenic_dashboard.default_config()
        args = scenic_runner._arguments(config, Path(runtime.args.session_dir))
        self.assertEqual(args.display_hz, 2)
        self.assertEqual(args.camera_hz, 10)
        self.assertEqual((args.camera_every, args.dashboard_every, args.render_every), (2, 10, 10))
        self.assertEqual(args.trial_metrics_every, 2)
        runtime.args = args
        self.steps(runtime, 103)
        client = runtime.simulation.metsr_client
        self.assertEqual(client.query_on_road_vehicles.call_count, 51)
        self.assertEqual(client.render.call_count, 10)
        self.assertEqual(runtime.dashboard.publish.call_count, 10)
        self.assertEqual(runtime._update_camera.call_count, 51)
        self.assertEqual(runtime.dashboard.publish_frames.call_count, 41)
        self.assertEqual(runtime._telemetry.call_count, 10)
        self.assertEqual(runtime._record_video.call_count, 103)
        self.assertEqual(runtime._ensure_controller.call_count, 103)

    def test_slow_completed_actions_publish_throttled_progress_before_display_is_due(self):
        runtime = self.runtime()
        runtime.args = scenic_runner._arguments(
            scenic_dashboard.default_config(), Path(runtime.args.session_dir))
        # Keep every renderer, camera and formal-query cadence beyond these
        # first three steps so progress cannot accidentally trigger their work.
        runtime.args.camera_every = runtime.args.trial_metrics_every = 10
        self.assertEqual(runtime.args.dashboard_every, 10)
        with patch.object(scenic_runner.time, "monotonic", side_effect=[100., 100.1, 100.3]):
            self.steps(runtime, 3)
        self.assertEqual([round(call.args[0], 8) for call in runtime.progress.call_args_list], [.05, .15])
        self.assertEqual(runtime._last_progress_time, 100.3)
        client = runtime.simulation.metsr_client
        client.query_on_road_vehicles.assert_not_called()
        client.query_cosim_vehicle.assert_not_called()
        client.query_vehicle.assert_not_called()
        client.render.assert_not_called()
        runtime.dashboard.publish.assert_not_called()
        runtime.dashboard.publish_frames.assert_not_called()
        runtime._update_camera.assert_not_called()
        runtime._telemetry.assert_not_called()

    def test_camera_only_steps_do_not_query_fleet_render_map_or_recompute_telemetry(self):
        runtime = self.runtime()
        config = scenic_dashboard.default_config()
        config["performance"]["camera_hz"] = 20
        runtime.args = scenic_runner._arguments(config, Path(runtime.args.session_dir))
        runtime.overhead_png = b"current-overhead"
        runtime.camera_views = {"front": ("Front", b"current-front", 17)}
        self.steps(runtime, 1)  # Camera is due; no metric or map observation is due.
        client = runtime.simulation.metsr_client
        client.query_on_road_vehicles.assert_not_called()
        client.query_cosim_vehicle.assert_not_called()
        client.query_vehicle.assert_not_called()
        client.render.assert_not_called()
        runtime._telemetry.assert_not_called()
        runtime.dashboard.publish.assert_not_called()
        runtime.dashboard.publish_frames.assert_called_once_with(
            overhead_png=b"current-overhead", camera_views=runtime.camera_views)
        self.steps(runtime, 102)
        self.assertEqual(client.query_on_road_vehicles.call_count, 51)
        self.assertEqual(client.render.call_count, 10)
        self.assertEqual(runtime.dashboard.publish.call_count, 10)
        self.assertEqual(runtime.dashboard.publish_frames.call_count, 93)
        self.assertEqual(runtime._update_camera.call_count, 103)
        self.assertEqual(runtime._telemetry.call_count, 10)
        self.assertEqual(runtime._record_video.call_count, 103)
        self.assertEqual(runtime._ensure_controller.call_count, 103)

    def test_custom_camera_and_display_rates_round_independently(self):
        for timestep, camera_hz, display_hz, camera_every, display_every in (
            (.05, 7, 2, 3, 10), (.03, 8, 3, 5, 12), (.1, 60, .5, 1, 20),
        ):
            with self.subTest(timestep=timestep, camera_hz=camera_hz, display_hz=display_hz):
                config = scenic_dashboard.default_config()
                config["scenic"]["timestep"] = timestep
                config["performance"].update(camera_hz=camera_hz, display_hz=display_hz)
                args = scenic_runner._arguments(config, Path("unused"))
                self.assertEqual(args.camera_every, camera_every)
                self.assertEqual((args.render_every, args.dashboard_every), (display_every, display_every))

    def test_display_rate_validation(self):
        for rate in (0, -1, 5e-324, .01, True, "2", float("nan"), float("inf"), 61):
            with self.subTest(rate=rate), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({"performance": {"display_hz": rate}})
        self.assertEqual(scenic_dashboard.validate_config({"performance": {"display_hz": .5}})
                         ["performance"]["display_hz"], .5)

    def test_camera_rate_validation_and_legacy_default(self):
        for rate in (0, -1, 5e-324, .01, True, "10", None, float("nan"), float("inf"), 61):
            with self.subTest(rate=rate), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({"performance": {"camera_hz": rate}})
        validated = scenic_dashboard.validate_config({"performance": {"camera_hz": 5, "display_hz": .5}})
        self.assertEqual(validated["performance"], {"camera_hz": 5, "display_hz": .5, "live_visuals": True})
        legacy = scenic_dashboard.validate_config({"performance": {"display_hz": 2}})
        self.assertEqual(legacy["performance"]["camera_hz"], 10)
        del legacy["performance"]["camera_hz"]
        # Embedded callers can still pass a complete older config directly.
        args = scenic_runner._arguments(legacy, Path("unused"))
        self.assertEqual(args.camera_hz, 10)
        self.assertEqual((args.camera_every, args.dashboard_every), (2, 10))

    def test_tenth_second_speed_and_map_five_second_chart_with_final_fraction(self):
        runtime = self.runtime()
        self.steps(runtime, 103)  # 5.15 s: 51 regular observations and a final tail.
        client = runtime.simulation.metsr_client
        self.assertEqual(client.query_on_road_vehicles.call_count, 51)
        self.assertEqual(client.render.call_count, 51)
        self.assertEqual(runtime.dashboard.publish.call_count, 51)
        self.assertEqual(runtime._update_camera.call_count, 51)
        self.assertEqual(runtime._record_video.call_count, 103)
        self.assertEqual(runtime._ensure_controller.call_count, 103)
        self.assertEqual(self.chart_times(runtime), [0, 5])
        self.assertEqual(runtime._publish_network_metrics.call_count, 1)
        self.assertIsNone(runtime.trial_metrics.summary()["congestion_score_s"])

        runtime.close()
        result = runtime.trial_metrics.summary()
        self.assertEqual(client.query_on_road_vehicles.call_count, 52)
        self.assertEqual(self.chart_times(runtime), [0, 5, 5.15])
        self.assertEqual(runtime._publish_network_metrics.call_count, 2)
        self.assertEqual(result["metrics_status"], "complete")
        self.assertAlmostEqual(result["duration_s"], 5.15)
        self.assertAlmostEqual(result["total_vehicle_travel_time_s"], 3 * 5.15)
        self.assertAlmostEqual(result["congestion_score_s"], 5.15)
        self.assertAlmostEqual(result["metrics_coverage"]["ego_valid_duration_s"], 5.15)
        self.assertEqual(result["metrics_coverage"]["network_samples"], 52)
        # Chart samples at 5 s and shutdown share the exact formal endpoints.
        self.assertTrue(all(call.kwargs.get("network_snapshot") is not None
                            for call in runtime.network_metrics.sample.call_args_list[1:]))
        self.assertEqual([call.kwargs["ego_speed_mps"]
                          for call in runtime.network_metrics.sample.call_args_list[1:]], [2., 2.])

    def test_departures_reuse_tenth_second_samples_between_chart_updates(self):
        runtime = self.runtime()
        client = runtime.simulation.metsr_client
        source = client._mock_wraps
        self.steps(runtime, 2)
        source.fleet["privateVehicleIds"].append(40)
        source.speeds[(True, "40")] = 3.
        self.steps(runtime, 2)
        source.fleet["privateVehicleIds"].remove(40)
        self.steps(runtime, 96)
        self.assertEqual(self.chart_times(runtime), [0, 5])
        self.assertEqual(runtime.network_metrics.snapshot()["samples"][-1]["departed_vehicles"], 1)
        self.assertEqual(client.query_on_road_vehicles.call_count, 50)
        # No extra CARLA velocity read is introduced by the slower chart.
        self.assertEqual(runtime.network_metrics.sample.call_args.kwargs["ego_speed_mps"], 2.)

    def test_reopened_chart_reuses_current_observation_but_not_previous_step(self):
        runtime = self.runtime()
        client = runtime.simulation.metsr_client
        self.steps(runtime, 2)
        self.assertEqual(client.query_on_road_vehicles.call_count, 1)
        runtime._sample_network_metrics(.1)  # Same path used when a panel reopens.
        self.assertEqual(client.query_on_road_vehicles.call_count, 1)
        self.steps(runtime, 1)
        runtime._sample_network_metrics(.15)
        self.assertEqual(client.query_on_road_vehicles.call_count, 2)
        self.assertEqual(self.chart_times(runtime), [0, .1, .15])

    def test_v2x_keeps_two_tick_schedule_and_shares_coincident_network_queries(self):
        runtime = self.runtime(v2x=True)
        self.steps(runtime, 103)
        client = runtime.simulation.metsr_client
        self.assertEqual([round(time, 8) for time, _ in runtime.v2x_collector.samples],
                         [number / 10 for number in range(1, 52)])
        # Fifty-one V2X observations; neither 51 formal nor one chart update
        # adds a second full-fleet RPC at the same completed simulation step.
        self.assertEqual(client.query_on_road_vehicles.call_count, 51)
        self.assertEqual(client.query_cosim_vehicle.call_count, 51)
        self.assertEqual(client.query_vehicle.call_count, 102)
        self.assertTrue(all(call.kwargs["transform_coords"]
                            for call in client.query_vehicle.call_args_list))
        self.assertEqual(self.chart_times(runtime), [0, 5])
        runtime._finalize_trial_metrics()
        self.assertEqual(client.query_on_road_vehicles.call_count, 52)
        self.assertAlmostEqual(runtime.trial_metrics.summary()["duration_s"], 5.15)
        self.assertEqual(runtime.trial_metrics.summary()["metrics_status"], "complete")

    def test_short_trial_still_observes_its_final_network_interval(self):
        runtime = self.runtime()
        self.steps(runtime, 1)
        client = runtime.simulation.metsr_client
        self.assertEqual(client.query_on_road_vehicles.call_count, 0)
        client.render.assert_not_called()
        runtime.dashboard.publish.assert_not_called()
        runtime.close()
        result = runtime.trial_metrics.summary()
        self.assertEqual(client.query_on_road_vehicles.call_count, 1)
        self.assertEqual(self.chart_times(runtime), [0, .05])
        self.assertAlmostEqual(result["duration_s"], .05)
        self.assertAlmostEqual(result["total_vehicle_travel_time_s"], .15)
        self.assertEqual(result["metrics_status"], "complete")

    def test_closed_panels_keep_recording_clock_and_formal_metrics_running(self):
        runtime = self.runtime(visible=False)
        # Use the recorder's real due/capture clock with no image encoders;
        # frame encoding itself is covered by the recording tests.
        recorder = object.__new__(RunVideoRecorder)
        recorder.fps, recorder._last_slot = 10., -1
        recorder._closed, recorder._views, recorder._timing = False, {}, io.StringIO()
        runtime.recorder = Mock(wraps=recorder)
        del runtime._record_video  # Exercise Observer._record_video itself.
        self.steps(runtime, 43)  # 2.15 s at 20 simulation ticks/s.
        times = [round(call.args[0], 8) for call in runtime.recorder.capture.call_args_list]
        self.assertEqual(times, [.05] + [number / 10 for number in range(1, 22)])
        self.assertEqual(runtime.recorder.due.call_count, 43)
        self.assertEqual(runtime._update_camera.call_count, 22)
        runtime.dashboard.publish.assert_not_called()
        runtime.dashboard.publish_frames.assert_not_called()
        runtime.simulation.metsr_client.render.assert_not_called()
        self.assertEqual(runtime.simulation.metsr_client.query_on_road_vehicles.call_count, 21)
        self.assertEqual(self.chart_times(runtime), [0])
        runtime._finalize_trial_metrics()
        self.assertAlmostEqual(runtime.trial_metrics.summary()["total_vehicle_travel_time_s"], 6.45)

    def test_hidden_preview_stops_frame_work_and_reopening_preserves_metric_cadence(self):
        runtime = self.runtime(visible=False)
        config = scenic_dashboard.default_config()
        runtime.args = scenic_runner._arguments(config, Path(runtime.args.session_dir))
        visibility = {"live_analysis": False}
        runtime.panels = SimpleNamespace(enabled=lambda name: visibility.get(name, False))
        self.steps(runtime, 10)
        runtime._update_camera.assert_not_called()
        runtime.dashboard.publish.assert_not_called()
        runtime.dashboard.publish_frames.assert_not_called()
        runtime.simulation.metsr_client.render.assert_not_called()
        self.assertEqual(runtime.simulation.metsr_client.query_on_road_vehicles.call_count, 5)
        visibility["live_analysis"] = True
        self.steps(runtime, 10)
        self.assertEqual(runtime._update_camera.call_count, 5)
        self.assertEqual(runtime.dashboard.publish.call_count, 1)
        self.assertEqual(runtime.dashboard.publish_frames.call_count, 4)
        self.assertEqual(runtime.simulation.metsr_client.render.call_count, 1)
        self.assertEqual(runtime.simulation.metsr_client.query_on_road_vehicles.call_count, 10)
        self.assertEqual(runtime._record_video.call_count, 20)
        self.assertEqual(runtime._ensure_controller.call_count, 20)


if __name__ == "__main__":
    unittest.main()
