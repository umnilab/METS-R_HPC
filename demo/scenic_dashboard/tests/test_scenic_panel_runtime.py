"""Panel collapse must save display work without changing an experiment."""
from copy import deepcopy
import json
import os
from pathlib import Path
import tempfile
from types import MethodType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from utils.dashboard.metrics import NetworkMetricsSampler
from utils.dashboard.trial_metrics import TrialMetrics
from utils.dashboard.panels import PANEL_KEYS, PanelVisibility
from utils.dashboard.v2x import V2XCollector
from demo.scenic_dashboard.tests.test_scenic_metrics import Client
from demo.scenic_dashboard.tests.test_scenic_v2x_live import Bridge, vehicle


def panels(enabled):
    values = dict.fromkeys(PANEL_KEYS, enabled)
    return SimpleNamespace(values=values, enabled=lambda key: values[key], refresh=lambda **kwargs: values)


class VisibilityReadTests(unittest.TestCase):
    def test_no_visuals_never_reads_or_reenables_panel_sync(self):
        with tempfile.TemporaryDirectory() as directory:
            controls = PanelVisibility(directory, disabled=True)
            (Path(directory) / "dashboard_panels.json").write_text(json.dumps(dict.fromkeys(PANEL_KEYS, True)))
            with patch.object(Path, "stat", side_effect=AssertionError("unexpected controls poll")):
                self.assertEqual(controls.refresh(force=True), dict.fromkeys(PANEL_KEYS, False))
                self.assertFalse(controls.enabled("live_analysis"))

    def test_reads_are_bounded_and_invalid_updates_keep_last_good_values(self):
        with tempfile.TemporaryDirectory() as directory:
            clock = Mock(return_value=0)
            controls = PanelVisibility(directory, clock=clock)
            path = Path(directory) / 'dashboard_panels.json'
            path.write_text(json.dumps(dict.fromkeys(PANEL_KEYS, False)))
            self.assertFalse(controls.enabled('live_analysis'))
            path.write_text(json.dumps(dict.fromkeys(PANEL_KEYS, True)))
            clock.return_value = .1
            with patch.object(Path, 'read_text', side_effect=AssertionError('read too often')):
                self.assertFalse(controls.enabled('network_traffic'))
            controls.refresh(force=True)
            self.assertTrue(controls.enabled('network_traffic'))
            path.write_text('{"live_analysis":"false"}')
            clock.return_value = 1
            self.assertTrue(controls.enabled('live_analysis'))


class MetricVisibilityTests(unittest.TestCase):
    def test_initially_closed_uses_labeled_monitoring_window_baseline(self):
        metrics = NetworkMetricsSampler()
        metrics.pause(0)
        metrics.pause(5)
        client = Client()
        client.arrivals[1][0] += 40
        first = metrics.sample(client, 10)
        self.assertEqual(first['arrived_vehicles'], 0)
        snapshot = metrics.snapshot()
        self.assertEqual(snapshot['arrival_baseline_time_s'], 10)
        self.assertIn('earlier arrivals excluded', snapshot['arrival_baseline_label'])
        self.assertEqual(snapshot['monitoring_gaps'], [dict(start_time_s=0., end_time_s=10.)])
        client.arrivals[1][0] += 2
        self.assertEqual(metrics.sample(client, 11)['arrived_vehicles'], 2)

    def test_pause_resets_smoothing_keeps_trial_baseline_and_records_null_gap(self):
        metrics, client = NetworkMetricsSampler(), Client()
        metrics.sample(client, 0)
        metrics.pause(1)
        client.arrivals[1][0] += 7
        client.speeds = {key: 30 for key in client.speeds}
        resumed = metrics.sample(client, 20)
        self.assertEqual(resumed['arrived_vehicles'], 7)
        self.assertEqual(resumed['smoothed_speed_mps'], 30)
        self.assertEqual(metrics.snapshot()['arrival_baseline_label'], 'Trial start')
        self.assertEqual([row['mean_speed_mps'] for row in metrics.snapshot()['samples']], [10, None, None, 30])


class ObserverVisibilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        previous = Path.cwd()
        try:
            from demo.scenic_dashboard.support import cosim_runtime
            cls.cosim_runtime = cosim_runtime
            cls.FileDashboard, cls.Observer = scenic_runner._runtime_types(cosim_runtime)
        finally:
            os.chdir(previous)

    def test_no_visuals_skips_policy_preview_capture_without_changing_policy(self):
        policy = object()
        ego = SimpleNamespace(pcla=policy)
        actor = Mock()
        runtime = SimpleNamespace(
            _ego=lambda: (ego, actor), initial_actor_pose={}, tap=None, recorder=None,
            panels=panels(False), dashboard=None, ego_vehicle_id=7, simulation=object(),
        )
        self.Observer._ensure_controller(runtime)
        self.assertIs(ego.pcla, policy)
        self.assertIsNone(runtime.tap)

    def test_no_visuals_skips_step_progress_sync_but_keeps_trial_observation(self):
        runtime = SimpleNamespace(
            _refresh_panels=Mock(), _ensure_controller=Mock(), _ego=lambda: (None, object()),
            simulation=SimpleNamespace(objects=[SimpleNamespace(name="ego")]),
            spec=SimpleNamespace(candidate=None), _ordinary_step=Mock(), _record_video=Mock(),
            stats=SimpleNamespace(steps=20), args=SimpleNamespace(live_visuals=False, timestep=.05, dashboard_every=1),
            v2x_collector=None, panels=panels(False), progress=Mock(), _last_progress_time=float("-inf"),
        )
        self.Observer.after_step(runtime)
        runtime._ordinary_step.assert_called_once()
        runtime._record_video.assert_called_once()
        runtime.progress.assert_not_called()

    def test_closed_analysis_preserves_original_stop_outcome_and_formal_score(self):
        point = lambda x: SimpleNamespace(x=x, y=0., z=0.)
        target = point(0)
        candidate = SimpleNamespace(route_waypoint=SimpleNamespace(
            transform=SimpleNamespace(location=target, rotation=SimpleNamespace(yaw=0)), lane_width=3.5),
            route_location=target, visual_location=target, label='stop')
        spec = SimpleNamespace(candidate=candidate, run_number=1, round_number=1, phase='attack', safety_scenario='none')
        actor = Mock()
        actor.get_location.return_value = point(-4)
        actor.get_velocity.return_value = point(0)
        def runtime(visible):
            client = Mock(wraps=Client())
            client.query_visualization_vehicles = Mock(return_value=[dict(speed=0), dict(speed=10)])
            client.render = Mock()
            obj = SimpleNamespace(panels=panels(visible), stats=self.cosim_runtime.RunStats(), spec=spec,
                args=SimpleNamespace(timestep=.05, dashboard_every=1, render_every=1, camera_every=1,
                                     free_flow_speed_mps=10),
                simulation=SimpleNamespace(metsr_client=client, bubble_spawn_queue=[1, 2], carla_actors=[1]),
                _ego=lambda: (None, actor), dashboard=Mock(), _update_camera=Mock(), _telemetry=Mock(return_value={}),
                render_error='', ego_vehicle_id=1, overhead_png=None, camera_views={})
            obj._observe_stop = MethodType(self.Observer._observe_stop, obj)
            obj._sample_trial_network = MethodType(self.Observer._sample_trial_network, obj)
            obj._trial_network_time = obj._trial_network_snapshot = obj._trial_network_error = None
            obj.trial_metrics = TrialMetrics(10)
            obj.trial_metrics.begin(client)
            return obj
        original, closed = runtime(True), runtime(False)
        for x, speed in [(-4, 0), (2, 5)]:
            actor.get_location.return_value = point(x)
            actor.get_velocity.return_value = point(speed)
            self.cosim_runtime.RunRuntime.after_step(original)
            self.Observer._ordinary_step(closed, actor)
        # Outcome/queue diagnostics remain unchanged; formal whole-network
        # speed statistics now live separately from Demo4's legacy score.
        ignored = {"network_delay_s", "speed_sum_mps", "speed_samples"}
        self.assertEqual({key: value for key, value in vars(original.stats).items() if key not in ignored},
                         {key: value for key, value in vars(closed.stats).items() if key not in ignored})
        self.assertTrue(closed.stats.crossed_stop)
        self.assertTrue(closed.stats.stopped_at_target)
        self.assertTrue(closed.stats.resumed_after_stop)
        self.assertAlmostEqual(closed.trial_metrics.summary()["congestion_score_s"], .1)
        self.assertAlmostEqual(closed.stats.queue_vehicle_s, .2)
        closed.simulation.metsr_client.query_visualization_vehicles.assert_not_called()
        closed.dashboard.publish.assert_not_called()
        closed._telemetry.assert_not_called()
        closed._update_camera.assert_not_called()
        closed.simulation.metsr_client.render.assert_not_called()

    def test_hidden_recording_keeps_post_attack_camera_and_skips_overlay(self):
        runtime = object.__new__(self.Observer)
        runtime.panels = panels(False)
        runtime.spec = SimpleNamespace(candidate=object())
        runtime.args = SimpleNamespace(timestep=.05)
        runtime.stats = SimpleNamespace(steps=2)
        runtime.recorder = Mock()
        runtime.recorder.due.return_value = True
        runtime.panel = Mock(latest_camera=object(), latest_camera_frame=20,
                             latest_camera_snapshot=SimpleNamespace(pixels=b'raw-birdseye', frame=20))
        runtime.panel.camera_png.return_value = b'raw-birdseye'
        runtime.panel.camera_snapshot_png.return_value = b'raw-birdseye'
        runtime.tap = Mock()
        runtime.tap.snapshots.return_value = {'front': ('Actual attacked input', b'attacked-rgb', 19)}
        actor = SimpleNamespace(id=10)
        with patch.object(self.cosim_runtime, 'annotate_overhead_target', side_effect=AssertionError('display overlay while hidden')), \
                patch.object(self.cosim_runtime, 'image_array_to_png', side_effect=lambda pixels: pixels):
            runtime._record_video(actor)
        runtime.recorder.capture.assert_called_once_with(.1, {
            'front': ('Actual attacked input', b'attacked-rgb', 19),
            'birdseye': ("Ego bird's-eye view", b'raw-birdseye', 20)})

    def test_hidden_chart_does_not_sample_or_publish_and_resume_is_immediate(self):
        runtime = object.__new__(self.Observer)
        runtime.panels = panels(False)
        runtime.stats = SimpleNamespace(steps=0)
        runtime.args = SimpleNamespace(timestep=.05, session_dir='unused')
        runtime._attached = True
        runtime.simulation = SimpleNamespace(metsr_client=Client())
        runtime.v2x_collector, runtime.recorder, runtime.panel = None, None, None
        runtime.network_metrics = NetworkMetricsSampler()
        runtime._publish_network_metrics = Mock()
        with patch.object(runtime.network_metrics, 'sample', wraps=runtime.network_metrics.sample) as sample:
            runtime._refresh_panels()
            runtime.stats.steps = 120
            runtime._refresh_panels()
            sample.assert_not_called()
            runtime._publish_network_metrics.assert_not_called()
            runtime.panels.values['network_traffic'] = True
            runtime._refresh_panels()
            sample.assert_called_once_with(runtime.simulation.metsr_client, 6., ego_speed_mps=None)
        runtime._publish_network_metrics.assert_called_once()
        self.assertEqual(runtime.network_metrics.arrival_baseline_time_s, 6.)
        self.assertEqual(runtime.network_metrics.departure_baseline_time_s, 6.)
        self.assertIsNone(runtime.network_metrics.snapshot()['samples'][-1]['ego_speed_mps'])


class V2XVisibilityTests(unittest.TestCase):
    def create(self, directory, name, visible):
        bridge = Bridge('sim5g_pc5')
        collector = V2XCollector(dict(backend='sim5g_pc5', host='unused', port=1, connect_timeout_s=1,
            request_timeout_s=1, max_vehicles=8, max_messages=4, traffic_mode='ego_neighbors',
            neighbor_count=2, radius_m=300, continuous=True), client=bridge)
        collector.set_live_enabled(visible)
        collector.on_update = Mock()
        collector.start_run(Path(directory) / f'{name}.jsonl',
            SimpleNamespace(run_number=1, round_number=1, phase='scenario', seed=33))
        self.addCleanup(collector.close)
        return collector, bridge

    def test_hidden_v2x_preserves_exact_network_requests_counters_and_durable_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            shown, shown_bridge = self.create(directory, 'shown', True)
            hidden, hidden_bridge = self.create(directory, 'hidden', False)
            records = [vehicle(10, 0), vehicle(20, 5)]
            with patch('utils.dashboard.v2x.query_network_vehicles', return_value=records):
                for step in (.1, .2):
                    shown.sample(object(), step, 10)
                    with patch('utils.dashboard.v2x._safe_json', side_effect=AssertionError('live formatting')):
                        hidden.sample(object(), step, 10)
                        hidden.summary()
            self.assertEqual(shown_bridge.calls, hidden_bridge.calls)
            self.assertEqual(shown.summary()['counters'], hidden.summary()['counters'])
            self.assertEqual(len(hidden._events), 0)
            hidden.on_update.assert_not_called()
            shown.finish_run()
            hidden.finish_run()
            rows = [json.loads(line) for line in (Path(directory) / 'hidden.jsonl').read_text().splitlines()]
            ticks = [row for row in rows if row['type'] == 'tick']
            self.assertEqual(len(ticks), 2)
            self.assertEqual(sum(len(row['result']['received_bsms']) for row in ticks), 4)
            hidden.set_live_enabled(True)
            hidden.on_update.assert_called_once()
            self.assertEqual(hidden.on_update.call_args.args[0]['counters']['received'], 4)

    def test_queued_command_is_acknowledged_while_live_publishing_is_paused(self):
        with tempfile.TemporaryDirectory() as directory:
            collector, bridge = self.create(directory, 'hidden', False)
            collector.on_command_update = Mock()
            with patch('utils.dashboard.v2x.query_network_vehicles',
                       return_value=[vehicle(10, 0), vehicle(20, 5)]):
                collector.sample(object(), .1, 10)
                collector.queue_command(dict(command_id='off', run=1, action='set_continuous', enabled=False))
                collector.queue_command(dict(command_id='manual', run=1, action='send_once', sender_id=1, receiver_id=2))
                collector.sample(object(), .2, 10)
            self.assertEqual(len(bridge.calls[-1]['bsm_messages']), 1)
            acks = collector.on_command_update.call_args.args[0]['commands']
            self.assertEqual(next(ack['status'] for ack in acks if ack['command_id'] == 'manual'), 'delivered')
            collector.on_update.assert_not_called()
            collector.finish_run()


if __name__ == '__main__':
    unittest.main()
