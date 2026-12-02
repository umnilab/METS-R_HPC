"""Formal metrics must survive worker lifecycle, export, and panel visibility."""
import csv
import json
import math
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from utils.dashboard.trial_metrics import TrialMetrics
from demo.scenic_dashboard.tests.test_scenic_metrics import Client


class BaseRuntime:
    def finish(self, status="finished", error=""):
        self.summary = dict(status=status, error=error, congestion_score_s=999,
                            network_delay_s=999, queue_vehicle_s=self.stats.queue_vehicle_s,
                            patched_frames=5)
        return self.summary


class TrialResultsTests(unittest.TestCase):
    def runtime(self, *, visible=False, candidate=None):
        Observer = scenic_runner._runtime_types(SimpleNamespace(
            ScenicDashboard=object, RunRuntime=BaseRuntime))[1]
        runtime = object.__new__(Observer)
        runtime.args = SimpleNamespace(timestep=.1, dashboard_every=2, render_every=1,
            camera_every=1, free_flow_speed_mps=10, ego_controller="autopilot", attack_min_valid_frames=1)
        runtime.stats = SimpleNamespace(steps=0, queue_vehicle_s=0., ego_stopped_s=0.,
            max_bubble_queue=0, max_carla_actors=0, congestion_score_s=999., network_delay_s=999.,
            avg_network_speed_mps=999.)
        runtime.spec = SimpleNamespace(candidate=candidate, run_number=1, round_number=1, seed=33,
            phase="scenario", safety_scenario="none", security_scenario="none", attack_enabled=False)
        runtime.simulation = SimpleNamespace(metsr_client=Mock(wraps=Client()),
            bubble_spawn_queue=[1, 2], carla_actors=[1, 2, 3])
        runtime.panels = SimpleNamespace(enabled=lambda key: visible)
        runtime.dashboard = Mock()
        runtime._update_camera = Mock()
        runtime._telemetry = Mock(return_value={})
        runtime._observe_stop = Mock()
        runtime._refresh_panels = Mock()
        runtime._save_artifact_summary = Mock()
        runtime._release_teardown = Mock()
        runtime._publish_network_metrics = Mock()
        runtime.network_metrics = Mock()
        runtime._attached, runtime.closed, runtime._trial_metrics_finalized = True, False, False
        runtime._trial_network_time = runtime._trial_network_snapshot = runtime._trial_network_error = None
        runtime.trial_metrics = TrialMetrics(10)
        runtime.trial_metrics.begin(runtime.simulation.metsr_client)
        runtime.summary, runtime.route_path, runtime.initial_actor_pose = None, None, None
        runtime.patch_requested, runtime._owns_tap, runtime._v2x_failed = False, False, False
        runtime.test_events, runtime.agent_compatibility = {}, {}
        runtime.recorder, runtime.v2x_collector, runtime.panel, runtime.tap = None, None, None, None
        runtime.ego_vehicle_id, runtime.overhead_png, runtime.camera_views = 10, None, {}
        return runtime

    def steps(self, runtime):
        for speed in (2, 4, 6):
            actor = SimpleNamespace(get_velocity=lambda: SimpleNamespace(x=speed, y=0., z=0.))
            runtime._ordinary_step(actor)

    def test_closed_panels_keep_results_and_final_fractional_interval(self):
        results = []
        for visible in (False, True):
            runtime = self.runtime(visible=visible)
            self.steps(runtime)
            self.assertIsNone(runtime.trial_metrics.summary()["congestion_score_s"])
            runtime.simulation.metsr_client._mock_wraps.arrivals[1][0] += 4
            row = runtime.finish()
            results.append(runtime.trial_metrics.summary())
            self.assertAlmostEqual(row["duration_s"], .3)
            self.assertAlmostEqual(row["total_vehicle_travel_time_s"], .9)
            self.assertAlmostEqual(row["congestion_score_s"], .3)
            self.assertAlmostEqual(row["queue_vehicle_s"], .6)
            self.assertEqual(row["spawned_vehicles"], 3)
            self.assertEqual(row["arrived_vehicles"], 4)
            self.assertEqual(row["ego_speed_mean_mps"], 4)
            self.assertAlmostEqual(row["ego_speed_std_mps"], math.sqrt(8 / 3))
            self.assertEqual(row["metrics_status"], "complete")
            self.assertEqual(runtime.simulation.metsr_client.query_on_road_vehicles.call_count, 3)
            if not visible:
                runtime.dashboard.publish.assert_not_called()
        self.assertEqual(results[0], results[1])

    def test_candidate_summary_uses_network_only_and_pre_teardown_snapshot(self):
        runtime = self.runtime(candidate=object())
        self.steps(runtime)
        runtime.close()
        # Scenic can tear down the simulator before run_batch calls finish.
        for method in ("query_on_road_vehicles", "query_cosim_vehicle", "query_vehicle", "query_zone"):
            getattr(runtime.simulation.metsr_client, method).side_effect = AssertionError("after teardown")
        row = runtime.finish()
        self.assertAlmostEqual(row["congestion_score_s"], .3)
        self.assertEqual(row["metrics_status"], "complete")
        self.assertEqual(row["avg_network_speed_mps"], 10)
        self.assertEqual(row["meaningful_patched_frames"], 0)
        runtime._release_teardown.assert_called_once()

    def test_failed_trial_preserves_input_contract_and_sensor_evidence(self):
        runtime = self.runtime()
        runtime.agent_input_contract = {"fixed_delta_seconds": .05,
            "sensor_frames": {"batch_count": 12, "mixed_frame_batches": 1, "max_frame_lag": 2}}
        runtime.agent_startup_seconds = {"setup_agent": 12.3, "setup_route": .2, "setup_sensors": .7}
        self.steps(runtime)
        row = runtime.finish(status="failed", error="invalid policy output")
        saved = json.loads(json.dumps(row))
        self.assertEqual(saved["agent_input_contract"], runtime.agent_input_contract)
        self.assertEqual(saved["agent_startup_seconds"], runtime.agent_startup_seconds)
        self.assertEqual(saved["status"], "failed")

    def test_incomplete_network_does_not_silently_use_local_carla_or_rank(self):
        runtime = self.runtime()
        runtime.simulation.metsr_client._mock_wraps.omit_vehicle = True
        self.steps(runtime)
        row = runtime.finish()
        self.assertIsNone(row["congestion_score_s"])
        self.assertIsNone(row["total_vehicle_travel_time_s"])
        self.assertEqual(row["metrics_status"], "partial")
        row.update(phase="attack")
        scenic_runner.update_rankings([row], paired=False)
        self.assertIsNone(row["rank"])
        self.assertIsNone(row["attack_delta_s"])

    def test_native_destroy_captures_metrics_before_metsr_reset_and_restores_hook(self):
        runtime = self.runtime()
        client = runtime.simulation.metsr_client
        events = []
        camera = SimpleNamespace(id=12, type_id="sensor.camera.rgb", parent=None,
                                 attributes={"sensor_tick": "0.5", "image_size_x": "960"})
        vehicle = SimpleNamespace(id=10, type_id="vehicle.test")

        def inventory():
            events.append("inventory")
            return [vehicle, camera]

        world = SimpleNamespace(get_actors=Mock(side_effect=inventory),
            get_settings=Mock(return_value=SimpleNamespace(
                synchronous_mode=True, fixed_delta_seconds=.1, no_rendering_mode=False)))
        panel = SimpleNamespace(camera_actor=camera, vehicle_camera_actor=None, lidar_actor=None,
                                close=Mock(side_effect=lambda: events.append("panel_close")))
        runtime.panel = panel

        class Simulation:
            def step(self):
                pass

            def destroy(self, reason=None):
                events.append("native_destroy")
                client._mock_wraps.arrivals = {1: [0, 0], 2: [0, 0]}
                world.get_actors.side_effect = AssertionError("actors already destroyed")
                world.get_settings.side_effect = AssertionError("world already reset")
                camera.attributes.clear()
                return reason

        original = Simulation.destroy
        simulation = Simulation()
        simulation.metsr_client = client
        simulation.carla_world = world
        simulation.render = False
        runtime.simulation = simulation
        restore = scenic_runner._install_native_hooks(Simulation,
            SimpleNamespace(create_scenic_pcla=Mock()), SimpleNamespace(current=runtime),
            SimpleNamespace(), SimpleNamespace())
        try:
            with patch.object(scenic_runner, "carla_runtime_snapshot",
                              wraps=scenic_runner.carla_runtime_snapshot) as capture:
                self.steps(runtime)
                capture.assert_not_called()
                world.get_actors.assert_not_called()
                client._mock_wraps.arrivals[1][0] += 4
                self.assertEqual(simulation.destroy(reason="cleanup"), "cleanup")
                self.assertEqual(runtime.trial_metrics.summary()["arrived_vehicles"], 4)
                self.assertAlmostEqual(runtime.trial_metrics.summary()["total_vehicle_travel_time_s"], .9)
                runtime.close()
                row = runtime.finish()
                capture.assert_called_once_with(simulation, panel)
                world.get_actors.assert_called_once_with()
                self.assertEqual(events, ["inventory", "native_destroy", "panel_close"])
                self.assertIsNone(runtime.panel)
                with tempfile.TemporaryDirectory() as directory:
                    scenic_runner._write_results(Path(directory), [row])
                    saved = json.loads((Path(directory) / "results.json").read_text())[0]
                diagnostics = saved["carla_runtime"]
                self.assertEqual(diagnostics["actor_counts"]["vehicles"], 1)
                self.assertEqual(diagnostics["actor_counts"]["observer_sensors"], 1)
                self.assertEqual(diagnostics["sensors"][0]["attributes"]["sensor_tick"], "0.5")
                self.assertEqual(diagnostics["sensors"][0]["ownership"], "observer_panel")
                self.assertAlmostEqual(diagnostics["simulation_time_s"], .3)
                self.assertFalse(diagnostics["native_render_enabled"])
                self.assertFalse(diagnostics["world_settings"]["no_rendering_mode"])
                self.assertEqual(diagnostics["errors"], [])
        finally:
            restore()
        self.assertIs(Simulation.destroy, original)

    def test_new_pair_requires_same_duration_reference_and_version(self):
        base = dict(round=1, seed=33, candidate_index=None, safety_scenario="none",
                    security_scenario="periodic_brake", status="finished", duration_s=10.,
                    metrics_version="network_speed_loss_v1", free_flow_speed_mps=13.4)
        baseline = dict(base, phase="baseline", congestion_score_s=5.)
        attack = dict(base, phase="attack", congestion_score_s=8.)
        for changes in ({"duration_s": 9.}, {"free_flow_speed_mps": 20.},
                        {"metrics_version": "legacy"}, {"congestion_score_s": None}):
            rows = [dict(baseline), dict(attack, **changes)]
            scenic_runner.update_rankings(rows, True)
            self.assertTrue(all(row["attack_delta_s"] is None for row in rows))
        rows = [dict(baseline), dict(attack)]
        scenic_runner.update_rankings(rows, True)
        self.assertEqual([row["attack_delta_s"] for row in rows], [3., 3.])
        scenic_runner.update_rankings([attack], False)
        self.assertEqual(attack["rank"], 1)
        self.assertIsNone(attack["attack_delta_s"])

    def test_results_exports_keep_formal_fields_and_missing_values(self):
        runtime = self.runtime()
        self.steps(runtime)
        row = runtime.finish()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scenic_runner._write_results(root, [row])
            saved = json.loads((root / "results.json").read_text())
            self.assertEqual(saved[0]["metrics_version"], "network_speed_loss_v1")
            with (root / "results.csv").open(newline="") as stream:
                exported = next(csv.DictReader(stream))
            self.assertEqual(exported["spawned_vehicles"], "3")
            self.assertAlmostEqual(float(exported["total_vehicle_travel_time_s"]), .9)
            self.assertEqual(exported["attack_delta_s"], "")

    def test_reference_speed_is_positive_finite_and_saved(self):
        self.assertEqual(scenic_dashboard.validate_config({})["experiment"]["free_flow_speed_mps"], 13.4)
        for value in (0, -1, True, "13.4", float("inf"), float("nan")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({"experiment": {"free_flow_speed_mps": value}})
        self.assertEqual(scenic_dashboard.validate_config({"experiment": {"free_flow_speed_mps": 20}})
                         ["experiment"]["free_flow_speed_mps"], 20)


if __name__ == "__main__":
    unittest.main()
