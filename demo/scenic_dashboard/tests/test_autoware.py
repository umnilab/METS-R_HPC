"""The dashboard owns a worker. Zenoh retains the Town01 clock and controls."""
from pathlib import Path
import json
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.autoware import run
from demo.scenic_dashboard.main import BatchManager, validate_config
from demo.scenic_dashboard.support.experiment_runner import probe_carla_connection, run_batch


class AutowareTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.raw = dict(scenic=dict(ego_controller="autoware"), autoware=dict(route="straight"),
                        connection=dict(pcla_dir=str(self.root)))

    def test_round_trip_does_not_enable_background_demand(self):
        config = validate_config(self.raw)
        self.assertEqual(config["scenic"]["mobility_demand_rate"], 0)
        self.assertEqual(config["scenic"]["num_commuters"], 0)
        self.assertEqual(config["scenic"]["length"], 90)
        self.assertEqual(config, validate_config(config))
        self.assertEqual(validate_config({})["scenic"]["ego_controller"], "autopilot")

    def signal_config(self):
        example = Path(__file__).resolve().parents[1] / "examples/autoware_town01_signal.json"
        raw = json.loads(example.read_text())
        raw["connection"] = self.raw["connection"]
        return validate_config(raw)

    def lidar_config(self):
        example = Path(__file__).resolve().parents[1] / "examples/autoware_town01_lidar.json"
        raw = json.loads(example.read_text())
        raw["connection"] = self.raw["connection"]
        return validate_config(raw)

    def test_only_autoware_roof_lidar_is_eligible(self):
        config = self.lidar_config()
        self.assertEqual(config, validate_config(config))
        for group, key, value in (("autoware", "route", "right"), ("autoware", "lidar_offset_m", 0),
                                  ("autoware", "lidar_offset_m", -2), ("sensor", "id", "other"),
                                  ("sensor", "kind", "speedometer"), ("trigger", "mode", "ttc")):
            raw = self.lidar_config()
            target = raw["autoware"] if group == "autoware" else raw["scenic"]["test_parameters"][group]
            target[key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                validate_config(raw)
        with self.assertRaisesRegex(ValueError, "sensor.kind"):
            validate_config({"scenic":{"test_parameters":{"sensor":{"kind":"lidar"}}}})

    def test_measured_lidar_pair_and_missing_odometry(self):
        def drive(*args, lidar_plan, **kwargs):
            self.assertEqual(lidar_plan.offset_m, .3)
            baseline = lidar_plan.phase == "baseline"
            return dict(final=dict(t=42, v=0, goal_m=.5), stopped_at_goal=True,
                        travel_m=63, vmax=3, engaged_s=4, max_offset_m=.2 if baseline else .4,
                        lidar=dict(lidar_verified=True, localization_samples=60,
                                   localization_mean_m=.04 if baseline else .24))

        config = self.lidar_config()
        with patch.object(run, "run_trial", side_effect=drive):
            self.assertEqual(run_batch(config, self.root), 0)
        rows = json.loads((self.root / "results.json").read_text())
        self.assertAlmostEqual(rows[1]["localization_delta_m"], .2)
        self.assertAlmostEqual(rows[1]["lane_offset_delta_m"], .2)
        self.assertNotIn("crossing_delta_s", rows[1])
        no_odom = drive(lidar_plan=SimpleNamespace(offset_m=.3, phase="baseline"))
        no_odom["lidar"].update(localization_samples=0, localization_mean_m=None)
        with patch.object(run, "run_trial", return_value=no_odom) as trial:
            self.assertEqual(run_batch(config, self.root), 1)
            trial.assert_called_once()
        self.assertEqual(json.loads((self.root / "results.json").read_text())[0]["status"], "inconclusive")

    def test_signal_only_on_known_route_with_effective_time_window(self):
        config = self.signal_config()
        self.assertEqual(config, validate_config(config))
        for group, key, value in (
            ("autoware", "route", "straight"), ("autoware", "reference_red_s", 90),
            ("autoware", "reference_red_s", False), ("trigger", "mode", "distance"),
            ("trigger", "start_s", 90), ("trigger", "start_s", 16),
            ("traffic_control", "actor_id", 49), ("traffic_control", "radius_m", 1),
            ("traffic_control", "state", "Red"), ("event", "repeat_s", 5),
        ):
            raw = self.signal_config()
            section = raw["autoware"] if group == "autoware" else raw["scenic"]["test_parameters"][group]
            section[key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                validate_config(raw)
        config["autoware"]["reference_red_s"] = 0
        config["scenic"]["test_parameters"]["traffic_control"]["state"] = "Red"
        self.assertEqual(config, validate_config(config))

    @staticmethod
    def signal_result(crossing, verified=True):
        return dict(final=dict(t=45, v=0, goal_m=.5), stopped_at_goal=True,
                    travel_m=59, vmax=3, engaged_s=4, max_offset_m=.5,
                    signal=dict(signal_verified=verified, crossing_s=crossing))

    def test_comparison_only_for_verified_pairs_in_same_round(self):
        config = self.signal_config()
        config["experiment"]["rounds"] = 2
        results = [self.signal_result(19), self.signal_result(10),
                   self.signal_result(21), self.signal_result(8, verified=False)]
        with patch.object(run, "run_trial", side_effect=results) as drive:
            self.assertEqual(run_batch(config, self.root), 1)
        self.assertEqual([c.args[3].name for c in drive.call_args_list],
                         ["001_baseline", "002_attack", "003_baseline", "004_attack"])
        self.assertEqual([c.kwargs["signal_plan"].phase for c in drive.call_args_list],
                         ["baseline", "attack"] * 2)
        rows = json.loads((self.root / "results.json").read_text())
        self.assertEqual(rows[1]["crossing_delta_s"], -9)
        self.assertEqual(rows[3]["status"], "inconclusive")
        self.assertNotIn("crossing_delta_s", rows[3])
        self.assertIn("crossing_delta_s", (self.root / "results.csv").read_text())

    def test_inconclusive_baseline_skips_attack(self):
        with patch.object(run, "run_trial", return_value=self.signal_result(20, verified=False)) as drive:
            self.assertEqual(run_batch(self.signal_config(), self.root), 1)
            drive.assert_called_once()
        self.assertIn("Skipping", json.loads((self.root / "progress.json").read_text())["message"])

    def test_cancellation_during_attack_keeps_baseline(self):
        def drive(*args, signal_plan, checkpoint, **kwargs):
            if signal_plan.phase == "attack":
                (self.root / "cancel.requested").touch()
                checkpoint()
            return self.signal_result(19)

        with patch.object(run, "run_trial", side_effect=drive):
            self.assertEqual(run_batch(self.signal_config(), self.root), 130)
        rows = json.loads((self.root / "results.json").read_text())
        self.assertEqual([r["status"] for r in rows], ["finished", "cancelled"])

    def test_no_mixed_clock_or_scenario(self):
        for name, value in (("autoware", {"container": "--privileged"}), ("autoware", {"route": "custom"}),
                            ("scenic", {"attack_behavior": "periodic_brake"}),
                            ("scenic", {"security_scenario": "stop_sign_patch"}),
                            ("scenic", {"safety_scenario": "cut_in"}), ("scenic", {"timestep": .1}),
                            ("scenic", {"mobility_demand_rate": 1}), ("scenic", {"initial_pose": [1, 2, 3]}),
                            ("connection", {"carla_port": 2100}), ("experiment", {"paired": True}),
                            ("experiment", {"rounds": 2}), ("v2x", {"enabled": True}),
                            ("recording", {"enabled": True}), ("recording", {"metsr_run": True})):
            raw = {**self.raw, name: {**self.raw.get(name, {}), **value}}
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "Autoware"):
                validate_config(raw)
        for selector in ("autoware", " Autoware_V1 ", "autoware_custom"):
            with self.subTest(selector=selector), self.assertRaisesRegex(ValueError, "Zenoh"):
                validate_config({"scenic": {"ego_controller": "pcla", "pcla_agent": selector}})

    def test_town12_preflight_preserves_external_clock(self):
        carla = Mock()
        carla.Client.return_value.get_available_maps.return_value = ["Carla/Maps/Town12"]
        world = carla.Client.return_value.get_world.return_value
        world.get_map.return_value.name = "Carla/Maps/Town01"
        world.get_settings.return_value.synchronous_mode = True
        with self.assertRaisesRegex(RuntimeError, "external tick owner"):
            probe_carla_connection(validate_config({}), carla, Mock())
        world.tick.assert_not_called()
        world.apply_settings.assert_not_called()

    def test_worker_exports_measured_results_and_links(self):
        def drive(root, route, container, output, *, checkpoint, report, host):
            self.assertEqual((root, route, container, host),
                             (self.root.resolve(), "straight", "pcla-aw-test-ros", "127.0.0.1"))
            checkpoint()
            output.mkdir()
            (output / "trace.jsonl").touch()
            sample = dict(t=30.5, v=0, goal_m=.6, brake=.6, throttle=0, steer=0, light=None)
            report("Autonomous drive", sample)
            return dict(final=sample, stopped_at_goal=True, engaged_s=5, travel_m=63, vmax=3, max_offset_m=.2)

        manager = BatchManager(self.root, self.raw)
        with patch("demo.scenic_dashboard.main.subprocess.Popen") as worker:
            worker.return_value.poll.return_value = None
            session = self.root / "sessions" / manager.start(self.raw)["session_id"]
            with patch.object(run, "run_trial", side_effect=drive):
                code = run_batch(manager.config, session)
            worker.return_value.poll.return_value = worker.return_value.returncode = code
            status = manager.status()
        self.assertEqual(status["state"], "completed")
        self.assertEqual(status["completed"], 1)
        self.assertEqual(status["autoware"]["samples"][0]["goal_m"], .6)
        self.assertEqual(set(status["autoware"]["artifacts"]), {"trace.jsonl"})
        self.assertTrue(status["results"][0]["stopped_at_goal"])
        self.assertNotIn("congestion_score_s", status["results"][0])
        self.assertIn("stopped_at_goal", (session / "results.csv").read_text())

    def test_cutoff_is_failed_and_pending_cancel_skips_spawn(self):
        config = validate_config(self.raw)
        result = dict(final=dict(t=91, v=.7, goal_m=.8), stopped_at_goal=False,
                      travel_m=60, vmax=3, engaged_s=1, max_offset_m=.4)
        with patch.object(run, "run_trial", return_value=result) as drive:
            self.assertEqual(run_batch(config, self.root), 1)
            progress = json.loads((self.root / "progress.json").read_text())
            self.assertEqual(progress["state"], "failed")
            (self.root / "cancel.requested").touch()
            self.assertEqual(run_batch(config, self.root), 130)
            drive.assert_called_once()
            self.assertEqual(json.loads((self.root / "progress.json").read_text())["state"], "cancelled")

    def test_cleanup_requires_accepted_route(self):
        process = Mock()
        log = self.root / "startup.log"
        for accepted in (False, True):
            log.write_text("diagnostic\n" + json.dumps(
                dict(event="/api/routing/set_route_points", success=accepted)))
            with patch.object(run.subprocess, "run", return_value=SimpleNamespace(stdout="success=True")) as ros:
                run.release_route(process, log, ["docker"])
                if accepted:
                    self.assertEqual(ros.call_count, 2)
                    self.assertIn("change_to_stop", ros.call_args_list[0].args[0][-1])
                    self.assertIn("clear_route", ros.call_args_list[1].args[0][-1])
                else:
                    ros.assert_not_called()
        self.assertEqual(process.stdin.close.call_count, 2)

    def test_actor_teardown_submits_one_batch_without_ticking(self):
        client = Mock()
        command = SimpleNamespace(DestroyActor=lambda actor_id: actor_id)
        client.apply_batch_sync.return_value = [SimpleNamespace(error=e) for e in ("detach failed", "", "")]
        ego, first, other = [SimpleNamespace(id=i, is_alive=True) for i in range(3)]
        with self.assertRaisesRegex(RuntimeError, "detach failed"):
            run.destroy_actors(client, command, ego, [first, other])
        client.apply_batch_sync.assert_called_once_with([1, 2, 0], False)
