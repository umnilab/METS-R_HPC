"""CPU-only startup qualification tests; no simulator or model is constructed."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scenic_integration import impromptu_vla as bridge
from configs.scenic_config.tests import test_impromptu_vla as fixtures


class StartupSettlingTests(unittest.TestCase):
    def make_agent(self, mode="settled", acceleration="gravity_compensated"):
        with patch.dict(os.environ, {"METSR_IMPROMPTU_STARTUP": mode,
                                     "METSR_IMPROMPTU_ACCELERATION": acceleration}):
            result = fixtures.InferenceTests.make_agent(startup_profile=mode)
        agent, _, batch, clock, _, _, _, _ = result
        clock.frame = 42
        clock.get_frame = lambda: clock.frame
        batch["speed"] = (42, {"speed": 0.})
        batch["imu"] = (42, [0., 0., 9.81, 0., 0., 0., 0.])
        self.addCleanup(agent.destroy)
        return result

    @staticmethod
    def sample(batch, clock, now, frame, *, raw=None, speed=0.):
        clock.now, clock.frame = now, frame
        batch["speed"] = (frame, {"speed": speed})
        batch["imu"] = (frame, list(raw or [0., 0., 9.81]) + [0.] * 4)

    def test_default_settling_and_explicit_legacy_profile_and_invalid_mode(self):
        with patch.dict(os.environ):
            os.environ.pop("METSR_IMPROMPTU_STARTUP", None)
            self.assertEqual(bridge.startup_mode(), "settled")
        with patch.dict(os.environ, {"METSR_IMPROMPTU_STARTUP": "typo"}):
            with self.assertRaisesRegex(ValueError, "METSR_IMPROMPTU_STARTUP"):
                fixtures.InferenceTests.make_agent(startup_profile="typo")
        agent, _, batch, clock, _, actor, _, _ = self.make_agent("spike_only")
        self.sample(batch, clock, .15, 43, raw=[0., 0., .0128], speed=.104)
        with patch.object(agent, "_infer", return_value=([(1., 0.)] * 6, "answer")) as infer:
            agent(vehicle=actor)
        infer.assert_called_once()  # Exact control behavior still accepts freefall.
        self.assertEqual(agent.last_prediction["startup_profile"], "spike_only")

    def test_saved_spike_freefall_and_suspension_samples_are_withheld(self):
        agent, interface, batch, clock, pose, actor, _, _ = self.make_agent()
        # Frozen bounded fields from impromptu_gravity_10s_001 inference audit.
        samples = [
            (.1, [-31693.0703125, -275129.96875, -140270.1875], .0832176011, 2.4333982468, 0.),
            (.15, [-.0000478252186, .00189349684, .01283014473], .1040218678, 2.4333982468, 0.),
            (.65, [.4192612171, .06015970558, 8.6792116165], .0001671799, 2.3759016991, .0356596969),
            (1.15, [.4056994915, -.00370669505, 9.7683506012], .0001012953, 2.3814136982, .0184345637),
        ]
        with patch.object(agent, "_infer") as infer, patch.object(bridge.warnings, "warn"):
            for index, (now, raw, speed, pitch, roll) in enumerate(samples):
                self.sample(batch, clock, now, 42 + index, raw=raw, speed=speed)
                pose.rotation.pitch, pose.rotation.roll = pitch, roll
                self.assertEqual(agent(vehicle=actor).brake, 1.)
                self.assertEqual(list(agent._history), [])
                self.assertEqual(agent._startup_settling_count, 1 if index == 3 else 0)
            infer.assert_not_called()
        self.assertEqual(interface.get_data.call_count, 4)
        self.assertAlmostEqual(agent._startup_settling_evidence["physical_vertical_acceleration_mps2"],
                               -.0331765994)
        # Earlier samples failed the physical checks: no qualifying streak.
        self.assertEqual(agent._startup_settling_evidence["consecutive_samples"], 1)

    def test_three_current_samples_release_with_real_history_and_later_attacks_pass(self):
        for acceleration in ("native_imu", "gravity_compensated"):
            with self.subTest(acceleration=acceleration), tempfile.TemporaryDirectory() as directory:
                agent, interface, batch, clock, pose, actor, _, _ = self.make_agent(acceleration=acceleration)
                pose.rotation.pitch = 2.4333982467651367
                raw = [.4165134179359013, 0., 9.801153838843637]
                path = Path(directory) / "audit.jsonl"
                agent.set_audit_path(path)
                with patch.object(agent, "_infer", return_value=([(1., 0.)] * 6, "answer")) as infer, \
                        patch.object(bridge.warnings, "warn"):
                    for index in range(3):
                        self.sample(batch, clock, .1 + .05 * index, 42 + index, raw=raw)
                        control = agent(vehicle=actor)
                        if index < 2:
                            self.assertEqual((control.throttle, control.brake), (0., 1.))
                            self.assertEqual(list(agent._history), [])
                    infer.assert_called_once()
                    self.assertEqual([s.time for s in agent._history], [.2])
                    self.assertAlmostEqual(agent._history[-1].acceleration_forward,
                                           raw[0] if acceleration == "native_imu" else 0.)
                    self.assertEqual(batch["imu"][1][:3], raw)
                    # Profile selection is fixed; later sensor attacks are not gated.
                    self.sample(batch, clock, .7, 54, raw=[999., -1000., 0.], speed=3.)
                    with patch.dict(os.environ, {"METSR_IMPROMPTU_STARTUP": "invalid-after-start"}):
                        agent(vehicle=actor)
                    self.assertEqual(infer.call_count, 2)
                    self.assertEqual(agent._history[-1].acceleration_input["raw_imu_xyz_mps2"],
                                     [999., -1000., 0.])
                self.assertEqual(interface.get_data.call_count, 4)
                records = [json.loads(line) for line in path.read_text().splitlines()]
                self.assertEqual([r["status"] for r in records], ["startup_sensor_wait"] * 2 + ["ok"] * 2)
                self.assertEqual({r["startup_profile"] for r in records}, {"settled"})
                accepted = records[2]["startup_gate"]
                self.assertEqual(accepted["consecutive_samples"], 3)
                self.assertEqual(accepted["accepted_frame"], 44)
                self.assertEqual(accepted["accepted_simulation_time_s"], .2)
                self.assertAlmostEqual(accepted["wait_s"], .1)
                self.assertEqual(records[3]["startup_gate"], accepted)
                self.assertEqual(agent.input_calibration["startup_profile"], "settled")

    def test_stale_duplicate_reversed_mismatched_or_missing_frames_do_not_count(self):
        for issue in ("stale", "duplicate", "reverse", "mismatch", "missing", "bool", "fraction", "same_time"):
            with self.subTest(issue=issue):
                agent, _, batch, clock, _, actor, _, _ = self.make_agent()
                with patch.object(agent, "_infer") as infer, patch.object(bridge.warnings, "warn"):
                    agent(vehicle=actor)  # First valid current observation.
                    self.sample(batch, clock, .05, 43)
                    if issue == "stale":
                        clock.frame = 44
                    elif issue == "duplicate":
                        self.sample(batch, clock, .05, 42)
                    elif issue == "reverse":
                        self.sample(batch, clock, .05, 41)
                    elif issue == "mismatch":
                        batch["imu"] = (44, batch["imu"][1])
                    elif issue == "missing":
                        clock.get_frame = None
                    elif issue == "bool":
                        batch["imu"] = (True, batch["imu"][1])
                    elif issue == "fraction":
                        batch["imu"] = (43., batch["imu"][1])
                    else:
                        clock.now = 0.
                    self.assertEqual(agent(vehicle=actor).brake, 1.)
                    self.assertEqual(agent._startup_settling_count, 0)
                    infer.assert_not_called()

    def test_frame_gap_restarts_streak_without_resetting_deadline(self):
        agent, _, batch, clock, _, actor, _, _ = self.make_agent()
        with patch.object(agent, "_infer") as infer, patch.object(bridge.warnings, "warn"):
            agent(vehicle=actor)
            self.sample(batch, clock, .1, 44)
            self.assertEqual(agent(vehicle=actor).brake, 1.)
            self.assertEqual(agent._startup_settling_count, 1)
            self.assertEqual(agent._startup_sensor_wait, 0.)
            infer.assert_not_called()

    def test_consecutive_frames_support_longer_fixed_steps(self):
        agent, _, batch, clock, _, actor, _, _ = self.make_agent()
        with patch.object(agent, "_infer", return_value=([(1., 0.)] * 6, "answer")) as infer, \
                patch.object(bridge.warnings, "warn"):
            for index in range(3):
                self.sample(batch, clock, .2 * index, 42 + index)
                agent(vehicle=actor)
            infer.assert_called_once()
        self.assertEqual(agent.last_prediction["startup_gate"]["wait_s"], .4)

    def test_thresholds_and_unsettled_sample_reset(self):
        for raw, speed, expected in (([.3, .4, 10.81], .1, 2),
                                     ([.3, .40001, 9.81], .1, 0),
                                     ([0., 0., 10.81001], .1, 0),
                                     ([0., 0., 9.81], .100001, 0)):
            with self.subTest(raw=raw, speed=speed):
                agent, _, batch, clock, _, actor, _, _ = self.make_agent()
                with patch.object(agent, "_infer"), patch.object(bridge.warnings, "warn"):
                    agent(vehicle=actor)
                    self.sample(batch, clock, .05, 43, raw=raw, speed=speed)
                    self.assertEqual(agent(vehicle=actor).brake, 1.)
                    self.assertEqual(agent._startup_settling_count, expected)

    def test_two_second_deadline_overrides_even_a_late_third_qualifying_sample(self):
        agent, _, batch, clock, _, actor, _, _ = self.make_agent()
        with patch.object(agent, "_infer") as infer, patch.object(bridge.warnings, "warn"), \
                patch.object(agent, "_audit") as audit:
            for now, frame in ((100., 42), (101.9, 80), (101.95, 81)):
                self.sample(batch, clock, now, frame)
                self.assertEqual(agent(vehicle=actor).brake, 1.)
            self.sample(batch, clock, 102., 82)
            with self.assertRaisesRegex(RuntimeError, "did not settle within 2 simulation seconds"):
                agent(vehicle=actor)
            infer.assert_not_called()
            self.assertEqual(list(agent._history), [])
            record = audit.call_args.args[0]
            self.assertEqual(record["status"], "failed")
            self.assertEqual(record["startup_gate"]["status"], "failed")
            self.assertEqual(record["startup_gate"]["consecutive_samples"], 3)
            self.assertNotIn("accepted_frame", record["startup_gate"])
            self.assertEqual(record["startup_gate"]["started_simulation_time_s"], 100.)

    def test_nonfinite_sensor_data_still_fails_clearly_without_inference(self):
        for sensor in ("imu", "speed"):
            with self.subTest(sensor=sensor):
                agent, _, batch, _, _, actor, _, _ = self.make_agent()
                if sensor == "imu":
                    batch["imu"][1][2] = float("nan")
                else:
                    batch["speed"][1]["speed"] = float("inf")
                with patch.object(agent, "_infer") as infer:
                    with self.assertRaisesRegex(RuntimeError, "finite"):
                        agent(vehicle=actor)
                    infer.assert_not_called()
                self.assertEqual(list(agent._history), [])


if __name__ == "__main__":
    unittest.main()
