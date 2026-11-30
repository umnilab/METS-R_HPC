"""MindDrive startup gate tests without importing Torch, models, or CARLA."""
import ast
from datetime import datetime
import gc
import functools
import json
import logging
import os
from pathlib import Path
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch
import weakref

from scenic_integration.minddrive_startup import install_minddrive_startup, MODE_ENV


carla = NS(VehicleControl=lambda **kwargs: NS(**kwargs))
_ROOT = next((root for root in (Path("D:/git/PCLA"), Path("/mnt/d/git/PCLA"))
              if (root / "pcla_agents/minddrive/minddrive_agent.py").is_file()), None)


def native_method(path, class_name, method_name, namespace):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == class_name)
    method = next(node for node in cls.body if isinstance(node, ast.FunctionDef) and node.name == method_name)
    method.decorator_list = []
    exec(compile(ast.fix_missing_locations(ast.Module(body=[method], type_ignores=[])), str(path), "exec"), namespace)
    return namespace[method_name]


class GameTime:
    now = 0.
    frame = 42
    get_time = staticmethod(lambda: GameTime.now)
    get_frame = staticmethod(lambda: GameTime.frame)
    get_wallclocktime = staticmethod(datetime.now)


class MinddriveAgent:
    def __init__(self):
        self.step = -1
        self.initialized = False
        self.sensor_interface = NS(get_data=Mock())
        self.history = []
        self.result = NS(manual_gear_shift=False)
        self.failure = None

    def sensors(self):
        return [dict(id="IMU", type="sensor.other.imu", x=-1.4, y=0., z=0.,
                     roll=0., pitch=0., yaw=0., sensor_tick=.05),
                dict(id="SPEED", type="sensor.speedometer", reading_frequency=20)]

    def __call__(self, vehicle=None):
        return self.run_step(input_data=self.sensor_interface.get_data(),
                             timestamp=GameTime.get_time(), vehicle=vehicle)

    def run_step(self, input_data, timestamp, sensors=None, vehicle=None):
        self.initialized = True
        self.step += 1
        self.history.append((input_data, timestamp, sensors, vehicle))
        if self.failure is not None:
            raise self.failure
        return self.result


class Host:
    def __init__(self, agent):
        self.agent_instance = agent
        self.cleanup_calls = []
        self.cleanup_failure = None
        self.world = Mock()

    def cleanup(self, destroy_vehicle=True):
        self.cleanup_calls.append(destroy_vehicle)
        self.agent_instance = None
        if self.cleanup_failure is not None:
            raise self.cleanup_failure


class StartupTests(unittest.TestCase):
    def fixture(self):
        GameTime.now, GameTime.frame = 0., 42
        agent = MinddriveAgent()
        host = Host(agent)
        contract = dict(selector="minddrive_3b", status="verified_clock", fixed_delta_seconds=.05,
                        provider_tick="refreshed_before_action", last_carla_frame=42,
                        sensor_alignment=dict(mode="frame_aligned", status="installed",
                                              sensor_modes={tag: {"mode": "exact_frame"} for tag in ("IMU", "SPEED")}))
        return host, agent, contract

    def sample(self, agent, contract, now, frame, *, raw=None, speed=0.):
        GameTime.now, GameTime.frame = now, frame
        contract["last_carla_frame"] = frame
        contract["sensor_alignment"].update(status="aligned", last_requested_frame=frame,
                                             last_delivered_frames={"IMU": frame, "SPEED": frame})
        batch = {"IMU": (frame, list(raw if raw is not None else [0., 0., 9.81, 0., 0., 0., 0.])),
                 "SPEED": (frame, {"speed": speed}), "CAM_FRONT": (frame, object())}
        agent.sensor_interface.get_data.return_value = batch
        return batch

    def test_native_default_and_other_selectors_require_no_native_modules(self):
        with patch.dict(os.environ, {}, clear=True):
            contract = {"selector": "minddrive_3b"}
            install_minddrive_startup(NS(), contract)()
        self.assertEqual(contract["minddrive_startup"]["mode"], "native")
        contract = {"selector": "impromptu_vla"}
        install_minddrive_startup(NS(), contract, mode="invalid")()
        self.assertNotIn("minddrive_startup", contract)
        with self.assertRaisesRegex(ValueError, MODE_ENV):
            install_minddrive_startup(NS(), {"selector": "minddrive_3b"}, mode="invalid")

    def test_huge_spawn_spike_and_freefall_do_not_enter_native_state(self):
        host, agent, contract = self.fixture()
        install_minddrive_startup(host, contract, mode="settled")
        # Exact XYZ and signed speeds from minddrive_turn5m_projection_10s_001
        # startup_motion batches1/2; unlogged gyro/compass use finite fixtures.
        observations = ([13208.1328125, -275758.15625, -142438.0625, 0., 0., 0., 0.],
                        [.0004050323332194239, .0018934968393296003, .022820135578513145, 0., 0., 0., 0.])
        speeds = (-.0859877913098563, -.1074846432979282)
        for index, raw in enumerate(observations):
            self.sample(agent, contract, index * .05, 42 + index, raw=raw, speed=speeds[index])
            control = agent(vehicle=object())
            self.assertEqual((control.throttle, control.brake, control.steer), (0., 1., 0.))
            self.assertFalse(control.hand_brake or control.reverse or control.manual_gear_shift)
            self.assertEqual(agent.step, -1)
            self.assertFalse(agent.initialized)
            self.assertEqual(agent.history, [])
        audit = contract["minddrive_startup"]
        self.assertAlmostEqual(audit["observations"][0]["raw_acceleration_magnitude_mps2"], 310653.53234680265)
        self.assertAlmostEqual(audit["observations"][1]["raw_acceleration_magnitude_mps2"], .022902138967642868)
        self.assertEqual(agent.sensor_interface.get_data.call_count, 2)
        self.assertEqual(host.world.mock_calls, [])

    def test_ready_call_preserves_payload_arguments_and_native_cadence_then_bypasses_attacks(self):
        host, agent, contract = self.fixture()
        install_minddrive_startup(host, contract, mode="settled")
        sensors, vehicle = object(), object()
        for index in range(3):
            batch = self.sample(agent, contract, .05 * index, 42 + index)
            result = agent.run_step(batch, GameTime.now, sensors, vehicle)
            if index < 2:
                self.assertEqual(result.brake, 1.)
                self.assertEqual(agent.step, -1)
        self.assertIs(result, agent.result)
        self.assertEqual(agent.step, 0)
        self.assertIs(agent.history[0][0], batch)
        self.assertIs(agent.history[0][2], sensors)
        self.assertIs(agent.history[0][3], vehicle)
        attack = self.sample(agent, contract, .15, 45, raw=[float("nan")] * 7, speed=-30.)
        self.assertIs(agent.run_step(input_data=attack, timestamp=.15, sensors=sensors, vehicle=vehicle), agent.result)
        self.assertIs(agent.history[-1][0], attack)
        self.assertEqual(agent.step, 1)
        audit = contract["minddrive_startup"]
        self.assertEqual((audit["waiting_calls"], audit["native_calls"]), (2, 2))
        self.assertEqual(audit["first_native_frame"], 44)
        self.assertEqual(audit["first_native_simulation_time_s"], .1)
        self.assertEqual(len(audit["observations"]), 3)
        json.dumps(audit, allow_nan=False)

    def test_release_latches_before_native_exception(self):
        host, agent, contract = self.fixture()
        install_minddrive_startup(host, contract, mode="settled")
        failure = RuntimeError("native inference failed")
        agent.failure = failure
        for index in range(2):
            self.sample(agent, contract, .05 * index, 42 + index)
            agent()
        self.sample(agent, contract, .1, 44)
        with self.assertRaises(RuntimeError) as caught:
            agent()
        self.assertIs(caught.exception, failure)
        self.sample(agent, contract, .15, 45, raw=[float("nan")] * 7)
        with self.assertRaises(RuntimeError) as caught:
            agent()
        self.assertIs(caught.exception, failure)
        self.assertEqual(agent.step, 1)
        self.assertTrue(contract["minddrive_startup"]["released"])

    def test_all_imu_components_must_be_finite_and_signed_speed_is_checked(self):
        cases = [(6, float("nan")), (3, float("inf")), (0, True)]
        for index, value in cases:
            with self.subTest(index=index):
                host, agent, contract = self.fixture()
                install_minddrive_startup(host, contract, mode="settled")
                raw = [0., 0., 9.81, 0., 0., 0., 0.]
                raw[index] = value
                self.sample(agent, contract, 0., 42, raw=raw)
                self.assertEqual(agent().brake, 1.)
                self.assertEqual(contract["minddrive_startup"]["consecutive_samples"], 0)
                json.dumps(contract["minddrive_startup"], allow_nan=False)
        for speed, expected in ((-.1, 1), (-.1001, 0), (.1001, 0)):
            host, agent, contract = self.fixture()
            install_minddrive_startup(host, contract, mode="settled")
            self.sample(agent, contract, 0., 42, speed=speed)
            agent()
            self.assertEqual(contract["minddrive_startup"]["consecutive_samples"], expected)

    def test_stale_duplicate_reversed_and_non_aligned_inputs_reset_streak(self):
        for issue in ("stale", "duplicate", "reverse", "mismatch", "requested", "disabled", "delivered", "same_time"):
            with self.subTest(issue=issue):
                host, agent, contract = self.fixture()
                install_minddrive_startup(host, contract, mode="settled")
                self.sample(agent, contract, 0., 42)
                agent()
                batch = self.sample(agent, contract, .05, 43)
                if issue == "stale":
                    batch["IMU"] = (42, batch["IMU"][1])
                    batch["SPEED"] = (42, batch["SPEED"][1])
                elif issue in ("duplicate", "reverse"):
                    self.sample(agent, contract, .05, 42 if issue == "duplicate" else 41)
                elif issue == "mismatch":
                    contract["last_carla_frame"] = 44
                elif issue == "requested":
                    contract["sensor_alignment"]["last_requested_frame"] = 42
                elif issue == "disabled":
                    contract["sensor_alignment"]["status"] = "disabled"
                elif issue == "delivered":
                    contract["sensor_alignment"]["last_delivered_frames"]["IMU"] = 42
                else:
                    GameTime.now = 0.
                self.assertEqual(agent().brake, 1.)
                self.assertEqual(contract["minddrive_startup"]["consecutive_samples"], 0)
                self.assertEqual(agent.step, -1)

    def test_frame_gap_restarts_streak_and_deadline_never_resets(self):
        host, agent, contract = self.fixture()
        install_minddrive_startup(host, contract, mode="settled")
        for now, frame in ((100., 42), (101.9, 80), (101.95, 81)):
            self.sample(agent, contract, now, frame)
            self.assertEqual(agent().brake, 1.)
        self.assertEqual(contract["minddrive_startup"]["consecutive_samples"], 2)
        self.sample(agent, contract, 102., 82)
        with self.assertRaisesRegex(RuntimeError, "within 2 simulation seconds"):
            agent()
        self.assertEqual(agent.step, -1)
        self.assertEqual(contract["minddrive_startup"]["status"], "failed")

    def test_duplicate_wait_audit_is_bounded(self):
        host, agent, contract = self.fixture()
        install_minddrive_startup(host, contract, mode="settled")
        self.sample(agent, contract, 0., 42)
        for _ in range(100):
            agent()
        audit = contract["minddrive_startup"]
        self.assertEqual(audit["waiting_calls"], 100)
        self.assertEqual(len(audit["observations"]), 48)
        self.assertEqual(agent.step, -1)

    def test_unsupported_clock_alignment_and_agent_state_fail_before_wrapping(self):
        for issue in ("clock", "alignment", "sensor_mode", "started", "missing_interface"):
            with self.subTest(issue=issue):
                host, agent, contract = self.fixture()
                original = agent.run_step
                if issue == "clock":
                    contract["fixed_delta_seconds"] = .1
                elif issue == "alignment":
                    contract["sensor_alignment"]["mode"] = "native_pcla"
                elif issue == "sensor_mode":
                    contract["sensor_alignment"]["sensor_modes"]["IMU"]["mode"] = "bounded_age"
                elif issue == "started":
                    agent.step = 0
                else:
                    agent.sensor_interface = None
                with self.assertRaises(RuntimeError):
                    install_minddrive_startup(host, contract, mode="settled")
                self.assertEqual(agent.run_step, original)
        host, agent, contract = self.fixture()
        install_minddrive_startup(host, contract, mode="settled")
        audit = contract["minddrive_startup"]
        with self.assertRaisesRegex(RuntimeError, "already installed"):
            install_minddrive_startup(host, contract, mode="native")
        self.assertIs(contract["minddrive_startup"], audit)

    def test_cleanup_failure_and_retained_wrappers_do_not_retain_cleaned_agent(self):
        for fail in (False, True):
            with self.subTest(fail=fail):
                host, agent, contract = self.fixture()
                reference = weakref.ref(agent)
                restore = install_minddrive_startup(host, contract, mode="settled")
                retained_run, retained_cleanup = agent.run_step, host.cleanup
                failure = RuntimeError("native cleanup error")
                if fail:
                    host.cleanup_failure = failure
                    with self.assertRaises(RuntimeError) as caught:
                        host.cleanup(destroy_vehicle=False)
                    self.assertIs(caught.exception, failure)
                    del caught
                else:
                    host.cleanup(destroy_vehicle=False)
                restore()
                self.assertNotIn("run_step", vars(agent))
                self.assertEqual(host.cleanup_calls, [False])
                # Retained inference delegates natively while the agent exists.
                batch = self.sample(agent, contract, .1, 44)
                self.assertIs(retained_run(batch, .1), agent.result)
                del agent
                if fail:
                    # Tracebacks intentionally retain locals while referenced.
                    failure.__traceback__ = None
                gc.collect()
                self.assertIsNone(reference())
                with self.assertRaisesRegex(RuntimeError, "already been released"):
                    retained_run(batch, .2)
                self.assertTrue(contract["minddrive_startup"]["restored"])

    def test_bad_timestamps_fail_without_entering_native(self):
        for issue in ("nonfinite", "mismatch", "reversed"):
            with self.subTest(issue=issue):
                host, agent, contract = self.fixture()
                install_minddrive_startup(host, contract, mode="settled")
                self.sample(agent, contract, 1., 42)
                agent()
                batch = self.sample(agent, contract, 1.05, 43)
                timestamp = GameTime.now
                if issue == "nonfinite":
                    GameTime.now = float("nan")
                elif issue == "mismatch":
                    timestamp = 2.
                else:
                    GameTime.now = timestamp = .95
                with self.assertRaisesRegex(RuntimeError, "simulation timestamp"):
                    agent.run_step(batch, timestamp)
                self.assertEqual(agent.step, -1)

    @unittest.skipUnless(_ROOT, "Installed native PCLA sources required")
    def test_actual_native_dispatch_sensors_and_run_step_prefix_are_gated(self):
        namespace = dict(GameTime=GameTime, carla=carla, IS_BENCH2DRIVE=False)
        source = _ROOT / "pcla_agents/minddrive/minddrive_agent.py"
        caller = native_method(_ROOT / "leaderboard_codes/autonomous_agent1.py", "AutonomousAgent", "__call__", namespace)
        run = native_method(source, "MinddriveAgent", "run_step", namespace)
        sensors = native_method(source, "MinddriveAgent", "sensors", namespace)

        @functools.wraps(run)
        def decorated(*args, **kwargs):
            return run(*args, **kwargs)

        native_class = type("MinddriveAgent", (MinddriveAgent,), {"__call__": caller, "run_step": decorated, "sensors": sensors})
        host, _, contract = self.fixture()
        agent = host.agent_instance = native_class()
        agent.wallclock_t0 = None
        failure = RuntimeError("stop at native initialization boundary")
        agent._init = Mock(side_effect=failure)
        vehicle = object()
        install_minddrive_startup(host, contract, mode="settled")
        for index in range(2):
            self.sample(agent, contract, .05 * index, 42 + index)
            self.assertEqual(agent(vehicle=vehicle).brake, 1.)
            agent._init.assert_not_called()
            self.assertFalse(hasattr(agent, "_gt_vehicle"))
            self.assertEqual(agent.step, -1)
        self.sample(agent, contract, .1, 44)
        with self.assertRaises(RuntimeError) as caught:
            agent(vehicle=vehicle)
        self.assertIs(caught.exception, failure)
        self.assertIs(agent._gt_vehicle, vehicle)
        agent._init.assert_called_once_with()
        self.assertTrue(contract["minddrive_startup"]["released"])

    @unittest.skipUnless(_ROOT, "Installed native PCLA sources required")
    def test_actual_native_cleanup_releases_owned_sensors_preserves_ego_and_unlinks_agent(self):
        host, agent, contract = self.fixture()
        sensor = NS(id=9, is_alive=True, is_listening=True, stop=Mock(), destroy=Mock())
        ego = NS(id=7, is_alive=True, destroy=Mock())
        provider = NS(_carla_actor_pool={ego.id: ego}, cleanup=Mock())
        namespace = dict(logging=logging, gc=gc, CarlaDataProvider=provider,
                         torch=NS(cuda=NS(is_available=lambda: False)))
        cleanup = native_method(_ROOT / "PCLA.py", "PCLA", "cleanup", namespace)
        native_host = type("PCLA", (), {"cleanup": cleanup})()
        native_host.agent_instance = agent
        native_host._cleaned_up = False
        native_host._watchdog = None
        native_host._sensors = [sensor]
        native_host.vehicle = ego
        native_host.world = NS(get_actor=lambda actor_id: sensor)
        agent.sensor_interface._sensors_objects = {"IMU": sensor}
        agent.destroy = Mock()
        reference = weakref.ref(agent)
        restore = install_minddrive_startup(native_host, contract, mode="settled")
        retained_run, retained_cleanup = agent.run_step, native_host.cleanup
        native_host.cleanup(destroy_vehicle=False)
        sensor.stop.assert_called_once()
        sensor.destroy.assert_called_once()
        ego.destroy.assert_not_called()
        self.assertNotIn(ego.id, provider._carla_actor_pool)
        self.assertIsNone(native_host.agent_instance)
        agent.destroy.assert_called_once()
        restore()
        retained_cleanup(destroy_vehicle=False)  # Native cleanup is idempotent.
        sensor.destroy.assert_called_once()
        host.agent_instance = None
        del agent
        gc.collect()
        self.assertIsNone(reference())
        with self.assertRaisesRegex(RuntimeError, "already been released"):
            retained_run({}, .2)


if __name__ == "__main__":
    unittest.main()
