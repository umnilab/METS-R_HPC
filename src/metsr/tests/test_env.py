"""Decision timing and startup recovery shared by all Gymnasium tasks."""

import unittest
from unittest import mock

import gymnasium

import metsr
from metsr.errors import ConfigurationError, SimulationError
from metsr.tests.toy import TOY, ToySession


class PassengerTripTest(unittest.TestCase):
    def test_unservable_requests_leave_the_ledger_queue_without_cancellation(self):
        from metsr.envs.ride_hailing import Ledger, NOT_SERVABLE, WAITING, dispatch

        session, events = mock.Mock(current_tick=1), mock.Mock()
        session.add_taxi_requests.return_value = {"data": [
            {"requestId": 1, "status": "error", "action": "notServable"},
            {"requestId": 2}, {"requestId": 3}, {"requestId": 4}]}
        session.query_request.return_value = {"data": [{"originRoadId": "A"}] * 3}
        ledger = Ledger(session, mock.Mock(ids=[10, 20]), 0.2, events)
        ledger.release([(0, 1, 2)] * 4, 60)
        events.watch.assert_called_once_with([2, 3, 4])
        session.query_request.assert_called_once_with([2, 3, 4])
        session.dispatch_taxi.return_value = {"data": [
            {"status": "error", "action": "notServable"}, {"status": "ok"},
            {"status": "error", "message": "insufficient capacity"}]}
        dispatch(session, mock.Mock(ids=[50]), ledger, [(0, 2), (0, 3), (0, 4)])
        self.assertEqual(ledger.in_state(WAITING), [4])
        counts = ledger.apply([{"requestID": 3, "type": "notServable", "tick": 8},
                               {"requestID": 2, "type": "cancellation", "tick": 9}])
        self.assertEqual(counts["cancellation"], 0)
        self.assertEqual(ledger.in_state(NOT_SERVABLE), [1, 2, 3])
        self.assertEqual(ledger.totals()["not_servable_passengers"], 6)
        self.assertEqual(ledger.metrics(10)["not_servable"], 3)
        self.assertIsNone(ledger.metrics(10)["service_rate"])

    def test_dead_end_returns_to_the_junction_before_driving(self):
        from metsr.envs.ride_hailing import Fleet, Roads

        session = mock.Mock()
        session.query_road.side_effect = [
            {"roadIds": ["B", "C", "D", "A"]},
            {"data": [{"segmentId": road, "length": length, "speedLimit": 10, "downstreamIds": exits}
                      for road, length, exits in [("B", 300, ["C", "D"]), ("C", 120, []),
                                                  ("D", 100, ["A"]), ("A", 200, ["B"])]]},
        ]
        fleet = mock.Mock(ids=[1], roads=Roads(session))
        fleet.idle.return_value = [True]
        fleet.records = [dict(onRoad=False, lastDeparturableRoadId="B", deadEndRecoverySeconds=12)]
        seconds, meters = Fleet.trips(fleet, ["B", "D"], for_pickup=True)
        self.assertEqual(seconds.tolist(), [[42, 12]])
        self.assertEqual(meters.tolist(), [[300, 0]])
        self.assertEqual(Fleet.trips(fleet, ["B", "D"])[0].tolist(), [[12, 22]])
        fleet.records[0].update(deadEndRecoverySeconds=0)
        self.assertEqual(Fleet.trips(fleet, ["B", "D"], for_pickup=True)[0].tolist(), [[30, 0]])

    def test_only_passenger_continuations_skip_the_completed_road(self):
        from metsr.envs.ride_hailing import Fleet, Roads

        session = mock.Mock()
        session.query_road.side_effect = [
            {"roadIds": ["a", "b"]},
            {"data": [{"segmentId": "a", "length": 290, "speedLimit": 10, "downstreamIds": ["b"]},
                      {"segmentId": "b", "length": 160, "speedLimit": 8, "downstreamIds": ["a"]}]},
        ]
        fleet = mock.Mock(ids=[1, 2], roads=Roads(session))
        fleet.idle.return_value = [True, True]
        fleet.records = [dict(onRoad=True, segmentId="a", state=-1, destinationRoadId="a", laneIndex=-1),
                         dict(onRoad=True, segmentId="a", state=5, destinationRoadId="b", laneIndex=0)]
        seconds, meters = Fleet.trips(fleet, ["a", "b"], for_pickup=True)
        self.assertEqual(seconds.tolist(), [[20, 0], [29, 58]])
        self.assertEqual(meters.tolist(), [[160, 0], [290, 580]])
        # A charger trip still uses the regular departure procedure.
        self.assertEqual(Fleet.trips(fleet, ["b"])[0].tolist(), [[78], [78]])
        # From the far end of a, b starts immediately. Returning to a's
        # entrance requires driving around the loop via b.
        fleet.records[1] = {"onRoad": False, "x": 0, "y": 0}
        session.query_route.return_value = {"data": [{"segmentIds": ["a"]}]}
        seconds, meters = Fleet.trips(fleet, ["a", "b"], for_pickup=True)
        self.assertEqual(seconds.tolist(), [[20, 0], [0, 29]])
        self.assertEqual(meters.tolist(), [[160, 0], [0, 290]])


class TimingTest(unittest.TestCase):
    def test_invalid_intervals_are_refused_before_launch(self):
        for field in ("decision_seconds", "horizon_seconds"):
            for value in (0, -1, True, False, float("nan"), float("inf"), 0.3):
                with self.subTest(field=field, value=value), self.assertRaisesRegex(ConfigurationError, field):
                    metsr.make(TOY, **{field: value})
        for horizon in (4, 6):
            with self.subTest(horizon=horizon), self.assertRaisesRegex(ConfigurationError, "horizon_seconds.*decision_seconds"):
                metsr.make("TrafficSignal-v0", decision_seconds=5, horizon_seconds=horizon)

    def test_fractional_intervals_end_at_the_requested_time(self):
        with metsr.make(TOY, decision_seconds=0.6, horizon_seconds=1.8) as env:
            env.reset(seed=1)
            for step in (1, 2, 3):
                _, _, terminated, truncated, info = env.step(1)
                self.assertFalse(terminated)
                self.assertEqual(truncated, step == 3)
                self.assertAlmostEqual(info["time_s"], step * 0.6)
            self.assertAlmostEqual(info["time_s"], 1.8)


class StartupTest(unittest.TestCase):
    def test_retry_after_failure_starts_fresh_then_reuses_the_snapshot(self):
        for stage in ("setup", "save", "open_dashboard"):
            with self.subTest(stage=stage), mock.patch.object(ToySession, "open_dashboard", create=True), \
                    metsr.make(TOY, dashboard=True) as env:
                failed = env._launch(env.simulator_seed)
                target = env if stage == "setup" else failed
                with mock.patch.object(env, "_launch", return_value=failed), \
                        mock.patch.object(target, stage, side_effect=SimulationError(stage)), \
                        self.assertRaisesRegex(SimulationError, stage):
                    env.reset(seed=7)
                self.assertTrue(failed.closed)
                self.assertIsNone(env.session)
                self.assertIsNone(env.events)
                with self.assertRaises(gymnasium.error.ResetNeeded):
                    env.step(1)
                env.reset(seed=7)
                fresh = env.session
                self.assertIsNot(fresh, failed)
                env.step(1)
                env.reset(seed=7)
                self.assertIs(env.session, fresh)
                self.assertEqual(fresh.current_tick, 0)

    def test_cleanup_preserves_the_original_failure_during_relaunch(self):
        with metsr.make(TOY) as env:
            env.reset(seed=2)
            previous = env.session
            failed = env._launch(43)
            with mock.patch.object(env, "_launch", return_value=failed), \
                    mock.patch.object(env, "setup", side_effect=SimulationError("setup failed")), \
                    mock.patch.object(failed, "close", side_effect=RuntimeError("cleanup failed")), \
                    self.assertRaisesRegex(SimulationError, "setup failed"):
                env.reset(seed=2, options={"simulator_seed": 43})
            self.assertTrue(previous.closed)
            with self.assertRaises(gymnasium.error.ResetNeeded):
                env.step(1)
            env.reset(seed=2)
            self.assertEqual(env.session.seed, 43)


if __name__ == "__main__":
    unittest.main()
