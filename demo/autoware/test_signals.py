"""Exercise the simulated light and the read-only observer without CARLA or ROS."""
from dataclasses import replace
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from demo.autoware.signals import ScenarioSignal, SignalPlan, assess_signal


class TestSignalTrial(unittest.TestCase):
    def setUp(self):
        self.plan = SignalPlan("attack", red_s=16, start_s=0, duration_s=16, repeat_s=0, state="Green")
        self.samples = [
            dict(t=t, frame=i, autonomous_confirmed=True, light_actor=49, v=0,
                 light="Green", reference_light="Red", signal_command="Green",
                 signal_window=True, security_active=True, to_line_x_m=3-i)
            for i, t in enumerate((5.05, 5.10, 5.15, 5.20, 5.25))
        ]
        self.events = [dict(event="signal", group=30018, sim=100+s["t"], color="Green")
                       for s in self.samples]

    def assess(self):
        return assess_signal(self.plan, self.samples, self.events, origin=100, engaged=5)

    def test_startup_timing_repetition_and_restoration(self):
        states = SimpleNamespace(Red=1, Green=2, Yellow=3)
        actor = Mock()
        actor.get_state.return_value = states.Yellow
        plan = replace(self.plan, start_s=2, duration_s=1, repeat_s=4)
        for phase, expected in (("attack", [1, 1, 2, 1, 2, 2, 3]), ("baseline", [1, 1, 1, 1, 1, 2, 3])):
            with self.subTest(phase=phase):
                actor.reset_mock()
                signal = ScenarioSignal(actor, states, replace(plan, phase=phase))
                observed = [signal.advance(t) for t in (None, 1.95, 2, 3, 6, 16)]
                self.assertEqual(observed[3]["security_active"], phase == "attack")
                self.assertTrue(observed[3]["signal_window"])
                self.assertFalse(observed[4]["signal_window"])
                signal.restore()
                self.assertEqual([c.args[0] for c in actor.set_state.call_args_list], expected)
                actor.freeze.assert_not_called()

    def test_only_observed_changes_before_crossing_count(self):
        result = self.assess()
        self.assertTrue(result["signal_verified"])
        self.assertEqual(result["signal_confirmed_frames"], 3)
        self.assertEqual(result["traffic_light_frames_modified"], 3)
        self.assertEqual(result["crossing_s"], .2)
        self.assertEqual(result["stopped_before_line_s"], .1)
        self.assertEqual((result["crossing_light"], result["reference_at_crossing"]), ("Green", "Red"))

    def test_duplicate_wrong_unobserved_and_late_messages_are_inconclusive(self):
        first = self.events[0]
        for wrong in (dict(group=42), dict(color="Red"), dict(sim=105.2), dict(sim=104.9)):
            self.events[0] = dict(first, **wrong)
            with self.subTest(wrong=wrong):
                self.assertFalse(self.assess()["signal_verified"])
        self.events = self.events[1:] * 5
        self.assertEqual(self.assess()["signal_confirmed_frames"], 2)
        self.events.append(first)
        self.samples[0]["light"] = "Red"
        self.assertFalse(self.assess()["signal_verified"])
        self.samples[0]["light"] = self.samples[0]["reference_light"] = "Green"
        self.assertFalse(self.assess()["signal_verified"])

    def test_baseline_requires_observed_reference_in_comparison_window(self):
        self.plan = replace(self.plan, phase="baseline")
        for sample, event in zip(self.samples, self.events):
            sample.update(signal_command="Red", light="Red", security_active=False)
            event["color"] = "Red"
        self.assertTrue(self.assess()["signal_verified"])
        self.assertEqual(self.assess()["traffic_light_frames_modified"], 0)
        self.samples[0]["signal_window"] = False
        self.assertFalse(self.assess()["signal_verified"])

    def test_off_is_relayed_as_unknown_and_no_crossing_is_recorded(self):
        self.plan = replace(self.plan, state="Off")
        for sample, event in zip(self.samples, self.events):
            sample.update(signal_command="Off", light="Off", to_line_x_m=1)
            event["color"] = "Unknown"
        result = self.assess()
        self.assertIsNone(result["crossing_s"])
        self.assertTrue(result["signal_verified"])
