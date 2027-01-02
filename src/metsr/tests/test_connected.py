"""What the roadside receiver knows, and how its messages turn into queues. Needs no simulator."""

import math
import unittest

import numpy as np

import metsr
from metsr.errors import ConfigurationError
from metsr.envs.connected import FIELDS, ConnectedTrafficSignalEnv, lane_of, queue_from_messages
from metsr.envs.signals import GROUPS
from metsr.experiments import Experiment
from metsr.v2x import Packet, newest_messages


def packet(sender, sent, received, **changes):
    return Packet(**{"id": f"{sender}@{sent}", "transmission": "t", "sender": sender, "receiver": "station:roadside",
                     "sent_s": sent, "payload": {}, "received_s": received, **changes})


class KnowledgeTest(unittest.TestCase):
    def names(self, packets, now, expiry=5.0):
        return sorted(item.id for item in newest_messages(packets, now, expiry).values())

    def test_a_message_counts_from_its_reception(self):
        for received, known in ((9.999, ["a@9"]), (10.0, ["a@9"]), (10.001, [])):
            with self.subTest(received=received):
                self.assertEqual(self.names([packet("a", 9, received)], 10.0), known)

    def test_an_old_message_never_replaces_newer_news(self):
        self.assertEqual(self.names([packet("a", 8, 8.1), packet("a", 6, 9.5), packet("b", 9, 9.1)], 10.0), ["a@8", "b@9"])

    def test_expiry_includes_its_limit(self):
        packets = [packet("a", 5, 5.1), packet("b", 4.9, 5.0)]
        self.assertEqual(self.names(packets, 10.0), ["a@5"])
        self.assertEqual(self.names(packets, 10.0, expiry=5.1), ["a@5", "b@4.9"])


class LaneTest(unittest.TestCase):
    # Position in meters and heading of a vehicle that waits at each approach.
    WAITING = {("N", False): (-4.8, 30, 180), ("N", True): (-1.6, 30, 180), ("E", False): (30, 4.8, -90), ("E", True): (30, 1.6, -90),
               ("S", False): (4.8, -30, 0), ("S", True): (1.6, -30, 0), ("W", False): (-30, -4.8, 90), ("W", True): (-30, -1.6, 90)}

    def test_every_approach_lane(self):
        for lane, (x, y, heading) in self.WAITING.items():
            with self.subTest(lane=lane):
                self.assertEqual(GROUPS[lane_of(x, y, heading)], lane)
                self.assertIsNone(lane_of(x, y, heading + 180), "a vehicle that drives away is on an exit")
                self.assertIsNone(lane_of(x / 5, y / 5, heading), "a vehicle inside the junction has no lane")

    def test_queues_are_counted_from_valid_rows(self):
        rows, mask = np.zeros((8, len(FIELDS)), np.float32), np.zeros(8, np.float32)
        for index, (lane, speed, valid) in enumerate(((("N", False), 0, 1), (("N", False), 0, 1), (("N", False), 10, 1),
                                                      (("E", True), 0.5, 1), (("W", True), 0, 0))):
            x, y, heading = self.WAITING[lane]
            angle = math.radians(heading)
            rows[index], mask[index] = (x / 400, y / 400, speed / 13.89, math.sin(angle), math.cos(angle), 0.2), valid
        counts = queue_from_messages({"messages": rows, "message_mask": mask})
        self.assertEqual({GROUPS[index]: count for index, count in enumerate(counts) if count}, {("N", False): 2, ("E", True): 1})


class SettingsTest(unittest.TestCase):
    def make(self, **options):
        return metsr.make("ConnectedTrafficSignal-v0", **options)

    def test_wrong_options_fail_before_a_simulator_starts(self):
        for options, message in (({"mode": "spy"}, "mode"), ({"radio": {"traffic": "none"}}, "own radio"),
                                 ({"launch_options": {"v2x": metsr.V2X()}}, "own radio"), ({"message_budget": -1}, "message_budget"),
                                 ({"mode": "control", "send_intervals_s": (1.0, 2.5)}, "multiple of the shortest"),
                                 ({"send_interval_s": 0.3}, "whole number"), ({"send_interval_s": 10.0}, "up to one decision"),
                                 ({"radio": "wifi"}, "backend"), ({"reward_weights": {"signals": 1}}, "Unknown reward")):
            with self.subTest(options=options), self.assertRaisesRegex(ConfigurationError, message):
                self.make(**options)

    def test_spaces_depend_on_the_mode(self):
        plain = metsr.make("TrafficSignal-v0")
        monitor, observe, control = (self.make(mode=mode) for mode in ("monitor", "observe", "control"))
        self.assertEqual((monitor.observation_space, monitor.action_space), (plain.observation_space, plain.action_space))
        self.assertFalse({"queue", "approaching", "exits"} & set(observe.observation_space.spaces), "the truth must stay hidden")
        self.assertEqual(observe.action_space, plain.action_space)
        self.assertEqual(control.action_space.nvec.tolist(), [4, 3])
        self.assertEqual((observe.reward_weights["messages"], control.reward_weights["messages"]), (0.0, -0.0005))
        self.assertIsInstance(control, ConnectedTrafficSignalEnv)

    def test_an_experiment_passes_the_radio_to_the_task(self):
        experiment = Experiment("intersection", task="ConnectedTrafficSignal-v0", policy="message-queue", horizon_s=60.0,
                                v2x={"backend": "builtin", "penetration": 0.5})
        experiment.resolve()
        self.assertIn("radio={'backend': 'builtin', 'penetration': 0.5}", experiment.to_python())
        self.assertNotIn("V2X(", experiment.to_python())


if __name__ == "__main__":
    unittest.main()
