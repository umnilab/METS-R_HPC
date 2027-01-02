"""ConnectedTrafficSignal-v0 on real simulators. Set METSR_LIVE_TESTS=1 to run them.

The packet-level comparison also needs a built bridge in METSR_BRIDGE_DIR.
"""

import json
import os
import unittest

import numpy as np

import metsr
from metsr import v2x
from metsr.envs.connected import RECEIVER, queue_from_messages
from metsr.envs.signals import GROUPS
from metsr.errors import CommandRejectedError, ConfigurationError, V2XError
from metsr.policies import LongestQueuePolicy
from metsr.tests.live import LiveCase
from metsr.tests.test_radio import ScriptedBridge

TASK = "ConnectedTrafficSignal-v0"


class ConnectedCase(LiveCase):
    def decisions(self, env, epoch=None):
        epoch = env.session.epoch if epoch is None else epoch
        path = env.session.run_dir / "radio" / "decisions.jsonl"
        with path.open(encoding="utf-8") as file:
            return [row for row in map(json.loads, file) if row["epoch"] == epoch]

    def check_against_trace(self, env):
        """Rebuild from the packet trace alone what the policy knew at every decision."""
        rows = self.decisions(env)
        env.session.close()
        packets = [v2x.Packet(**item) for item in v2x.read_trace(env.session.run_dir / "radio" / "trace.jsonl")["packets"]]
        arrived = [item for item in packets if item.status == "received" and item.receiver == RECEIVER]
        self.assertTrue(arrived)
        for row in rows:
            known = v2x.newest_messages(arrived, row["time_s"], env.expiry_s)
            self.assertEqual(sorted(item.id for item in known.values()), row["known"], f"decision {row['decision']}")
        return rows


class ModeTest(ConnectedCase):
    def test_monitoring_changes_nothing(self):
        plain = self.make("TrafficSignal-v0", horizon_seconds=300)
        watched = self.make(TASK, mode="monitor", horizon_seconds=300, radio={"seed": 1})
        policy, steps = LongestQueuePolicy(), []
        for env in (plain, watched):
            policy.bind(env)
            observation, info = env.reset(seed=5)
            rows, done = [observation], False
            while not done:
                observation, reward, _, done, info = env.step(policy.predict(observation)[0])
                rows += [observation, reward]
            steps.append((rows, {name: info["metrics"][name] for name in ("released", "completed", "switches", "mean_delay_s", "mean_queue_veh")}))
        self.assertEqual(steps[0][1], steps[1][1])
        self.assertGreater(steps[0][1]["completed"], 50)
        for first, second in zip(steps[0][0], steps[1][0], strict=True):
            np.testing.assert_equal(first, second)
        self.assertGreater(info["metrics"]["received"], 500)


class ContractTest(ConnectedCase):
    def test_gymnasium_contract(self):
        from gymnasium.utils.env_checker import check_env
        env = self.make(TASK, mode="control", horizon_seconds=60, message_budget=20)
        check_env(env, skip_render_check=True)


class QueueTest(ConnectedCase):
    def test_messages_alone_find_the_queues(self):
        env = self.make(TASK, horizon_seconds=600)
        observation, _ = env.reset(seed=2)
        policy = metsr.get_policy("message-queue").bind(env)
        errors = []
        for _ in range(100):
            observation, _, _, _, info = env.step(policy.predict(observation)[0])
            np.testing.assert_allclose(queue_from_messages(observation), observation["heard_queue"] * env.max_vehicles, atol=1e-4)
            errors.append(np.abs(queue_from_messages(observation) - info["truth"]["queue"]).sum() / max(1, sum(info["truth"]["queue"])))
        # Messages are 1 s old and cover 300 of 390 m, so they are close to the truth but not equal.
        self.assertLess(np.mean(errors[20:]), 0.25)
        self.check_against_trace(env)


class TimingTest(ConnectedCase):
    """One vehicle drives toward a red light. A scripted radio decides when its messages arrive."""

    def start(self, script, **options):
        self.bridge = ScriptedBridge(script)
        env = self.make(TASK, horizon_seconds=60, radio={"bridge": self.bridge, "radius_m": 500.0}, **options)
        env.reset(seed=1, options={"arrivals": [(0, "N", "through")], "phase": 2})
        return env

    def test_a_decision_knows_what_arrived_by_then(self):
        # The message sent at 4 s arrives just before, at and just after the decision at 5 s.
        for delay, sent in ((999.0, 4.0), (1000.0, 4.0), (1001.0, 3.0)):
            with self.subTest(delay=delay):
                env = self.start(lambda *_: {"delay": delay})
                observation, *_, info = env.step(2)
                self.assertEqual(observation["message_mask"].sum(), 1)
                self.assertEqual(info["metrics"]["known_share"], 1.0)
                self.assertAlmostEqual(float(observation["messages"][0, 5]) * env.expiry_s, 5.0 - sent, places=5)
                self.check_against_trace(env)

    def test_only_messages_change_what_is_known(self):
        """The vehicle goes on driving, but nothing new arrives. The position in the observation stays."""
        env = self.start(lambda message, _: {"delay": 5.0} if message["sent_s"] <= 4.0 else {"drop": "jammed"})
        first, *_, info = env.step(2)
        true_y = [record["y"] for record in env.records.values()]
        env.expiry_s = 100.0
        second, *_, info = env.step(2)
        self.assertNotEqual([record["y"] for record in env.records.values()], true_y)
        np.testing.assert_array_equal(first["messages"][0, :5], second["messages"][0, :5])
        self.assertEqual(info["metrics"]["lost"], 6)
        env.expiry_s = 5.0
        third, *_, info = env.step(2)
        self.assertEqual(third["message_mask"].sum(), 0, "an expired message is forgotten")
        self.assertEqual(info["metrics"]["known_share"], 0.0)
        self.assertEqual(info["truth"]["approaching"][GROUPS.index(("N", False))], 1)

    def test_lost_repeated_and_pending_messages(self):
        fates = {1.0: {"drop": "collision"}, 2.0: {"delay": 5.0, "copies": 3}, 3.0: None, 4.0: None}
        env = self.start(lambda message, _: fates.get(message["sent_s"], {"delay": 5.0}))
        observation, *_, info = env.step(2)
        self.assertAlmostEqual(float(observation["messages"][0, 5]) * env.expiry_s, 3.0, places=5)
        self.assertEqual((info["metrics"]["lost"], info["radio"]["duplicates"], info["radio"]["pending"]), (1, 2, 3))

    def test_an_episode_forgets_the_last_one(self):
        env = self.start(lambda *_: {"delay": 4000.0})
        env.step(2)
        self.assertEqual(len(env.known), 1)
        late = self.bridge.exchanges[-1]["messages"][0]
        observation, _ = env.reset(seed=1, options={"arrivals": [], "phase": 2})
        self.assertEqual((observation["message_mask"].sum(), env.known), (0, {}))
        self.bridge.extra = [{**late, "receiver_id": late["expected_receiver_ids"][0], "rx_time_s": self.bridge.now}]
        observation, *_, info = env.step(2)
        self.assertEqual((observation["message_mask"].sum(), info["radio"]["late"]), (0, 1))


class CoverageTest(ConnectedCase):
    def test_departure_preserves_the_message_but_removes_the_sender_from_coverage(self):
        env = self.make(TASK, horizon_seconds=90, expiry_s=15, radio={"radius_m": 500.0})
        env.reset(seed=1, options={"arrivals": [(0, "N", "through"), (0, "W", "through")], "phase": 0})
        for _ in range(env.max_decisions):
            obs, *_, info = env.step(0)
            self.assertEqual(info["metrics"]["known_share"], 1.0)
            if info["metrics"]["completed"]:
                self.assertEqual(len(env.records), 1)
                self.assertEqual(obs["message_mask"].sum(), 2, "the policy can still remember the departed vehicle")
                break
        else:
            self.fail("The vehicle from the north never left")

    def test_remembered_sender_does_not_count_for_a_different_vehicle(self):
        env = self.make(TASK, horizon_seconds=90, expiry_s=90, radio={"radius_m": 500.0})
        env.reset(seed=1, options={"arrivals": [(0, "N", "through"), (1, "W", "through")], "phase": 0})
        env.step(0)
        env.message_budget = 0  # Only the first vehicle could send. The second remains at the red light.
        for _ in range(1, env.max_decisions):
            obs, *_, info = env.step(0)
            self.assertEqual(obs["message_mask"].sum(), 1)
            if info["metrics"]["completed"]:
                self.assertEqual(info["metrics"]["known_share"], 0.0)
                return
            self.assertEqual(info["metrics"]["known_share"], 0.5)
        self.fail("The first vehicle never left")

    def test_no_equipped_vehicles_and_no_nearby_vehicles(self):
        env = self.make(TASK, radio={"radius_m": 500.0, "penetration": 0.0})
        env.reset(seed=1, options={"arrivals": [(0, "N", "through")], "phase": 2})
        obs, *_, info = env.step(2)
        self.assertEqual(obs["message_mask"].sum(), 0)
        self.assertEqual(info["metrics"]["known_share"], 0.0)
        env.reset(seed=1, options={"arrivals": []})
        self.assertIsNone(env.step(2)[-1]["metrics"]["known_share"])

    def test_vehicle_leaves_radio_range_on_an_exit_road(self):
        env = self.make(TASK, horizon_seconds=90, expiry_s=60, radio={"radius_m": 150.0})
        env.reset(seed=1, options={"arrivals": [(0, "N", "through")], "phase": 0})
        for _ in range(env.max_decisions):
            obs, *_, info = env.step(0)
            record = env.session.query_vehicle([1], private_veh=True, transform_coords=True)["data"][0]
            if record["onRoad"] and (record.get("segmentId") or "").endswith("_out") and np.hypot(record["x"], record["y"]) > 150:
                self.assertEqual(obs["message_mask"].sum(), 1)
                self.assertIsNone(info["metrics"]["known_share"])
                return
        self.fail("The vehicle never drove beyond radio range on the exit road")


class ControlTest(ConnectedCase):
    ARRIVALS = [(0, arm, "through") for arm in "NESW"]

    def test_cadence_budget_and_reward(self):
        env = self.make(TASK, mode="control", horizon_seconds=60, radio={"radius_m": 500.0},
                        reward_weights={"messages": -0.01, "switches": -1.0})
        env.reset(seed=1, options={"arrivals": self.ARRIVALS})
        env.step(np.array([0, 0]))
        for choice, messages in ((0, 4 * 5), (1, 4 * 2.5), (2, 4)):
            total = 0
            for _ in range(2):  # Ten seconds, so that every interval fits a whole number of times.
                _, reward, *_, info = env.step(np.array([0, choice]))
                self.assertEqual(info["action"]["send_interval_s"], (1.0, 2.0, 5.0)[choice])
                total += info["reward_terms"]["messages"]
                self.assertAlmostEqual(reward, -0.1 * sum(info["truth"]["queue"]) - 0.01 * info["reward_terms"]["messages"])
            self.assertEqual(total, 2 * messages)
        _, reward, *_, info = env.step(np.array([2, 2]))
        self.assertEqual((info["action"]["outcome"], info["reward_terms"]["switches"]), ("switched", 1))
        self.assertAlmostEqual(reward, -0.1 * sum(info["truth"]["queue"]) - 0.01 * info["reward_terms"]["messages"] - 1)
        _, _, *_, info = env.step(np.array([0, 2]))
        self.assertEqual(info["action"]["outcome"], "minimum green", "a radio action must not bypass the signal's rules")

    def test_a_budget_is_never_exceeded(self):
        env = self.make(TASK, mode="control", horizon_seconds=60, message_budget=7, radio={"radius_m": 500.0})
        env.reset(seed=1, options={"arrivals": self.ARRIVALS})
        *_, info = env.step(np.array([0, 0]))
        for _ in range(3):
            before = info["metrics"]["suppressed"]
            *_, info = env.step(np.array([0, 0]))
            # Four vehicles want to send five times each.
            self.assertEqual((info["reward_terms"]["messages"], info["metrics"]["suppressed"] - before), (7, 13))

    def test_actions_outside_the_space(self):
        env = self.make(TASK, mode="control", horizon_seconds=60)
        env.reset(seed=1)
        for action in (np.array([4, 0]), np.array([0, 3]), 1, np.array([0, -1])):
            with self.subTest(action=action), self.assertRaises(ConfigurationError):
                env.step(action)

    def test_a_message_from_the_page_during_training(self):
        env = self.make(TASK, horizon_seconds=60, radio={"radius_m": 500.0})
        env.reset(seed=1, options={"arrivals": self.ARRIVALS})
        env.step(0)
        session = env.session
        request = {"action": "send", "run_id": session.run_id, "epoch": session.epoch, "command_id": "x", "sender": "private:1",
                   "receiver": RECEIVER}
        with self.assertRaisesRegex(CommandRejectedError, "read-only"):
            session.radio.command(request)
        with self.assertRaisesRegex(CommandRejectedError, "receiver .*private:77"):
            session.control.interactive = True
            session.radio.command({**request, "receiver": "private:77"})
        session.radio.command(request)
        *_, info = env.step(0)
        self.assertEqual((info["radio"]["manual_messages"], self.decisions(env)[-1]["manual_messages"]), (1, 1))
        self.assertEqual(info["reward_terms"]["messages"], 20, "a manual message is recorded, but the agent does not pay for it")

    def test_a_failing_radio_stops_the_episode_and_the_next_one_reconnects(self):
        broken = []

        def script(message, receiver):
            if broken:
                raise ConnectionError("bridge gone")
            return {"delay": 5.0}
        env = self.make(TASK, horizon_seconds=60, radio={"bridge": ScriptedBridge(script), "radius_m": 500.0})
        env.reset(seed=1, options={"arrivals": self.ARRIVALS})
        env.step(0)
        broken.append(True)
        with self.assertRaisesRegex(V2XError, "bridge gone"):
            env.step(0)
        broken.clear()
        env.reset(seed=1, options={"arrivals": self.ARRIVALS})
        *_, info = env.step(0)
        self.assertEqual((info["radio"]["state"], info["metrics"]["messages"] > 0), ("running", True))


@unittest.skipUnless(os.environ.get("METSR_BRIDGE_DIR"), "needs a built radio bridge in METSR_BRIDGE_DIR")
class BackendTest(ConnectedCase):
    def test_a_formula_and_a_packet_simulation(self):
        """Fixed-time control ignores messages, so both runs have the same traffic and differ only in what was heard."""
        results = {}
        for backend in ("builtin", "veins"):
            env = self.make(TASK, horizon_seconds=60, vehicles_per_hour=1200, radio={"backend": backend, "seed": 3})
            episode = metsr.run_episode(env, "fixed-time", 4)
            rows = self.check_against_trace(env)
            results[backend] = episode, rows
            env.close()
        (modeled, first), (simulated, second) = results["builtin"], results["veins"]
        self.assertEqual([row["truth"] for row in first], [row["truth"] for row in second])
        self.assertEqual([row["reward"] for row in first], [row["reward"] for row in second])
        self.assertEqual(modeled.metrics["messages"], simulated.metrics["messages"])
        self.assertGreater(simulated.metrics["received"], 0)
        self.assertNotEqual(modeled.metrics["latency_p95_ms"], simulated.metrics["latency_p95_ms"])
        for backend, (episode, _) in results.items():
            print(backend, {name: episode.metrics[name] for name in ("messages", "received", "lost", "delivery_rate", "latency_p95_ms")})


if __name__ == "__main__":
    unittest.main()
