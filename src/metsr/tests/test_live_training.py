"""Vector environments, benchmarks and PPO on real simulators. See :mod:`metsr.tests.live`."""

from dataclasses import replace
import csv
import json
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
import unittest
from unittest import mock

import numpy as np

import metsr
from metsr.envs.dispatch import TaxiDispatchEnv
from metsr.envs.signals import TrafficSignalEnv
from metsr.errors import SimulationError, WorkerError
from metsr.tasks import get_task
from metsr.tests.live import BACKEND, LiveCase, kill, simulators_in
from metsr.tests.test_live_dashboard import FRAME, LivePageCase
from metsr.tests.test_training import compare, needs_sb3, rows, workers_alive


class Probe:
    """What the tests ask an environment inside a worker."""

    def whereabouts(self):
        return self.session.handles[0].identifier, self.session.client.port, str(self.session.run_dir)


class DispatchProbe(Probe, TaxiDispatchEnv):
    pass


class ShortSignals(Probe, TrafficSignalEnv):
    """Episodes end by themselves after three or four decisions, or at the time limit after five."""

    def terminated(self):
        return self.episode_seed % 3 < 2 and self.decision == 3 + self.episode_seed % 3


class BrokenSetup(ShortSignals):
    def setup(self, session):
        super().setup(session)
        if self.simulator_seed == 43:
            raise SimulationError("the junction is closed")


DISPATCH = replace(get_task("TaxiDispatch-v0"), entry_point=f"{__name__}:DispatchProbe")
SIGNALS = replace(get_task("TrafficSignal-v0"), entry_point=f"{__name__}:ShortSignals")
BROKEN = replace(SIGNALS, entry_point=f"{__name__}:BrokenSetup")


def plan(seed, decision):
    """A phase that depends on the episode only, so that any worker can repeat it."""
    return (seed + decision // 2) % 4


@needs_sb3
class VectorCase(LiveCase):
    def vector(self, task, count, **options):
        environment = metsr.make_vec_env(task, count, **{"monitor": False, "output_dir": self.folder, "launch_options": {"backend": BACKEND}, **options})
        self.addCleanup(environment.close)
        return environment

    def assert_all_stopped(self, wait=20):
        """Nothing that this test class started may be left. A container ends shortly after a killed worker."""
        self.assertEqual(workers_alive(), [])
        deadline = time.monotonic() + wait
        while simulators_in(self.folder) and time.monotonic() < deadline:
            time.sleep(0.2)
        self.assertEqual(simulators_in(self.folder), [])


class OneWorkerTest(VectorCase):
    def test_one_worker_equals_one_environment(self):
        options = {"horizon_seconds": 300.0, "requests_per_hour": 200}
        single, vector = self.make(DISPATCH, **options), self.vector(DISPATCH, 1, seed=4, **options)
        self.assertEqual(compare(self, single, vector, seed=4, steps=25), 2)


class ManyWorkersTest(VectorCase):
    def alone(self, seed, simulator_seed):
        """Play one episode in an environment of its own and return everything it showed."""
        env = self.singles.get(simulator_seed)
        if env is None:
            env = self.singles[simulator_seed] = self.make(SIGNALS, horizon_seconds=25.0, simulator_seed=simulator_seed)
        observation, _ = env.reset(seed=seed)
        found, ended = [(self.plain(observation), None)], False
        while not ended:
            observation, reward, terminated, truncated, _ = env.step(plan(seed, len(found) - 1))
            found.append((self.plain(observation), np.float32(reward)))
            ended = terminated or truncated
        return found, truncated

    @staticmethod
    def plain(observation, index=None):
        return {key: (value if index is None else value[index]).tolist() for key, value in observation.items()}

    def test_two_and_four_workers(self):
        self.singles = {}
        for count in (2, 4):
            with self.subTest(count):
                vector = self.vector(SIGNALS, count, horizon_seconds=25.0)
                observations = vector.reset()
                places = vector.env_method("whereabouts")
                for values in zip(*places):
                    self.assertEqual(len(set(values)), count, "every worker has its own container, port and folder")
                for name, space in vector.observation_space.spaces.items():
                    self.assertEqual((observations[name].shape, observations[name].dtype), ((count, *space.shape), space.dtype))
                playing = {index: (vector.reset_infos[index]["episode_seed"], [(self.plain(observations, index), None)]) for index in range(count)}
                self.assertEqual([seed for seed, _ in playing.values()], list(range(count)))
                lengths, together = {}, 0
                for _ in range(12):
                    actions = np.array([plan(seed, len(found) - 1) for seed, found in playing.values()])
                    observations, rewards, dones, infos = vector.step(actions)
                    together += int(sum(dones) > 1)
                    for index in range(count):
                        seed, found = playing[index]
                        last = self.plain(infos[index]["terminal_observation"]) if dones[index] else self.plain(observations, index)
                        found.append((last, rewards[index]))
                        if dones[index]:
                            expected, truncated = self.alone(seed, 42 + index)
                            self.assertEqual(found, expected, f"seed {seed} in worker {index}")
                            self.assertEqual((infos[index]["TimeLimit.truncated"], truncated), (seed % 3 == 2, seed % 3 == 2))
                            lengths[seed] = len(found) - 1
                            playing[index] = seed + count, [(self.plain(observations, index), None)]
                            self.assertEqual(vector.reset_infos[index]["episode_seed"], seed + count)
                self.assertEqual(lengths, {seed: 3 + seed % 3 for seed in lengths})
                self.assertEqual(set(lengths.values()), {3, 4, 5})
                self.assertGreater(together, 0, "several episodes ended at the same step")
                vector.close()
                self.assertFalse(set(simulators_in(self.folder)) & {container for container, *_ in places})


class WorkerFaultTest(VectorCase):
    def test_a_busy_port(self):
        with socket.socket() as other, socket.socket() as probe:
            other.bind(("127.0.0.1", 0))
            other.listen()
            probe.bind(("127.0.0.1", 0))
            busy, free = other.getsockname()[1], probe.getsockname()[1]
            probe.close()
            with mock.patch("metsr.workers.free_ports", return_value=[free, busy]):
                vector = self.vector(SIGNALS, 2)
            with self.assertRaisesRegex(WorkerError, rf"Worker 1 \(port {busy}\) failed: \w+: .*{busy}") as caught:
                vector.reset()
            self.assertEqual(caught.exception.worker, 1)
        self.assert_all_stopped()

    def test_a_start_that_fails(self):
        for task, options, message in ((BROKEN, {}, r"Worker 1 \(port \d+\) failed: SimulationError: the junction is closed"),
                                       (SIGNALS, {"launch_options": {"docker_image": "metsr-no-such-image:none", "docker_pull": "never"}}, "Worker 0 .*LaunchError: The simulator did not start")):
            for policy in ("close", "restart"):
                with self.subTest(message, policy=policy), self.assertRaisesRegex(WorkerError, message):
                    self.vector(task, 2, on_failure=policy, **options).reset()
                self.assert_all_stopped()

    def test_a_killed_worker_stops_all(self):
        vector = self.vector(SIGNALS, 2)
        vector.reset()
        threading.Timer(0.05, vector.group.workers[1].process.kill).start()
        with self.assertRaisesRegex(WorkerError, r"Worker 1 \(port \d+\) failed: its process (ended with exit code|has ended)"):
            for _ in range(500):
                vector.step(np.zeros(2, int))
        self.assert_all_stopped()

    def test_a_dead_simulator_is_replaced(self):
        disturbed, healthy = self.vector(SIGNALS, 2, on_failure="restart"), self.vector(SIGNALS, 2)
        disturbed.reset(), healthy.reset()
        container = disturbed.env_method("whereabouts")[1][0]
        lost = None
        for step in range(8):
            if step == 1:
                kill(container)
            observations, rewards, dones, infos = disturbed.step(np.array([step % 4, 0]))
            expected = healthy.step(np.array([step % 4, 0]))
            self.assertEqual([observations[key][0].tolist() for key in observations], [expected[0][key][0].tolist() for key in observations], "worker 0 notices nothing")
            self.assertEqual((rewards[0], dones[0]), (expected[1][0], expected[2][0]))
            if "worker_error" in infos[1]:
                lost = step, bool(dones[1]), infos[1]["TimeLimit.truncated"], disturbed.reset_infos[1]["episode_seed"]
        self.assertEqual(lost, (1, True, True, 3))
        self.assertEqual([item["worker"] for item in disturbed.failures], [1])
        disturbed.close(), healthy.close()
        self.assert_all_stopped()


def recount(log):
    """Work out the metrics of an episode from the events in its log."""
    table = log.get("requests") or log["vehicles"]
    records = [dict(zip(table["columns"], row)) for row in table["rows"]]
    if "requests" in log:
        states = [record["state"] for record in records]
        served, abandoned = states.count("on_board") + states.count("completed"), states.count("abandoned")
        waits = [(next(item for item in (record["picked_up"], record["finished"], log["last_tick"]) if item is not None) - record["released"]) * log["tick_s"] / 60
                 for record in records]
        return {"requests": len(records), "served": served, "completed": states.count("completed"), "abandoned": abandoned,
                "service_rate": served / (served + abandoned), "mean_wait_min": sum(waits) / len(waits)}
    delays = [max(0.0, (log["end_s"] if record["left_s"] is None else record["left_s"]) - record["released_s"] - log["free_flow_s"][record["turn"]]) for record in records]
    return {"released": len(records), "completed": sum(record["left_s"] is not None for record in records), "mean_delay_s": sum(delays) / len(delays)}


class BenchmarkLiveTest(LiveCase):
    def test_order_workers_and_logs(self):
        options = {"output_dir": self.folder, "launch_options": {"backend": BACKEND}}
        for task, policies, horizon in (("TaxiDispatch-v0", ["matching", "no-op"], 900.0), ("EVCharging-v0", ["price-aware"], 1800.0),
                                        ("TaxiRebalancing-v0", ["min-cost-flow"], 1800.0), ("TrafficSignal-v0", ["longest-queue"], 300.0)):
            with self.subTest(task):
                first = metsr.benchmark(policies, task, seeds=2, horizon_seconds=horizon, **options)
                for item in first.episodes:
                    log = json.loads((Path(self.folder) / item.log).read_text(encoding="utf-8"))
                    for name, value in recount(log).items():
                        self.assertAlmostEqual(item.metrics[name], value, 9, f"{name} of {item.policy} on {item.seed}")
                if len(policies) == 1:
                    continue
                others = [metsr.benchmark(policies[::-1], task, seeds=[1_000_001, 1_000_000], horizon_seconds=horizon, **options),
                          metsr.benchmark(policies, task, seeds=2, workers=2, horizon_seconds=horizon, **options)]
                for other in others:
                    self.assertEqual(self.facts(other), self.facts(first))
                self.assertEqual(len({item.inputs for item in first.episodes}), 2)
        self.assertEqual(simulators_in(self.folder), [])

    @staticmethod
    def facts(results):
        return {(item.policy, item.seed): (item.status, item.reward, item.decisions, item.metrics, item.reward_terms, item.inputs) for item in results.episodes}


@needs_sb3
class TrainingPageTest(LivePageCase):
    OPTIONS = {"total_steps": 240, "n_envs": 2, "horizon_seconds": 600.0, "evaluate_every": 120, "evaluation_seeds": 2, "evaluation_workers": 2,
               "launch_options": {"backend": BACKEND}, "model_options": {"n_steps": 60, "batch_size": 60, "n_epochs": 2, "policy_kwargs": {"net_arch": [16]}}}

    def test_training_goes_on_when_the_browser_leaves(self):
        from stable_baselines3.common.callbacks import BaseCallback
        case, story = self, {}
        dashboard = metsr.Dashboard(output_dir=self.folder / "page")
        self.addCleanup(dashboard.close)

        class Visitor(BaseCallback):
            """Open the page, choose the map of worker 1, and leave without a word."""

            def _on_step(self):
                page = story.get("page")
                if self.num_timesteps == 20:
                    page = story["page"] = case.browser.open(dashboard.url + "#run?key=" + next(iter(dashboard.monitors)))
                    page.wait_for("document.querySelectorAll('#worker-list tbody tr').length === 2")
                    page.click("#worker-list tbody tr:nth-child(2) button")
                elif page and "map_tick" not in story:
                    tick = page.evaluate(f"{FRAME}?.contentWindow?.METSRVis?.getPlayback().lastTick ?? 0")
                    if tick > 0:
                        case.picture(page, "training")
                        story["map_tick"] = tick
                elif page and self.num_timesteps >= 150 and "left" not in story:
                    story["facts"] = page.text("#training-facts")
                    case.browser.close()
                    story["left"] = self.num_timesteps
                return True

        shown = metsr.training.train("TaxiDispatch-v0", dashboard=dashboard, output_dir=str(self.folder / "shown"), callbacks=[Visitor()], **self.OPTIONS)
        alone = metsr.training.train("TaxiDispatch-v0", output_dir=str(self.folder / "alone"), **self.OPTIONS)
        self.assertGreater(story["map_tick"], 0)
        self.assertLess(story["left"], 240)
        self.assertEqual(next(iter(dashboard.monitors.values())).state, "completed")
        self.assertEqual(rows(shown / "episodes.csv"), rows(alone / "episodes.csv"))
        self.assertEqual(rows(shown / "evaluations.csv"), rows(alone / "evaluations.csv"))
        self.assertEqual(len(rows(shown / "episodes.csv")), 12)
        self.assertEqual([int(row["optimizer_updates"]) for row in rows(shown / "training.csv")], [2, 4])
        self.assertEqual(simulators_in(self.folder), [])
        self.compare_with_a_rule(shown / "final.zip")

    def compare_with_a_rule(self, checkpoint):
        """The command line in a clean process, the same comparison here, and the recorded evaluation agree."""
        table = self.folder / "comparison.csv"
        done = subprocess.run([sys.executable, "-m", "metsr", "evaluate", "TaxiDispatch-v0", str(checkpoint), "matching", "--seeds", "2", "--workers", "2", "--csv", str(table),
                               "--set", "horizon_seconds=600.0"], cwd=self.folder, capture_output=True, text=True, timeout=100)
        self.assertEqual(done.returncode, 0, done.stderr[-2000:])
        self.assertIn("matching minus ppo-seed-0", done.stdout)
        with open(table, newline="", encoding="utf-8") as stream:
            outside = {(row["policy"], int(row["seed"])): (float(row["reward"]), row["inputs"], float(row["empty_km"])) for row in csv.DictReader(stream)}
        here = metsr.benchmark([str(checkpoint), "matching"], "TaxiDispatch-v0", seeds=2, horizon_seconds=600.0, output_dir=self.folder, launch_options={"backend": BACKEND})
        self.assertEqual(outside, {(item.policy, item.seed): (item.reward, item.inputs, item.metrics["empty_km"]) for item in here.episodes})
        recorded = [row for row in rows(checkpoint.parent / "evaluations.csv") if row["environment_steps"] == "240"]
        self.assertEqual([float(row["reward"]) for row in recorded], [item.reward for item in here.episodes if item.policy == "ppo-seed-0"])


if __name__ == "__main__":
    unittest.main()
