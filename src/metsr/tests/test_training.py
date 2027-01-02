"""Vector environments, PPO training and checkpoints on a toy task. Needs metsr[sb3] and no simulator."""

import csv
import json
import multiprocessing
from pathlib import Path
import subprocess
import sys
import time
import unittest

import numpy as np

import metsr
from metsr.errors import ConfigurationError, WorkerError
from metsr.tests.test_evaluation import ToyCase
from metsr.tests.toy import TOY, Stay, Walk

try:
    import stable_baselines3  # noqa: F401
    import torch
    READY = True
except ImportError:
    READY = False
needs_sb3 = unittest.skipUnless(READY, "needs metsr[sb3]")


def workers_alive():
    return [process.name for process in multiprocessing.active_children() if process.name.startswith("metsr-worker-")]


def compare(case, single, vector, seed, steps):
    """Play random actions on an environment and on a vector of one. Returns the number of finished episodes."""
    def same(first, second):
        case.assertEqual({key: value.tolist() for key, value in first.items()}, {key: value.tolist() for key, value in second.items()})

    def facts(info):
        return {key: value for key, value in info.items() if key != "run_id"}

    case.assertEqual((vector.observation_space, vector.action_space), (single.observation_space, single.action_space))
    observation, info = single.reset(seed=seed)
    same({key: value[0] for key, value in vector.reset().items()}, observation)
    case.assertEqual(facts(vector.reset_infos[0]), facts(info))
    single.action_space.seed(3)
    finished = 0
    for _ in range(steps):
        action = single.action_space.sample()
        observation, reward, terminated, truncated, info = single.step(action)
        stacked, rewards, dones, infos = vector.step(np.array([action]))
        case.assertEqual((rewards.dtype, dones.tolist()), (np.float32, [terminated or truncated]))
        case.assertAlmostEqual(float(rewards[0]), reward, 4)
        case.assertEqual(infos[0].pop("TimeLimit.truncated"), truncated)
        if terminated or truncated:
            same(infos[0].pop("terminal_observation"), observation)
        case.assertEqual(facts(infos[0]), facts(info))
        if terminated or truncated:
            finished += 1
            observation, info = single.reset(seed=seed + finished)
            case.assertEqual(facts(vector.reset_infos[0]), facts(info))
        same({key: value[0] for key, value in stacked.items()}, observation)
    return finished


@needs_sb3
class VectorTest(ToyCase):
    def vector(self, count, **options):
        environment = metsr.make_vec_env(TOY, count, **options)
        self.addCleanup(environment.close)
        return environment

    def test_one_worker_equals_one_environment(self):
        single, vector = metsr.make(TOY), self.vector(1, seed=5, monitor=False)
        self.addCleanup(single.close)
        self.assertEqual(compare(self, single, vector, seed=5, steps=20), 2)  # Two and a half episodes of eight decisions.

    def test_wrong_batch_size_leaves_all_workers_at_the_same_decision(self):
        vector = self.vector(2, monitor=False)
        vector.reset()
        for actions in ([], [1], np.array([1, 1, 1]), 1):
            with self.subTest(actions=actions), self.assertRaisesRegex(ConfigurationError, "2 actions"):
                vector.step_async(actions)
            self.assertFalse(vector.waiting)
            self.assertFalse(any(worker.waiting for worker in vector.group.workers))
            self.assertEqual(vector.get_attr("decision"), [0, 0])
        _, _, _, infos = vector.step(np.array([1, 2]))
        self.assertEqual([info["decision"] for info in infos], [1, 1])

    def test_episodes_of_unequal_length(self):
        vector = self.vector(3, seed=10, stops_at_goal=True)
        observations = vector.reset()
        self.assertEqual({key: value.shape for key, value in observations.items()}, {"position": (3, 1), "goal": (3, 1)})
        policy, episodes, starts = Walk(), {}, {}
        for _ in range(12):
            for index in range(3):
                starts.setdefault(vector.unwrapped.reset_infos[index]["episode_seed"], (index, float(observations["goal"][index, 0])))
            actions = [policy.predict({key: value[index] for key, value in observations.items()})[0] for index in range(3)]
            observations, _, dones, infos = vector.step(np.array(actions))
            for index in np.flatnonzero(dones):
                info = infos[index]
                self.assertFalse(info["TimeLimit.truncated"], "the walker arrived, so the episode ended by itself")
                self.assertAlmostEqual(float(info["terminal_observation"]["goal"][0]), starts[info["episode_seed"]][1], 6)
                self.assertEqual(float(observations["position"][index, 0]), 0.0, "the next episode has begun")
                episodes[info["episode_seed"]] = info["episode"]["l"]
        self.assertGreater(len(set(episodes.values())), 1, "lengths differ")
        for seed, (index, goal) in starts.items():
            self.assertEqual(seed % 3, (10 + index) % 3, "each worker has its own seeds")
        alone = metsr.evaluate(Walk(), TOY, seeds=sorted(episodes), stops_at_goal=True, allow_training_seeds=True)
        self.assertEqual({item.seed: item.decisions for item in alone.episodes}, episodes, "episodes equal those that run alone")

    def test_access_to_single_workers(self):
        vector = self.vector(2, seed=1, simulator_seed=70)
        self.assertEqual(vector.get_attr("simulator_seed"), [70, 71])
        vector.set_attr("note", "x", indices=1)
        self.assertEqual(vector.env_method("schema", indices=[0])[0]["order"], {"places": ["west", "east"]})
        self.assertEqual(vector.get_attr("note", 1), ["x"])
        vector.seed(100)
        vector.reset()
        self.assertEqual([info["episode_seed"] for info in vector.unwrapped.reset_infos], [100, 101])
        vector.reset()
        self.assertEqual([info["episode_seed"] for info in vector.unwrapped.reset_infos], [102, 103])
        ports = [worker.options["settings"]["launch_options"]["port"] for worker in vector.unwrapped.group.workers]
        self.assertEqual(len(set(ports)), 2)

    def test_a_lost_worker_stops_everything_by_default(self):
        for kind, message in (("exit", r"Worker 1 \(port \d+\) failed: its process ended with exit code 3"), ("error", r"Worker 1 \(port \d+\) failed: SimulationError: The toy broke")):
            with self.subTest(kind):
                vector = self.vector(3, seed=0, fault=(kind, 1, 2))
                vector.reset()
                with self.assertRaisesRegex(WorkerError, message) as caught:
                    for _ in range(4):
                        vector.step(np.ones(3, int))
                self.assertEqual(caught.exception.worker, 1)
                self.assertEqual(workers_alive(), [])

    def test_a_lost_worker_can_be_replaced(self):
        vector = self.vector(3, seed=0, fault=("exit", 1, 2), on_failure="restart")
        healthy = self.vector(3, seed=0)
        vector.reset(), healthy.reset()
        for step in range(8):
            observations, rewards, dones, infos = vector.step(np.full(3, 2))
            expected = healthy.step(np.full(3, 2))
            for index in (0, 2):
                self.assertEqual((rewards[index], dones[index], {**infos[index], "run_id": 0, "episode": 0}),
                                 (expected[1][index], expected[2][index], {**expected[3][index], "run_id": 0, "episode": 0}) if not dones[index] else
                                 (expected[1][index], True, {**infos[index], "run_id": 0, "episode": 0}), "other workers notice nothing")
            if step == 2:
                self.assertEqual((dones.tolist(), rewards[1], infos[1]["TimeLimit.truncated"]), ([False, True, False], 0, True))
                self.assertIn("exit code 3", infos[1]["worker_error"])
                self.assertEqual(float(infos[1]["terminal_observation"]["position"][0]), 0.5, "the last observation before the loss")
                self.assertEqual(vector.unwrapped.reset_infos[1]["episode_seed"], 4, "the lost episode is not repeated")
        self.assertEqual([(item["worker"], "exit code 3" in item["error"]) for item in vector.unwrapped.failures], [(1, True)])

    def test_failures_around_the_start(self):
        with self.assertRaisesRegex(ConfigurationError, "^Unknown setting 'speed'. Did you mean ramp_speed"):
            metsr.make_vec_env(TOY, 2, speed=4)
        with self.assertRaisesRegex(ConfigurationError, "choose their own ports"):
            metsr.make_vec_env(TOY, 2, launch_options={"port": 4000})
        for count in (0, 1.5):
            with self.assertRaisesRegex(ConfigurationError, "positive integer"):
                metsr.make_vec_env(TOY, count)
        for policy in ("close", "restart"):
            with self.subTest(policy):
                vector = self.vector(2, fault=("start", None), on_failure=policy)
                with self.assertRaisesRegex(WorkerError, "Worker 0 .*LaunchError: The toy did not start"):
                    vector.reset()
                self.assertEqual(workers_alive(), [])
        with self.assertRaisesRegex(ConfigurationError, "on_failure must be one of"):
            metsr.make_vec_env(TOY, 2, on_failure="ignore")
        self.assertEqual(workers_alive(), [])


def rows(path):
    with open(path, newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


QUICK = {"n_steps": 16, "batch_size": 16, "n_epochs": 2, "policy_kwargs": {"net_arch": [16]}}


class TrainCase(ToyCase):
    def train(self, name="a", **options):
        return metsr.training.train(TOY, **{"total_steps": 96, "n_envs": 2, "seed": 0, "output_dir": str(self.folder / name), "model_options": QUICK, **options})


@needs_sb3
class TrainTest(TrainCase):
    def test_two_updates_change_the_policy(self):
        from stable_baselines3.common.callbacks import BaseCallback
        weights, actions = [], []

        class Watch(BaseCallback):
            def _on_rollout_start(self):
                weights.append(torch.cat([item.detach().flatten() for item in self.model.policy.parameters()]).clone())

            def _on_step(self):
                actions.extend(self.locals["actions"].tolist())
                return True

        run_dir = self.train(evaluate_every=64, evaluation_seeds=3, evaluation_workers=2, callbacks=[Watch()])
        self.assertEqual(len(weights), 3)
        self.assertFalse(torch.equal(weights[0], weights[1]) or torch.equal(weights[1], weights[2]))
        self.assertEqual((len(actions), {type(action) for action in actions}, set(actions) <= {0, 1, 2}), (96, {int}, True))
        updates = rows(run_dir / "training.csv")
        self.assertEqual([(int(row["environment_steps"]), int(row["optimizer_updates"]), float(row["simulated_s"])) for row in updates],
                         [(32, 2, 32.0), (64, 4, 64.0), (96, 6, 96.0)], "steps, updates and simulated seconds are counted separately")
        for row in updates:
            for name in ("loss", "policy_gradient_loss", "value_loss", "entropy_loss", "approx_kl", "recent_reward"):
                self.assertTrue(np.isfinite(float(row[name])), name)
        episodes = rows(run_dir / "episodes.csv")
        self.assertEqual([(int(row["worker"]), int(row["episode_seed"]), int(row["decisions"])) for row in episodes],
                         [(index % 2, index, 8) for index in range(12)], "96 steps are twelve episodes with seeds of their own")
        evaluations = rows(run_dir / "evaluations.csv")
        self.assertEqual([(int(row["environment_steps"]), int(row["seed"])) for row in evaluations], [(steps, 1_000_000 + seed) for steps in (0, 64, 96) for seed in range(3)])
        manifest = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
        self.assertEqual((manifest["status"], manifest["environment_steps"], manifest["training"]["seeds"]), ("completed", 96, [0, 13]))
        self.assertEqual(sorted(path.name for path in (run_dir / "checkpoints").iterdir()), ["step_000000000.zip", "step_000000064.zip", "step_000000096.zip"])
        self.assertEqual(workers_alive(), [])

    def test_training_is_repeatable_and_a_dashboard_changes_nothing(self):
        from metsr.dashboard import Dashboard
        results = []
        for name in ("alone", "again", "shown"):
            dashboard = Dashboard(output_dir=self.folder / "page") if name == "shown" else None
            run_dir = self.train(name, dashboard=dashboard)
            policy = metsr.get_policy(str(run_dir / "final.zip"))
            weights = torch.cat([item.detach().flatten() for item in policy.model.policy.parameters()])
            evaluation = metsr.evaluate(policy, TOY, seeds=3)
            results.append((rows(run_dir / "episodes.csv"), weights.tolist(), self.facts(evaluation)))
            if dashboard:
                monitor, = dashboard.monitors.values()
                self.assertEqual(monitor.state, "completed")
                dashboard.close()
        self.assertEqual(results[0], results[1])
        self.assertEqual(results[0], results[2])

    def test_recorded_episodes_equal_a_replay(self):
        from stable_baselines3.common.callbacks import BaseCallback
        actions = []

        class Watch(BaseCallback):
            def _on_step(self):
                actions.append(self.locals["actions"].tolist())
                return True

        run_dir = self.train(normalize_reward=True, callbacks=[Watch()])
        for index, row in enumerate(rows(run_dir / "episodes.csv")):
            env = metsr.make(TOY)
            env.reset(seed=int(row["episode_seed"]))
            start, total = index // 2 * 8, 0.0
            for step in range(8):
                *_, info = found = env.step(actions[start + step][index % 2])
                total += found[1]
            self.assertAlmostEqual(float(row["reward"]), total, 5)  # The unscaled reward, although PPO saw a scaled one.
            self.assertEqual((int(row["served"]), float(row["empty_km"]), float(row["simulated_s"])), (info["metrics"]["served"], info["metrics"]["empty_km"], info["time_s"]))
            env.close()

    def test_a_failure_during_training(self):
        with self.assertRaisesRegex(WorkerError, "Worker 1 .*exit code 3"):
            self.train(fault=("exit", 3, 4))
        run_dir, = (self.folder / "a").iterdir()
        manifest = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
        self.assertEqual((manifest["status"], "exit code 3" in manifest["error"]), ("failed", True))
        self.assertEqual(workers_alive(), [])
        run_dir = self.train("b", fault=("exit", 3, 4), on_failure="restart")
        lost, = [row for row in rows(run_dir / "episodes.csv") if row["error"]]
        self.assertEqual((lost["episode_seed"], "exit code 3" in lost["error"]), ("3", True))


@needs_sb3
class CheckpointTest(TrainCase):
    def test_a_checkpoint_in_a_clean_process(self):
        run_dir = self.train()
        policy = metsr.training.load_policy(run_dir / "final.zip")
        observations = [{"position": [round(position, 2)], "goal": [goal]} for position in np.linspace(-1, 1, 5) for goal in (-0.8, 0.1, 0.9)]
        expected = [int(policy.predict({key: np.float32(value) for key, value in item.items()})[0]) for item in observations]
        values = policy.model.policy.obs_to_tensor({key: np.float32([item[key] for item in observations]) for key in ("position", "goal")})[0]
        expected_values = policy.model.policy.predict_values(values).flatten().tolist()
        script = ("import json, sys, numpy as np, metsr\n"
                  "policy = metsr.training.load_policy(sys.argv[1]); items = json.loads(sys.argv[2])\n"
                  "actions = [int(policy.predict({k: np.float32(v) for k, v in item.items()})[0]) for item in items]\n"
                  "tensor = policy.model.policy.obs_to_tensor({k: np.float32([item[k] for item in items]) for k in ('position', 'goal')})[0]\n"
                  "print(json.dumps([actions, policy.model.policy.predict_values(tensor).flatten().tolist(), policy.metadata]))")
        done = subprocess.run([sys.executable, "-c", script, str(run_dir / "final.zip"), json.dumps(observations)], capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        actions, found, metadata = json.loads(done.stdout.splitlines()[-1])
        self.assertEqual((actions, found), (expected, expected_values))
        self.assertEqual((metadata["algorithm"], metadata["environment_steps"], metadata["optimizer_updates"], metadata["schema"]["order"], metadata["training"]["seeds"]),
                         ("PPO", 96, 6, {"places": ["west", "east"]}, [0, 13]))
        self.assertEqual(set(metadata["normalization"]["reward"]), {"mean", "variance", "count"})
        self.assertIn("simulator state", metadata["restores"])

    def test_resuming_continues_the_counters(self):
        first = self.train()
        second = self.train("b", resume=str(first / "final.zip"), total_steps=64)
        updates = rows(second / "training.csv")
        self.assertEqual([(int(row["environment_steps"]), int(row["optimizer_updates"])) for row in updates], [(128, 8), (160, 10)])
        self.assertEqual([int(row["episode_seed"]) for row in rows(second / "episodes.csv")], list(range(14, 22)), "with episodes that nobody has seen")
        before, after = (metsr.training.read_metadata(path / "final.zip") for path in (first, second))
        self.assertEqual((after["environment_steps"], after["training"]["seeds"], after["training"]["resumed_from"]), (160, [0, 23], str(first / "final.zip")))
        self.assertGreater(after["normalization"]["reward"]["count"], before["normalization"]["reward"]["count"])
        with self.assertRaisesRegex(ConfigurationError, "trained on seeds 0 to 23"):
            metsr.evaluate(str(second / "final.zip"), TOY, seeds=[20])

    def test_a_policy_refuses_a_different_environment(self):
        run_dir = self.train()
        for options, message in (({"places": ("east", "west")}, r"order of zones, taxis or signals differs: trained with \{'places': \['west', 'east'\]\}, now \{'places': \['east', 'west'\]\}"),
                                 ({"decision_seconds": 2.0}, "decision interval differs: trained with 1.0, now 2.0")):
            for workers in (1, 2):
                with self.subTest(options=options, workers=workers), self.assertRaisesRegex(metsr.MetsrError, message):
                    metsr.evaluate(str(run_dir / "final.zip"), TOY, seeds=2, workers=workers, **options)
            with self.subTest(options=options), self.assertRaisesRegex(ConfigurationError, message):
                self.train("other", resume=str(run_dir / "final.zip"), **options)
        with self.assertRaisesRegex(ConfigurationError, "The observation space differs"):
            metsr.evaluate(str(run_dir / "final.zip"), metsr.Task("Toy-v0", "metsr.tests.toy:WideToyEnv"), seeds=1)
        self.assertEqual(list((self.folder / "other").glob("*/run.json")), [], "training never began")

    def test_trained_policies_compete_with_rules(self):
        path = str(self.train() / "final.zip")
        before = Path(path).read_bytes()
        results = metsr.benchmark([Walk(), path, Stay()], TOY, seeds=4, workers=2)
        self.assertEqual([len(results.values(name)) for name in ("walk", "ppo-seed-0", "stay")], [4, 4, 4])
        self.assertEqual({row["pairs"] for row in results.differences()}, {4})
        self.assertEqual(Path(path).read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
