"""Benchmarks: matched episodes, failures, and statistics that can be checked by hand. Needs no simulator."""

import json
import math
from pathlib import Path
import shutil
import tempfile
import unittest

import metsr
from metsr.errors import ConfigurationError, IncompatibleTaskError
from metsr.evaluation import EpisodeResult, Results, _mean_and_interval
from metsr.policies import RandomPolicy
from metsr.tests.toy import TOY, Stay, Walk


class ToyCase(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix="metsr-toy-"))
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)

    @staticmethod
    def facts(results):
        """Everything about each episode that must not depend on when and where it ran."""
        return {(item.policy, item.seed): (item.status, item.reward, item.decisions, item.simulated_s, item.metrics, item.reward_terms, item.inputs)
                for item in results.episodes}


class BenchmarkTest(ToyCase):
    def test_order_and_workers_change_nothing(self):
        policies = [Walk(), Stay(), RandomPolicy()]
        lines = []
        first = metsr.benchmark(policies, TOY, seeds=4, progress=lambda *line: lines.append(line))
        self.assertEqual([(item.policy, item.seed) for item in first.episodes], [(name, 1_000_000 + seed) for name in ("walk", "stay", "random") for seed in range(4)])
        self.assertEqual([(done, total, result.seed) for done, total, result in lines], [(index + 1, 12, item.seed) for index, item in enumerate(first.episodes)])
        for seed in range(1_000_000, 1_000_004):
            self.assertEqual(len({item.inputs for item in first.episodes if item.seed == seed}), 1, "every policy starts from the same inputs")
        self.assertEqual(len({item.inputs for item in first.episodes}), 4)
        reversed_order = metsr.benchmark(policies[::-1], TOY, seeds=range(1_000_003, 999_999, -1))
        parallel = metsr.benchmark(policies, TOY, seeds=4, workers=3)
        for other in (reversed_order, parallel):
            self.assertEqual(len(other.episodes), 12, "exactly one result for each policy and seed")
            self.assertEqual(self.facts(other), self.facts(first))
        self.assertEqual([item.seed for item in parallel.episodes], [item.seed for item in first.episodes])
        self.assertEqual(self.facts(metsr.evaluate(Stay(), TOY, seeds=[1_000_002])), {key: value for key, value in self.facts(first).items() if key == ("stay", 1_000_002)})

    def test_a_log_explains_each_number(self):
        results = metsr.benchmark([Walk(), Stay()], TOY, seeds=3, output_dir=str(self.folder))
        self.assertEqual(len({item.log for item in results.episodes}), 6)
        for item in results.episodes:
            log = json.loads((self.folder / item.log).read_text(encoding="utf-8"))
            self.assertEqual((log["policy"], log["seed"], log["metrics"]), (item.policy, item.seed, item.metrics))
            distances = [abs(log["goal"] - position) for position in log["path"][1:]]
            arrivals = [index for index, distance in enumerate(distances) if distance <= 0.125]
            self.assertAlmostEqual(item.reward, 2 * bool(arrivals) - sum(distances))
            self.assertEqual(item.value("mean_wait_min"), (arrivals[0] + 1) / 60 if arrivals else None)
        last = results.episodes[-1]
        with self.subTest("run.json describes the latest episode"):
            self.assertEqual(json.loads((self.folder / last.run_id / "run.json").read_text(encoding="utf-8"))["episode"],
                             {"task": "Toy-v0", "seed": last.seed, "inputs": last.inputs, "policy": "stay"})
        env = metsr.make(TOY)
        self.addCleanup(env.close)
        for seed in (3, 4):
            env.reset(seed=seed)
        self.assertEqual([(kind, fields["seed"]) for kind, fields in env.unwrapped.session.events], [("episode", 3), ("episode", 4)])

    def test_failed_episodes_stay_in_the_results(self):
        for workers, kind, message in ((1, "error", "The toy broke on seed 1000001"), (2, "error", "The toy broke on seed 1000001"), (2, "exit", "exit code 3")):
            with self.subTest(workers=workers, kind=kind):
                results = metsr.benchmark([Walk(), Stay()], TOY, seeds=4, workers=workers, fault=(kind, 1_000_001, 3))
                self.assertEqual([(item.policy, item.seed, item.status) for item in results.failures], [("walk", 1_000_001, "failed"), ("stay", 1_000_001, "failed")])
                self.assertIn(message, results.failures[0].error)
                self.assertEqual(len(results.episodes), 8)
                self.assertEqual([(row["episodes"], row["failed"]) for row in results.summary()], [(3, 1), (3, 1)])
                self.assertIn("3 (1 failed)", results.table())
                self.assertRegex(str(results), "Failed: walk on seed 1000001: ")
                healthy = metsr.benchmark([Walk(), Stay()], TOY, seeds=[1_000_000, 1_000_002, 1_000_003])
                self.assertEqual({key: value for key, value in self.facts(results).items() if key[1] != 1_000_001}, self.facts(healthy))

    def test_a_simulator_that_never_starts_is_an_error(self):
        for workers in (1, 2):
            with self.subTest(workers), self.assertRaisesRegex(metsr.MetsrError, "The toy did not start"):
                metsr.benchmark([Walk()], TOY, seeds=3, workers=workers, fault=("start", None))

    def test_plans_that_make_no_sense(self):
        trained = Walk()
        trained.training_seeds = [0, 40]
        for arguments, options, message in ((([Walk(), Walk()],), {}, "names must differ"), (([Walk()],), {"seeds": []}, "at least one seed"),
                                            (([Walk()],), {"seeds": [5, 5]}, "only once"), (([trained],), {"seeds": [40, 41]}, "trained on seeds 0 to 40")):
            with self.subTest(message), self.assertRaisesRegex(ConfigurationError, message):
                metsr.benchmark(*arguments, TOY, **options)
        self.assertEqual(len(metsr.evaluate(trained, TOY, seeds=[40], allow_training_seeds=True).episodes), 1)
        with self.assertRaisesRegex(ConfigurationError, "Unknown setting 'speed'"):
            metsr.evaluate(Walk(), TOY, seeds=1, speed=3)
        with self.assertRaisesRegex(IncompatibleTaskError, "needs zones"):
            metsr.evaluate("matching", "TaxiDispatch-v0", "town05", seeds=1)

    def test_any_object_with_predict_can_be_compared(self):
        from metsr.tests.toy import Plain
        results = metsr.benchmark([Plain()], TOY, seeds=3)
        self.assertEqual(self.facts(results), self.facts(metsr.benchmark([Plain()], TOY, seeds=3, workers=2)))
        self.assertEqual(results.policies, ["Plain"])

        class Local(Walk):
            pass
        with self.assertRaisesRegex(ConfigurationError, "cannot receive this: .*top level of a module"):
            metsr.benchmark([Local()], TOY, seeds=2, workers=2)


def episode(policy, seed, reward, inputs=None, **metrics):
    failed = reward is None
    return EpisodeResult(policy, "Toy-v0", "four-zone", seed, 42, "failed" if failed else "completed", reward, 0 if failed else 8, 8.0, 0.5,
                         metrics, {} if failed else {"arrived": reward / 2}, inputs or f"seed-{seed}", error="The disk is full\nand more" if failed else None)


class StatisticsTest(ToyCase):
    """Policy a failed on seed 3 and policy b also ran seed 4. a had no riders on seed 2, so its service rate is undefined there."""

    def setUp(self):
        super().setUp()
        self.results = Results([episode("a", 1, 10.0, service_rate=0.5, moves=1.0), episode("a", 2, 14.0, service_rate=None, moves=2.0), episode("a", 3, None),
                                episode("b", 1, 13.0, service_rate=0.75, moves=0.0), episode("b", 2, 11.0, service_rate=1.0, moves=0.0),
                                episode("b", 3, 8.0, service_rate=None, moves=0.0), episode("b", 4, 20.0, service_rate=0.5, moves=0.0)], "Toy-v0", "four-zone")

    def test_by_hand(self):
        a, b = self.results.summary()
        # t(0.975) is 12.7062 for 1 degree of freedom and 3.1824 for 3. Deviations: a ±2, b 0, -2, -5 and 7.
        self.assertEqual((a["episodes"], a["mean"], a["minimum"], a["maximum"], a["failed"]), (2, 12.0, 10.0, 14.0, 1))
        self.assertAlmostEqual(a["interval"], 12.7062 * math.sqrt(8 / 1) / math.sqrt(2), 3)
        self.assertEqual((b["episodes"], b["mean"], b["failed"]), (4, 13.0, 0))
        self.assertAlmostEqual(b["interval"], 3.18245 * math.sqrt(78 / 3) / 2, 3)
        self.assertEqual([(row["episodes"], row["mean"], row["interval"] is None) for row in self.results.summary("service_rate")], [(1, 0.5, True), (3, 0.75, False)],
                         "undefined values are left out, not counted as zero")
        self.assertEqual(self.results.summary("unheard_of")[0]["mean"], None)

    def test_differences_use_shared_seeds_only(self):
        row, = self.results.differences()
        self.assertEqual((row["policy"], row["reference"], row["pairs"], row["unpaired"], row["mean"], row["higher"], row["lower"], row["by_seed"]),
                         ("b", "a", 2, 2, 0.0, 1, 1, {1: 3.0, 2: -3.0}))
        self.assertAlmostEqual(row["interval"], 12.7062 * math.sqrt(18) / math.sqrt(2), 2)
        self.assertEqual(self.results.differences("b")[0]["by_seed"], {1: -3.0, 2: 3.0})
        self.assertEqual(self.results.differences(metric="service_rate")[0]["by_seed"], {1: 0.25})
        self.assertEqual((self.results.differences(metric="term:arrived")[0]["mean"]), 0.0)
        with self.assertRaisesRegex(ConfigurationError, "No results for 'c'. Available: a, b"):
            self.results.differences("c")
        self.results.episodes[3].inputs = "another start"
        with self.assertRaisesRegex(ConfigurationError, r"different inputs on seeds \[1\]"):
            self.results.differences()

    def test_nothing_in_common(self):
        results = Results([episode("a", 1, 1.0), episode("b", 2, 3.0)])
        self.assertEqual([(row["pairs"], row["mean"], row["interval"]) for row in results.differences()], [(0, None, None)])
        self.assertNotIn("minus", str(results))
        self.assertEqual(_mean_and_interval([4.0]), (4.0, None), "one episode has no interval")

    def test_text_file_and_picture_agree(self):
        text = str(self.results)
        for part in ("a       2 (1 failed)  12.00 ± 25.41  0.50", "b       4             13.00 ± 8.11   0.75 ± 0.62", "b minus a: +0.00 ± 38.12 (2 pairs, higher in 1)",
                     "Failed: a on seed 3: The disk is full"):
            self.assertIn(part, text)
        again = Results.from_csv(self.results.to_csv(self.folder / "results.csv"))
        self.assertEqual((again.task, again.scenario), ("Toy-v0", "four-zone"))
        for before, after in zip(self.results.episodes, again.episodes):
            self.assertEqual({**vars(before), "metrics": None}, {**vars(after), "metrics": None})
            self.assertEqual({key: value for key, value in after.metrics.items() if value is not None or key in before.metrics}, before.metrics)
        self.assertEqual(str(again), text)
        document = json.loads((self.results.to_json(self.folder / "results.json") or self.folder / "results.json").read_text(encoding="utf-8"))
        self.assertEqual(document["summary"], self.results.summary())
        try:
            import matplotlib
        except ImportError:
            self.skipTest("needs metsr[viz]")
        matplotlib.use("Agg")
        for metric in ("reward", "service_rate"):
            figure = self.results.plot(metric=metric)
            drawn = [line.get_xdata().tolist() if hasattr(line.get_xdata(), "tolist") else list(line.get_xdata()) for line in figure.axes[0].lines]
            expected = []
            for row in self.results.summary(metric):
                expected.append(list(self.results.values(row["policy"], metric).values()))
                if row["interval"] is not None:
                    expected.append([row["mean"] - row["interval"], row["mean"] + row["interval"]])
                expected.append([row["mean"]])
            self.assertEqual(drawn, expected)
            self.assertEqual([item.get_text() for item in figure.axes[0].get_yticklabels()], ["a", "b"])
            matplotlib.pyplot.close(figure)
        self.assertGreater(len((self.results.plot(self.folder / "results.png") and self.folder / "results.png").read_bytes()), 5000)
        with self.assertRaisesRegex(ConfigurationError, "No completed episode defines"):
            self.results.plot(metric="stranded")

    def test_a_learning_curve_shows_the_mean_of_the_shared_steps(self):
        try:
            import matplotlib
        except ImportError:
            self.skipTest("needs metsr[viz]")
        matplotlib.use("Agg")
        from metsr.plots import plot_learning_curve
        runs = [self.folder / name for name in ("first", "second", "other")]
        for run, rows in zip(runs, ("0,1,-90\n0,2,-110\n50,1,8\n100,1,20\n", "0,1,-100\n100,1,40\n", "70,1,5\n")):
            run.mkdir()
            (run / "evaluations.csv").write_text("environment_steps,seed,reward\n" + rows, encoding="utf-8")
        figure = plot_learning_curve(runs[:2], [("rule", 25.0), ("no-op", -400.0)], bounds=(-50, 60))
        lines = [(list(line.get_xdata()), list(line.get_ydata())) for line in figure.axes[0].lines]
        self.assertEqual(lines, [([0, 50, 100], [-100.0, 8.0, 20.0]), ([0, 100], [-100.0, 40.0]), ([0, 100], [-100.0, 30.0]), ([0, 1], [25.0, 25.0])])
        labels = [text.get_text().replace("\u2212", "-") for text in (*figure.texts, *figure.axes[0].texts)]
        self.assertIn("mean of 2 runs", labels.pop(0))
        self.assertEqual(set(labels), {"PPO 30.0", "rule 25.0", "no-op -400.0 \u2193", "starts at -100"})
        self.assertIsNotNone(plot_learning_curve(runs[:1], path=self.folder / "new folder" / "curve.png"))
        self.assertGreater((self.folder / "new folder" / "curve.png").stat().st_size, 5000)
        with self.assertRaisesRegex(ConfigurationError, "no evaluation step in common"):
            plot_learning_curve(runs)
        matplotlib.pyplot.close("all")

    def test_old_files_without_a_log_column_still_load(self):
        path = self.results.to_csv(self.folder / "old.csv")
        rows = [line.split(",") for line in path.read_text(encoding="utf-8").splitlines()]
        column = rows[0].index("log")
        path.write_text("\n".join(",".join(row[:column] + row[column + 1:]) for row in rows if '"' not in ",".join(row) and "and more" not in row[0]), encoding="utf-8")
        self.assertIsNone(Results.from_csv(path).episodes[0].log)


if __name__ == "__main__":
    unittest.main()
