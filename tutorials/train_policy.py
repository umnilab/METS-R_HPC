"""Train PPO on a METS-R task, compare it with the built-in rules and draw the learning curve.

    python tutorials/train_policy.py TrafficSignal-v0 --steps 40000
    python tutorials/train_policy.py TaxiDispatch-v0 --runs 3

Needs Docker and ``python -m pip install -e ".[sb3]"`` from the repository root. The learning curves in
docs/reinforcement-learning.md come from this script with ``--runs 3``.
"""

import argparse
from pathlib import Path

import metsr
from metsr.plots import plot_learning_curve
from metsr.training import train

# Total environment steps, PPO settings that differ from metsr.training.DEFAULTS, and
# the range of rewards to draw. n_steps is a whole number of episodes, so every update
# sees complete ones.
SETTINGS = {
    "TrafficSignal-v0": (300_000, {"n_steps": 720, "batch_size": 240}, (-1000, -150)),
    "TaxiDispatch-v0": (300_000, {"n_steps": 360, "batch_size": 240}, (-65, 20)),
    "EVCharging-v0": (120_000, {"n_steps": 270, "batch_size": 216}, (0, 135)),
    "TaxiRebalancing-v0": (30_000, {"n_steps": 120, "batch_size": 120}, (-45, 40)),
}
# Three separate groups: training below 1,000,000, curve points, and the final comparison.
CURVE_SEEDS = range(1_000_000, 1_000_010)
FINAL_SEEDS = range(2_000_000, 2_000_020)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__.splitlines()[0],
        epilog="Example: python tutorials/train_policy.py TaxiDispatch-v0",
    )
    parser.add_argument("task", choices=[task.id for task in metsr.list_tasks() if task.id in SETTINGS],
                        help="Pass the task ID directly after the script name, without the word 'task'.")
    parser.add_argument("--steps", type=int, help="environment steps in each run")
    parser.add_argument("--runs", type=int, default=1, help="independent training runs with different seeds")
    parser.add_argument("--workers", type=int, default=4, help="simulators that collect experience in parallel")
    parser.add_argument("--evaluations", type=int, default=15, help="points on the learning curve")
    parser.add_argument("--backend", default="docker", help="how to start simulators, for example docker or java")
    parser.add_argument("--output", type=Path, default=Path("output"))
    parser.add_argument("--dashboard", action="store_true", help="show the learning curves and the simulators in a browser")
    options = parser.parse_args()
    steps, model_options, bounds = SETTINGS[options.task]
    steps = options.steps or steps
    results = options.output / f"learning_{options.task}"
    shared = {"launch_options": {"backend": options.backend}}
    dashboard = metsr.Dashboard(output_dir=results, open_browser=True) if options.dashboard else None
    if dashboard:
        print(f"Watch the training at {dashboard.url}", flush=True)

    runs = [train(options.task, total_steps=steps, n_envs=options.workers, seed=index * 100_000,
                  evaluate_every=steps // options.evaluations, evaluation_seeds=CURVE_SEEDS,
                  evaluation_workers=options.workers, output_dir=results, model_options=model_options,
                  dashboard=dashboard, **shared)
            for index in range(options.runs)]

    rules = [policy.name for policy in metsr.list_policies(options.task) if policy.name != "random"]
    curve = metsr.benchmark(["random", *rules], options.task, seeds=CURVE_SEEDS, workers=options.workers, **shared)
    curve.to_csv(results / "references.csv")
    plot_learning_curve(runs, [(row["policy"], row["mean"]) for row in curve.summary()],
                        path=results / "learning_curve.png", title=f"PPO on {options.task}", bounds=bounds)

    final = metsr.benchmark([*rules, *(run / "final.zip" for run in runs)], options.task, seeds=FINAL_SEEDS,
                            workers=options.workers, **shared)
    final.to_csv(results / "comparison.csv")
    final.plot(results / "comparison.png")
    print(final)
    print(f"Results are in {results.resolve()}")
    if dashboard:
        dashboard.close()


if __name__ == "__main__":  # Worker processes import this file again.
    main()
