"""Run policies on matched episodes and compare them seed by seed."""

import csv
from dataclasses import asdict, dataclass, field, fields
import json
import math
from pathlib import Path
import re
import time

from .errors import ConfigurationError, MetsrError, WorkerError, require
from .policies import get_policy

# Training draws seeds from zero upward. Evaluation starts here, so the two never meet by accident.
FIRST_EVALUATION_SEED = 1_000_000

# Unit and definition of every metric that the built-in tasks report.
METRICS = {
    "reward": ("", "Sum of the task's reward over the episode"),
    "requests": ("requests", "Ride requests released"),
    "served": ("requests", "Requests picked up, including passengers still on board at the end"),
    "completed": ("requests or vehicles", "Requests dropped off. In signal tasks, vehicles that left the network"),
    "abandoned": ("requests", "Requests that gave up waiting"),
    "not_servable": ("requests", "Requests removed because of an invalid endpoint or an unreachable taxi trip"),
    "service_rate": ("", "served / (served + abandoned). Undefined when no request was settled"),
    "mean_wait_min": ("min", "Time from request to pickup, removal, abandonment or episode end, averaged over all requests. "
                             "Undefined without requests"),
    "empty_km": ("km", "Planned distance without passengers: to pickups in dispatch, between zones in rebalancing"),
    "energy_kwh": ("kWh", "Energy that the taxis used"),
    "moves": ("moves", "Accepted repositioning commands"),
    "refused_choices": ("choices", "Choices that could not be carried out, such as sending a busy taxi"),
    "charging_visits": ("visits", "Accepted charging commands"),
    "charged_kwh": ("kWh", "Energy taken from chargers"),
    "charging_cost": ("$", "charged_kwh at the price of its interval and charger"),
    "mean_soc": ("", "Mean state of charge at the end"),
    "lowest_soc": ("", "Lowest state of charge of any taxi at any decision"),
    "stranded": ("taxis", "Taxis whose battery ran empty"),
    "released": ("vehicles", "Vehicles that entered the network"),
    "switches": ("switches", "Phase changes"),
    "mean_delay_s": ("s", "Travel time beyond free flow over all released vehicles, including those still driving. "
                          "Undefined without vehicles"),
    "mean_queue_veh": ("vehicles", "Vehicles slower than 5 km/h on the approaches, averaged over decisions"),
}


@dataclass
class EpisodeResult:
    """One policy on one seed. ``status`` is ``"completed"`` or ``"failed"``."""

    policy: str
    task: str
    scenario: str
    seed: int
    simulator_seed: int = None
    status: str = "completed"
    reward: float = None
    decisions: int = 0
    simulated_s: float = 0.0
    wall_s: float = 0.0
    metrics: dict = field(default_factory=dict)
    reward_terms: dict = field(default_factory=dict)
    inputs: str = None
    run_id: str = None
    log: str = None  # The episode's events, relative to the output directory.
    error: str = None

    def value(self, metric):
        """Return a metric, a reward term as ``term:name``, or None when undefined."""
        if metric == "reward":
            return self.reward
        if metric.startswith("term:"):
            return self.reward_terms.get(metric[5:])
        return self.metrics.get(metric)


def _save_log(env, policy, result):
    """Write the events of an episode next to its run. Returns the path relative to the output directory."""
    events, run_dir = env.episode_log(), getattr(env.session, "run_dir", None)
    if events is None or run_dir is None:
        return None
    name = re.sub(r"[^\w.-]+", "_", policy.name)
    path = Path(run_dir) / "episodes" / f"{name}-{result.seed}.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps({"policy": policy.name, "seed": result.seed, "task": result.task, "scenario": result.scenario,
                                "metrics": result.metrics, **events}, separators=(",", ":")), encoding="utf-8")
    return path.relative_to(Path(run_dir).parent).as_posix()


def run_episode(env, policy, seed, options=None, on_step=None, log=True):
    """Play one episode and return an :class:`EpisodeResult`.

    ``on_step(reward, info)`` runs after each decision. A reset from the
    dashboard starts the episode over with the same seed. ``log`` saves the
    events behind the metrics in the run directory, if the task offers them.
    """
    policy = get_policy(policy)
    started = time.perf_counter()
    observation, info = env.reset(seed=seed, options=options)
    policy.bind(env)
    policy.reset(seed)
    base = getattr(env, "unwrapped", env)
    base.describe_episode(policy=policy.name)
    total, terms, state, count, first = 0.0, {}, None, 0, info["time_s"]
    finished = False
    while not finished:
        action, state = policy.predict(observation, state=state, deterministic=True)
        observation, reward, terminated, truncated, info = env.step(action)
        if base.session.control.reset_requested:
            observation, info = env.reset(seed=seed, options=options)
            policy.reset(seed)
            base.describe_episode(policy=policy.name)
            total, terms, state, count, first = 0.0, {}, None, 0, info["time_s"]
            continue
        if on_step:
            on_step(float(reward), info)
        total += float(reward)
        count += 1
        for name, value in info["reward_terms"].items():
            terms[name] = terms.get(name, 0.0) + value
        finished = terminated or truncated
    result = EpisodeResult(
        policy=policy.name, task=base.task.id if base.task else type(base).__name__,
        scenario=str(base.config.scenario), seed=seed, simulator_seed=info["simulator_seed"], reward=total,
        decisions=count, simulated_s=round(info["time_s"] - first, 6), wall_s=time.perf_counter() - started,
        metrics={name: None if value is None else float(value) for name, value in info["metrics"].items()},
        reward_terms=terms, inputs=info.get("inputs"), run_id=info["run_id"])
    if log:
        result.log = _save_log(base, policy, result)
    return result


def _seeds(seeds):
    if isinstance(seeds, int):
        seeds = range(FIRST_EVALUATION_SEED, FIRST_EVALUATION_SEED + seeds)
    seeds = [int(seed) for seed in seeds]
    if not seeds:
        raise ConfigurationError("Evaluation needs at least one seed")
    if len(set(seeds)) != len(seeds):
        raise ConfigurationError("Each evaluation seed can appear only once")
    return seeds


def _check_unseen(policy, seeds):
    trained = getattr(policy, "training_seeds", None)
    if trained and any(trained[0] <= seed <= trained[1] for seed in seeds):
        raise ConfigurationError(
            f"Policy {policy.name!r} was trained on seeds {trained[0]} to {trained[1]}, which include evaluation "
            "seeds. Choose other seeds, or pass allow_training_seeds=True to report performance on training data.")


def evaluate(policy, task, scenario=None, *, seeds=10, workers=1, allow_training_seeds=False, progress=None,
             **env_options):
    """Run one policy on several seeds. Returns :class:`Results`.

    ``seeds`` is a count or a list. A count takes seeds from 1,000,000 upward,
    away from training seeds. ``workers`` runs episodes on several simulators
    at once and gives the same results. An episode that fails is reported as
    failed and never dropped. A wrong setting, or a simulator that has never
    started, raises an error instead.
    """
    return benchmark([policy], task, scenario, seeds=seeds, workers=workers, progress=progress,
                     allow_training_seeds=allow_training_seeds, **env_options)


def benchmark(policies, task, scenario=None, *, seeds=10, workers=1, allow_training_seeds=False, progress=None,
              **env_options):
    """Run several policies on the same seeds. The first one is the reference for differences.

    ``policies`` holds names, checkpoint paths, SB3 models or objects with
    ``predict``. ``progress(done, total, result)`` is called after each episode.
    """
    from .envs import make
    from .scenarios import get_scenario
    from .tasks import get_task, require_compatible
    from .workers import check_count
    seeds, task = _seeds(seeds), get_task(task)
    require_compatible(task, scenario)
    policies = [get_policy(policy) for policy in policies]
    names = [policy.name for policy in policies]
    if len(set(names)) != len(names):
        raise ConfigurationError(f"Policy names must differ, got {names}")
    if not allow_training_seeds:
        for policy in policies:
            _check_unseen(policy, seeds)
    scenario = get_scenario(scenario or task.default_scenario)
    plan = [(policy, seed) for policy in policies for seed in seeds]
    results = Results([], task.id, scenario.name)

    def add(result):
        results.episodes.append(result)
        if progress:
            progress(len(results.episodes), len(plan), result)

    def failed(policy, seed, error, kinds):
        """Report a failed episode, unless the next ones would fail in the same way."""
        if isinstance(error, ConfigurationError) or "LaunchError" in kinds and all(item.status == "failed" for item in results.episodes):
            raise error
        add(EpisodeResult(policy.name, task.id, scenario.name, seed, status="failed", error=str(error)))

    check_count(workers)
    if workers > 1 and len(plan) > 1:
        _run_parallel(plan, task, scenario, min(workers, len(plan)), env_options, add, failed)
    else:
        env = None
        try:
            for policy, seed in plan:
                env = env or make(task, scenario, **env_options)
                try:
                    add(run_episode(env, policy, seed))
                except (MetsrError, TimeoutError) as exc:
                    failed(policy, seed, exc, [kind.__name__ for kind in type(exc).__mro__])
                    env.close()
                    env = None  # The next episode gets a new simulator.
        finally:
            if env is not None:
                env.close()
    order = {(policy.name, seed): position for position, (policy, seed) in enumerate(plan)}
    results.episodes.sort(key=lambda item: order[item.policy, item.seed])
    return results


def _run_parallel(plan, task, scenario, count, settings, add, failed):
    from .workers import WorkerGroup
    group = WorkerGroup(count, task, scenario, settings)
    todo, running = list(plan), {}
    try:
        for worker in group.workers:
            running[worker] = todo.pop(0)
            worker.request("episode", running[worker])
        while running:
            for worker in group.ready():
                policy, seed = running.pop(worker)
                try:
                    add(worker.result())
                except WorkerError as exc:
                    failed(policy, seed, exc, exc.kinds)
                    if todo:
                        group.restart(worker.index)
                if todo:
                    running[worker] = todo.pop(0)
                    worker.request("episode", running[worker])
    finally:
        group.close()


# Results
# -------

def _mean_and_interval(values):
    """Return the mean and the half-width of its 95% confidence interval (Student's t)."""
    mean = math.fsum(values) / len(values)
    if len(values) < 2:
        return mean, None
    from scipy.stats import t
    deviation = math.sqrt(math.fsum((value - mean) ** 2 for value in values) / (len(values) - 1))
    return mean, float(t.ppf(0.975, len(values) - 1)) * deviation / math.sqrt(len(values))


class Results:
    """Episodes of one or more policies, with summaries that trace back to them."""

    def __init__(self, episodes, task=None, scenario=None):
        self.episodes, self.task, self.scenario = list(episodes), task, scenario

    @property
    def policies(self):
        return list(dict.fromkeys(item.policy for item in self.episodes))

    @property
    def failures(self):
        """Episodes without a result, with the reason in ``error``."""
        return [item for item in self.episodes if item.status != "completed"]

    def metric_names(self):
        names = dict.fromkeys(["reward"])
        for item in self.episodes:
            names.update(dict.fromkeys(item.metrics))
        return list(names)

    def values(self, policy, metric="reward"):
        """Return ``{seed: value}`` for the episodes in which the metric is defined."""
        return {item.seed: item.value(metric) for item in self.episodes
                if item.policy == policy and item.status == "completed" and item.value(metric) is not None}

    def summary(self, metric="reward"):
        """Return mean, 95% interval, count and failures of a metric for each policy."""
        rows = []
        for policy in self.policies:
            values = list(self.values(policy, metric).values())
            mean, interval = _mean_and_interval(values) if values else (None, None)
            rows.append({"policy": policy, "metric": metric, "episodes": len(values), "mean": mean,
                         "interval": interval, "minimum": min(values, default=None),
                         "maximum": max(values, default=None),
                         "failed": sum(item.policy == policy for item in self.failures)})
        return rows

    def differences(self, reference=None, metric="reward"):
        """Compare policies with a reference on the seeds that both completed.

        Refuses to pair episodes whose demand or starting fleet differ.
        """
        reference = reference or self.policies[0]
        if reference not in self.policies:
            raise ConfigurationError(f"No results for {reference!r}. Available: {', '.join(self.policies)}")
        inputs = {(item.policy, item.seed): item.inputs for item in self.episodes}
        base, rows = self.values(reference, metric), []
        for policy in self.policies:
            if policy == reference:
                continue
            own = self.values(policy, metric)
            shared = [seed for seed in base if seed in own]
            unequal = [seed for seed in shared if inputs[policy, seed] != inputs[reference, seed]]
            if unequal:
                raise ConfigurationError(f"{policy} and {reference} started from different inputs on seeds {unequal}")
            gaps = {seed: own[seed] - base[seed] for seed in shared}
            mean, interval = _mean_and_interval(list(gaps.values())) if gaps else (None, None)
            rows.append({"policy": policy, "reference": reference, "metric": metric, "pairs": len(gaps),
                         "unpaired": len(set(base) ^ set(own)), "mean": mean, "interval": interval,
                         "higher": sum(gap > 0 for gap in gaps.values()),
                         "lower": sum(gap < 0 for gap in gaps.values()), "by_seed": gaps})
        return rows

    def to_csv(self, path):
        """Write one row per episode."""
        metrics = [name for name in self.metric_names() if name != "reward"]
        terms = list(dict.fromkeys(name for item in self.episodes for name in item.reward_terms))
        columns = [item.name for item in fields(EpisodeResult) if item.name not in ("metrics", "reward_terms")]
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow([*columns, *metrics, *(f"term:{name}" for name in terms)])
            for item in self.episodes:
                row = [getattr(item, name) for name in columns] + [item.metrics.get(name) for name in metrics] \
                    + [item.reward_terms.get(name) for name in terms]
                writer.writerow(["" if value is None else value for value in row])
        return path

    @classmethod
    def from_csv(cls, path):
        """Read episodes back from ``to_csv``."""
        kinds = {"seed": int, "simulator_seed": int, "decisions": int, "reward": float, "simulated_s": float,
                 "wall_s": float}
        columns = {item.name for item in fields(EpisodeResult)}
        with open(path, newline="", encoding="utf-8") as stream:
            episodes = []
            for row in csv.DictReader(stream):
                item = EpisodeResult(**{name: None if value == "" else kinds.get(name, str)(value)
                                        for name, value in row.items() if name in columns})
                for name, value in row.items():
                    if name not in columns:
                        target, key = (item.reward_terms, name[5:]) if name.startswith("term:") else (item.metrics, name)
                        if value != "":
                            target[key] = float(value)
                        elif not name.startswith("term:"):
                            target[key] = None
                episodes.append(item)
        return cls(episodes, episodes[0].task if episodes else None, episodes[0].scenario if episodes else None)

    def to_json(self, path):
        """Write episodes and summaries as JSON."""
        Path(path).write_text(json.dumps({"task": self.task, "scenario": self.scenario,
                                          "summary": self.summary(), "episodes": [asdict(e) for e in self.episodes]},
                                         indent=2) + "\n", encoding="utf-8")

    def plot(self, path=None, metric="reward"):
        """Draw every episode, the mean and its 95% interval. Returns the figure."""
        from .plots import plot_results
        return plot_results(self, metric, path)

    def table(self, metrics=None):
        """Format means with 95% intervals as text."""
        metrics = metrics or [name for name in self.metric_names()
                              if any(self.values(policy, name) for policy in self.policies)]
        rows = [["policy", "episodes", *metrics]]
        for policy in self.policies:
            failed = sum(item.policy == policy for item in self.failures)
            cells = [policy, f"{len(self.values(policy))}" + (f" ({failed} failed)" if failed else "")]
            for metric in metrics:
                record = next(row for row in self.summary(metric) if row["policy"] == policy)
                cells.append("undefined" if record["mean"] is None else f"{record['mean']:.2f}"
                             + (f" ± {record['interval']:.2f}" if record["interval"] is not None else ""))
            rows.append(cells)
        widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
        return "\n".join("  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip() for row in rows)

    def __str__(self):
        text = f"{self.task} on {self.scenario}, mean ± 95% interval\n{self.table()}"
        if len(self.policies) > 1:
            text += "\n\nReward difference on equal seeds"
            for row in self.differences():
                if row["mean"] is not None:
                    interval = "" if row["interval"] is None else f" ± {row['interval']:.2f}"
                    text += (f"\n  {row['policy']} minus {row['reference']}: {row['mean']:+.2f}{interval} "
                             f"({row['pairs']} pairs, higher in {row['higher']})")
        for item in self.failures:
            text += f"\nFailed: {item.policy} on seed {item.seed}: {(item.error or '').splitlines()[0]}"
        return text


def console_progress(done, total, result):
    """Print one line per finished episode."""
    outcome = f"reward {result.reward:.2f}" if result.status == "completed" else "failed"
    print(f"[{done}/{total}] {result.policy}, seed {result.seed}: {outcome}", flush=True)
