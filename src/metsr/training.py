"""Train Stable-Baselines3 policies and keep checkpoints that explain themselves."""

import csv
import datetime
import io
import json
from pathlib import Path
import platform
import time
import zipfile

from ._version import __version__
from .errors import ConfigurationError, require
from .evaluation import FIRST_EVALUATION_SEED, _seeds
from .policies import ModelPolicy
from .recording import write_json
from .scenarios import get_scenario
from .tasks import get_task, require_compatible

require("stable_baselines3", "sb3", "Training")

from stable_baselines3.common.callbacks import BaseCallback, CallbackList  # noqa: E402

CHECKPOINT_FORMAT = 1
_METADATA = "metsr.json"
_RESTORES = ("Network weights, optimizer state, step counters and reward scaling. The simulator state and open "
             "episodes are not included, so training continues with new episodes.")


# Checkpoints
# -----------

def _algorithm(name):
    import stable_baselines3
    if hasattr(stable_baselines3, name):
        return getattr(stable_baselines3, name)
    return getattr(require("sb3_contrib", "sb3", f"Loading a {name} policy (from sb3-contrib)"), name)


def save_policy(model, path, schema=None, *, name=None, training=None):
    """Save an SB3 model with what is needed to use it safely later.

    The ``.zip`` file is a normal SB3 checkpoint. It also holds the task, the
    order of zones, both spaces, training seeds and package versions.
    ``schema`` is ``env.schema()`` of a training environment.
    """
    import gymnasium
    import stable_baselines3
    import torch
    path = Path(path).with_suffix(".zip")
    path.parent.mkdir(parents=True, exist_ok=True)
    normalizer = model.get_vec_normalize_env()
    scaling = None
    if normalizer is not None:
        scaling = {"reward": {"mean": float(normalizer.ret_rms.mean), "variance": float(normalizer.ret_rms.var),
                              "count": float(normalizer.ret_rms.count)}, "observation": None}
    metadata = {
        "format": "metsr-policy", "format_version": CHECKPOINT_FORMAT, "name": name or path.stem,
        "algorithm": type(model).__name__, "environment_steps": int(model.num_timesteps),
        "optimizer_updates": int(getattr(model, "_n_updates", 0)), "schema": schema, "training": training or {},
        "normalization": scaling, "restores": _RESTORES,
        "software": {"metsr": __version__, "stable-baselines3": stable_baselines3.__version__,
                     "gymnasium": gymnasium.__version__, "torch": torch.__version__,
                     "python": platform.python_version()}}
    temporary = path.with_name(f".{path.name}.part")
    with open(temporary, "wb") as stream:
        model.save(stream)
    with zipfile.ZipFile(temporary, "a") as archive:
        archive.writestr(_METADATA, json.dumps(metadata, indent=2))
    temporary.replace(path)
    return path


def read_metadata(source):
    """Return the metadata of a checkpoint without loading its network."""
    with zipfile.ZipFile(source) as archive:
        if _METADATA not in archive.namelist():
            raise ConfigurationError(f"{source} is not a METS-R checkpoint. Save it with metsr.training.save_policy().")
        metadata = json.loads(archive.read(_METADATA))
    if metadata.get("format_version") != CHECKPOINT_FORMAT:
        raise ConfigurationError(f"{source} uses checkpoint format {metadata.get('format_version')}. "
                                 f"This release reads format {CHECKPOINT_FORMAT}.")
    return metadata


def load_policy(source, device="cpu"):
    """Load a checkpoint for ``predict``, ``evaluate`` or ``benchmark``.

    SB3 checkpoints contain pickled objects. Load only files that you trust.
    """
    metadata = read_metadata(source)
    model = _algorithm(metadata["algorithm"]).load(source, device=device)
    return CheckpointPolicy(model, metadata)


def _from_bytes(content):
    return load_policy(io.BytesIO(content))


def schema_problems(expected, actual):
    """List differences that make a policy unusable in an environment."""
    if not expected:
        return []
    problems = []
    for key, label in (("task", "task"), ("order", "order of zones, taxis or signals"),
                       ("observation", "observation space"), ("action", "action space"),
                       ("decision_seconds", "decision interval")):
        if expected.get(key) != actual.get(key):
            before, now = expected.get(key), actual.get(key)
            if isinstance(before, dict) and isinstance(now, dict):
                keys = [name for name in {**before, **now} if before.get(name) != now.get(name)]
                before, now = {name: before.get(name) for name in keys}, {name: now.get(name) for name in keys}
            problems.append(f"The {label} differs: trained with {before}, now {now}")
    return problems


class CheckpointPolicy(ModelPolicy):
    """A trained policy that checks each environment against its training schema."""

    def __init__(self, model, metadata):
        super().__init__(model, metadata["name"])
        self.metadata = metadata
        self.training_seeds = metadata["training"].get("seeds")

    def bind(self, env):
        super().bind(env)
        problems = schema_problems(self.metadata["schema"], self.env.schema())
        if problems:
            raise ConfigurationError(f"Policy {self.name!r} does not fit this environment. " + " ".join(problems))
        return self

    def __reduce__(self):
        buffer = io.BytesIO()
        self.model.save(buffer)
        with zipfile.ZipFile(buffer, "a") as archive:
            archive.writestr(_METADATA, json.dumps(self.metadata))
        return _from_bytes, (buffer.getvalue(),)


# Callbacks
# ---------

class _Table:
    """A CSV file that is readable at any moment of a run."""

    def __init__(self, path):
        self.path, self._columns = Path(path), None
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def add(self, row):
        if self._columns is None:
            self._columns = list(row)
            if self.path.exists():
                with open(self.path, newline="", encoding="utf-8") as stream:
                    self._columns = next(csv.reader(stream), None) or self._columns
            else:
                self._write(self._columns)
        self._write([row.get(name) for name in self._columns])

    def _write(self, cells):
        with open(self.path, "a", newline="", encoding="utf-8") as stream:
            csv.writer(stream).writerow(["" if cell is None else cell for cell in cells])


class DashboardCallback(BaseCallback):
    """Record training progress in files, and show it in a :class:`metsr.Dashboard` if one is given.

    ``episodes.csv`` gets each finished training episode with its transport
    metrics. ``training.csv`` gets one row per optimizer update, with
    environment steps, optimizer updates and simulated seconds in separate
    columns. The dashboard also lists every worker and can show the map of one.
    A dashboard that fails or has no viewer never stops training.
    """

    _LOOK_S = 0.5  # Wall time between two looks at the workers.

    _FIELDS = ("loss", "policy_gradient_loss", "value_loss", "entropy_loss", "approx_kl", "clip_fraction",
               "explained_variance", "learning_rate")

    def __init__(self, run_dir, dashboard=None, window=20):
        super().__init__()
        self.run_dir, self.dashboard, self.window = Path(run_dir), dashboard, window
        self.monitor, self._looked, self._shown, self._totals = None, 0.0, None, []
        self.ends_view = True  # False when the caller reports the end itself, for example after a last evaluation.
        self._episodes, self._updates = _Table(self.run_dir / "episodes.csv"), _Table(self.run_dir / "training.csv")
        self._recent, self._simulated, self._last_updates = [], 0.0, None

    def _on_training_start(self):
        self._started, self._first_steps = time.perf_counter(), self.num_timesteps
        self._last_updates = getattr(self.model, "_n_updates", 0)
        self._totals = [0.0] * self.training_env.num_envs
        if self.dashboard is not None and self.monitor is None:
            def open_view():
                self.monitor = self.dashboard.training(
                    self.run_dir.name, self.run_dir, algorithm=type(self.model).__name__, total_steps=self.locals.get("total_timesteps"))
            self._safely(open_view)

    def _on_step(self):
        self._look_at_workers()
        for worker, info in enumerate(self.locals.get("infos", ())):
            self._simulated += info.get("interval_s", 0.0)
            episode = info.get("episode")
            if episode is None:
                continue
            row = {"environment_steps": self.num_timesteps, "worker": worker, "episode_seed": info.get("episode_seed"),
                   "reward": float(episode["r"]), "decisions": int(episode["l"]), "simulated_s": info.get("time_s"),
                   "error": info.get("worker_error"), **info.get("metrics", {})}
            self._episodes.add(row)
            self._recent = (self._recent + [row])[-self.window:]
            self._show("episode", row)
        return True

    def _on_rollout_start(self):
        self._record_update()

    def _on_training_end(self):
        self._record_update()
        if self.ends_view:
            self.finish("completed")

    def finish(self, status, error=None):
        """Tell the dashboard how training ended. Only the first call counts."""
        if self.monitor is not None and self.monitor.state == "running":
            self._show("end", {"status": status, "error": error})

    def _look_at_workers(self):
        """Report where every worker is, and open the map of the one that somebody chose."""
        infos, dones = self.locals.get("infos", ()), self.locals.get("dones", ())
        environment = self.training_env
        rewards = environment.get_original_reward() if hasattr(environment, "get_original_reward") else self.locals.get("rewards", ())
        for worker, (reward, done) in enumerate(zip(rewards, dones)):
            self._totals[worker] = 0.0 if done else self._totals[worker] + float(reward)
        now = time.monotonic()
        if self.monitor is None or now - self._looked < self._LOOK_S:
            return
        self._looked = now
        self._show("workers", [{"worker": worker, "episode_seed": info.get("episode_seed"), "decision": info.get("decision"),
                                "time_s": info.get("time_s"), "reward": self._totals[worker], "error": info.get("worker_error")}
                               for worker, info in enumerate(infos)])
        self._safely(self._follow_map)

    def _follow_map(self):
        monitor = self.monitor
        if monitor is None or monitor.wanted is None:
            return
        index = None if monitor.wanted < 0 else monitor.wanted
        if self._shown is not None and self._shown != index:
            self.training_env.env_method("map_stream", False, indices=[self._shown])
        self._shown, stream = index, None
        if index is not None:  # Asking again is cheap, and finds the new stream after a restart.
            stream = self.training_env.env_method("map_stream", True, self.dashboard.host, indices=[index])[0]
        if index != monitor.selected or (stream or {}).get("url") != monitor.stream:
            monitor.map = stream["map"] if stream else None
            monitor.show_worker(index, stream["url"] if stream else None)

    def _record_update(self):
        updates = getattr(self.model, "_n_updates", 0)
        if updates == self._last_updates:
            return
        self._last_updates = updates
        elapsed = time.perf_counter() - self._started
        values = self.logger.name_to_value
        row = {"environment_steps": self.num_timesteps, "optimizer_updates": updates,
               "simulated_s": round(self._simulated, 3), "wall_s": round(elapsed, 3),
               "steps_per_wall_s": round((self.num_timesteps - self._first_steps) / max(elapsed, 1e-9), 2),
               "recent_reward": sum(item["reward"] for item in self._recent) / len(self._recent) if self._recent else None,
               "recent_episodes": len(self._recent), **{name: values.get(f"train/{name}") for name in self._FIELDS}}
        self._updates.add(row)
        self._show("update", row)

    def _show(self, kind, row):
        if self.monitor is not None:
            self._safely(lambda: self.monitor.add(kind, row))

    def _safely(self, action):
        try:
            action()
        except Exception as exc:
            print(f"The dashboard failed and training continues without it: {exc}", flush=True)
            self.monitor = self.dashboard = None


class EvaluationCallback(BaseCallback):
    """Save a checkpoint and evaluate it on held-out seeds every ``every`` environment steps.

    Results go to ``evaluations.csv``, one row per episode. Evaluation uses its
    own simulators, so training episodes stay untouched.
    """

    def __init__(self, run_dir, every, task, scenario, seeds, workers, env_options, schema, training, progress=None):
        super().__init__()
        self._progress = progress
        self.run_dir, self.every, self.seeds = Path(run_dir), int(every), _seeds(seeds)
        self._target, self._count = (task, scenario, env_options), min(workers, len(self.seeds))
        self._schema, self._training = schema, training
        self._table = _Table(self.run_dir / "evaluations.csv")
        self._group = None
        self.history = []

    def _on_training_start(self):
        from .workers import WorkerGroup
        task, scenario, options = self._target
        self._group = WorkerGroup(self._count, task, scenario, options)
        if self.num_timesteps == 0:
            self._evaluate()
        self._next = self.num_timesteps - self.num_timesteps % self.every + self.every

    def _on_step(self):
        return True

    def _on_rollout_start(self):
        if self.num_timesteps >= self._next:
            self._evaluate()
            self._next += self.every * (1 + (self.num_timesteps - self._next) // self.every)

    def _on_training_end(self):
        if not self.history or self.history[-1]["environment_steps"] != self.num_timesteps:
            self._evaluate()
        self.close()

    def close(self):
        """Stop the evaluation simulators."""
        if self._group is not None:
            self._group.close()
            self._group = None

    def _evaluate(self):
        path = save_policy(self.model, self.run_dir / "checkpoints" / f"step_{self.num_timesteps:09d}", self._schema,
                           training={**self._training, "seeds": _seeds_used(self._training, self.model.get_env())})
        results, running, todo = {}, {}, list(self.seeds)
        for worker in self._group.workers:
            running[worker] = todo.pop(0)
            worker.request("episode", (str(path), running[worker], None, None, False))
        while running:
            for worker in self._group.ready():
                seed = running.pop(worker)
                results[seed] = worker.result()
                if todo:
                    running[worker] = todo.pop(0)
                    worker.request("episode", (str(path), running[worker], None, None, False))
        for seed in self.seeds:
            item = results[seed]
            self._table.add({"environment_steps": self.num_timesteps, "seed": seed, "reward": item.reward,
                             "inputs": item.inputs, **item.metrics})
        mean = sum(item.reward for item in results.values()) / len(results)
        self.history.append({"environment_steps": self.num_timesteps, "reward": mean})
        if self._progress is not None:
            self._progress._show("evaluation", {**self.history[-1], "episodes": len(results)})
        self.logger.record("evaluation/reward", mean)
        print(f"{self.num_timesteps:>9} environment steps: evaluation reward {mean:.2f} "
              f"over {len(results)} held-out seeds", flush=True)


def _seeds_used(training, environment):
    """Return the first and last demand seed that training episodes have used."""
    infos = [info for info in environment.unwrapped.reset_infos if info.get("episode_seed") is not None]
    return [training["first_seed"], max((info["episode_seed"] for info in infos), default=training["first_seed"])]


# Training
# --------

DEFAULTS = {"PPO": {"n_steps": 256, "batch_size": 256, "n_epochs": 10, "gamma": 0.99, "gae_lambda": 0.95,
                    "learning_rate": 3e-4, "ent_coef": 0.005, "policy_kwargs": {"net_arch": [128, 128]}}}


def train(task, scenario=None, *, total_steps, algorithm="PPO", policy=None, n_envs=4, seed=0, output_dir="output",
          evaluate_every=None, evaluation_seeds=10, evaluation_workers=4, normalize_reward=True, resume=None,
          dashboard=None, model_options=None, callbacks=(), device="cpu", on_failure="close", **env_options):
    """Train a policy with periodic evaluation. Returns the run directory.

    ``output_dir`` gets a new directory with ``checkpoints/``, ``final.zip``,
    ``training.csv``, ``episodes.csv`` and ``evaluations.csv``. ``resume``
    names a checkpoint whose training continues with new demand seeds.
    ``model_options`` are passed to the SB3 algorithm. ``dashboard`` is a
    :class:`metsr.Dashboard`, or True to open one until training ends.
    ``on_failure="restart"`` replaces a simulator that dies during training, as
    in :func:`metsr.make_vec_env`. By default training stops with an error.
    """
    from stable_baselines3.common.vec_env import VecNormalize
    import torch
    from .vector import make_vec_env
    task = get_task(task)
    require_compatible(task, scenario)
    scenario = get_scenario(scenario or task.default_scenario)
    first = seed
    previous = read_metadata(resume) if resume else None
    if previous:
        algorithm, first = previous["algorithm"], previous["training"]["seeds"][1] + 1
    if first + n_envs >= FIRST_EVALUATION_SEED:
        raise ConfigurationError(f"Training seeds must stay below {FIRST_EVALUATION_SEED:,}, where evaluation starts")
    stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S_%f")[:-3]
    run_dir = Path(output_dir).resolve() / f"train_{task.id}_{stamp}_seed_{seed}"
    run_dir.mkdir(parents=True)
    torch.set_num_threads(max(1, min(4, torch.get_num_threads())))
    settings = {**env_options, "output_dir": str(run_dir / "workers")}
    environment = make_vec_env(task, n_envs, scenario, seed=first, on_failure=on_failure, **settings)
    evaluation, progress, own = None, None, None
    try:
        if dashboard is True:
            from .dashboard import Dashboard
            dashboard = own = Dashboard()
            print(f"Dashboard: {dashboard.url}", flush=True)
        options = {**DEFAULTS.get(algorithm, {}), **(model_options or {})}
        if normalize_reward:
            environment = VecNormalize(environment, norm_obs=False, norm_reward=True, gamma=options.get("gamma", 0.99))
        kind = _algorithm(algorithm)
        environment.seed(first)
        environment.reset()  # The zone order is known only once the simulator runs.
        schema = environment.env_method("schema", indices=0)[0]
        if previous:
            problems = schema_problems(previous["schema"], schema)
            if problems:
                raise ConfigurationError("The checkpoint does not fit this environment. " + " ".join(problems))
            model = kind.load(resume, env=environment, device=device)
            if normalize_reward and previous["normalization"]:
                state = previous["normalization"]["reward"]
                rms = environment.ret_rms
                rms.mean, rms.var, rms.count = state["mean"], state["variance"], state["count"]
        else:
            import gymnasium
            default = "MultiInputPolicy" if isinstance(environment.observation_space, gymnasium.spaces.Dict) else "MlpPolicy"
            model = kind(policy or default, environment, seed=seed, device=device, **options)
        environment.seed(first)
        training = {"first_seed": previous["training"]["first_seed"] if previous else first, "seeds": None,
                    "algorithm_seed": seed, "workers": n_envs, "options": json.loads(json.dumps(options, default=str)),
                    "resumed_from": str(resume) if resume else None}
        write_json(run_dir / "run.json", {
            "format": "metsr-training", "format_version": 1, "run_id": run_dir.name, "status": "running",
            "task": task.id, "scenario": scenario.name, "algorithm": algorithm, "total_steps": total_steps,
            "schema": schema, "training": training, "env_options": json.loads(json.dumps(env_options, default=str))})
        progress = DashboardCallback(run_dir, dashboard or None)
        progress.ends_view = False
        chain = [progress, *callbacks]
        if evaluate_every:
            evaluation = EvaluationCallback(run_dir, evaluate_every, task, scenario, evaluation_seeds,
                                            evaluation_workers, settings, schema, training, progress)
            chain.append(evaluation)
        model.learn(total_steps, callback=CallbackList(chain), reset_num_timesteps=not previous)
        training["seeds"] = _seeds_used(training, model.get_env())
        save_policy(model, run_dir / "final.zip", schema, name=f"{algorithm.lower()}-seed-{seed}", training=training)
        manifest = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
        write_json(run_dir / "run.json", {**manifest, "status": "completed", "training": training,
                                          "environment_steps": int(model.num_timesteps)})
        progress.finish("completed")
        return run_dir
    except BaseException as exc:
        if (run_dir / "run.json").exists():
            manifest = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
            status = "interrupted" if isinstance(exc, KeyboardInterrupt) else "failed"
            write_json(run_dir / "run.json", {**manifest, "status": status, "error": str(exc) or type(exc).__name__})
        if progress is not None:
            progress.finish("stopped" if isinstance(exc, KeyboardInterrupt) else "failed", str(exc) or type(exc).__name__)
        raise
    finally:
        if evaluation is not None:
            evaluation.close()
        environment.close()
        if own is not None:
            own.close()
