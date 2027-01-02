"""Experiments: what to simulate, for how long, who decides and what to record.

``metsr run`` and the dashboard both run an :class:`Experiment`, and both can
write one as a JSON file or as a Python script.
"""

from dataclasses import asdict, dataclass, field
import json
import os
from pathlib import Path

from .config import build_part, resolve_config
from .errors import ConfigurationError
from .recording import write_json
from .scheduler import to_ticks

_BLOCK = "experiment"


@dataclass
class Experiment:
    """A scenario with settings, a horizon and optionally a task with its policy.

    ``config`` is a scenario name, a JSON file or a mapping. ``record_s`` is the
    sampling interval, or None to record nothing. ``v2x`` holds the options of
    :class:`metsr.V2X` and ``telemetry`` those of :class:`metsr.Telemetry`.
    """

    config: object = "four-zone"
    settings: dict = field(default_factory=dict)
    seed: int = 42
    horizon_s: float = 600.0
    record_s: float = 1.0
    task: str = None
    policy: str = None
    v2x: dict = None
    telemetry: dict = None

    @classmethod
    def load(cls, source, **changes):
        """Read an exported file, or start from a scenario name or run configuration."""
        block = {}
        if isinstance(source, (str, os.PathLike)) and str(source).lower().endswith(".json"):
            path = Path(source)
            if not path.is_file():
                raise ConfigurationError(f"Run configuration not found: {path.resolve()}")
            block = json.loads(path.read_text(encoding="utf-8")).get(_BLOCK) or {}
        settings = {**block.pop("settings", {}), **changes.pop("settings", {})}
        if block.get("task"):
            source = block["config"]  # A task needs its scenario. The settings are the changes to it.
        elif block:
            settings = changes.get("settings", {})  # The file already holds every setting.
        fields = {**{key: value for key, value in block.items() if key != "config"},
                  **{key: value for key, value in changes.items() if value is not None}}
        unknown = set(fields) - set(cls.__dataclass_fields__)
        if unknown:
            raise ConfigurationError(f"Unknown experiment fields: {', '.join(sorted(unknown))}")
        return cls(source, settings, **fields)

    def resolve(self):
        """Check the experiment and return its complete run configuration."""
        for name in ("horizon_s", "record_s"):
            value = getattr(self, name)
            if name == "record_s" and value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < 1e9:
                raise ConfigurationError(f"{name} must be a positive number of seconds, got {value!r}")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int) or self.seed < 0:
            raise ConfigurationError(f"The seed must be a non-negative integer, got {self.seed!r}")
        overrides = dict(self.settings)
        if self.task:
            from .policies import get_policy, require_fit
            from .tasks import get_task, require_compatible
            task = get_task(self.task)
            require_compatible(task, self.config)
            require_fit(self.policy, task)
            get_policy(self.policy or "random")
            overrides.update(task.controller_settings())
        elif self.policy:
            raise ConfigurationError("A policy needs a task. Choose one, or leave both empty.")
        else:
            overrides["seed"] = self.seed
        config = resolve_config(self.config, overrides=overrides).validate()
        to_ticks(self.horizon_s, config.step_size, "horizon_s")
        if self.record_s is not None:
            to_ticks(self.record_s, config.step_size, "record_s")
        if self.v2x:
            self._radio().check(config)
            if self._task_has_radio:
                from .envs import make  # The task adds its receiver and may refuse an option.
                make(self.task, self.config, horizon_seconds=self.horizon_s, radio=self.v2x, **self.settings).close()
        if self.telemetry is not None:
            from .telemetry import Telemetry
            build_part(Telemetry, self.telemetry)
        return config

    def _radio(self):
        from .v2x import V2X
        return build_part(V2X, self.v2x)

    def save(self, path):
        """Write every resolved setting. ``metsr run`` and ``metsr.launch`` both accept the file."""
        path = Path(path)
        config = self.resolve()
        settings = {key: value for key, value in config.settings.items() if key != "metsr_port"}
        write_json(path, {**settings, _BLOCK: self._block()})
        return path

    @property
    def _task_has_radio(self):
        """True when the task sets up the radio itself, so that ``v2x`` holds options for its ``radio=``."""
        if not self.task:
            return False
        from .tasks import get_task
        return "v2x" in get_task(self.task).controls

    @property
    def _source(self):
        return self.config if isinstance(self.config, (str, dict)) else getattr(self.config, "name", str(self.config))

    def _block(self):
        block = {**asdict(self), "config": self._source}
        if not self.task:  # The file around this block has every setting. A task starts from its scenario instead.
            del block["config"], block["settings"]
        return block

    def to_python(self):
        """Return a script that does the same run without a dashboard."""
        source = self._source
        lines = ["import metsr", ""]
        radio = None if self._task_has_radio else self.v2x or None
        parts = {name: f"metsr.{kind}({_arguments(options)})" for name, kind, options in (
            ("v2x", "V2X", radio), ("telemetry", "Telemetry", self.telemetry)) if options is not None}
        if self.task:
            options = {"horizon_seconds": self.horizon_s, "record": self.record_s, **self.settings}
            if self.v2x and self._task_has_radio:
                options["radio"] = self.v2x
            extra = f", launch_options={{{', '.join(f'{name!r}: {part}' for name, part in parts.items())}}}" if parts else ""
            lines += [f"with metsr.make({self.task!r}, {source!r}, {_arguments(options)}{extra}) as env:",
                      f"    episode = metsr.run_episode(env, {self.policy or 'random'!r}, seed={self.seed})",
                      "    print(episode.reward, episode.metrics)"]
        else:
            options = {"seed": self.seed, "record": self.record_s, **self.settings}
            extra = "".join(f", {name}={part}" for name, part in parts.items())
            lines += [f"with metsr.launch({source!r}, {_arguments(options)}{extra}) as simulation:",
                      f"    simulation.advance_seconds({self.horizon_s:g})",
                      "    print(simulation.totals())"]
        return "\n".join(lines) + "\n"

    # Running
    # -------

    def run(self, *, backend="docker", output_dir="output", dashboard=None, on_step=None):
        """Run to the horizon, or until the dashboard stops it.

        Returns the run directory, final totals and, with a task, the episode.
        ``on_step(reward, info)`` runs after each decision of a task.
        """
        self.resolve()
        radio = self._radio() if self.v2x and not self._task_has_radio else None
        if self.task:
            return self._run_task(backend, output_dir, radio, dashboard, on_step)
        from .simulation import launch
        totals = {}
        with launch(self.config, seed=self.seed, backend=backend, output_dir=output_dir, record=self.record_s,
                    v2x=radio, telemetry=self.telemetry, dashboard=dashboard or False, **self.settings) as session:
            horizon = to_ticks(self.horizon_s, session.step_size, "horizon_s")
            while session.current_tick < horizon:
                session.advance(horizon - session.current_tick)
                if session.control.reset_requested:
                    session.reset()
            totals = session.totals()
        return {"run_id": session.run_id, "run_dir": session.run_dir, "totals": totals, "episode": None}

    def _run_task(self, backend, output_dir, radio, dashboard, on_step):
        from .control import RunStopped
        from .envs import make
        from .evaluation import run_episode
        from .simulation import _ending
        extra = {"radio": self.v2x} if self.v2x and self._task_has_radio else {}
        env = make(self.task, self.config, horizon_seconds=self.horizon_s, record=self.record_s, output_dir=output_dir,
                   dashboard=dashboard or False,
                   launch_options={"backend": backend, "v2x": radio, "telemetry": self.telemetry}, **extra, **self.settings)
        episode, status, error = None, "completed", None
        try:
            episode = run_episode(env, self.policy or "random", self.seed, on_step=on_step)
        except RunStopped:
            status = "stopped"
        except BaseException as exc:
            status, error = _ending(exc)
            raise
        finally:
            session = env.session
            if session is not None:
                session.close(status, error)
            env.close()
        return {"run_id": session.run_id, "run_dir": session.run_dir,
                "totals": episode.metrics if episode else {}, "episode": episode}


def _arguments(options):
    """Write keyword arguments, with names that are no identifiers in a mapping."""
    plain = [f"{key}={value!r}" for key, value in (options or {}).items() if key.isidentifier()]
    other = {key: value for key, value in (options or {}).items() if not key.isidentifier()}
    return ", ".join(plain + ([f"**{other!r}"] if other else []))
