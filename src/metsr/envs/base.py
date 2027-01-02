"""The environment that every METS-R task extends."""

from contextlib import suppress
import hashlib
import json
import math

import gymnasium
import numpy as np

from ..config import resolve_config
from ..errors import ConfigurationError, SessionClosedError
from ..scheduler import to_ticks
from ..simulation import _radio_for, launch
from ..state import RideHailingEvents

INITIAL_STATE = "initial"


class MetsrEnv(gymnasium.Env):
    """Decide, advance the simulator, observe.

    A subclass sets ``decision_seconds``, ``horizon_seconds`` and
    ``reward_weights``, assigns both spaces in ``define_spaces`` and implements
    the hooks below. One ``step`` applies the action once, advances exactly one
    decision interval and then observes. The horizon must span a whole number
    of decision intervals.

    Two seeds matter. ``reset(seed=...)`` picks the demand of an episode.
    ``simulator_seed`` picks driver behavior inside METS-R, stays the same for
    the life of a simulator process and is reported in ``info``. With
    ``reseed_simulator=True`` a new ``reset`` seed also relaunches the
    simulator with it, which takes a few seconds.
    """

    metadata = {"render_modes": ["ansi", "human"], "render_fps": 4}
    decision_seconds = 60.0
    horizon_seconds = 3600.0
    reward_weights = {}
    settings = {}
    uses_requests = True  # False skips the ride-hailing event journal.

    def __init__(self, scenario=None, *, task=None, decision_seconds=None, horizon_seconds=None, reward_weights=None,
                 reward_fn=None, simulator_seed=42, reseed_simulator=False, render_mode=None, dashboard=False,
                 record=None, output_dir=None, launch_options=None, session_factory=launch, **settings):
        self.task, self.scenario = task, scenario
        if render_mode is not None and render_mode not in self.metadata["render_modes"]:
            raise ConfigurationError(f"render_mode must be one of {self.metadata['render_modes']}, got {render_mode!r}")
        self.render_mode = render_mode
        self.decision_seconds = self.decision_seconds if decision_seconds is None else decision_seconds
        self.horizon_seconds = self.horizon_seconds if horizon_seconds is None else horizon_seconds
        unknown = set(reward_weights or {}) - set(self.reward_weights)
        if unknown:
            raise ConfigurationError(f"Unknown reward terms: {', '.join(sorted(unknown))}. "
                                     f"This task has {', '.join(self.reward_weights)}.")
        self.reward_weights = {**self.reward_weights, **(reward_weights or {})}
        self.reward_fn = reward_fn
        self.simulator_seed, self.reseed_simulator = int(simulator_seed), reseed_simulator
        options, radio = dict(launch_options or {}), _radio_for((launch_options or {}).get("v2x"))
        own = {"seed": "simulator_seed", "record": "record", "output_dir": "output_dir", "dashboard": "dashboard"}
        if taken := [name for name in own if name in options]:
            raise ConfigurationError(f"launch_options= cannot contain {', '.join(taken)}. Give {', '.join(own[name] for name in taken)} to the environment itself.")
        controls = task.controller_settings() if task else {}
        self.config = resolve_config(scenario, overrides={**self.settings, **controls, **settings})
        self.decision_ticks = to_ticks(self.decision_seconds, self.config.step_size, "decision_seconds")
        horizon_ticks = to_ticks(self.horizon_seconds, self.config.step_size, "horizon_seconds")
        self.max_decisions, remainder = divmod(horizon_ticks, self.decision_ticks)
        if remainder:
            raise ConfigurationError(f"horizon_seconds ({self.horizon_seconds:g}) must be a multiple of "
                                     f"decision_seconds ({self.decision_seconds:g})")

        def start(seed, **extra):
            if radio is not None:
                extra["v2x"] = radio.fresh()  # Each simulator needs its own.
            return session_factory(self.config, seed=seed, record=record, output_dir=output_dir, **{**options, **extra})
        self._launch = start
        self._dashboard = True if dashboard is False and render_mode == "human" else dashboard
        self.session = self.events = None
        self.decision = 0
        self.episode = -1
        self.episode_seed = None
        self._needs_reset, self._closed, self._listeners = True, False, []
        self._live = None  # The open map stream, its session and its schedule entry.
        self.define_spaces()

    # Hooks for tasks
    # ---------------

    def define_spaces(self):
        """Assign ``observation_space`` and ``action_space`` from ``self.config``."""
        raise NotImplementedError

    def setup(self, session):
        """Add the fleet and other fixed objects once per simulator process."""

    def begin_episode(self, options):
        """Draw this episode's demand from ``self.np_random`` and read the first state."""

    def apply_action(self, action):
        """Send the action's commands. Return what was accepted and rejected."""
        raise NotImplementedError

    def advance(self):
        """Advance one decision interval. Return the ride-hailing events."""
        return self.session.advance(self.decision_ticks, self.events if self.uses_requests else None)

    def update(self, events):
        """Read the state after an interval and release the demand of the next one.

        ``self.decision`` still counts the decisions before this interval.
        """

    def observe(self):
        """Return an observation inside ``observation_space``."""
        raise NotImplementedError

    def reward_terms(self):
        """Return the raw reward components of the last interval, in the documented units."""
        return {}

    def terminated(self):
        """Return True when the task itself ends the episode, apart from the time limit."""
        return False

    def episode_metrics(self):
        """Return totals for the episode so far, for comparisons between policies."""
        return {}

    def episode_inputs(self):
        """Return this episode's demand and starting fleet as JSON types.

        Only a hash is kept. It proves that two policies faced the same inputs.
        """
        return None

    def episode_log(self):
        """Return the events behind ``episode_metrics`` as JSON types, or None.

        ``evaluate`` and ``benchmark`` save them once per episode, so that
        every reported number can be traced and recomputed.
        """
        return None

    def order(self):
        """Return the names behind array positions, such as zones. Checkpoints store them."""
        return {}

    def combine_reward(self, terms, info):
        """Combine reward terms. Override this, or pass ``reward_fn(terms, info)``."""
        if self.reward_fn is not None:
            return self.reward_fn(terms, info)
        return sum(self.reward_weights[name] * value for name, value in terms.items())

    # Gymnasium
    # ---------

    def reset(self, *, seed=None, options=None):
        """Start an episode. ``options={"simulator_seed": n}`` relaunches the simulator."""
        if self._closed:
            raise SessionClosedError("This environment is closed. Create a new one.")
        self._needs_reset = True
        super().reset(seed=seed)
        options = dict(options or {})
        wanted = options.pop("simulator_seed", seed if self.reseed_simulator and seed is not None else None)
        self.episode_seed = seed  # None continues the generator of the last seeded episode.
        self._start(self.simulator_seed if wanted is None else int(wanted))
        self.decision, self.episode = 0, self.episode + 1
        self.begin_episode(options)
        inputs = self.episode_inputs()
        self._inputs = None if inputs is None else \
            hashlib.blake2b(json.dumps(inputs).encode(), digest_size=8).hexdigest()
        observation, info = self.observe(), self._info({}, {}, self.session.current_tick)
        facts = {"task": self.task.id if self.task else type(self).__name__, "seed": seed, "inputs": self._inputs}
        self.describe_episode(**facts, policy=None)
        self.session.log("episode", **facts)
        for listener in self._listeners:
            listener("reset", observation, None, 0.0, info)
        self._needs_reset = False
        return observation, info

    def describe_episode(self, **facts):
        """Add facts about the current episode to the session and to ``run.json``, which keeps the latest one."""
        self.session.episode = {**self.session.episode, **facts}
        if self.session.record:
            self.session.record.update(episode=facts)

    def _start(self, simulator_seed):
        """Bring the simulator to the task's initial state."""
        if self.session is not None and self.session.closed:
            raise SessionClosedError("The simulator session was closed. Create a new environment.")
        if self.session is None or simulator_seed != self.simulator_seed:
            previous, self.session, self.events = self.session, None, None
            if previous is not None:
                previous.close()
            self.simulator_seed = simulator_seed
            self.session = self._launch(simulator_seed)
            try:
                self.events = RideHailingEvents(self.session)
                self.setup(self.session)
                self.session.save(INITIAL_STATE)
                if self._dashboard:  # Read-only: whoever calls step() owns the clock.
                    self.session.open_dashboard(None if self._dashboard is True else self._dashboard, interactive=False)
            except BaseException:
                # A retry needs a fresh simulator, even if saving the snapshot partly succeeded.
                failed, self.session, self.events = self.session, None, None
                with suppress(Exception):  # Preserve the initialization error.
                    failed.close()
                raise
        else:
            self.session.load(INITIAL_STATE)
        self.events.restart()

    def step(self, action):
        """Apply one action, advance one decision interval and observe."""
        if self._closed:
            raise SessionClosedError("This environment is closed. Create a new one.")
        if self._needs_reset:
            raise gymnasium.error.ResetNeeded("Call reset() before step().")
        if not self.action_space.contains(action):
            raise ConfigurationError(f"Action {action!r} is outside {self.action_space}")
        first_tick = self.session.current_tick
        applied = self.apply_action(action) or {}
        events = self.advance()
        self.update(events)
        self.decision += 1
        terminated = bool(self.terminated())
        truncated = not terminated and self.decision >= self.max_decisions
        self._needs_reset = terminated or truncated
        terms = {name: float(value) for name, value in self.reward_terms().items()}
        info = self._info(terms, applied, first_tick)
        reward = float(self.combine_reward(terms, info))
        if not math.isfinite(reward):
            raise ConfigurationError(f"The reward is not finite: {reward} from {terms}")
        observation = self.observe()
        for listener in self._listeners:
            listener("step", observation, action, reward, {**info, "terminated": terminated, "truncated": truncated})
        self.session.decided(reward, info)
        return observation, reward, terminated, truncated, info

    def _info(self, terms, applied, first_tick):
        return {"decision": self.decision, "ticks": (first_tick, self.session.current_tick),
                "time_s": self.session.time, "interval_s": (self.session.current_tick - first_tick) * self.config.step_size,
                "episode_seed": self.episode_seed,
                "simulator_seed": self.simulator_seed, "inputs": self._inputs, "reward_terms": terms, "action": applied,
                "metrics": self.episode_metrics(), "run_id": self.session.run_id}

    def add_listener(self, listener):
        """Call ``listener(kind, observation, action, reward, info)`` after each reset and step."""
        self._listeners.append(listener)

    def map_stream(self, show=True, host="127.0.0.1"):
        """Open or close a map of this environment's simulator, for a dashboard that follows training.

        Returns the address of the stream and the map to draw it on. The result
        is None when the map is closed or cannot be shown. Another call returns
        the same stream, or a new one after a relaunch.
        """
        if self._live is not None and (not show or self._live[1] is not self.session):
            (live, session, event), self._live = self._live, None
            session.schedule.remove(event)
            live.close()
        if not show or self.session is None:
            return None
        if self._live is None:
            from ..live import LiveMap
            session, live = self.session, LiveMap(self.session, host=host)
            try:
                live.open()
            except Exception as exc:
                print(f"The map of this environment cannot be shown: {exc}", flush=True)
                return None
            # A display problem closes the map and must not end an episode.
            self._live = live, session, live.follow(self.decision_ticks, lambda exc: self.map_stream(False))
        from ..live import map_reference
        return {"url": self._live[0].url, "map": map_reference(self.session)}

    def render(self):
        """Describe the current state as text. The dashboard shows it live."""
        if self.render_mode is None:
            return None
        text = f"{self.task.id if self.task else type(self).__name__}: decision {self.decision}/{self.max_decisions}"
        if self.session is not None:
            text += f", t={self.session.time:.0f} s"
        for name, value in self.episode_metrics().items():
            text += f"\n  {name}: " + ("undefined" if value is None else f"{value:.3f}".rstrip("0").rstrip("."))
        return text if self.render_mode == "ansi" else None

    def schema(self):
        """Describe the task, both spaces and the order of zones and taxis. Needs a ``reset`` first."""
        return {"task": self.task.id if self.task else type(self).__name__, "scenario": self.config.scenario,
                "decision_seconds": self.decision_seconds, "observation": describe_space(self.observation_space),
                "action": describe_space(self.action_space), "order": self.order()}

    def close(self):
        """Stop the simulator. Safe to call more than once."""
        self._closed = True
        self.map_stream(False)
        session, self.session = self.session, None
        if session is not None:
            session.close()


def describe_space(space):
    """Return a space as JSON types, to compare it with the one in a checkpoint."""
    if isinstance(space, gymnasium.spaces.Dict):
        return {name: describe_space(item) for name, item in space.spaces.items()}
    record = {"type": type(space).__name__, "shape": list(space.shape), "dtype": str(space.dtype)}
    if isinstance(space, gymnasium.spaces.Discrete):
        record["n"] = int(space.n)
    elif isinstance(space, gymnasium.spaces.MultiDiscrete):
        record["nvec"] = space.nvec.tolist()
    elif isinstance(space, gymnasium.spaces.Box):
        record.update(low=float(space.low.min()), high=float(space.high.max()))
    return record


def box(low, high, shape):
    """Return a float32 Box space."""
    return gymnasium.spaces.Box(np.float32(low), np.float32(high), shape, np.float32)


def bounded(values, low=0.0, high=1.0):
    """Clip values to float32 bounds."""
    return np.clip(np.asarray(values, dtype=np.float32), np.float32(low), np.float32(high))
