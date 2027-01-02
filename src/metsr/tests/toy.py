"""A small task that needs no simulator, to test everything around the simulator.

Workers import this module, so it must not depend on test helpers.
"""

import itertools
import os
from pathlib import Path
from types import SimpleNamespace

import gymnasium

from metsr.envs.base import MetsrEnv, bounded, box
from metsr.errors import LaunchError, SimulationError
from metsr.policies import Policy
from metsr.recording import RunRecord
from metsr.tasks import Task

_numbers = itertools.count(1)


class ToySession:
    """The parts of a session that an environment uses, on a clock that only counts."""

    def __init__(self, config, *, seed, record=None, output_dir=None, port=None, **options):
        self.config, self.seed, self.port, self.options = config, seed, port, options
        self.run_id = f"toy-{os.getpid()}-{next(_numbers)}"
        self.run_dir = Path(output_dir) / self.run_id if output_dir else None
        self.record, self.events, self.episode = None, [], {}
        if self.run_dir:
            self.run_dir.mkdir(parents=True)
            self.record = RunRecord(self.run_dir, {"run_id": self.run_id})
        self.current_tick, self.closed, self.client = 0, False, None
        self.control = SimpleNamespace(reset_requested=False)

    @property
    def time(self):
        return self.current_tick * self.config.step_size

    def save(self, name):
        self._saved = self.current_tick

    def load(self, name):
        self.current_tick = self._saved

    def advance(self, ticks, events=None):
        self.current_tick += ticks
        return []

    def decided(self, reward, info):
        pass

    def log(self, kind, **fields):
        self.events.append((kind, fields))

    def close(self):
        self.closed = True


class ToyEnv(MetsrEnv):
    """Walk along a line to a goal that the seed decides.

    ``stops_at_goal`` ends an episode early. ``fault`` is ``(kind, episode
    seed, decision)``. ``"error"`` fails like a simulator, ``"exit"`` ends the
    process, and ``"start"`` fails at the launch.
    """

    decision_seconds, horizon_seconds = 1.0, 8.0
    reward_weights = {"distance": -1.0, "arrived": 2.0}
    uses_requests = False

    def __init__(self, scenario=None, *, stops_at_goal=False, fault=None, places=("west", "east"), **settings):
        self.stops_at_goal, self.fault, self.places = stops_at_goal, fault, tuple(places)
        super().__init__(scenario, session_factory=self._open, **settings)

    def _open(self, config, **options):
        if self.fault and self.fault[0] == "start" and self.fault[1] in (None, options.get("port")):
            raise LaunchError("The toy did not start")
        return ToySession(config, **options)

    def define_spaces(self):
        self.action_space = gymnasium.spaces.Discrete(3)
        self.observation_space = gymnasium.spaces.Dict({"position": box(-1, 1, (1,)), "goal": box(-1, 1, (1,))})

    def begin_episode(self, options):
        self.goal, self.position, self.arrival, self.path = round(float(self.np_random.uniform(-1, 1)), 3), 0.0, None, [0.0]
        self.terms = {}

    def apply_action(self, action):
        if self.fault and self.fault[1:] == (self.episode_seed, self.decision):
            if self.fault[0] == "exit":
                os._exit(3)
            raise SimulationError(f"The toy broke on seed {self.episode_seed}")
        self.position = min(1.0, max(-1.0, self.position + 0.25 * (int(action) - 1)))

    def update(self, events):
        self.path.append(self.position)
        arrived = abs(self.goal - self.position) <= 0.125 and self.arrival is None
        if arrived:
            self.arrival = self.session.time
        self.terms = {"distance": abs(self.goal - self.position), "arrived": arrived}

    def terminated(self):
        return self.stops_at_goal and self.arrival is not None

    def observe(self):
        return {"position": bounded([self.position], -1), "goal": bounded([self.goal], -1)}

    def reward_terms(self):
        return self.terms

    def episode_inputs(self):
        return [self.goal]

    def episode_log(self):
        return {"goal": self.goal, "path": self.path}

    def order(self):
        return {"places": list(self.places)}

    def episode_metrics(self):
        """``mean_wait_min`` is undefined until the walker arrives."""
        return {"served": int(self.arrival is not None), "empty_km": sum(abs(b - a) for a, b in zip(self.path, self.path[1:])),
                "mean_wait_min": None if self.arrival is None else self.arrival / 60}


class WideToyEnv(ToyEnv):
    """The same task with one more number in each observation."""

    def define_spaces(self):
        super().define_spaces()
        self.observation_space = gymnasium.spaces.Dict({**self.observation_space.spaces, "extra": box(0, 1, (1,))})

    def observe(self):
        return {**super().observe(), "extra": bounded([0])}


class Walk(Policy):
    """Go straight to the goal."""

    name = "walk"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        gap = float(observation["goal"][0] - observation["position"][0])
        return 1 if abs(gap) <= 0.125 else 2 if gap > 0 else 0, state


class Stay(Policy):
    """Never move."""

    name = "stay"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        return 1, state


class Plain:
    """Always go east. Not a subclass of ``Policy``."""

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        return 2, state


TOY = Task("Toy-v0", "metsr.tests.toy:ToyEnv", "Walk to a goal")
