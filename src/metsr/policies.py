"""Controllers with one interface: ``predict(observation) -> (action, state)``.

Rules read the same observations as learned policies. ``min-cost-flow`` also
uses the distances between zones, which are the same in every episode.
"""

from dataclasses import dataclass
import difflib

from .errors import ConfigurationError, require


class Policy:
    """Base class. ``reset`` runs before every episode."""

    name = "policy"

    def bind(self, env):
        """Learn the shape of an environment. Called once before the first episode."""
        self.env = getattr(env, "unwrapped", env)
        return self

    def reset(self, seed=None):
        """Forget the last episode."""

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        """Return ``(action, state)`` for one observation, like a Stable-Baselines3 model."""
        raise NotImplementedError

    def __getstate__(self):
        """Leave the environment behind. A worker process binds the policy to its own."""
        return {name: value for name, value in self.__dict__.items() if name != "env"}


class ModelPolicy(Policy):
    """Adapt a Stable-Baselines3 model, including recurrent ones, or another object with ``predict``."""

    def __init__(self, model, name=None):
        self.model, self.name = model, name or type(model).__name__
        self._start = True

    def reset(self, seed=None):
        self._start = True

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        import numpy as np
        start = np.array([self._start]) if episode_start is None else episode_start
        self._start = False
        return self.model.predict(observation, state=state, episode_start=start, deterministic=deterministic)

    def __reduce__(self):
        # Worker processes receive an SB3 model as a checkpoint in memory.
        if not hasattr(self.model, "save"):
            return ModelPolicy, (self.model, self.name)
        import io
        buffer = io.BytesIO()
        self.model.save(buffer)
        return _restore_model, (type(self.model), buffer.getvalue(), self.name)


def _restore_model(kind, content, name):
    import io
    return ModelPolicy(kind.load(io.BytesIO(content), device="cpu"), name)


class RandomPolicy(Policy):
    """Sample the action space. Seeded per episode."""

    name = "random"

    def bind(self, env):
        super().bind(env)
        import copy
        self._space = copy.deepcopy(env.action_space)
        return self

    def reset(self, seed=None):
        self._space.seed(seed)

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        return self._space.sample(), state


class NoOpPolicy(Policy):
    """Leave everything as it is: no orders, no charging, no moves."""

    name = "no-op"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        import numpy as np
        if "expected_requests" in observation:  # Rebalancing: ask for the current split.
            from .envs.rebalancing import action_for
            return action_for(observation["idle"]), state
        space = self.env.action_space
        return (np.zeros(space.shape, space.dtype) if space.shape else 0), state


# Dispatch
# --------

def _pickup_table(observation):
    """Return pickup times by taxi and queue position, and the choice that leads to each request."""
    import numpy as np
    times = np.full(observation["pickup_time"].shape, np.inf)
    choices = np.zeros(times.shape, np.int64)
    for taxi, choice in np.argwhere(observation["choice_mask"] > 0.5):
        position = int(round(float(observation["queue_position"][taxi, choice]) * times.shape[1]))
        times[taxi, position] = round(float(observation["pickup_time"][taxi, choice]), 6)
        choices[taxi, position] = choice + 1
    return times, choices


class NearestTaxiPolicy(Policy):
    """Serve the longest-waiting request first, each with the idle taxi that gets there first."""

    name = "nearest-taxi"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        import numpy as np
        times, choices = _pickup_table(observation)
        action = np.zeros(len(times), np.int64)
        for position in range(times.shape[1]):
            taxi = int(np.argmin(times[:, position]))
            if np.isfinite(times[taxi, position]):
                action[taxi] = choices[taxi, position]
                times[taxi] = np.inf
        return action, state


class MatchingPolicy(Policy):
    """Match visible requests and idle taxis for the least total pickup time."""

    name = "matching"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        import numpy as np
        from scipy.optimize import linear_sum_assignment
        times, choices = _pickup_table(observation)
        action = np.zeros(len(times), np.int64)
        for taxi, position in zip(*linear_sum_assignment(np.where(np.isfinite(times), times, 1e6))):
            action[taxi] = choices[taxi, position]
        return action, state


# Charging
# --------

class ChargeBelowPolicy(Policy):
    """Charge at the nearest DC fast charger when the battery drops below a level."""

    name = "charge-below"

    def __init__(self, threshold=0.35):
        self.threshold = threshold

    def _station(self, observation, taxi, planned):
        import numpy as np
        return int(np.argmin(np.round(observation["station_time"][taxi], 6)))

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        import numpy as np
        from .envs.charging import DC_FAST, charger_choice
        action, planned = np.zeros(len(observation["soc"]), np.int64), np.zeros(observation["station_time"].shape[1])
        for taxi in np.argsort(observation["soc"], kind="stable"):
            if observation["idle"][taxi] > 0.5 and observation["soc"][taxi] < self.threshold:
                station = self._station(observation, taxi, planned)
                planned[station] += 1
                action[taxi] = charger_choice(station, DC_FAST)
        return action, state


class ChargeSpreadPolicy(ChargeBelowPolicy):
    """Like ``charge-below``, but avoid stations where fast chargers are taken or queued."""

    name = "charge-spread"

    def _station(self, observation, taxi, planned):
        import numpy as np
        busy = 1 - observation["free_chargers"][1::2] + 4 * observation["queue"][1::2] + planned
        return int(np.argmin(np.round(observation["station_time"][taxi] + busy, 6)))


class PriceAwarePolicy(Policy):
    """Charge early while power is cheap, late while it is expensive, and avoid busy stations."""

    name = "price-aware"

    def __init__(self, cheap_below=0.6, expensive_below=0.25, urgent_below=0.3):
        self.cheap_below, self.expensive_below, self.urgent_below = cheap_below, expensive_below, urgent_below

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        import numpy as np
        from .envs.charging import DC_FAST, charger_choice
        action, planned = np.zeros(len(observation["soc"]), np.int64), np.zeros(observation["station_time"].shape[1])
        limit = self.cheap_below if observation["price"][DC_FAST] < 0.9 else self.expensive_below
        for taxi in np.argsort(observation["soc"], kind="stable"):
            level = observation["soc"][taxi]
            if observation["idle"][taxi] < 0.5 or level >= limit:
                continue
            busy = 1 - observation["free_chargers"][1::2] + 4 * observation["queue"][1::2] + planned
            station = int(np.argmin(np.round(observation["station_time"][taxi] + busy, 6)))
            if busy[station] < 0.6 or level < self.urgent_below:
                planned[station] += 1
                action[taxi] = charger_choice(station, DC_FAST)
        return action, state


# Rebalancing
# -----------

class GreedyRebalancingPolicy(Policy):
    """Split idle taxis in proportion to waiting plus expected requests."""

    name = "greedy-rebalancing"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        from .envs.rebalancing import action_for
        wanted = observation["waiting"] + observation["expected_requests"]
        return action_for(wanted / wanted.max() if wanted.max() > 0 else observation["idle"]), state


class MinCostFlowPolicy(Policy):
    """Cover expected shortages with the least empty distance, and move no other taxi.

    Solves a transport problem exactly with SciPy. A zone can spare the idle
    taxis beyond its own expected demand. When taxis are short, the closest
    shortages are covered first, and ties go to the earlier zone.
    """

    name = "min-cost-flow"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        import numpy as np
        from .envs.rebalancing import action_for, cheapest_moves
        fleet = len(self.env.fleet.ids)
        idle = np.round(observation["idle"] * fleet).astype(int)
        demand = np.ceil((observation["waiting"] + observation["expected_requests"]) * 10
                         - observation["arriving"] * fleet - 1e-6).astype(int).clip(min=0)
        surplus, shortage = (idle - demand).clip(min=0), (demand - idle).clip(min=0)
        targets = idle.copy()
        for origin, destination, count in cheapest_moves(surplus, shortage, self.env.zones.distance_km):
            targets[origin] -= count
            targets[destination] += count
        return action_for(targets / max(1, idle.sum())), state


# Signals
# -------

class FixedTimePolicy(Policy):
    """Cycle through the phases with fixed durations, in decisions."""

    name = "fixed-time"

    def __init__(self, decisions=(6, 3, 6, 3)):
        self.decisions = tuple(decisions)

    def reset(self, seed=None):
        self._count = -1

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        self._count += 1
        position = self._count % sum(self.decisions)
        for phase, length in enumerate(self.decisions):
            if position < length:
                return self.env.encode_phase(phase), state
            position -= length
        raise AssertionError("unreachable")


class LongestQueuePolicy(Policy):
    """Serve the phase with the longest queue. Ties keep the current phase."""

    name = "longest-queue"
    _keys = ("queue",)

    def _load(self, observation):
        from .envs.signals import PHASE_GROUPS
        lanes = sum(observation[key] for key in self._keys)
        return [float(lanes[list(groups)].sum()) for groups in PHASE_GROUPS]

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        load, current = self._load(observation), int(observation["phase"].argmax())
        best = max(load)
        return self.env.encode_phase(current if load[current] >= best - 1e-6 else load.index(best)), state


class MaxPressurePolicy(LongestQueuePolicy):
    """Serve the phase with the most vehicles upstream minus those on its exits."""

    name = "max-pressure"

    def _load(self, observation):
        from .envs.signals import ARMS, EXITS, PHASES
        self._keys = ("queue", "approaching")
        upstream = super()._load(observation)
        exits = observation["exits"]
        return [count - sum(float(exits[ARMS.index(arm)]) for arm in {EXITS[item] for item in movements}) / 2
                for count, (_, movements) in zip(upstream, PHASES)]


class MessageQueuePolicy(LongestQueuePolicy):
    """Serve the phase with the most slow vehicles among the messages received."""

    name = "message-queue"

    def _load(self, observation):
        from .envs.connected import queue_from_messages
        from .envs.signals import PHASE_GROUPS
        lanes = queue_from_messages(observation)
        return [float(lanes[list(groups)].sum()) for groups in PHASE_GROUPS]


@dataclass(frozen=True)
class PolicyInfo:
    """Catalog entry of a policy."""

    name: str
    factory: object
    description: str
    tasks: tuple = None


_TASKS = {
    "nearest-taxi": ("TaxiDispatch-v0",), "matching": ("TaxiDispatch-v0",),
    "charge-below": ("EVCharging-v0",), "charge-spread": ("EVCharging-v0",), "price-aware": ("EVCharging-v0",),
    "greedy-rebalancing": ("TaxiRebalancing-v0",), "min-cost-flow": ("TaxiRebalancing-v0",),
    "fixed-time": ("TrafficSignal-v0", "ConnectedTrafficSignal-v0"), "longest-queue": ("TrafficSignal-v0",),
    "max-pressure": ("TrafficSignal-v0",), "message-queue": ("ConnectedTrafficSignal-v0",),
    "no-op": ("TaxiRebalancing-v0", "TaxiDispatch-v0", "EVCharging-v0"),
}
_registry = {cls.name: PolicyInfo(cls.name, cls, (cls.__doc__ or "").strip().splitlines()[0], _TASKS.get(cls.name))
             for cls in (RandomPolicy, NoOpPolicy, NearestTaxiPolicy, MatchingPolicy, ChargeBelowPolicy,
                         ChargeSpreadPolicy, PriceAwarePolicy, GreedyRebalancingPolicy, MinCostFlowPolicy, FixedTimePolicy,
                         LongestQueuePolicy, MaxPressurePolicy, MessageQueuePolicy)}


def list_policies(task=None):
    """Return the registered policies, optionally those that fit one task."""
    task = getattr(task, "id", task)
    return [item for item in _registry.values() if task is None or item.tasks is None or task in item.tasks]


def register_policy(name, factory, description="", tasks=None):
    """Add a policy. ``factory()`` returns an object with ``predict``."""
    if name in _registry:
        raise ConfigurationError(f"Policy {name!r} already exists")
    _registry[name] = PolicyInfo(name, factory, description, tuple(tasks) if tasks else None)
    return _registry[name]


def require_fit(policy, task):
    """Raise ConfigurationError when a policy name belongs to other tasks."""
    task = getattr(task, "id", task)
    info = _registry.get(policy) if isinstance(policy, str) else None
    if info and info.tasks is not None and task not in info.tasks:
        raise ConfigurationError(f"Policy {policy!r} does not fit {task}. "
                                 f"Use one of {', '.join(item.name for item in list_policies(task))}.")


def get_policy(policy, **options):
    """Return a policy from its name, a saved model path, an SB3 model or a policy object."""
    if isinstance(policy, Policy):
        return policy
    if isinstance(policy, str) and policy in _registry:
        created = _registry[policy].factory(**options)
        if not getattr(created, "name", None):
            created.name = policy
        return created
    if isinstance(policy, str) or hasattr(policy, "__fspath__"):
        text = str(policy)
        if text.endswith(".zip"):
            require("stable_baselines3", "sb3", "Loading a trained policy")
            from .training import load_policy
            return load_policy(text)
        close = difflib.get_close_matches(text, _registry, n=3)
        hint = f" Did you mean {', '.join(close)}?" if close else f" Available: {', '.join(_registry)}"
        raise ConfigurationError(f"Unknown policy {text!r}.{hint}")
    if hasattr(policy, "predict"):
        return ModelPolicy(policy)
    raise ConfigurationError(f"{policy!r} is not a policy name, a .zip checkpoint or an object with predict()")
