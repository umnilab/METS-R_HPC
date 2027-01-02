"""Parallel simulators behind the Stable-Baselines3 vector interface."""

import numpy as np

from .errors import ConfigurationError, WorkerError, require
from .scenarios import get_scenario
from .tasks import get_task, require_compatible
from .workers import WorkerGroup, check_count

require("stable_baselines3", "sb3", "metsr.make_vec_env()")

from stable_baselines3.common.vec_env import VecEnv, VecMonitor  # noqa: E402

FAILURE_POLICIES = ("close", "restart")


def make_vec_env(task, n_envs=4, scenario=None, *, seed=0, simulator_seed=42, on_failure="close", monitor=True,
                 **env_options):
    """Create ``n_envs`` environments, each with its own simulator process.

    Worker ``i`` plays demand seeds ``seed + i``, ``seed + i + n_envs`` and so
    on, and uses ``simulator_seed + i`` for driver behavior. ``on_failure``
    says what happens when a worker dies: ``"close"`` stops all workers and
    raises an error that names the worker. ``"restart"`` replaces it, and its
    open episode ends as truncated with ``info["worker_error"]``.

    The result is an SB3 ``VecMonitor``, which adds ``info["episode"]`` with the
    reward and length of finished episodes. Use ``monitor=False`` to omit it.
    """
    task = get_task(task)
    require_compatible(task, scenario)
    environment = MetsrVecEnv(task, get_scenario(scenario or task.default_scenario), n_envs, seed=seed,
                              simulator_seed=simulator_seed, on_failure=on_failure, **env_options)
    return VecMonitor(environment) if monitor else environment


class MetsrVecEnv(VecEnv):
    """A vector of METS-R environments. Create it with :func:`make_vec_env`."""

    def __init__(self, task, scenario, n_envs, *, seed=0, simulator_seed=42, on_failure="close", **env_options):
        if env_options.get("dashboard"):
            raise ConfigurationError("Parallel simulators share one dashboard. Pass it to metsr.training.train(dashboard=...) or "
                                     "DashboardCallback, not to each environment.")
        check_count(n_envs)
        if on_failure not in FAILURE_POLICIES:
            raise ConfigurationError(f"on_failure must be one of {FAILURE_POLICIES}, got {on_failure!r}")
        self.task, self.scenario, self.on_failure = task, scenario, on_failure
        self.options, self.first_seed = env_options, seed
        self.group = WorkerGroup(n_envs, task, scenario, env_options, seed=seed,
                                 simulator_seeds=[simulator_seed + index for index in range(n_envs)])
        self.failures = []
        self._last = [None] * n_envs
        self.waiting = False
        self.render_mode = None
        super().__init__(n_envs, *self.group.spaces)

    # Stepping
    # --------

    def reset(self):
        """Start an episode in every worker. A seed from ``seed()`` restarts the seed sequence."""
        for index in range(self.num_envs):
            self._request(index, "reset", (self._seeds[index], self._options[index] or None))
        results = []
        for index in range(self.num_envs):
            try:
                results.append(self._result(index))
            except WorkerError:
                if self.on_failure == "close":
                    raise
                results.append(self._fresh(index, (self._seeds[index], self._options[index] or None)))
        self._reset_seeds()
        self._reset_options()
        observations, self.reset_infos = [list(items) for items in zip(*results)]
        self._last = observations
        return self._stack(observations)

    def step_async(self, actions):
        # Validate the whole batch before any worker advances. step_wait expects one reply per worker.
        try:
            actions = tuple(actions)
        except TypeError as exc:
            raise ConfigurationError(f"Expected a batch of {self.num_envs} actions") from exc
        if len(actions) != self.num_envs:
            raise ConfigurationError(f"Expected {self.num_envs} actions, received {len(actions)}")
        for index, action in enumerate(actions):
            self._request(index, "step", action)
        self.waiting = True

    def step_wait(self):
        self.waiting = False
        results = []
        for index in range(self.num_envs):
            try:
                results.append(self._result(index))
            except WorkerError as exc:
                if self.on_failure == "close":
                    raise
                results.append(self._replace(index, exc))
        observations, rewards, dones, infos, resets = zip(*results)
        self.reset_infos = [new if new is not None else old for new, old in zip(resets, self.reset_infos)]
        self._last = list(observations)
        return self._stack(observations), np.array(rewards, np.float32), np.array(dones), list(infos)

    def _request(self, index, command, payload):
        try:
            self.group.workers[index].request(command, payload)
        except WorkerError:
            pass  # The process has ended. Waiting for its reply reports that.

    def _result(self, index):
        try:
            return self.group.workers[index].result()
        except (WorkerError, ConfigurationError) as exc:
            self.failures.append({"worker": index, "error": str(exc)})
            if self.on_failure == "close" or isinstance(exc, ConfigurationError):
                self.close()
            raise

    def _replace(self, index, error):
        """Restart a worker and report its lost episode as truncated."""
        lost = self.reset_infos[index].get("episode_seed")
        observation, reset_info = self._fresh(index, (None if lost is None else lost + self.num_envs, None))
        info = {"worker_error": str(error), "episode_seed": lost, "TimeLimit.truncated": True, "terminal_observation": self._last[index]}
        return observation, 0.0, True, info, reset_info

    def _fresh(self, index, reset):
        """Replace a worker and start its next episode. A replacement that fails too ends the whole vector."""
        try:
            self.group.restart(index)
            self.group.workers[index].request("reset", reset)
            return self.group.workers[index].result()
        except BaseException:
            self.close()
            raise

    def _stack(self, observations):
        if isinstance(observations[0], dict):
            return {key: np.stack([item[key] for item in observations]) for key in self.observation_space.spaces}
        return np.stack(observations)

    # Access to the environments
    # --------------------------

    def _selected(self, indices):
        return [self.group.workers[index] for index in self._get_indices(indices)]

    def _ask(self, indices, command, payload):
        workers = self._selected(indices)
        for worker in workers:
            worker.request(command, payload)
        return [worker.result() for worker in workers]

    def get_attr(self, attr_name, indices=None):
        return self._ask(indices, "get", attr_name)

    def set_attr(self, attr_name, value, indices=None):
        self._ask(indices, "set", (attr_name, value))

    def env_method(self, method_name, *method_args, indices=None, **method_kwargs):
        return self._ask(indices, "call", (method_name, method_args, method_kwargs))

    def env_is_wrapped(self, wrapper_class, indices=None):
        return [False] * len(self._selected(indices))

    def get_images(self):
        return [None] * self.num_envs

    def close(self):
        """Stop every worker and its simulator."""
        self.group.close()
