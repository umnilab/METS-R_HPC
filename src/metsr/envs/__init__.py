"""Gymnasium environments on METS-R simulations."""

from ..errors import ConfigurationError, require
from ..tasks import get_task, require_compatible

__all__ = ["MetsrEnv", "make"]


def make(task, scenario=None, **options):
    """Create an environment for a registered task.

    Checks the scenario, its files and the Python extras first, so an
    unsupported combination fails before anything starts. The simulator itself
    starts at the first ``reset``.
    """
    require("gymnasium", "rl", "metsr.make()")
    task = get_task(task)
    require_compatible(task, scenario)
    settings = {**task.kwargs, **options}
    environment = task.load()
    if not isinstance(environment, type):
        raise ConfigurationError(f"{task.id}: entry_point must name an environment class")
    return environment(scenario or task.default_scenario, task=task, **settings)


def __getattr__(name):
    if name == "MetsrEnv":
        require("gymnasium", "rl", "MetsrEnv")
        from .base import MetsrEnv
        return MetsrEnv
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
