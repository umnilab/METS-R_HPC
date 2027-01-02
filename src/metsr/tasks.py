"""Catalog of learning tasks and the inputs that each of them needs."""

from dataclasses import dataclass, field
import difflib
from importlib import import_module
from importlib.metadata import entry_points
from importlib.util import find_spec

from .errors import ConfigurationError, IncompatibleTaskError, install_command
from .scenarios import get_scenario, list_scenarios

_EXTRA_MODULES = {"rl": ("gymnasium", "numpy"), "sb3": ("stable_baselines3",)}
_CONTROLLERS = {
    "dispatching": "dispatching_controlled_by_control_apis",
    "repositioning": "repositioning_controlled_by_control_apis",
    "charging": "charging_controlled_by_control_apis",
}


@dataclass(frozen=True)
class Task:
    """What a controller observes, decides and optimizes.

    ``entry_point`` is an environment class or a ``"module:Class"`` string.
    ``requires`` names scenario features. ``controls`` names what the task
    takes over from the simulator.
    """

    id: str
    entry_point: object
    description: str = ""
    requires: tuple = ()
    controls: tuple = ()
    default_scenario: str = "four-zone"
    scenarios: tuple = None
    policies: tuple = ()
    kwargs: dict = field(default_factory=dict)
    extras: tuple = ("rl",)

    def load(self):
        """Import and return the environment class."""
        if not isinstance(self.entry_point, str):
            return self.entry_point
        module, _, name = self.entry_point.partition(":")
        return getattr(import_module(module), name)

    def controller_settings(self):
        """Return the simulator switches that hand control to this task."""
        return {_CONTROLLERS[name]: True for name in self.controls if name in _CONTROLLERS}

    def describe(self):
        """Return a JSON-friendly summary for listings and the dashboard."""
        matching = [item.name for item in list_scenarios() if not incompatibilities(self, item)]
        return {"id": self.id, "description": self.description, "requires": list(self.requires),
                "controls": list(self.controls), "default_scenario": self.default_scenario,
                "scenarios": matching, "policies": list(self.policies), "extras": list(self.extras),
                "missing_extras": [name for name in self.extras if not _installed(name)]}


_BUILTIN = (
    Task("TaxiRebalancing-v0", "metsr.envs.rebalancing:TaxiRebalancingEnv",
         "Send idle taxis between zones ahead of demand",
         ("zones", "ride_hailing"), ("dispatching", "repositioning", "charging"),
         policies=("no-op", "greedy-rebalancing", "min-cost-flow")),
    Task("TaxiDispatch-v0", "metsr.envs.dispatch:TaxiDispatchEnv",
         "Match taxis with waiting ride requests",
         ("zones", "ride_hailing"), ("dispatching", "repositioning", "charging"),
         policies=("no-op", "nearest-taxi", "matching")),
    Task("EVCharging-v0", "metsr.envs.charging:EVChargingEnv",
         "Choose when, where and how electric taxis charge while they serve demand",
         ("zones", "ride_hailing", "charging_stations"), ("dispatching", "repositioning", "charging"),
         default_scenario="four-zone-charging", policies=("no-op", "charge-below", "charge-spread", "price-aware")),
    Task("TrafficSignal-v0", "metsr.envs.signals:TrafficSignalEnv",
         "Choose the green phase at one junction",
         ("signals",), ("signals",), default_scenario="intersection", scenarios=("intersection",),
         policies=("fixed-time", "longest-queue", "max-pressure")),
    Task("ConnectedTrafficSignal-v0", "metsr.envs.connected:ConnectedTrafficSignalEnv",
         "Choose the green phase from the radio messages a roadside receiver has heard",
         ("signals",), ("signals", "v2x"), default_scenario="intersection", scenarios=("intersection",),
         policies=("fixed-time", "message-queue")),
)
_registry = {task.id: task for task in _BUILTIN}
_plugins_loaded = False


def _load_plugins():
    """Register tasks that installed packages publish under ``metsr.tasks``."""
    global _plugins_loaded
    if _plugins_loaded:
        return
    _plugins_loaded = True
    for point in entry_points(group="metsr.tasks"):
        loaded = point.load()
        for task in loaded if isinstance(loaded, (list, tuple)) else [loaded]:
            _registry.setdefault(task.id, task)


def list_tasks():
    """Return the registered tasks in registration order."""
    _load_plugins()
    return list(_registry.values())


def get_task(name):
    """Return a task by ID."""
    if isinstance(name, Task):
        return name
    _load_plugins()
    if name not in _registry:
        close = difflib.get_close_matches(str(name), _registry, n=3)
        hint = f" Did you mean {', '.join(close)}?" if close else f" Available: {', '.join(_registry)}"
        raise ConfigurationError(f"Unknown task {name!r}.{hint}")
    return _registry[name]


def register_task(task, replace_existing=False):
    """Add a task to this Python process.

    Packages can publish tasks to every process with an entry point in the
    ``metsr.tasks`` group.
    """
    if not isinstance(task, Task):
        raise TypeError("register_task expects a metsr.Task")
    if task.id in _registry and not replace_existing:
        raise ConfigurationError(f"Task {task.id!r} already exists. Pass replace_existing=True to change it.")
    _registry[task.id] = task
    return task


def _installed(extra):
    return all(find_spec(module) is not None for module in _EXTRA_MODULES.get(extra, ()))


def incompatibilities(task, scenario):
    """List the reasons a task cannot run on a scenario. Empty when it can."""
    task, scenario = get_task(task), get_scenario(scenario)
    problems = [f"{task.id} needs {feature.replace('_', ' ')}, which scenario {scenario.name!r} does not have"
                for feature in task.requires if feature not in scenario.features]
    if task.scenarios is not None and scenario.name not in task.scenarios and not problems:
        problems.append(f"{task.id} supports only: {', '.join(task.scenarios)}")
    return problems


def check_compatibility(task, scenario=None):
    """Report whether a task can run on a scenario, here and now.

    Covers scenario features, input files and Python extras. Nothing is started.
    """
    task = get_task(task)
    scenario = get_scenario(scenario or task.default_scenario)
    problems = incompatibilities(task, scenario)
    missing = scenario.missing()
    if missing:
        problems.append(missing)
    problems += [f"{task.id} needs the {extra} extra: {install_command(extra)}"
                 for extra in task.extras if not _installed(extra)]
    return {"task": task.id, "scenario": scenario.name, "compatible": not problems, "problems": problems}


def require_compatible(task, scenario=None):
    """Raise IncompatibleTaskError with every reason a task cannot start."""
    report = check_compatibility(task, scenario)
    if not report["compatible"]:
        raise IncompatibleTaskError("\n".join(report["problems"]))
    return report
