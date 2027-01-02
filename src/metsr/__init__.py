"""METS-R traffic simulation from Python.

``import metsr`` loads no optional dependency, opens no socket and starts no
process. Names below are imported when first used.
"""

from importlib import import_module

from ._version import __version__

_EXPORTS = {
    "launch": "simulation", "connect": "simulation", "Simulation": "simulation",
    "RunConfig": "config", "resolve_config": "config",
    "Scenario": "scenarios", "list_scenarios": "scenarios", "get_scenario": "scenarios",
    "register_scenario": "scenarios",
    "Map": "maps", "list_maps": "maps", "get_map": "maps", "register_map": "maps",
    "import_map": "maps",
    "Dashboard": "dashboard", "V2X": "v2x", "Telemetry": "telemetry",
    "MetsrEnv": "envs", "make": "envs", "make_vec_env": "vector",
    "Task": "tasks", "list_tasks": "tasks", "get_task": "tasks", "register_task": "tasks",
    "check_compatibility": "tasks",
    "Policy": "policies", "list_policies": "policies", "get_policy": "policies",
    "register_policy": "policies",
    "evaluate": "evaluation", "benchmark": "evaluation", "run_episode": "evaluation",
    "Experiment": "experiments",
    "load_run": "reports", "list_runs": "reports", "save_report": "reports",
    "check_installation": "installation",
    "MetsrError": "errors",
}
_MODULES = {"dashboard", "datasets", "maps", "envs", "training", "errors", "reports", "telemetry", "v2x"}

__all__ = ["__version__", *_EXPORTS, *sorted(_MODULES)]


def __getattr__(name):
    if name in _EXPORTS:
        value = getattr(import_module(f"{__name__}.{_EXPORTS[name]}"), name)
    elif name in _MODULES:
        value = import_module(f"{__name__}.{name}")
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


def __dir__():
    return sorted({*globals(), *__all__})
