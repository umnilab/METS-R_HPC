"""Report which features this Python environment can use."""

from importlib.metadata import PackageNotFoundError, version
from importlib.util import find_spec
import platform
import shutil
import subprocess
import sys

from ._version import __version__
from .errors import MissingDependencyError, install_command
from .video import find_ffmpeg

# Import name -> distribution, for each extra in pyproject.toml.
FEATURES = {
    "core": {"networkx": "networkx", "websockets": "websockets"},
    "dashboard": {"PIL": "Pillow", "pyproj": "pyproj"},
    "viz": {"matplotlib": "matplotlib", "pyproj": "pyproj"},
    "kafka": {"kafka": "kafka-python"},
    "v2x": {"asn1tools": "asn1tools"},
    "rl": {"gymnasium": "gymnasium", "numpy": "numpy", "scipy": "scipy"},
    "sb3": {"stable_baselines3": "stable-baselines3", "torch": "torch", "gymnasium": "gymnasium"},
    "carla": {"carla": "carla", "numpy": "numpy", "PIL": "Pillow"},
}
PURPOSES = {
    "core": "Simulations, recordings, replays, reports and the dashboard",
    "dashboard": "Adds camera pictures and uncommon map projections to the dashboard",
    "viz": "Figures of results and learning curves",
    "kafka": "Telemetry through Kafka",
    "v2x": "SAE J2735 messages in UPER. Every radio works without it",
    "rl": "Gymnasium tasks, policies and benchmarks",
    "sb3": "Training with Stable-Baselines3",
    "carla": "Co-simulation with CARLA",
}
PROGRAMS = {
    "docker": "Runs the simulator image (default launch backend)",
    "java": "Runs a local simulator build (backend='java')",
    "apptainer": "Runs the simulator image on clusters (backend='apptainer')",
    "ffmpeg": "Records the cameras of a co-simulation",
}


class InstallationReport(dict):
    """A dictionary that prints as a readable table."""

    def __str__(self):
        lines = [f"metsr {self['version']} on Python {self['python']}, {self['platform']}", ""]
        for name, feature in self["features"].items():
            lines.append(f"  {name:<10} {'ready' if feature['ready'] else 'missing':<10} {feature['purpose']}")
            if feature["hint"]:
                lines.append(f"  {'':<10} {'':<10} needs {', '.join(feature['missing'])}: {feature['hint']}")
        lines.append("")
        for name, program in self["programs"].items():
            lines.append(f"  {name:<10} {program['status']:<10} {program['purpose']}")
        return "\n".join(lines)


def _version(distribution):
    try:
        return version(distribution)
    except PackageNotFoundError:
        return None


def _find_program(name):
    if name != "ffmpeg":
        return shutil.which(name)
    try:
        return find_ffmpeg()
    except MissingDependencyError:
        return None


def _hint(name, missing):
    command = install_command(name)
    # The extra cannot contain this package, because its version depends on the server.
    return command + ", then: pip install carla==<version of your CARLA server>" if "carla" in missing else command


def _probe_docker(executable):
    try:
        result = subprocess.run([executable, "version", "--format", "{{.Server.Version}}"],
                                capture_output=True, text=True, timeout=15, check=False)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return f"found, but not responding ({type(exc).__name__})"
    server = result.stdout.strip()
    return f"server {server}" if result.returncode == 0 and server else "found, but the daemon is not running"


def check_installation(probe=False):
    """Describe installed features and what to install for the others.

    The default only looks for packages and programs. With ``probe=True`` it also
    asks the Docker daemon for its version.
    """
    features = {}
    for name, modules in FEATURES.items():
        missing = [dist for module, dist in modules.items() if find_spec(module) is None]
        features[name] = {
            "ready": not missing,
            "purpose": PURPOSES[name],
            "versions": {dist: _version(dist) for dist in modules.values()},
            "missing": missing,
            "hint": _hint(name, missing) if missing and name != "core" else None,
        }
    programs = {}
    for name, purpose in PROGRAMS.items():
        executable = _find_program(name)
        status = "not found" if executable is None else "found"
        if executable and probe and name == "docker":
            status = _probe_docker(executable)
        programs[name] = {"path": executable, "status": status, "purpose": purpose}
    return InstallationReport(
        version=__version__, python=platform.python_version(), executable=sys.executable,
        platform=platform.platform(), features=features, programs=programs,
    )
