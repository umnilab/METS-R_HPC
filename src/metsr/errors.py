"""Exceptions raised by the public API. Each also derives from a matching builtin."""


class MetsrError(Exception):
    """Base class for errors raised by this package."""


class ConfigurationError(MetsrError, ValueError):
    """A run configuration is missing, inconsistent or invalid."""


class IncompatibleTaskError(ConfigurationError):
    """A task needs something that the chosen scenario or install lacks."""


class ScheduleError(ConfigurationError):
    """An interval is not a whole number of simulation ticks."""


class MapError(MetsrError, ValueError):
    """A map package or its geometry cannot be used."""


class DatasetError(MetsrError, RuntimeError):
    """A dataset is unknown, incomplete or failed verification."""


class LaunchError(MetsrError, RuntimeError):
    """A simulator could not be started. Nothing from the attempt is left running."""


class SimulationError(MetsrError, RuntimeError):
    """The simulator failed or rejected an operation."""


class SimulationTimeout(SimulationError, TimeoutError):
    """The simulator did not answer in time."""


class SessionClosedError(SimulationError):
    """The session was closed before this call."""


class IncompleteSnapshotError(SimulationError):
    """A state query failed or returned only part of the requested records."""


class WorkerError(SimulationError):
    """A worker process failed.

    ``worker`` is its index. ``kinds`` names the classes of the exception inside
    the worker. It is empty when the process itself ended.
    """

    def __init__(self, message, worker=None, kinds=()):
        super().__init__(message)
        self.worker, self.kinds = worker, tuple(kinds)


class CommandRejectedError(SimulationError):
    """A dashboard command names an old run or is not allowed in this mode."""


class V2XError(MetsrError, RuntimeError):
    """A radio backend is unavailable or disagrees with the requested backend."""


class CoSimulationError(MetsrError, RuntimeError):
    """Another simulator is unavailable, does not fit METS-R or stopped answering."""


class TelemetryError(MetsrError, RuntimeError):
    """The telemetry broker is unavailable or a record cannot be used."""


class RecordingError(MetsrError, RuntimeError):
    """A recorded run is missing files, incomplete or from an unsupported version."""


class MissingDependencyError(MetsrError, ImportError):
    """An optional package is needed. The message names the extra to install."""


def install_command(extra):
    """Return the pip command that adds an extra to this copy of the package."""
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    if (root / "pyproject.toml").is_file():  # Running from a checkout.
        return f'python -m pip install -e "{root}[{extra}]"'
    return f'python -m pip install "metsr[{extra}]"'


def require(module, extra, purpose):
    """Import an optional module, or explain which extra provides it."""
    from importlib import import_module
    try:
        return import_module(module)
    except ImportError as exc:
        missing = (exc.name or module).split(".")[0]
        raise MissingDependencyError(
            f"{purpose} needs {missing}. Install it with: {install_command(extra)}",
            name=exc.name,
        ) from exc
