"""Run directories: what was simulated, with what, and what came out.

``run.json`` is the manifest. It is written when a run starts and replaced
atomically on every update, so an interrupted run stays readable.
"""

import csv
import datetime
from functools import lru_cache
import json
import os
from pathlib import Path
import platform
import subprocess
import threading
import time

from ._version import __version__
from .errors import RecordingError
from .scheduler import RECORDING

FORMAT_VERSION = 1
MANIFEST = "run.json"
UNITS = {"time": "simulated seconds", "distance": "m", "speed": "m/s", "energy": "kWh",
         "coordinates": "WGS84 longitude and latitude in degrees"}
LAYOUT = {"config": "config.json", "map": "map.json", "metrics": "metrics.csv", "events": "events.jsonl",
          "trajectory": "trajectory_output", "video": "video", "radio": "radio", "telemetry": "telemetry", "checkpoints": "checkpoints",
          "workers": "workers", "logs": "logs"}


def _now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def patiently(action, seconds=5.0):
    """Repeat a file operation that Windows refuses while another program has the file open."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            return action()
        except PermissionError:
            if os.name != "nt" or time.monotonic() >= deadline:
                raise
            time.sleep(0.002)


def write_json(path, value):
    """Replace a JSON file in one step, also while somebody reads it."""
    path = Path(path)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}")
    temporary.write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")
    try:
        patiently(lambda: os.replace(temporary, path))
    except PermissionError as exc:
        raise RecordingError(f"{path} could not be replaced. Close the program that has it open. ({exc})") from exc
    finally:
        temporary.unlink(missing_ok=True)


def read_json(path):
    """Read a JSON file that a run may replace at the same moment."""
    return json.loads(patiently(Path(path).read_bytes))


@lru_cache(maxsize=1)
def commit():
    """Return the Git commit of a checkout, with "-dirty" after local changes. An installed package has only a version."""
    root = Path(__file__).resolve().parents[2]
    if not (root / ".git").exists():
        return None
    try:
        result = subprocess.run(["git", "--no-optional-locks", "-C", str(root), "status", "--porcelain=v2", "--branch",
                                 "--untracked-files=no"], capture_output=True, text=True, timeout=10, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return None
    lines = result.stdout.splitlines()
    found = next((line.split()[-1] for line in lines if line.startswith("# branch.oid ")), None)
    return f"{found}-dirty" if found and any(not line.startswith("#") for line in lines) else found


def image_digest(handle):
    """Return a registry digest or, for a local build, its Docker image ID."""
    if handle is None or not handle.image:
        return None
    if "@sha256:" in handle.image:
        return handle.image
    try:
        result = subprocess.run([handle.docker_executable, *handle.docker_cli_args, "image", "inspect",
                                 "--format", "{{range .RepoDigests}}{{println .}}{{end}}{{.Id}}",
                                 handle.image],
                                capture_output=True, text=True, timeout=10, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return None
    lines = result.stdout.strip().splitlines()
    if result.returncode or not lines:
        return None
    # Multiple local tags can share an image. Match the launch repository
    # before falling back to the image ID Docker prints on the last line.
    repository = handle.image
    if ":" in repository.rsplit("/", 1)[-1]:
        repository = repository.rsplit(":", 1)[0]
    return next((digest for digest in lines[:-1] if digest.startswith(repository + "@")), lines[-1])


class RunRecord:
    """The manifest of one run directory."""

    def __init__(self, run_dir, manifest):
        self.run_dir, self.manifest = Path(run_dir), manifest
        self._lock = threading.Lock()

    @classmethod
    def create(cls, run_dir, config, *, run_id, backend, attached=False):
        """Write the resolved configuration, map reference and first manifest."""
        from .datasets import versions
        run_dir = Path(run_dir)
        run_dir.mkdir(parents=True, exist_ok=True)
        record = cls(run_dir, {
            "format": "metsr-run", "format_version": FORMAT_VERSION, "run_id": run_id,
            "name": config.get("name") if config else None, "status": "starting", "created_at": _now(),
            "finished_at": None, "scenario": config.scenario if config else None, "map": None,
            "config_fingerprint": config.fingerprint() if config else None,
            "seeds": {"simulator": config.seed} if config else {},
            "step_size_s": config.step_size if config else None, "units": UNITS, "datasets": versions(),
            "software": {"metsr": __version__, "commit": commit(), "python": platform.python_version(),
                         "platform": platform.platform(), "backend": backend, "simulator_image": None},
            "attached": attached, "ticks": {"first": None, "last": None}, "files": LAYOUT, "error": None})
        if config is not None:
            config.save(run_dir / LAYOUT["config"])
            record._describe_map(config)
        record.save()
        return record

    def _describe_map(self, config):
        from .maps import get_map
        name = config.get("map")
        if name is None:
            return
        try:
            item = get_map(name)
            self.manifest["map"] = {"name": item.name, "version": item.version, "fingerprint": item.fingerprint(),
                                    "geojson": str(item.geojson) if item.geojson else None,
                                    "network": str(item.network) if item.network else None}
            write_json(self.run_dir / LAYOUT["map"],
                       item.descriptor(origin=(config.get("initial_x", 0), config.get("initial_y", 0))))
        except (ValueError, OSError) as exc:
            self.manifest["map"] = {"name": name, "error": str(exc)}

    def update(self, **fields):
        """Merge fields into the manifest and save it."""
        with self._lock:
            for key, value in fields.items():
                if isinstance(value, dict) and isinstance(self.manifest.get(key), dict):
                    self.manifest[key] = {**self.manifest[key], **value}
                else:
                    self.manifest[key] = value
            write_json(self.run_dir / MANIFEST, self.manifest)

    def save(self):
        self.update()

    def finish(self, status, *, last_tick=None, error=None):
        """Record how the run ended: completed, stopped, interrupted or failed."""
        self.update(status=status, finished_at=_now(), error=error,
                    **({"ticks": {"last": last_tick}} if last_tick is not None else {}))


class Recorder:
    """Sample totals and events on the simulation clock.

    ``metrics.csv`` gets one row per sample and ``events.jsonl`` one line per
    event. Both are flushed at each sample.
    """

    COLUMNS = ("epoch", "tick", "time_s", "vehicles", "mean_speed_mps", "completed_trips", "waiting_requests",
               "picked_up", "dropped_off", "abandoned", "charging_vehicles", "energy_kwh")

    def __init__(self, simulation, seconds=1.0):
        self._simulation = simulation
        self.rows = []
        self._metrics = open(simulation.run_dir / LAYOUT["metrics"], "w", newline="", encoding="utf-8")
        self._events = open(simulation.run_dir / LAYOUT["events"], "w", encoding="utf-8")
        self._writer = csv.DictWriter(self._metrics, self.COLUMNS, extrasaction="ignore")
        self._writer.writeheader()
        self._extra = {}
        self.event = simulation.schedule.every(self.sample, seconds=seconds, name="recorder", priority=RECORDING,
                                               at_start=True, at_end=True)

    def sample(self, tick):
        """Read the fleet and system totals at ``tick``."""
        simulation = self._simulation
        row = {"epoch": simulation.epoch, "tick": tick, "time_s": round(simulation.time, 6), **simulation.totals()}
        self.rows.append(row)
        self._writer.writerow({key: "" if row.get(key) is None else row[key] for key in self.COLUMNS})
        self._metrics.flush()

    def log(self, kind, **fields):
        """Append an event at the current tick."""
        simulation = self._simulation
        self._events.write(json.dumps({"epoch": simulation.epoch, "tick": simulation.current_tick,
                                       "time_s": round(simulation.time, 6), "kind": kind, **fields},
                                      default=str) + "\n")
        self._events.flush()

    def close(self):
        """Flush and close both files."""
        self._simulation.schedule.remove(self.event)
        for stream in (self._metrics, self._events):
            if not stream.closed:
                stream.flush()
                stream.close()
