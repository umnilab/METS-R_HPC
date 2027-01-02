"""Read recorded runs and turn them into reports that others can open.

``save_report(runs, "report.html")`` writes one page without outside files.
``.csv`` writes the sampled metrics. ``.zip`` writes one run as a bundle that
``metsr replay`` opens on any machine.
"""

import csv
import datetime
import html
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import tempfile
import weakref
import zipfile

from . import recording
from ._version import __version__
from .errors import ConfigurationError, RecordingError

_STATIC = Path(__file__).resolve().parent / "dashboard" / "static"
_BUNDLE_LIMIT_BYTES = 20 * 1024 ** 3
# What a bundle leaves out: simulator logs, saved states, copied inputs and policy checkpoints.
_BUNDLED = ("run.json", "config.json", "map.json", "metrics.csv", "events.jsonl", "roads.geojson",
            "trajectory_output", "video", "radio", "telemetry", "cosimulation")

# Column in metrics.csv -> (label, unit). Counters grow from the start of the run.
METRICS = {
    "vehicles": ("Vehicles on the road", "vehicles"),
    "mean_speed_mps": ("Mean speed", "m/s"),
    "completed_trips": ("Completed private trips", "trips"),
    "waiting_requests": ("Waiting ride requests", "requests"),
    "picked_up": ("Requests picked up", "requests"),
    "dropped_off": ("Requests dropped off", "requests"),
    "abandoned": ("Abandoned requests", "requests"),
    "charging_vehicles": ("Charging vehicles", "vehicles"),
    "energy_kwh": ("Energy used", "kWh"),
}


class Run:
    """One recorded run: its manifest, sampled metrics, events and trajectory."""

    def __init__(self, path, manifest):
        self.path, self.manifest = Path(path), manifest
        self.metrics, self.notes = self._read_metrics()
        self.events = self._read_events()
        self._temporary = None

    @property
    def id(self):
        return self.manifest["run_id"]

    @property
    def status(self):
        return self.manifest["status"]

    @property
    def complete(self):
        """True when the run finished and every recorded file can be read."""
        return self.status == "completed" and not self.problems()

    @property
    def step_size(self):
        return self.manifest.get("step_size_s")

    def _read_metrics(self):
        path, rows, notes = self.path / recording.LAYOUT["metrics"], [], []
        if not path.is_file():
            return rows, notes
        # A run that broke off can leave half a line. Whole lines end with a line break and have every column.
        lines = path.read_text(encoding="utf-8", errors="replace").split("\n")
        rest = lines.pop()
        for number, row in enumerate(csv.DictReader(lines), 2):
            try:
                if None in row.values():
                    raise ValueError("a column is missing")
                values = {key: float(value) if value else None for key, value in row.items() if key}
                rows.append({**values, "epoch": int(values["epoch"]), "tick": int(values["tick"])})
            except (TypeError, ValueError, KeyError):
                notes.append(f"metrics.csv: line {number} is incomplete and was skipped")
        if rest:
            notes.append(f"metrics.csv: line {len(lines) + 1} is incomplete and was skipped")
        return rows, notes

    def _read_events(self):
        path, events = self.path / recording.LAYOUT["events"], []
        if path.is_file():
            for number, line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
                try:
                    events.append(json.loads(line))
                except ValueError:
                    self.notes.append(f"events.jsonl: line {number} is incomplete and was skipped")
        return events

    def rows(self, epoch=None):
        """Return the metric rows of one epoch. The default is the last one, after any reset."""
        if not self.metrics:
            return []
        wanted = self.metrics[-1]["epoch"] if epoch is None else epoch
        return [row for row in self.metrics if row["epoch"] == wanted]

    def series(self, column):
        """Return ``[time in seconds, value]`` pairs. A missing value is None."""
        return [[row["time_s"], row.get(column)] for row in self.rows()]

    @property
    def final(self):
        """The last sampled row, or an empty mapping."""
        rows = self.rows()
        return rows[-1] if rows else {}

    # Trajectory
    # ----------

    def _trajectory_file(self):
        folder = self.path / recording.LAYOUT["trajectory"]
        found = sorted(folder.rglob("manifest.json")) if folder.is_dir() else []
        return found[-1] if found else None

    def trajectory(self):
        """Return the trajectory manifest with the chunks that can be replayed.

        Playback stops before the first missing chunk. ``metsr`` in the result
        holds the last valid tick and what is wrong.
        """
        path = self._trajectory_file()
        if path is None:
            return None
        try:
            manifest = json.loads(path.read_text(encoding="utf-8"))
        except ValueError as exc:
            raise RecordingError(f"The trajectory manifest of {self.id} is damaged: {exc}") from exc
        chunks, valid, problem = list(manifest.get("chunks") or []), [], None
        active = manifest.pop("activeChunk", None)
        if active and active.get("file"):
            if active.get("closed") or active["file"] in {chunk["file"] for chunk in chunks}:
                chunks += [active] if active["file"] not in {chunk["file"] for chunk in chunks} else []
            else:
                problem = "The recording stopped while a chunk was being written"
        for chunk in chunks:
            file = path.parent / chunk["file"]
            if not file.is_file() or not file.stat().st_size:
                problem = f"The trajectory chunk {chunk['file']} is missing"
                break
            valid.append(chunk)
        manifest["chunks"] = valid
        if self.step_size:
            manifest.setdefault("stepSize", self.step_size)  # The simulator leaves it out of its recordings.
        manifest["metsr"] = {"last_valid_tick": valid[-1].get("lastTick") if valid else None, "problem": problem,
                             "folder": path.parent.relative_to(self.path).as_posix()}
        return manifest

    def problems(self):
        """List what is missing or damaged, in words for the reader."""
        if not (self.path / "roads.geojson").is_file():
            self.map()  # Notes when the registered map is no longer the same.
        found = list(self.notes)
        if self.status in ("starting", "running"):
            last = f" The last sample is from {self.metrics[-1]['time_s']:g} s." if self.metrics else ""
            found.insert(0, f"The run was never closed. It is still going on, or its process was ended.{last}")
        elif self.status != "completed":
            reason = f": {self.manifest['error']}" if self.manifest.get("error") else ""
            found.insert(0, f"The run is {self.status}{reason}")
        try:
            trajectory = self.trajectory()
        except RecordingError as exc:
            return [*found, str(exc)]
        if trajectory and trajectory["metsr"]["problem"]:
            last = trajectory["metsr"]["last_valid_tick"]
            found.append(f"{trajectory['metsr']['problem']}. "
                         + (f"The last valid tick is {last}." if last is not None else "No tick can be replayed."))
        return found

    def map(self):
        """Return the registered map of this run, or None."""
        from .maps import get_map
        reference = self.manifest.get("map") or {}
        if "fingerprint" not in reference:
            return None
        try:
            found = get_map(reference["name"], reference["version"])
        except ValueError:
            return None
        if found.fingerprint() != reference["fingerprint"]:
            note = f"The map {found.name} has changed since this run was recorded"
            if note not in self.notes:
                self.notes.append(note)
        return found

    @property
    def has_roads(self):
        """True when :meth:`roads` can return the network. A run folder needs its map to be registered."""
        return (self.path / "roads.geojson").is_file() or self.map() is not None

    def roads(self):
        """Return the road network as GeoJSON bytes, from the bundle or the registered map."""
        own = self.path / "roads.geojson"
        if own.is_file():
            return own.read_bytes()
        found = self.map()
        return None if found is None else json.dumps(found.roads()).encode()

    def __repr__(self):
        return f"<metsr.Run {self.id}, {self.status}, {len(self.metrics)} samples>"


def load_run(path):
    """Open a run directory, its ``run.json`` or a bundle from ``save_report``."""
    if isinstance(path, Run):
        return path
    path = Path(path)
    if path.suffix.lower() == ".zip" and path.is_file():
        folder = Path(tempfile.mkdtemp(prefix="metsr-run-"))
        try:
            _extract(path, folder)
            run = load_run(folder)
        except BaseException:
            shutil.rmtree(folder, ignore_errors=True)
            raise
        run._temporary = weakref.finalize(run, shutil.rmtree, folder, ignore_errors=True)
        return run
    file = path / recording.MANIFEST if path.is_dir() else path
    try:
        manifest = recording.read_json(file)
    except OSError as exc:
        raise RecordingError(f"{path} is not a recorded run: it has no {recording.MANIFEST}") from exc
    except ValueError as exc:
        raise RecordingError(f"{file} is damaged: {exc}") from exc
    if manifest.get("format") != "metsr-run":
        raise RecordingError(f"{file} does not describe a METS-R run")
    if manifest.get("format_version") != recording.FORMAT_VERSION:
        raise RecordingError(f"{file} uses run format {manifest.get('format_version')}, but this version of metsr reads "
                             f"format {recording.FORMAT_VERSION}. Update metsr to open it.")
    return Run(file.parent, manifest)


def list_runs(folder="output"):
    """Return the recorded runs below ``folder``, newest first. Unreadable folders are left out."""
    runs = []
    for file in Path(folder).glob(f"*/{recording.MANIFEST}"):
        try:
            manifest = recording.read_json(file)
        except (OSError, ValueError):
            continue
        if manifest.get("format") == "metsr-run":
            runs.append({"run_id": manifest["run_id"], "path": str(file.parent), "status": manifest.get("status"),
                         "scenario": manifest.get("scenario"), "created_at": manifest.get("created_at"),
                         "seed": (manifest.get("seeds") or {}).get("simulator")})
    return sorted(runs, key=lambda run: run["created_at"] or "", reverse=True)


def differences(runs):
    """Return ``[(setting, [value of each run])]`` for all settings that are not the same in every run.

    Parts of a setting have dotted names, such as ``traffic.vehicles``. A
    setting that a run does not have is None.
    """
    chosen = [_choices(load_run(run)) for run in runs]
    names = dict.fromkeys(name for choices in chosen for name in choices)
    return [(name, [choices.get(name) for choices in chosen]) for name in names
            if any(choices.get(name) != chosen[0].get(name) for choices in chosen)]


def _choices(run):
    """Return everything that was chosen for a run, without its results and local paths."""
    manifest, file = run.manifest, run.path / recording.LAYOUT["config"]
    settings = recording.read_json(file) if file.is_file() else {}
    settings.pop("random_seeds", None)  # The same as seed.simulator.
    parts = {"scenario": manifest.get("scenario"), "seed": manifest.get("seeds"), "episode": manifest.get("episode"), **settings,
             **{name: (manifest.get(name) or {}).get("options") for name in ("radio", "telemetry")},
             "map": {name: (manifest.get("map") or {}).get(name) for name in ("name", "version", "fingerprint")},
             "datasets": manifest.get("datasets"), "software": manifest.get("software")}
    flat = {}

    def add(name, value):
        if isinstance(value, dict):
            for part, item in value.items():
                add(f"{name}.{part}", item)
        elif value is not None:
            flat[name] = value

    for name, value in parts.items():
        add(name, value)
    return flat


# Export
# ------

def save_report(runs, to, title=None):
    """Write one or more runs to ``.html``, ``.csv`` or, for one run, ``.zip``.

    The file is complete or absent: a failed export leaves an earlier file as it was.
    """
    runs = [load_run(run) for run in (runs if isinstance(runs, (list, tuple)) else [runs])]
    if not runs:
        raise ConfigurationError("save_report needs at least one run")
    if len({run.id for run in runs}) != len(runs):
        raise ConfigurationError("The same run is listed twice")
    path = Path(to)
    writers = {".html": _write_html, ".csv": _write_csv, ".zip": _write_bundle}
    if path.suffix.lower() not in writers:
        raise ConfigurationError(f"Reports end in .html, .csv or .zip, got {path.name!r}")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        writers[path.suffix.lower()](runs, temporary, title)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return path


def _write_csv(runs, path, title):
    columns = ["run_id", "status", "seed", *recording.Recorder.COLUMNS]
    with open(path, "w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, columns, extrasaction="ignore")
        writer.writeheader()
        for run in runs:
            for row in run.metrics:
                writer.writerow({"run_id": run.id, "status": run.status, "seed": run.manifest["seeds"].get("simulator"),
                                 **{key: "" if value is None else f"{value:.10g}" for key, value in row.items()}})


def _write_bundle(runs, path, title):
    if len(runs) != 1:
        raise ConfigurationError("A bundle holds one run. Call save_report once for each run.")
    run = runs[0]
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as bundle:
        for name in _BUNDLED:
            source = run.path / name
            for file in sorted(source.rglob("*")) if source.is_dir() else [source]:
                if file.is_file():
                    bundle.write(file, file.relative_to(run.path).as_posix())
        if not (run.path / "roads.geojson").is_file():
            roads = run.roads()
            if roads is not None:
                bundle.writestr("roads.geojson", roads)


def _extract(package, folder):
    try:
        with zipfile.ZipFile(package) as bundle:
            members = [item for item in bundle.infolist() if not item.is_dir()]
            if sum(item.file_size for item in members) > _BUNDLE_LIMIT_BYTES:
                raise RecordingError(f"{package} is larger than {_BUNDLE_LIMIT_BYTES // 1024 ** 3} GB when unpacked")
            for item in members:
                name = PurePosixPath(item.filename)
                if name.is_absolute() or ".." in name.parts or "\\" in item.filename or ":" in item.filename \
                        or name.parts[0] not in _BUNDLED:
                    raise RecordingError(f"{package} contains an unexpected file: {item.filename}")
                target = folder.joinpath(*name.parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                with bundle.open(item) as source, open(target, "wb") as sink:
                    shutil.copyfileobj(source, sink)
    except zipfile.BadZipFile as exc:
        raise RecordingError(f"{package} is not a run bundle: {exc}") from exc


def _embed(value):
    """Return JSON that cannot end the script element around it."""
    return json.dumps(value, default=str).replace("<", "\\u003c").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")


def _number(value):
    return "no data" if value is None else f"{value:,.3f}".rstrip("0").rstrip(".")


def _write_html(runs, path, title):
    escape = html.escape
    heading = title or ("METS-R run report" if len(runs) == 1 else f"Comparison of {len(runs)} METS-R runs")
    names = _short_names(runs)
    columns = [name for name in METRICS if any(row.get(name) is not None for run in runs for row in run.rows())]
    facts = [("Status", [run.status if run.complete else f"{run.status}, incomplete" if run.status == "completed" else run.status
                         for run in runs]),
             ("Scenario", [run.manifest.get("scenario") or run.manifest.get("name") for run in runs]),
             ("Map", [(run.manifest.get("map") or {}).get("name") for run in runs]),
             ("Seed", [run.manifest["seeds"].get("simulator") for run in runs]),
             ("Tick length", [f"{run.step_size:g} s" if run.step_size else None for run in runs]),
             ("Simulated time", [f"{_number(run.final.get('time_s'))} s" if run.final else None for run in runs]),
             ("Started", [run.manifest.get("created_at") for run in runs]),
             ("Simulator", [run.manifest["software"].get("simulator_image") for run in runs])]

    def table(rows, first):
        head = "".join(f'<th scope="col">{escape(name)}</th>' for name in names)
        body = "".join(f'<tr><th scope="row">{escape(label)}</th>' + "".join(
            f"<td>{escape('unknown' if value is None else str(value))}</td>" for value in values) + "</tr>"
            for label, values in rows)
        return f'<div class="wide"><table><thead><tr><th scope="col">{first}</th>{head}</tr></thead><tbody>{body}</tbody></table></div>'

    finals = [(f"{METRICS[name][0]} ({METRICS[name][1]})", [_number(run.final.get(name)) for run in runs]) for name in columns]
    different = [(name, ["not set" if value is None else value for value in values]) for name, values in differences(runs)]
    problems = [(name, run.problems()) for name, run in zip(names, runs)]
    warnings = "".join(f'<p class="status status-warning">{escape(name)}: {escape("; ".join(items))}</p>'
                       for name, items in problems if items)
    events = [[name, event.get("time_s"), event.get("kind"),
               ", ".join(f"{key}: {value}" for key, value in event.items() if key not in ("epoch", "tick", "time_s", "kind"))]
              for name, run in zip(names, runs) for event in run.events[-200:]]
    event_rows = "".join("<tr>" + "".join(f"<td>{escape(str(cell))}</td>" for cell in row) + "</tr>" for row in events)
    settings = "".join(
        f"<details><summary>Settings of {escape(name)}</summary><pre>{escape((run.path / 'config.json').read_text(encoding='utf-8'))}</pre></details>"
        for name, run in zip(names, runs) if (run.path / "config.json").is_file())
    charts = [{"title": METRICS[name][0], "unit": METRICS[name][1],
               "series": [{"name": label, "points": run.series(name)} for label, run in zip(names, runs)]}
              for name in columns]
    path.write_text(f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{escape(heading)}</title>
<style>{(_STATIC / "theme.css").read_text(encoding="utf-8")}
body {{ padding: 24px; }} main {{ max-width: 1200px; margin: auto; }} section {{ margin: 24px 0; }}
.charts {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 20px; }}
.chart {{ background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 12px; }}
.wide {{ overflow-x: auto; }} td {{ overflow-wrap: anywhere; min-width: 90px; }} pre {{ overflow-x: auto; }}
</style>
</head>
<body>
<main>
<h1>{escape(heading)}</h1>
<p>Written by metsr {escape(__version__)} on {datetime.datetime.now().astimezone().strftime("%Y-%m-%d %H:%M %Z")}. Times are seconds of simulation time.</p>
{warnings}
<section><h2>Runs</h2>{table(facts, "Setting")}</section>
{f"<section><h2>Settings that differ</h2>{table(different, 'Setting') if different else '<p>These runs have equal settings.</p>'}</section>" if len(runs) > 1 else ""}
<section><h2>Final values</h2>{table(finals, "Metric") if finals else "<p>No metrics were recorded. Launch with record=1.0 to sample them.</p>"}</section>
<section><h2>Over time</h2><div class="charts" id="charts"></div></section>
<section><h2>Events</h2>{f'<div class="wide"><table><thead><tr><th>Run</th><th>Time (s)</th><th>Event</th><th>Details</th></tr></thead><tbody>{event_rows}</tbody></table></div>' if events else "<p>No events were recorded.</p>"}</section>
<section><h2>Settings</h2>{settings or "<p>No settings were saved.</p>"}</section>
</main>
<script>{(_STATIC / "charts.js").read_text(encoding="utf-8")}</script>
<script type="application/json" id="data">{_embed(charts)}</script>
<script>
for (const {{series, ...options}} of JSON.parse(document.getElementById("data").textContent)) {{
  MetsrCharts.line(document.getElementById("charts"), options).update(series);
}}
</script>
</body>
</html>
""", encoding="utf-8")


def _short_names(runs):
    """Name runs by what differs between them, so that legends stay short."""
    if len(runs) == 1:
        return [runs[0].id]
    scenarios = [run.manifest.get("scenario") or run.manifest.get("name") or "run" for run in runs]
    seeds = [run.manifest["seeds"].get("simulator") for run in runs]
    names = [f"{scenario}, seed {seed}" for scenario, seed in zip(scenarios, seeds)]
    return names if len(set(names)) == len(names) else [run.id for run in runs]
