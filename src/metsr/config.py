"""Resolve run settings from defaults, inherited JSON files and explicit overrides.

Later layers win: packaged defaults, parent files, the file itself, overrides.
"""

from dataclasses import dataclass, field, replace
import difflib
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import shutil
from types import SimpleNamespace

from . import resources
from .errors import ConfigurationError
from .utils.configuration import _read_property_values, config_layers
from .utils.simulation_setup import _PROPERTY_OPTION_ALIASES

DEFAULT_SETTINGS = "run_interactive_Template.json"

# Accepted name -> name used in run configurations.
ALIASES = {
    "demand_factor": "rh_demand_factor",
    "step_size": "sim_step_size",
    "simulation_step_size": "sim_step_size",
    "num_taxis": "num_etaxi",
    "num_buses": "num_ebus",
    "image": "docker_image",
    "java_options": "jvm_options",
    **{key.lower(): names[0] for key, names in _PROPERTY_OPTION_ALIASES.items()
       if key.lower() != names[0]},
}

# Base paths without an extension stand for a shapefile and its CSV.
_PAIRED_INPUTS = {"zone_file": ("zones_shapefile", "zones_csv"),
                  "charging_station_file": ("charger_shapefile", "charger_csv")}

# Settings read by the launcher and clients rather than by Data.properties.
_LAUNCH_SETTINGS = {
    "name", "template", "num_simulations", "random_seeds", "metsr_port", "metsr_host", "thin_run",
    "v2x", "verbose", "zone_file", "charging_station_file", "jvm_options", "jvm_extra_options",
    "docker_image", "docker_cpus", "docker_memory", "docker_cpuset_cpus", "docker_args",
    "docker_cli_args", "docker_executable", "docker_network", "docker_pull", "container_cpus",
    "container_memory", "java_executable", "simulator_jar", "carla_dir", "appcontainer_image",
    "appcontainer_args", "appcontainer_executable", "enable_jfr", "jfr_options",
    "kafka_bootstrap_servers", "kafka_topics", "websocket_max_size", "startup_ready_timeout",
    "facilities", "map", "traffic", "experiment",
}
# Where a run happens, as opposed to what it simulates.
_PLACEMENT_SETTINGS = {
    "name", "metsr_port", "metsr_host", "verbose", "docker_cpus", "docker_memory", "docker_args",
    "docker_cli_args", "docker_executable", "docker_network", "docker_pull", "docker_cpuset_cpus",
    "container_cpus", "container_memory", "jvm_options", "jvm_extra_options", "java_path", "sim_dir",
    "repast_plugin_dir", "carla_dir", "thin_run", "experiment", "map", "v2x", "kafka_bootstrap_servers", "kafka_topics",
}
_COPY_LIMIT_BYTES = 64 * 1024 * 1024


def _template_values():
    return _read_property_values(resources.data_root() / "Data.properties.Template")


def known_settings():
    """Return the settings accepted by ``launch`` and run configurations."""
    properties = {key.lower() for key in _template_values()}
    return (properties - set(ALIASES)) | set(ALIASES.values()) | _LAUNCH_SETTINGS


def _canonical(fields, where):
    """Rename aliases and reject two names that set one value differently."""
    result, used = {}, {}
    for name, value in fields.items():
        if name == "seed":
            target, value = "random_seeds", None if value is None else [int(value)]
        elif name in ("port", "ports"):
            target, value = "metsr_port", [value] if isinstance(value, int) else value
        else:
            target = ALIASES.get(name, name)
        if target in result and result[target] != value:
            raise ConfigurationError(
                f"{where}: {used[target]!r} and {name!r} set the same option to different "
                f"values ({result[target]!r} and {value!r}). Keep one of them."
            )
        result[target], used[target] = value, name
    return result


@dataclass(frozen=True)
class RunConfig:
    """Effective settings for one simulation, with the origin of each value."""

    settings: dict
    origins: dict = field(default_factory=dict)
    data_root: Path = None
    base_dir: Path = None
    scenario: str = None

    def __getitem__(self, name):
        return self.settings[ALIASES.get(name, name)]

    def get(self, name, default=None):
        """Return a setting under any of its names, or ``default`` if it is missing or None."""
        value = self.settings.get(ALIASES.get(name, name))
        return default if value is None else value

    @property
    def seed(self):
        """Seed of the simulator."""
        return self.settings["random_seeds"][0]

    @property
    def step_size(self):
        """Simulated seconds per tick."""
        return float(self.settings["sim_step_size"])

    def updated(self, **overrides):
        """Return a copy with overrides applied last."""
        return _apply_overrides(self, overrides)

    def fingerprint(self):
        """Hash what is simulated, ignoring names, ports, resources and file locations."""
        effective = {key: value for key, value in self.settings.items()
                     if key not in _PLACEMENT_SETTINGS and value is not None}
        for name, path in self.input_files().items():
            effective[name] = path.name
        text = json.dumps(effective, sort_keys=True, default=str)
        return hashlib.sha256(text.encode()).hexdigest()

    def save(self, path):
        """Write settings that ``launch`` and the original loader both read."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        settings = {key: value for key, value in self.settings.items() if key != "metsr_port"}
        path.write_text(json.dumps(settings, indent=2, default=str) + "\n", encoding="utf-8")
        return path

    # Input files
    # -----------

    def resolve_path(self, value, name="path"):
        """Find an input relative to the data root, the configuration file or bundled data."""
        text = str(value).replace("\\", "/")
        if Path(text).is_absolute():
            candidates = [Path(text)]
        else:
            inside_data = text[5:] if text.startswith("data/") else text
            candidates = [Path(self.data_root) / inside_data] if self.data_root else []
            if self.base_dir:
                candidates += [folder / text for folder in (self.base_dir, *self.base_dir.parents)]
            candidates.append(resources.data_root() / inside_data)
            datasets = resources.user_dir() / "datasets"
            if datasets.is_dir():
                candidates += [folder / inside_data for folder in sorted(datasets.iterdir())]
        for candidate in candidates:
            if candidate.is_file():
                return candidate.resolve()
        tried = "\n  ".join(str(path) for path in dict.fromkeys(candidates))
        raise ConfigurationError(f"{name}: cannot find {value!r}. Looked in:\n  {tried}")

    def input_files(self):
        """Map each file property to the host file it will use."""
        files = {}
        paired = {}
        for name, properties in _PAIRED_INPUTS.items():
            base = self.settings.get(name)
            if base:
                stem = re.sub(r"\.(shp|csv)$", "", str(base), flags=re.I)
                paired.update(zip(properties, (stem + ".shp", stem + ".csv")))
        for key, default in _template_values().items():
            prop = key.lower()
            if not default.startswith("data/") and prop not in ("network_file", "lane_access_file"):
                continue
            if prop.startswith(("roads_", "lanes_")):
                continue  # Shapefile roads apply only without a SUMO network.
            value = self.settings.get(prop) or paired.get(prop) or self.settings.get(ALIASES.get(prop, prop)) or default
            if value:
                files[prop] = self.resolve_path(value, ALIASES.get(prop, prop))
        return files

    def validate(self):
        """Raise ConfigurationError for values that cannot start a simulation."""
        settings = self.settings
        seeds = settings.get("random_seeds")
        if not isinstance(seeds, list) or len(seeds) != 1 or settings.get("num_simulations", 1) != 1:
            raise ConfigurationError(
                f"launch() starts one simulation, but this configuration lists {seeds!r}. "
                "Pass seed= to choose one, or use metsr.make_vec_env for several."
            )
        if isinstance(seeds[0], bool) or not isinstance(seeds[0], int):
            raise ConfigurationError(f"The seed must be an integer, got {seeds[0]!r}")
        step = settings.get("sim_step_size")
        if isinstance(step, bool) or not isinstance(step, (int, float)) or not 0 < step <= 10:
            raise ConfigurationError(f"sim_step_size must be between 0 and 10 seconds, got {step!r}")
        if not settings.get("network_file"):
            raise ConfigurationError("This configuration has no network_file. A preview-only map cannot start traffic.")
        facilities, files = settings.get("facilities") or {}, self.input_files()
        _check_facilities(facilities)
        if settings.get("traffic"):
            from .traffic import check_traffic
            check_traffic(settings["traffic"], zones=len(facilities.get("zones") or ()) > 1 or "Empty" not in files["zones_csv"].parts)
        return self

    def launch_options(self, run_dir, backend="docker"):
        """Stage inputs for ``run_dir`` and return options for the launcher.

        Containers mount the folder tree of the road network read-only, and a
        local Java process reads it in place. Files from other folders are
        copied into ``run_dir/inputs``, where each setting has its own folder.
        """
        run_dir = Path(run_dir)
        files = self.input_files()
        network = files["network_file"]
        root = next((folder for folder in (self.data_root, resources.data_root()) if folder
                     and network.is_relative_to(Path(folder).resolve())), None)
        if root is None:
            # A data tree keeps networks at <root>/<place>/facility/road. Anything else is one folder.
            standard = network.parent.parts[-2:] == ("facility", "road") and len(network.parents) > 4
            root = network.parents[3 if standard else 0]
        root = Path(root).resolve()
        options = SimpleNamespace(**self.settings)
        for name, path in files.items():
            if path.is_relative_to(root):
                value = "data/" + path.relative_to(root).as_posix()
            else:
                value = f"inputs/{name}/{_stage(path, run_dir / 'inputs' / name, name)}"
            setattr(options, name, value)
        if getattr(options, "rh_demand_sharable", None) is None:
            # The launcher turns sharing on when it sees these files. Here every
            # input is spelled out, so say whether the user chose them.
            options.rh_demand_sharable = any(self.settings.get(name) for name in (
                "rh_share_file", "rh_wait_file"))
        options.zone_file = options.charging_station_file = None
        options.thin_run = True
        options.thin_run_data_source = str(root)
        if backend == "java":
            options.thin_run_data_target = root.as_posix()
        options.template_dir = str(resources.data_root())
        options.run_dirs = [str(run_dir)]
        options.num_simulations = 1
        return options


def _check_facilities(facilities):
    kinds = ("zones", "charging_stations")
    if not isinstance(facilities, dict) or set(facilities) - set(kinds):
        raise ConfigurationError(f"facilities must be a mapping with {' and '.join(kinds)}, got {facilities!r}")
    for kind, places in facilities.items():
        for place in places or ():
            if not isinstance(place, dict) or not {"x", "y"} <= set(place):
                raise ConfigurationError(f"facilities: everything in {kind} needs x and y, got {place!r}")


def _stage(path, folder, name):
    """Copy a file and its shapefile siblings, returning the file name used."""
    folder.mkdir(parents=True, exist_ok=True)
    siblings = [path.with_suffix(ext) for ext in (".shp", ".shx", ".dbf", ".prj", ".cpg")] if path.suffix == ".shp" else [path]
    for source in filter(Path.is_file, siblings):
        if source.stat().st_size > _COPY_LIMIT_BYTES:
            raise ConfigurationError(
                f"{name}: {source} is too large to copy into the run. Put it under the same data root as the network."
            )
        shutil.copyfile(source, folder / source.name)
    return path.name


def _apply_overrides(config, overrides):
    fields = _canonical({key: value for key, value in overrides.items() if value is not None}, "overrides")
    allowed = known_settings() | set(config.settings)
    for name in fields:
        if name not in allowed:
            close = difflib.get_close_matches(name, sorted(allowed | set(ALIASES)), n=3)
            hint = f" Did you mean {', '.join(close)}?" if close else ""
            raise ConfigurationError(f"Unknown setting {name!r}.{hint}")
    if "random_seeds" in fields and "num_simulations" not in fields:
        fields["num_simulations"] = len(fields["random_seeds"])
    if "network_file" in fields and "map" not in fields and config.settings.get("map"):
        fields["map"] = None  # The map of the old network would show the wrong roads.
    return replace(config, settings={**config.settings, **fields},
                   origins={**config.origins, **{name: "override" for name in fields}})


def resolve_config(source=None, *, overrides=None, data_root=None):
    """Combine defaults, a scenario name, JSON file or mapping, and overrides."""
    from .scenarios import Scenario, get_scenario
    if isinstance(source, RunConfig):
        config = source if data_root is None else replace(source, data_root=Path(data_root))
        return _apply_overrides(config, overrides or {})
    scenario = source if isinstance(source, Scenario) else None
    if scenario is None and isinstance(source, (str, os.PathLike)) and not str(source).lower().endswith(".json"):
        scenario = get_scenario(os.fspath(source))
    layers = [(str(resources.config_dir() / DEFAULT_SETTINGS), fields)
              for _, fields in config_layers(resources.config_dir() / DEFAULT_SETTINGS)]
    base_dir = None
    if scenario is not None:
        if scenario.config:
            path = Path(scenario.base_dir or resources.config_dir()) / scenario.config
            layers += config_layers(path)
            base_dir = path.resolve().parent
        elif scenario.base_dir:
            base_dir = Path(scenario.base_dir).resolve()
        layers.append((f"scenario {scenario.name}", {"map": scenario.map, **scenario.settings}))
    elif isinstance(source, dict):
        layers.append(("mapping", dict(source)))
    elif source is not None:
        path = Path(source)
        if not path.is_file():
            raise ConfigurationError(f"Run configuration not found: {path.resolve()}")
        layers += config_layers(path)
        base_dir = path.resolve().parent
    settings, origins = {}, {}
    for where, fields in layers:
        for name, value in _canonical(fields, where).items():
            settings[name], origins[name] = value, where
    settings.pop("experiment", None)  # How to run it, which metsr.Experiment reads from the file.
    # Telemetry needs a broker, so it starts only on request.
    if origins.get("v2x") in (None, layers[0][0]):
        settings["v2x"], origins["v2x"] = False, "package default"
    config = RunConfig(settings, origins, Path(data_root).resolve() if data_root else None, base_dir,
                       scenario.name if scenario else None)
    return _apply_overrides(config, overrides or {})


def build_part(kind, value):
    """Return a part of a run from an object, its options, or its first argument, such as the name of a radio."""
    if isinstance(value, kind):
        return value
    if isinstance(value, str):
        return kind(value)
    if not isinstance(value, dict):
        raise ConfigurationError(f"Expected a metsr.{kind.__name__} or its options, got {value!r}")
    known = list(inspect.signature(kind).parameters)
    unknown = [name for name in value if name not in known]
    if unknown:
        raise ConfigurationError(f"{kind.__name__} has no option {', '.join(map(repr, unknown))}. It has {', '.join(known)}.")
    return kind(**value)
