"""Named starting points for simulations: a map, its input files and what it supports."""

from dataclasses import dataclass, field, replace
import difflib
from pathlib import Path

from . import resources
from .errors import ConfigurationError


@dataclass(frozen=True)
class Scenario:
    """Inputs for a run. Tasks decide what a controller does with them.

    ``config`` names a JSON file in the bundled configuration folder, or under
    ``base_dir``. ``settings`` override that file. ``features`` lists what the
    inputs contain, for example ``signals`` or ``charging_stations``.
    """

    name: str
    description: str
    config: str = None
    settings: dict = field(default_factory=dict)
    map: str = None
    features: tuple = ("private_trips",)
    dataset: str = None
    base_dir: str = None

    def available(self):
        """Return True when the scenario's network is on this machine."""
        return self.missing() is None

    def missing(self):
        """Explain what is missing, or return None."""
        from .config import resolve_config
        try:
            resolve_config(self).input_files()
        except ConfigurationError as exc:
            hint = f" Download it with: metsr datasets download {self.dataset}" if self.dataset else ""
            return str(exc).splitlines()[0] + hint
        return None

    def describe(self):
        """Return a JSON-friendly summary for listings and the dashboard."""
        missing = self.missing()
        return {"name": self.name, "description": self.description, "map": self.map,
                "features": list(self.features), "dataset": self.dataset,
                "available": missing is None, "missing": missing}


# The serial garbage collector suits these small networks. The default one starts a thread
# per core in every simulator, which slows down parallel environments.
_LIGHT = {"jvm_options": "-Xss8M -Xms256M -Xmx1G -XX:+UseSerialGC", "n_threads": 1, "n_partition": 1,
          "enable_metrics_display": False, "enable_aggregate_write": False,
          "enable_trajectory_binary_write": False, "debug_network": False}
_GRID = "data/Synthetic/Grid4x4/facility/road/Grid4x4.net.xml"
_ZONES = [{"name": name, "x": x, "y": y, "capacity": 40}
          for name, x, y in (("southwest", -225, -225), ("southeast", 225, -225),
                             ("northwest", -225, 225), ("northeast", 225, 225))]


def _carla(name, config, map_name, dataset):
    return Scenario(name, f"{map_name} road network from the CARLA maps, without zones or demand",
                    config, {"jvm_options": "-Xss8M -Xms256M -Xmx2G"}, map_name,
                    ("signals", "private_trips", "carla"), dataset)


_BUILTIN = (
    Scenario("four-zone", "16 junctions, four zones and no demand. Starts in about four seconds.",
             settings={**_LIGHT, "name": "FourZone", "network_file": _GRID, "sim_step_size": 0.2,
                       "facilities": {"zones": _ZONES}},
             map="Grid4x4", features=("zones", "private_trips", "ride_hailing")),
    Scenario("four-zone-charging",
             "The four-zone grid with charging stations in the southwest and northeast corners",
             settings={**_LIGHT, "name": "FourZoneCharging", "network_file": _GRID, "sim_step_size": 0.2,
                       "facilities": {"zones": _ZONES, "charging_stations": [
                           {"x": -450, "y": -450, "l2": 2, "dcfc": 1, "bus": 1},
                           {"x": 450, "y": 450, "l2": 2, "dcfc": 1, "bus": 1}]}},
             map="Grid4x4", features=("zones", "private_trips", "ride_hailing", "charging_stations")),
    Scenario("intersection", "One signalized junction with four 400 m approaches and protected turns",
             settings={**_LIGHT, "name": "Intersection", "sim_step_size": 0.2,
                       "network_file": "data/Synthetic/Intersection/facility/road/Intersection.net.xml"},
             map="Intersection", features=("signals", "private_trips")),
    _carla("town05", "run_cosim_CARLAT5.json", "Town05", None),
    *(_carla(f"town{number:02d}", f"run_cosim_CARLAT{number}.json", f"Town{number:02d}", "carla-towns")
      for number in (1, 2, 3, 4, 6, 7, 10)),
    _carla("town12", "run_cosim_CARLAT12.json", "Town12", "carla-town12"),
    Scenario("nyc", "New York City taxis, buses and ride-hailing requests from April 25, 2019",
             "run_interactive_NYC.json", map=None, dataset="nyc",
             features=("zones", "private_trips", "ride_hailing", "charging_stations", "buses", "signals")),
    Scenario("nyc-rl", "The New York City network with zones and chargers. Fleet, demand and all "
             "three controllers are left to your code.", "run_interactive_NYC_RL.json", dataset="nyc",
             features=("zones", "private_trips", "ride_hailing", "charging_stations", "buses", "signals")),
)
_registry = {scenario.name: scenario for scenario in _BUILTIN}


def list_scenarios(available_only=False):
    """Return the registered scenarios in registration order."""
    return [item for item in _registry.values() if not available_only or item.available()]


def get_scenario(name):
    """Return a scenario by name, ignoring case. The name of a registered map with a SUMO network works too."""
    if isinstance(name, Scenario):
        return name
    if str(name).lower() in _registry:
        return _registry[str(name).lower()]
    from . import maps
    try:
        item = maps.get_map(name)
    except maps.MapError:
        close = difflib.get_close_matches(str(name).lower(), _registry, n=3)
        hint = f" Did you mean {', '.join(close)}?" if close else f" Available: {', '.join(_registry)}"
        raise ConfigurationError(f"Unknown scenario {name!r}.{hint}") from None
    return item.scenario()


def register_scenario(scenario, replace_existing=False):
    """Add a scenario for this Python process."""
    if not isinstance(scenario, Scenario):
        raise TypeError("register_scenario expects a metsr.Scenario")
    key = scenario.name.lower()
    if key in _registry and not replace_existing:
        raise ConfigurationError(f"Scenario {scenario.name!r} already exists. Pass replace_existing=True to change it.")
    if scenario.config:
        path = Path(scenario.base_dir or resources.config_dir()) / scenario.config
        if not path.is_file():
            raise ConfigurationError(f"Scenario {scenario.name!r}: configuration not found: {path}")
    _registry[key] = replace(scenario, name=scenario.name)
    return scenario
