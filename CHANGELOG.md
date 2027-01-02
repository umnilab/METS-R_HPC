# Changelog

[Project README](README.md) · [Migration guide](docs/migration.md) · [How to update this log](docs/development.md#update-the-changelog)

## METS-R 2.0

METS-R 2.0 introduces the installable Python package `metsr 2.0`.
The [validation report](docs/validation.md) lists tested builds and
[unverified configurations](docs/validation.md#not-verified). See the
[compatibility guide](docs/compatibility.md#known-limits) for known limits
and the [roadmap](docs/metsr-package-roadmap.md#future-work) for deferred work.

### Added

- [Application demos](demo/README.md) run from the installed package as `python -m metsr.demo.<module>`.
  The wheel includes the launchers, dashboard assets, example configurations and Scenic runtime.
- [Package notebooks](tutorials/README.md#use-the-package-in-jupyter) and scripts cover
  recorded simulations, fleet and signal control, V2X, PPO training and custom environments.
- The [fundamental diagram tutorial](tutorials/README.md#compare-car-following-models)
  includes a one-lane circular network and measurements for five car-following models.
- [Python sessions](docs/api.md) start a simulator with Docker, Apptainer or Java using `metsr.launch`,
  or attach to one with `metsr.connect`. Both expose the client commands. A launched session owns
  its simulator and cleans it up even after a kernel restart.
- [Scenarios and experiments](docs/run-configuration.md) support seeded demand, traceable settings,
  saved configurations and Python export.
- [Recordings](docs/dashboard.md) preserve seeds, settings, simulator image digest, metrics, events
  and trajectories. Reopen them in another directory or export HTML, CSV and portable bundles.
- The offline [dashboard](docs/dashboard.md) can start, pause, step and reset simulations,
  show live traffic and metrics, and replay or compare recordings.
- [Custom maps](docs/maps.md) support GeoJSON, an initial view and checks against a SUMO network.
- [Gymnasium tasks](docs/reinforcement-learning.md) include `TaxiDispatch-v0`, `EVCharging-v0`,
  `TrafficSignal-v0`, `TaxiRebalancing-v0` and `ConnectedTrafficSignal-v0`. Compare policies on
  paired seeds, run simulators in parallel and train PPO with Stable-Baselines3.
- [V2X radios](docs/v2x.md) share one interface for the built-in model, Veins and Simu5G.
  Record which receivers heard each message and when.
- Kafka telemetry isolates each run. A broker outage is logged and the simulation continues by
  default. Use `on_failure="stop"` to stop the run on failure.
- [CARLA sessions](docs/carla.md) synchronize the simulators, record cameras and show them in the dashboard.
- The `metsr` command checks installations, lists scenarios and tasks, manages maps and datasets,
  runs and replays experiments, exports reports, and trains and evaluates policies.

### Changed

- The package, original clients and training container default to the
  [published Java 25 simulator image](docs/installation.md#choose-a-simulator-image).
- Taxis pick up riders at road entrances and report dead-end recovery time.
  Buses serve intermediate stops at road entrances.
  Learning tasks count requests marked `notServable` separately from abandoned requests.
- The [CARLA maps](docs/maps.md#bundled-maps) are Town01 through Town07, Town10 and Town12.
  The legacy co-simulation demo and live visualization tutorial default to Town05.
- The original `METSRClient` notebooks moved to [tutorials/client_commands/](tutorials/client_commands/).
  The notebooks at their former paths now use `import metsr`.
- Shared code moved into `src/metsr`. Existing imports from `clients`, `models` and `utils`
  still work in a checkout. See [migration](docs/migration.md) for the new paths.
- Configuration errors now raise `ConfigurationError`. Update scripts that caught `SystemExit`.
- The [Scenic dashboard](demo/scenic_dashboard/README.md) can optionally save a trial as a METS-R run.

### Fixed

- Java 25 simulator launches with Flight Recorder enabled ignore the legacy Java 8 unlock flag.
- `totals()`, recordings and reports count waiting requests from the current taxi and bus queues,
  including changes since the last zone refresh.
- `start_viz` honors an explicit origin of `(0, 0)`. Omit both coordinates to use the run's origin.
- Docker Compose waits for ZooKeeper to become ready before starting Kafka.
- The core installation check now exercises the wheel outside the checkout.
- Vector environments reject a batch with the wrong action count before any worker advances.
- A failed environment startup releases the simulator so the next reset can retry.
- Episode durations are measured from reset. Use positive durations in whole simulator ticks
  and make `horizon_seconds` a multiple of `decision_seconds`. Invalid values fail before launch.
- Connected signal coverage uses the current tick and counts only senders still in range.
