# Python package reference

[Project README](../README.md) · [Runnable tutorials](../tutorials/README.md)

`import metsr` is quick and has no side effects: it opens no connection, starts no process and loads no optional package.
Every name below is available from it. `help(metsr.launch)` shows the details of a call.

## Objects

| Name | What it does | Holds live resources |
| --- | --- | --- |
| `launch(config, ...)` | Starts a simulator and returns a `Simulation` | Process or container, port, connection, run directory |
| `connect(host, port)` | Returns a `Simulation` on a simulator that someone else started | Connection only |
| `Simulation` | Clock, state, commands and schedule of one run | See above |
| `Experiment` | A run that can be saved, loaded and repeated | None until `run()` |
| `Scenario`, `Map`, `Task`, `Policy` | Descriptions with `list_…`, `get_…` and `register_…` functions | None |
| `RunConfig`, `resolve_config(source)` | All settings of a run and where each value comes from | None |
| `Dashboard(...)` | The [web page](dashboard.md) | Local server and every run that it started |
| `V2X(...)`, `Telemetry(...)` | [Radio and Kafka](v2x.md) for one `Simulation` | Belong to the session once it runs |
| `make(task, scenario)` | One [Gymnasium environment](reinforcement-learning.md) | One simulator, from the first `reset` to `close` |
| `make_vec_env(task, n_envs)` | A Stable-Baselines3 vector environment | `n_envs` processes with one simulator each |
| `evaluate(policy, task)`, `benchmark(policies, task)` | Play equal episodes and return `Results` | None afterwards |
| `training.train(task, total_steps=…)` | Trains and returns the run directory | None afterwards |
| `load_run(path)`, `list_runs(folder)`, `save_report(runs, file)` | Read and [export](dashboard.md#share-results) recorded runs | None |
| `check_installation()` | Tells which features can run here | None |

Objects with live resources are context managers. Leaving the `with` block releases exactly what they own, also after an
error. `close()` does the same and can be called twice.

```python
import metsr

with metsr.launch("town05", seed=42) as session:
    session.tick(10)               # exactly ten ticks
    session.advance_seconds(1)     # ten more at 0.1 s per tick
    print(session.current_tick, session.time, session.resources())
```

**Ctrl+C** first lets the current request finish, so in a notebook you can go on with the same session. A second one does not
wait, and the session has to be closed. `run.json` calls a run that ends this way `interrupted`.

If Python crashes or you restart the kernel of a notebook, a helper process stops the simulator. `metsr.load_run(folder)` still reads
what was written until then, and `problems()` says that the run was never closed.

## Simulation

| Call | Effect |
| --- | --- |
| `tick(n)`, `advance_seconds(s)` | Advance. The session is the only one that moves the clock. |
| `snapshot()` | All vehicles at this tick. Calls on the same tick share one query. An empty fleet is an empty snapshot, and a query that fails raises. |
| `totals()`, `stats()` | Traffic totals, and the number and duration of requests |
| `schedule.every(callback, seconds=…)` | Runs `callback(tick)` on the clock. Intervals must be whole numbers of ticks. |
| `reset()` | Back to tick zero. The simulator keeps running if it can. |
| `reset(seed=…)`, `reset(setting=…)` | Starts a new simulator. The old one stops only after the new one works. |
| `save(name)`, `load(name)` | Stores and restores the state of the simulator |
| `on_reset(callback)`, `on_event(callback)`, `log(kind, …)` | Hear about resets and events, and write your own |
| `client` and every query and control method | The full [client API](client.md), for example `session.query_vehicle(3)` |

`totals()["waiting_requests"]` counts pending taxi and bus requests across all zones.
Each party counts once regardless of size. Recordings and reports use the queue at each sample.
For one zone, use `len(session.query_pending_requests(zoneID=zone)["data"])`.
The `taxiDemand` and `busDemand` fields in `query_zone()` update only at zone refreshes.

Work that is due on the same tick runs in this order: traffic, radio, metrics, recording, decision, display. `every` also
runs at tick zero with `at_start=True` and at the end of a run with `at_end=True`. A run that ends between two intervals has no
extra sample unless you ask for it.

A reset, `load` or reconnection starts a new **epoch**. Snapshots, radio packets and dashboard commands of the old one are no longer valid,
and the package refuses or ignores them.

## Units

| Quantity | Unit |
| --- | --- |
| Time | Simulated seconds in names with `_s` and `seconds`, ticks in names with `tick`. Timeouts are seconds of real time. |
| Distance, speed | m, m/s |
| Energy, power | kWh, kW |
| Positions in snapshots, recordings and maps | WGS84 `[longitude, latitude]` in degrees |
| Positions for radio and co-simulation | Meters of the SUMO network (`snapshot("network")`) |
| Heading | Degrees clockwise from north |

A vehicle is identified by its number **and** whether it is private, because a taxi and a private car can have the same number.

## Errors

Every error of the package is a `metsr.MetsrError` and also a matching built-in error.

| Error | Built-in | Meaning |
| --- | --- | --- |
| `ConfigurationError`, `IncompatibleTaskError`, `ScheduleError` | `ValueError` | Wrong settings. Raised before a simulator starts. |
| `MapError`, `DatasetError` | `ValueError`, `RuntimeError` | A map or download cannot be used |
| `LaunchError` | `RuntimeError` | The simulator did not start. Nothing is left running. |
| `SimulationError`, `SimulationTimeout` | `RuntimeError`, `TimeoutError` | A request failed or had no answer in time |
| `IncompleteSnapshotError` | `RuntimeError` | Only part of the vehicles were returned |
| `SessionClosedError`, `CommandRejectedError` | `RuntimeError` | The run is over, or a command does not belong to it |
| `V2XError`, `TelemetryError`, `CoSimulationError` | `RuntimeError` | A radio, broker or other simulator is missing, does not fit or failed |
| `WorkerError` | `RuntimeError` | One simulator of many failed. `worker` has its number. |
| `RecordingError` | `RuntimeError` | A recording is damaged or has another version |
| `MissingDependencyError` | `ImportError` | An optional package is missing. The message has the command to install it. |

The names are in `metsr.errors`.

## What may change

The names on this page, `run.json` (format 1), `map.json` (format 1), exported experiments and task IDs are the public interface. A task
that changes its observations, actions or default reward gets a new version, such as `TaxiDispatch-v1`. Modules and
names that start with an underscore can change at any time. The [changelog](../CHANGELOG.md)
records changes to the public interface.
