# Develop and test METS-R HPC

[Project README](../README.md) · [Tutorials](../tutorials/README.md) · [Roadmap](metsr-package-roadmap.md) · [Validation](validation.md)

Install the [client and notebook dependencies](installation.md), then work
from the HPC repository root. The Python tests use the standard library's
`unittest` runner. Most use offline fixtures and fake simulators, so you can
check client behavior before launching a container.

```bash
python -m pip install -e ".[full]" -r requirements.txt
```

## Find the implementation

Shared code lives in the `metsr` package under `src/metsr`. The files with the same names in `clients/`, `models/` and `utils/`
only forward to it, so that [old imports](migration.md) keep working. Change the file in `src/metsr`.

| Location in `src/metsr` | Responsibility |
| --- | --- |
| `simulation.py`, `scheduler.py`, `live.py` | A session: launch, clock, order of work on a tick, reset, ownership and cleanup |
| `config.py`, `scenarios.py`, `experiments.py`, `traffic.py` | Settings and where they come from, named scenarios, saved experiments, random demand |
| `maps.py`, `projection.py`, `map_preview.py`, `datasets.py` | Map packages, alignment, the map server and downloads |
| `recording.py`, `reports.py`, `plots.py` | Run folders, replays, comparisons and exports |
| `dashboard/` | Web page, its server and the state it shows. `static/viewer` is [built separately](../viewer/README.md). |
| `v2x.py`, `telemetry.py` | Radio and Kafka |
| `tasks.py`, `envs/`, `policies.py`, `evaluation.py`, `vector.py`, `workers.py`, `training.py` | Learning tasks, rules, benchmarks, parallel simulators and training |
| `cosim.py`, `carla.py`, `video.py`, `panels.py` | Co-simulation, cameras and extra dashboard panels |
| `cli.py`, `installation.py`, `errors.py`, `resources.py` | Command line, feature check, errors and bundled files |
| `clients/METSRClient.py` | Connection, readiness, retries, profiling, API discovery, reset and restart decisions |
| `models/query_APIs` and `models/control_APIs` | Simulator commands grouped by topic |
| `utils/primitives.py` and `utils/configuration.py` | Value conversion, socket probes, path handling and configuration loading |
| `utils/simulation_setup.py` and `utils/simulation_commands.py` | Properties, run directories, JVM arguments and resource limits |
| `utils/simulation_launch.py` and `utils/simulation_handles.py` | Java, Docker and Apptainer launch, timing and cleanup |
| `utils/simulation_diagnostics.py` | Fatal log excerpts and startup timings |
| `utils/visualization` | Live frame queries, binary encoding, file servers, discovery and cleanup |
| `utils/dashboard` | [Reusable dashboard components and profiling](../utils/dashboard/README.md) for application dashboards |

| Location in the checkout | Responsibility |
| --- | --- |
| [src/metsr/utils/util.py](https://github.com/umnilab/METS-R_HPC/blob/master/src/metsr/utils/util.py) | Notebook imports, Kafka workflow and viewer URLs |
| [scenic_integration](https://github.com/umnilab/METS-R_HPC/tree/master/scenic_integration) | Shared Scenic runtime and simulator adapters |
| [demo/scenic_dashboard](../demo/scenic_dashboard/README.md) | Application assets, support modules and orchestration |

## Add a client command

1. Choose the corresponding query or control topic. Place the public method
   in the appropriate mixin. Keep the workflow in the method and extract
   helpers for logic shared by several operations.
2. Describe inputs, units, return values and failures in the docstring.
   Check the entry with `METSRClient.list_apis()` as shown in the
   [client guide](client.md). The public signature and docstring also
   supply the generated API reference.
3. Add a test for the request payload, expected response and error cases.
   Update the relevant guide and any notebook that calls the changed API.

Implementation modules import helpers from their owning modules. For
example, the properties helper lives in `metsr.utils.simulation_setup` and the
binary frame encoder in `metsr.utils.visualization.protocol`. `metsr.utils.util` exposes
convenient imports for scripts. The client manages visualization state
during initialization, restart and close. Keep application-specific imports
in `demo/` so shared modules work independently of dashboard launchers.

Rules for the package:

- `import metsr` loads no optional package, opens no connection and starts nothing.
- One session moves the clock. Everything else asks `schedule.every` for a turn.
- Whoever starts a process stops it, also after an error, and never stops anything else.
- What a policy sees must not contain what it could not know. Put the truth into `info`.
- Raise an error from `errors.py` that says what to do. Never fall back to another backend, map or image.
- A new experiment format or map format gets a new number, and the old one stays readable or is refused with a message.

## Run targeted tests

Run the suite for the component you changed. Explicit discovery paths
avoid overlooking tests in nested folders.

```bash
# The metsr package. Browser tests need Chrome, Chromium or Edge.
python -m unittest discover -s src/metsr/tests -t src

# Client lifecycle and communication
python -m unittest discover -s clients/tests -v

# Query and control API requests and responses
python -m unittest discover -s models/tests -v

# Configuration, launch, visualization and shared dashboard components
python -m unittest discover -s utils/tests -v
python -m unittest discover -s utils/dashboard/tests -v

# Scenic controllers, runtime and dashboard
python -m unittest discover -s configs/scenic_config/tests -v
python demo/test_installed_demos.py -v
python -m unittest discover -s demo/scenic_dashboard/tests -v

# Radio bridge script generation and launch arguments
python -m unittest discover -s omnetpp_bridge/tests -v
```

You can also select one file, method or group of test names.

```bash
python -m unittest discover -s clients/tests -p "test_client_lifecycle.py" -v
python -m unittest -v clients.tests.test_client_lifecycle.ClientLifecycleTests.test_constructor_waits_for_ready_before_registration
python -m unittest discover -s clients/tests -k restart -v -f
```

Check the test count and skipped cases. `-v` shows why a test was skipped
and `-f` stops at the first failure. If the count is zero, check the working
directory, discovery path and filename filter.

The radio bridge checks require Bash. Some Scenic checks require map assets,
the CARLA Python API, the [Scenic fork](../configs/scenic_config/scenarios/README.md),
PyTorch or a PCLA checkout specified by `PCLA_HOME`.

## Check a real simulator

Run `python tutorials/quickstart.py` after changing the package entry points.
Check the [expected output and replay](../tutorials/README.md#record-and-replay-traffic).
After changing the launcher or connection code, also run `python tutorials/first_run.py`
to check that the original client advances by ten ticks.
For release verification, also exercise the changed commands against the
target image and record its digest alongside the HPC commit.

The live tests of the package start real simulators when `METSR_LIVE_TESTS=1` is set. Without it they are skipped, and their feature
counts as unchecked.

| Test module in `metsr.tests` | Also needs |
| --- | --- |
| `test_live_session`, `test_live_tasks` | Nothing |
| `test_live_dashboard`, `test_live_training` | A browser. FFmpeg for camera videos. |
| `test_live_journeys` | A browser. Whole workflows from one end to the other: core, messages, training, a combined run and interruptions. |
| `test_live_telemetry` | Docker for private brokers |
| `test_live_connected` | Nothing for the built-in radio, a bridge for the rest |
| `test_live_radio` | `METSR_BRIDGE_DIR` with a [built radio bridge](v2x.md#run-a-radio) |
| `test_live_carla` | `METSR_CARLA=host:port` with a running CARLA 0.9.15 server |

```bash
METSR_LIVE_TESTS=1 python -m unittest metsr.tests.test_live_session metsr.tests.test_live_tasks
```

They start the simulator with Docker. `METSR_DOCKER_IMAGE` selects another image. `METSR_TEST_BACKEND=apptainer`, or
`METSR_TEST_BACKEND=java` with `METSR_SIMULATOR_JAR`, run the session, task and training tests without Docker. These two need `psutil`.

To reproduce the stored five-minute run in `test_live_session.ReferenceTest`,
[build the reference image](installation.md#build-the-local-simulator) and set
`METSR_DOCKER_IMAGE=metsr-sim:e1cd514` and `METSR_DOCKER_PULL=never`.
The final counts, metrics, field names, packet order and recorded positions
must match [reference.json](../src/metsr/tests/fixtures/reference.json)
exactly on every platform. Only measured computing times may differ.

`python -m metsr.tests.speed session workers` measures time and memory.
Compare the result with the [budgets](compatibility.md#time-and-memory) while nothing else runs on the computer. `speed prolonged` resets one
session twelve times and shows whether memory, handles or the clock drift.

## Continuous integration

[tests.yml](../.github/workflows/tests.yml) runs for every pull request and every push to `master`:

| Job | Checks |
| --- | --- |
| Build | Wheel and source distribution, and that they hold everything needed and nothing private |
| Offline tests | Core installation outside the checkout, all extras, and the package tests with a browser on Linux and Windows with Python 3.10 and 3.12 |
| Original tests | Client, query, control, launch and radio bridge tests |
| Live tests | Real simulators with Docker, Kafka and the built-in radio. Only after a push to `master` or by hand. |

GitHub's machines have no OMNeT++, CARLA, Scenic, licensed schemas or cluster. Run those checks on your own computer before a release and add the result to
the [validation report](validation.md).

## Update the changelog

Keep user-facing history in [CHANGELOG.md](../CHANGELOG.md), newest release first.
For each change, add one bullet under the heading for the target version, such as `## METS-R X.Y`.
Use `Added`, `Changed`, `Deprecated`, `Removed` or `Fixed` as needed. Describe the
effect on users and link to [migration instructions](migration.md) when an existing
script needs an edit.

Keep the [root README](../README.md) focused on installation and navigation.
Put runnable examples in [tutorials](../tutorials/README.md) and component-specific
setup in the component's README. Link back to the root from each guide.
Record test results in [validation](validation.md) and future work in the
[roadmap](metsr-package-roadmap.md).

## Release

1. Set the Python package version in `src/metsr/_version.py` and check that the [changelog](../CHANGELOG.md)
   and [wheel installation example](installation.md#install-from-a-wheel) use the same version.
2. When updating the reference simulator, build it from its exact commit. Update the commit and
   local tag in [CI](../.github/workflows/tests.yml) and the [reference build instructions](installation.md#build-the-local-simulator).
   Keep the [launcher](../src/metsr/utils/simulation_commands.py) and [training Dockerfile](../docker/training/Dockerfile)
   on the published Java 25 tag.
   Run every live test. After checking any behavioral differences, renew the reference with
   `METSR_UPDATE_REFERENCE=1` and `test_live_session.ReferenceTest`, then repeat without that variable.
   Repeat the [learning results](reinforcement-learning.md#repeat-these-results)
   and update the tables in [compatibility](compatibility.md).
3. If files under `data/` changed, push them and run `python data/update_datasets.py COMMIT`. Downloads come from that commit.
4. Run `python -m build` and `METSR_DIST=dist python -m unittest metsr.tests.test_distribution`.
5. Install the wheel with `[full]` in a new environment outside the checkout and run the live tests there.
6. Update the [validation report](validation.md), including what was skipped.
7. On publication, add the release date in `YYYY-MM-DD` format to the changelog heading.
   Update the install instructions in the root README, tag the commit and upload both
   distributions. Start the next version above the dated entry when the first new change lands.
