# METS-R 2.0 validation report

Work paused at [C18](metsr-package-roadmap.md#c18-additional-transportation-tasks) on 31 December 2026. Five environments are available, including three of the eight proposed for C18. The [remaining environments, C19 and C20](metsr-package-roadmap.md#future-work) are future work.

## Published simulator check on 2 January 2027

On Windows with Python 3.11.4, `python tutorials/quickstart.py` at HPC commit
`cafb605` pulled `ghcr.io/umnilab/mets-r_sim:java25` from
[METS-R SIM `fe26eb2`](https://github.com/umnilab/METS-R_SIM/commit/fe26eb25734f4987c6f4d17c5d60743ef1d7fcad).
The run completed with 25 vehicles at 60 seconds and produced an HTML report.
The recorded image was `ghcr.io/umnilab/mets-r_sim@sha256:c1e1e39466c499ccb5077cfdea808fbbdb9912cdbae0aef1c9d7212952300757`.

## Simulator update on 1 January 2027

The reference checks used
[`metsr-sim:e1cd514`](installation.md#build-the-local-simulator), built from
[METS-R SIM `e1cd514`](https://github.com/umnilab/METS-R_SIM/commit/e1cd51439399de1344a0c1d901a2b1ecd34cc807)
with Java 25. The Windows checks used Python 3.11.4 and Docker Desktop 29.9.3.

The five-minute `four-zone` reference uses traffic seed 42 and radio seed 7.
The [recorded reference](../src/metsr/tests/fixtures/reference.json) covers 1,500 ticks,
65 completed trips, 8 pickups, 2 drop-offs, 21.974 kWh and 3,179 received packets
out of 3,206 requested deliveries. A repeat matched all metrics, packet order and positions.

The dead-end test verified that the simulator accepts a drop-off, rejects a pickup and records `not servable`,
`left` and `waiting` separately. The NYC container test passed with 4,000 taxis and
40 buses, including snapshot restore, reset, signal timing, trajectory output and Java Flight Recorder.
The [Town05 client check](../clients/tests/README.md) also passed.

Across the local-image checks and targeted reruns, 102 distinct live tests passed.
These include 61 session and task tests, 16 connected signal tests, 8 training tests
and 17 dashboard, Kafka and end-to-end tests. Six CARLA tests and seven tests
requiring the external radio bridge were skipped because those services were not configured.
The local SIM Maven build passed all 366 tests. The GitHub Actions workflow and a
fresh Apptainer build were not run in this check.

The rebuilt 2.0 wheel and source archive passed the distribution checks. From an
installation outside the checkout, the taxi tutorial boarded on `E12_13` and completed
three trips in 378.2 simulated seconds. The bus tutorial added the fourth stop.
The default quickstart recorded 25 vehicles at 60 seconds and produced a report.

| Local artifact | SHA-256 |
| --- | --- |
| Docker image `metsr-sim:e1cd514` | `d5f084aec5449c8a854555e2c38fa61b9a673191f031295b34cf20cb35b6489b` |
| `metsr-2.0-py3-none-any.whl` | `5164878d458f28c3be73069df1e0c0f635ff75a37896adf34b49fdc3c9e30e84` |
| `metsr-2.0.tar.gz` | `cd1c75388aa4a3acfe07d693aaad4b015f1eebcf754b2a66f7fff1fb2d4da321` |

## METS-R 2.0 package checks

On 31 December 2026, the wheel and source archive both reported version `2.0`.
A wheel install outside the checkout on Windows with Python 3.12.2 passed `pip check`. The installed
package metadata, `metsr.__version__`, `metsr --version` and `metsr check --json`
all agreed. The four tests in `metsr.tests.test_distribution` and
`metsr.tests.test_cli.HelpTest` passed. The original checkpoint tables use earlier builds.

| Local build | SHA-256 |
| --- | --- |
| `metsr-2.0-py3-none-any.whl` | `d86c3eaee1bb23b1142951c739892b50f9f2adf35df28d20f5173d296af3c064` |
| `metsr-2.0.tar.gz` | `27661283caf8b6467625ad449373ba9b8cf14d9d9d01685ef5e0e6678c7f052b` |

The wheel lists 14 scenarios and three published datasets. With an empty cache it offers
Grid4x4, Intersection and Town05. After downloading `carla-towns`, it offers ten maps.
Town12 has a separate download.

### Package notebooks

The [package notebooks](../tutorials/README.md#use-the-package-in-jupyter) ran in separate
Jupyter kernels on Windows with the 2.0 wheel, Python 3.12.2 and Docker. The notebooks in
the repository have no saved outputs.

| Exercise | Result |
| --- | --- |
| [Basic tutorial](../tutorials/basic_tutorial.ipynb) | The 60-second run produced 61 samples and an HTML report. The taxi plot rendered, the bus gained a fourth stop and the signal plan matched the requested durations. |
| Optional dashboard and New York | The dashboard returned HTTP 200 and the simulation advanced 300 seconds with the input prompts automated. New York reported 4,000 taxis and 40 buses. |
| [Advanced experiments](../tutorials/advanced_commands.ipynb) | Town05 released the controlled roads. The taxi charged, both dispatch rules started with the same tick, taxis and riders, and the built-in radio delivered the warning. |
| Optional Kafka | A private broker received 99 safety messages from vehicle 11 in the example run. |
| [Circular-road fundamental diagram](../tutorials/fundamental_diagram.ipynb) | The offline view, single IDM run, 15-case quick sweep and full comparison passed. The full Jupyter rerun reproduced the [80-row CSV](../tutorials/results/ring_road.csv) byte for byte. The simulator kept the same vehicle IDs at every five-second check. |
| [Original notebooks](../tutorials/client_commands/) | Setup and imports worked from all three starting directories. The updated live example in section 2.7 of the basic tutorial ran on Town05 with Docker and the local viewer. The simulator and browser both reached tick 3,000 in all five rounds. |

## Original validation builds

The checkpoint tables describe the Python package `metsr 0.1.0` tested on 31 December 2026 from commit `ca431fa` plus local changes. The [checks after the C18 review](#checks-after-the-c18-review) used a later build with the same package version. The digests distinguish the two builds.

| File | SHA-256 |
| --- | --- |
| `metsr-0.1.0-py3-none-any.whl` | `cfce84da5a5597bdbb90572b14c8633e9df258968db29787f587215a74ee6f07` |
| `metsr-0.1.0.tar.gz` | `4dcd1a4f0de3dca4f23c77c66217027e42e13e41d24f18a99280b1a695c725fd` |

No second person has reviewed these results yet. When that happens, add the name and the date to the table below.

## Status

| Checkpoint | Result | Still open | Reviewer, date |
| --- | --- | --- | --- |
| [C00](#c00-baseline-and-public-contracts) | Local checks passed | A second developer has to repeat the first run | |
| [C01](#c01-installable-package) | Pass | | |
| [C02](#c02-scenarios-data-and-configuration) | Pass | | |
| [C03](#c03-simulation-lifecycle) | Pass | Apptainer ran in a container, not on a cluster. Ctrl+C is recorded as a failure in rare cases. | |
| [C04](#c04-portable-maps) | Pass | All nine CARLA towns pass the alignment check. A synthetic shifted pair exercises the warning. | |
| [C05](#c05-custom-maps-in-mets-r-vis) | Pass | The viewer changes are a patch in this repository. METSR_VIS does not have them yet. | |
| [C06](#c06-simulation-clock-and-shared-state) | Pass | | |
| [C07](#c07-dashboard-entry-point) | Pass | | |
| [C08](#c08-recording-replay-and-reports) | Local checks passed | A colleague has to open a bundle on another computer | |
| [C09](#c09-kafka-telemetry) | Pass | | |
| [C10](#c10-v2x-radio-and-message-delivery) | Pass | The licensed SAE J2735 schemas were not available | |
| [C11](#c11-dashboard-integrations-and-co-simulation) | Pass | | |
| [C12](#c12-first-gymnasium-environment) | Pass | | |
| [C13](#c13-policies-and-benchmarks) | Pass | | |
| [C14](#c14-stable-baselines3-training) | Pass | | |
| [C15](#c15-parallel-simulations) | Pass | | |
| [C16](#c16-v2x-aware-learning) | Pass | | |
| [C17](#c17-integrated-release) | Local checks passed | The workflow has not run on GitHub yet | |
| [C18](#c18-additional-transportation-tasks) | Paused with 3 of 8 tasks validated | [Five future environments](metsr-package-roadmap.md#remaining-c18-environments) | |
| [C19](metsr-package-roadmap.md#c19-multi-agent-control) | Future work | Multi-agent control in a shared simulation | |
| [C20](metsr-package-roadmap.md#c20-remote-workers-and-hpc) | Future work | Remote workers and HPC execution | |

## Checks after the C18 review

On 31 December 2026, **435 package tests passed** after the five review fixes. The affected suites ran on Windows with Python 3.12.2, Gymnasium 1.4.0, Stable-Baselines3 2.9.2 and Docker Desktop.

| Check | Result | Regression coverage |
|---|---|---|
| Clean installation | The core install step ran locally on Windows and Linux with Python 3.10 and 3.12. All four runs installed the wheel, passed `pip check`, listed scenarios and exported Town05. Hosted CI remains open. | [Workflow](../.github/workflows/tests.yml) |
| Vector actions | Invalid batch sizes were rejected before either worker advanced. A valid batch then advanced both workers. | [Vector tests](../src/metsr/tests/test_training.py) |
| Startup recovery | Setup, snapshot and dashboard failures allowed a fresh retry. The live check verified that the failed simulator stopped. | [Startup tests](../src/metsr/tests/test_env.py) and [live tasks](../src/metsr/tests/test_live_tasks.py) |
| Episode duration | Invalid durations were rejected before launch. All four benchmark tasks ended at the requested elapsed time measured from reset. | [Timing tests](../src/metsr/tests/test_env.py) and [live tasks](../src/metsr/tests/test_live_tasks.py) |
| Connected signal coverage | A two-vehicle trace reported 100% at 5 s and 60 s, correcting the previous 0% and 200%. A remembered sender outside the radius no longer contributes to coverage. | [Radio timing and coverage tests](../src/metsr/tests/test_live_connected.py) |

The count includes 354 offline and distribution checks, 68 live task and radio checks, 10 training and dashboard checks, and 3 New York scenarios. It excludes repeat runs and the separate five-case review script, which also passed. The native radio comparison was skipped because a built bridge was unavailable. The earlier C16 results remain separate.

Rewards recomputed from the saved terms matched the reported reward in all 500 [comparison rows](reinforcement-learning.md#comparison-on-new-episodes). With demand seed `2000000` and simulator seed `42`, one Docker rerun per benchmark task matched the recorded inputs, duration, decision count, rewards and metrics. The policies were `matching`, `price-aware`, `longest-queue` and `greedy-rebalancing`. The full PPO learning curves were not retrained.

| File rebuilt after the fixes | SHA-256 |
|---|---|
| `metsr-0.1.0-py3-none-any.whl` | `8e481e511f2dd40cfa03497992e49419596b05fe14c1778f7f7c4f0bd46fb7bd` |
| `metsr-0.1.0.tar.gz` | `0f23534a36db9aec44ff5d14edb5a1cf900c4cc7245f1b4092c9551f764a20be` |

## Platforms

The tables below use these short names.

| Name | Platform |
| --- | --- |
| **W12** | Windows 11, Python 3.12.12, the wheel with `[full]`, outside the checkout |
| **W10** | Windows 11, Python 3.10.6, the wheel with `[full]`, outside the checkout |
| **WS** | Windows 11, Python 3.12.12, the checkout with all its maps and the New York City data |
| **WC** | Windows 11, Python 3.10.18, the checkout, with the CARLA 0.9.15 client and the Scenic fork |
| **L** | Debian 13 containers, Python 3.10.22 and 3.12.16, the wheel and a fresh clone |
| **LA** | Debian 13 container without Docker, Python 3.12.16, the wheel. Apptainer 1.6.1, or Java 25 with the JAR file from the image. |

- **Simulator**: `ghcr.io/umnilab/mets-r_sim@sha256:1c7809667660cb7fdae9c28abf044ac0e34c98bd05f9308846b1795041ae04ee`, source `d9e6ed7`, in
  Docker Desktop 29.9.3 with host networking. The newer image `sha256:fb558a19…`, source `d188621`, passed all live tests as well.†
- **Computer**: Intel i9-12900K, 64 GB of memory, RTX 3090.
- **Browser**: Chrome 159 on Windows, Chromium 156 on Linux. The original checks used viewer `6df2d59+maps.1`. The current map checks used `6df2d59+maps.2` on Windows with Python 3.12.2.
- **Radio**: OMNeT++ 6.1, INET 4.5, Veins 5.3.1 and Simu5G 1.4.4 on Ubuntu 22.04 in WSL. **Kafka**: Confluent images 7.9.1.

Test names are modules of `metsr.tests`. Run them with `python -m unittest metsr.tests.NAME`. Names with `live` need
`METSR_LIVE_TESTS=1`. Seeds without a mention are fixed in the tests. A † marks a
result that comes, at least in part, from an earlier build of 30 or 31 December.

## Reference inputs

A change can be compared with these inputs. They need no private files.

| Input | What it is | How to make it |
| --- | --- | --- |
| [protocol.jsonl](../src/metsr/tests/fixtures/protocol.jsonl) | 65 messages between the client and the pinned simulator. The simulator for offline tests answers in the same form. | Recorded from a live run |
| [reference.json](../src/metsr/tests/fixtures/reference.json) | Final counts, field names, packet order and digests of a seeded five-minute run on `four-zone` | `METSR_UPDATE_REFERENCE=1` with `test_live_session.ReferenceTest` |
| [data/Synthetic](../data/Synthetic) | The networks `four-zone` and `intersection` | Its README has the commands |
| Town05 | Launch, clock and map tests | In the package |
| Synthetic road pair | Projected coordinates and a known shift | [Alignment tests](../src/metsr/tests/test_maps.py) |
| Town12 | Large map | `metsr datasets download carla-town12` |
| [docs/results](results) | Every episode behind the learning curves | [Repeat these results](reinforcement-learning.md#repeat-these-results) |

What has to agree between two runs with the same settings, seed and simulator image:

| Output | Rule |
| --- | --- |
| Positions, trips, requests, energy, rewards, observations, and the radio packets with their order | Equal, on every platform and with every way to start the simulator |
| The page, the report and the CSV file | The same values as the recording |
| Computing time and memory | Within the [budgets](compatibility.md#time-and-memory) on the same computer |

The client has 113 public methods: 50 control, 42 query, 9 for the connection and 12 for the visualization. The package sends 90 kinds
of messages. The [reference](api.md) describes the public objects, their units, errors and owners.

## Evidence

### C00 Baseline and public contracts

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Original suites before any change | WC, commit `ca431fa` | The [original commands](development.md#run-targeted-tests), one per folder | All pass | 30 December: `clients` 62, `models` 48, `utils` 139, `utils/dashboard` 13, `configs/scenic_config` 716, `demo/scenic_dashboard` 490, `omnetpp_bridge` 4 tests pass. 58 of them are skipped. | Pass | [Skips](#skipped-tests) |
| Ten-tick run of the checkout | Windows 11, Python 3.12.12, pinned image, seed 42 | `python tutorials/first_run.py` with `METSR_DOCKER_IMAGE` set to the digest | Ten ticks. No container is left. | Tick 0 to 10. 11.0 s with start and stop. No container left. | Pass † | [first_run.py](../tutorials/first_run.py) |
| The same with the package | W12, seed 42 | `metsr.launch("town05")`, `tick(10)`, `advance_seconds(1)` | Ticks 10 and 20 | 0, 10, 20. Ready after 3.5 s: 0.4 s for the container and 3.0 s for Java and the network. The session owns one container and stops it. | Pass † | [Picture of a run](images/map-built-in-live.png) |
| A seeded run is repeated | W12, WC, W12 with the newer image, LA with Apptainer, LA with Java. Seed 42. | `test_live_session.ReferenceTest` | Equal to the stored run | Equal in all five cases before the waiting and vehicle count corrections | Pass † | [reference.json](../src/metsr/tests/fixtures/reference.json) |
| Corrected network totals | Windows, Python 3.11, pinned Docker image, seed 42 | `test_live_session.ReferenceTest` | Repeat the five-minute run using pending request records and unique road segments | Waiting counts changed in 210 of 301 samples. The final 44 vehicles agree with the fleet snapshot. Packet order and positions are unchanged. | Pass | [reference.json](../src/metsr/tests/fixtures/reference.json) |
| Queue changes between zone refreshes | Windows, Python 3.11, pinned Docker image, seed 7 | `test_live_session.LifecycleTest.test_new_requests_are_counted_before_the_next_zone_refresh` | Count five new requests and then cancel one | The one-second samples show 0, 5 and 4 waiting parties | Pass | [live test](../src/metsr/tests/test_live_session.py) |
| Budgets | W12, nothing else running | `python -m metsr.tests.speed session` | Within the budgets | 0.42 ms per tick without extras, 1.24 with recording, 1.58 with recording and an open page, 7.3 with the radio, 6.7 with telemetry, 14.3 with both, 18.7 with everything. | Pass † | [Time and memory](compatibility.md#time-and-memory) |
| A second developer repeats the first run |  |  |  | Not done | Open | Needs a second person |

### C01 Installable package

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Contents of the distributions | Windows, Python 3.12 | `python -m build`, `METSR_DIST=dist python -m unittest metsr.tests.test_distribution` | Everything needed, nothing private or generated | 2 tests. Wheel: 198 files, 1.46 MB. Source distribution: 205 files, 1.39 MB. The tests, local paths, keys, checkpoints and run folders are not in them. | Pass | [MANIFEST.in](../MANIFEST.in) |
| Clean installations | Python 3.10.6: core, source distribution, `dashboard`, `viz`, `kafka`, `v2x`, `carla`, `rl`, `sb3`, `full`. W12: `full`. L: core and `full`. | `pip install`, `pip check`, import of every module under a hook that reports files, sockets and processes | No conflicts. The package opens and starts nothing when it is imported. | 12 environments on Windows and 4 on Linux. `pip check` finds no conflict. 101 to 111 modules load, and the others name the extra or library that is missing. Nothing is opened or started, except that Kafka and PyTorch make Python ask Windows for its version (`ver`). | Pass | [Extras](installation.md#add-optional-features) |
| Missing extras are explained | W12, W10, L | `test_config`, `test_cli`, and the core installation | The message names the extra to install | For example `Install it with: python -m pip install "metsr[sb3]"` | Pass | [installation.py](../src/metsr/installation.py) |
| The `metsr` command | W12, W10, L | `test_cli` | Every command explains itself, and a mistake is one line | 12 tests | Pass |  |
| Old imports | WC | Follow the 371 imports of old names in 522 files of the checkout. Compare all signatures with commit `ca431fa`. | Same objects, same signatures | 370 imports work. The last one, in `tests/test_scenic_testing.py`, already failed in commit `ca431fa`. 111 of 112 client methods are unchanged, `start_viz` accepts one more value, and `viewers_ready` is new. | Pass | [Migration guide](migration.md) |
| Original suites after the move | WC, and L without the Scenic folders | As in C00 | The old tests still pass | WC: `clients` 62, `models` 48, `utils` 140, `utils/dashboard` 13, `configs/scenic_config` 716, `demo/scenic_dashboard` 494, `omnetpp_bridge` 4 tests pass. 58 of them are skipped, as before. L: the five suites without Scenic pass, 12 tests are skipped. | Pass † | [Skips](#skipped-tests) |

### C02 Scenarios, data and configuration

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Order of settings, inheritance, mistakes | W12, W10, L | `test_config` | The later layer wins. Cycles, unknown names and conflicts are explained. | 19 tests | Pass | [Which value applies](run-configuration.md#which-value-applies) |
| The simulator gets the same settings | Windows, Python 3.12 | Compare `Data.properties` from commit `ca431fa` and the package for Town05, New York City and its learning setup | No difference | All 241 properties agreed for each scenario. | Pass | [configuration.py](../src/metsr/utils/configuration.py) |
| Downloads | W12, W10, L | `test_datasets` | A failed or damaged download never replaces valid files | 7 tests. A fresh download of `carla-towns` on Windows verified all 16 files (13,650,909 bytes). | Pass | [datasets.json](../src/metsr/datasets.json) |
| Read-only inputs | W12 | Every live test | The data folder stays as it is | The containers mount it read-only | Pass |  |
| The same scenario from Python, JSON and the page | W12, seed 11 | `test_live_dashboard.BuiltInMapTest` | Equal settings and equal traffic | 1 test with three runs: equal settings, metrics and positions | Pass |  |

### C03 Simulation lifecycle

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Faults without a simulator | W12, W10, L | `test_simulation` | Late, silent, malformed, repeated and fatal answers are handled. A repeated command acts once. | 45 tests | Pass |  |
| Ten starts and resets, Town05, attaching twice | W12, seeds 1 and 3 | `test_live_session` | Equal vehicles each time. Closing an attached session leaves the simulator running. | 5 tests | Pass |  |
| Start without Docker | LA with Apptainer, LA with Java | `test_live_session`, `test_live_journeys.CoreTest` and `InterruptionTest` with `METSR_TEST_BACKEND` | As with Docker | 8 tests pass with each. The next row has one exception. | Pass | [installation](installation.md#add-optional-features) |
| Interruption | W12, LA | `test_live_journeys.InterruptionTest` | Nothing keeps running and the files can be read | 2 tests. Ctrl+C and a hard kill, during the start, the run, the saving and a training. Also the end of Python with all its child processes, which is what VS Code does when it restarts a notebook. In 1 of 60 more interruptions, Ctrl+C hit a request for new trips. That run was recorded as `failed` with a `TypeError` instead of `interrupted`. With Apptainer, one of three repeats found no record of two interrupted runs. The cause is not known yet. | Partly | [Known limits](compatibility.md#known-limits) |
| Parallel programs never share a port | W12, L | `test_simulation.PortTest`, and 8 programs that choose ports at once | No collision | 0 collisions in 1,920 starts, 4 without the reservation | Pass † | [ports.py](../src/metsr/ports.py) |

### C04 Portable maps

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Coordinates, IDs, views and packages | W12, W10, L, WS | `test_maps` | Mistakes name the feature. A failed import keeps the old map. | 20 tests | Pass | [Map guide](maps.md) |
| All bundled pairs of roads and networks | Windows, Python 3.12.2 | `test_maps.RepositoryMapsTest` | Same IDs in GeoJSON and SUMO | Nine maps, 2,776 matching IDs. Of these, 20 are non-driving edges (14 in Town03 and 6 in Town07). Median endpoint distances range from 0.09 to 1.98 m. | Pass | [Bundled maps](maps.md#bundled-maps) |
| A deliberately shifted network | Windows, Python 3.12.2 | `test_maps.AlignmentTest.test_a_shifted_pair_is_flagged_with_its_shift` | Warning with distance and direction | The check reported 2 m west and 17 m north. | Pass | [Alignment check](maps.md#check-the-alignment) |
| Positions survive encoding | W12, W10, L | `test_viewer.PrecisionTest` | Error below half a step of the format. Moving the camera changes nothing. | 1 test | Pass |  |
| A map from the page moves to another computer | W12, seed 11 | `test_live_dashboard.ImportedMapTest` | Same roads and same view without the original map | 1 test. 52 of 52 roads match the network. | Pass | [Picture](images/map-imported-live.png) |

### C05 Custom maps in METS-R Vis

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Loading, views and errors in a browser | Windows, Python 3.12.2 | `test_viewer` | The last choice wins. A map that fails never shows another one. | 14 tests. IDs 8 and 14 load their original towns. IDs 12 and 13 report an unknown map. Also covers formats 8 and 9, a lost stream and a map without vehicles. | Pass |  |
| Built-in map, live and replay | W12, seed 11 | `test_live_dashboard.BuiltInMapTest` | Same view and same roads | Equal | Pass | [Live](images/map-built-in-live.png), [replay](images/map-built-in-replay.png) |
| Imported map, live and replay | W12, seed 11 | `test_live_dashboard.ImportedMapTest` | Same view and same roads | Equal | Pass | [Live](images/map-imported-live.png), [replay](images/map-imported-replay.png) |
| Rebuild the viewer | Pinned source, Node 20.11 | `python viewer/build.py` | The packaged files | Both archives contain the viewer manifest and all 18 assets match its digests. All 7 viewer tests passed. | Pass | [viewer](../viewer/README.md) |

### C06 Simulation clock and shared state

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Cadences | W12, W10, L | `test_simulation.ClockTest` | 100 ticks, 50 radio exchanges, 10 samples and 1 decision in 5 s, without drift | 6 tests | Pass |  |
| Events are used once | W12, W10, L | `test_events`, `test_stream` | No repeated action, no lost event | 18 tests | Pass |  |
| Without the combined request of newer simulators | W12 | `test_live_session.FallbackTest` | Same decisions | 1 test | Pass |  |
| The page never changes the traffic | W12, seed 42 | `test_live_dashboard.EqualTraceTest` with the page off, open, too slow and closed on the way | Equal vehicles and files | 1 test with four runs: equal | Pass |  |

### C07 Dashboard entry point

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Server, form, controls and panels | W12, W10, L | `test_dashboard` | Values match the simulator. Commands act once, on the right run. | 35 tests | Pass | [Dashboard guide](dashboard.md) |
| The page in a real browser | W12, W10, L | `test_browser` | Two tabs, reload, reconnection, folded panels | 12 tests | Pass |  |
| Keyboard, contrast and screen sizes | W12, W10, L | `test_browser.AccessibilityTest` | Contrast of 4.5 to 1 or more, names for all controls, no sideways scrolling | Pass from 390 to 2,560 pixels, in light and dark | Pass |  |
| Two runs from the form, repeated from JSON and Python | W12, seed 11 | `test_live_dashboard.BuiltInMapTest`, `ImportedMapTest` | Equal settings, view and traffic. Nothing keeps running. | 2 tests | Pass |  |

### C08 Recording, replay and reports

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Replay of a moved bundle without a simulator | W12, W10, L | `test_replay` | Same ticks, vehicles, view and totals | 9 tests | Pass |  |
| Reports against values calculated by hand | W12, W10, L | `test_reports` | Page, CSV and calculation agree. Damaged runs stay labeled. | 17 tests | Pass |  |
| Camera videos | W12, W10 | `test_video` | The picture and the charts show the same time | 6 tests | Pass |  |
| A colleague opens a bundle on another computer |  |  |  | Not done | Open | Needs a second person |

### C09 Kafka telemetry

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Records, faults and settings without a broker | W12, W10, L | `test_telemetry` | Units, order and gaps are right | 19 tests | Pass |  |
| Real brokers | W12, private brokers | `test_live_telemetry` | Values match the simulator. Two runs stay apart. A lost broker leaves a counted gap and exact time. | 7 tests | Pass | [Telemetry guide](v2x.md#read-telemetry) |

### C10 V2X radio and message delivery

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Deliveries, recipients and failures without a bridge | W12, W10, L | `test_radio` | Three received, one lost and two pending links give a rate of 75% | 34 tests | Pass |  |
| The four native backends | W12 with the bridge in WSL, simulator seed 42, radio seed 7 | `test_live_radio` | Two fresh trials agree packet by packet. The summary agrees with the trace. | 6 tests | Pass | Table below |
| A bridge that someone else owns | W12 | `test_live_radio.ExternalBridgeTest` | Its clock goes on, and it keeps running | 1 test | Pass |  |
| SAE J2735 in UPER | W12, W10, L | `test_radio.UperTest` | Round trip, and an explained error without schemas | 3 tests with a schema written for the test | Partly | The licensed schemas were not available |

Six vehicles exchange a message with everyone within 300 m, five times per second for 20 s:

| Backend | Requested deliveries | Received, lost, pending | Latency, median and 95% | Transmissions |
| --- | --- | --- | --- | --- |
| `abstract` | 422 | 415, 1, 6 | 9.13 ms, 9.51 ms | 348, modeled |
| `veins` | 422 | 415, 1, 6 | 0.473 ms, 0.479 ms | 348, simulated |
| `sim5g_pc5` | 422 | 141, 277, 4 | 14.0 ms, 22.0 ms | 348, simulated |
| `sim5g_uu` | 422 | 416, 0, 6 | 20.0 ms, 43.0 ms | 422, simulated |

### C11 Dashboard integrations and co-simulation

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Kafka and radio: none, one, the other, both | W12, seed 7 | `test_live_dashboard.ServicesTest`, with the page closed and open | Equal traffic, no repeated message, each service has one owner | 1 test with eight runs | Pass |  |
| Messages from the page | W12 | `test_live_journeys.MessageTest` | Receiver, time and latency on the page and in the trace agree | 1 test | Pass |  |
| A hidden radio panel and a frozen event list | W12, W10, L | `test_browser.RadioPageTest` | Exchanges and recording go on | 1 test: 20 more exchanges and 4 more samples in 20 ticks | Pass |  |
| Lock step without CARLA | W12, W10, L, WS | `test_cosim`, `test_carla` | One clock. Wrong maps, steps and versions are refused before the first step. | 31 tests | Pass |  |
| CARLA 0.9.15 | WC, Town05 | `test_live_carla` | Camera, radio and traffic keep one time. Nothing is left in the world. | 6 tests in 137 s | Pass † | [CARLA guide](carla.md#couple-carla-with-a-session) |
| CARLA disappears during a run | WC, Town05 | Stop the server in the middle of a run. `test_carla` repeats this with a stand-in for CARLA and 50 vehicles. | The simulator stops and the files can be read | METS-R reported `CARLA failed at tick 229` and ended 10 s after the last tick. The container was gone. 223 pictures, the metrics and the tables could be read. In an earlier run, CARLA's client ended Python with code 127, with the same outcome. | Pass † | [Known limits](compatibility.md#known-limits) |
| The Scenic dashboard | WC | Its suites, and one trial of 8 s on Town12 | 160 steps, all checks pass | 494 and 716 tests pass, 56 of them skipped. The trial ran 160 steps with one clock, and all six checks passed. METS-R positions equal the CARLA centers within 1 mm. The Scenic fork sends centers where METS-R expects front bumpers, so METS-R has each vehicle half a length (2.87 m) too far back. | Pass † | [Scenic dashboard](../demo/scenic_dashboard/README.md) |
| A run without any co-simulator | W12 | Core journey in the core installation | Import, launch and replay work | Pass with the wheel and with the source distribution on Python 3.10.6 | Pass |  |

### C12 First Gymnasium environment

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Checkers, limits, seeds and invalid actions | W12 | `test_live_tasks.RebalancingTest` | Both checkers pass. 12 decisions of 1,500 ticks per hour. | 12 tests | Pass |  |
| A transition calculated by hand | W12 | `RebalancingTest.test_hand_calculated_transition` | Moves, requests and every reward term | Equal | Pass |  |
| New York City with a custom reward | WS | `test_live_tasks.NewYorkRebalancingTest` | The reward changes, the traffic does not | 1 test | Pass |  |

### C13 Policies and benchmarks

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Rules against known solutions | W12, W10, L | `test_policies` | Vehicles are conserved. Ties, no supply and unreachable zones are handled. | 15 tests | Pass |  |
| Statistics against a calculation by hand | W12, W10, L | `test_evaluation` | Equal demand for all policies. Console, CSV and plot agree. Failed episodes are listed. | 12 tests | Pass |  |
| Order, workers and logs | W12 | `test_live_training.BenchmarkLiveTest` | One result per policy and seed, recomputed from the events | 1 test | Pass |  |

### C14 Stable-Baselines3 training

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Updates, checkpoints and resuming | W12, W10, L | `test_training` | Finite losses, changed weights, equal predictions in a new process. Other zones or sizes are refused. | 14 tests | Pass |  |
| The browser leaves during a training | W12 | `test_live_training.TrainingPageTest` | The training goes on | 1 test | Pass |  |
| The published policies | W12, seeds 2,000,000 to 2,000,002 | Repeat episodes of the [comparison](reinforcement-learning.md#comparison-on-new-episodes) with the stored checkpoints | The values of the stored tables | 72 episodes: 3 seeds, 3 trained policies and 3 rules for 4 tasks. All values are equal. The stored episodes ran on Linux, these on Windows. | Pass † | [docs/results](results) |

### C15 Parallel simulations

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| One worker equals one environment | W12, LA with Java | `test_live_training.OneWorkerTest` | Equal observations and rewards | 1 test | Pass |  |
| Two and four workers | W12, LA with Apptainer | `test_live_training.ManyWorkersTest`, `test_training.VectorTest` | Resets at different times, right final observations, separate files | 7 tests | Pass |  |
| Faults | W12, LA with Apptainer and Java | `test_live_training.WorkerFaultTest` | The message names the worker. Nothing is left. | 4 tests | Pass |  |
| Speed | W12, nothing else running | `python -m metsr.tests.speed workers training` | The point where more workers stop helping, and the cost of an open page | 1, 2, 4 and 8 simulators: 74, 138, 141 and 44 decisions per second. More than four do not help. PPO was about a quarter slower while a page showed the map of a worker. | Pass † | [Training speed](reinforcement-learning.md#train-faster-and-watch-it) |

### C16 V2X-aware learning

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| What a decision may know | W12, W10, L | `test_connected` | A message counts from its reception until it expires | 8 tests | Pass |  |
| Timing, budgets, rewards and faults | W12 | `test_live_connected` | Only received messages change what is known. A message from the page is recorded. | 13 tests | Pass |  |
| A formula and a packet simulation | W12 with Veins, simulator seed 4, radio seed 3 | `test_live_connected.BackendTest` | Decisions can be rebuilt from the traces | Pass. The [guide](reinforcement-learning.md#observe-through-a-radio) lists the differences. | Pass |  |

### C17 Integrated release

The journeys are in the [next section](#acceptance-journeys).

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Continuous integration | L | The commands of the [workflow](../.github/workflows/tests.yml) in new containers | All jobs pass | Offline: 457 tests pass with 3.10.22 and with 3.12.16, 110 of them skipped. Original suites: pass with 3.12.16. | Pass | Not yet run on GitHub |
| All offline tests | W12, W10, WS | All modules without `live` in their name | All pass | W12 and W10: 349 tests pass, 5 of them skipped. The checkout: 349 tests pass, none skipped. | Pass | [Skips](#skipped-tests) |
| Resets and a long session | W12, seed 3, page open, recording and radio | `python -m metsr.tests.speed prolonged`: 12 episodes of 900 s | No drift and no growth without end | 54,000 ticks. The clock and all 10,812 samples are exact. 7.0 to 8.0 ms per tick, without a trend. Python grew from 162 to 172 MiB and the simulator from 316 to 432 MiB. Handles went from 589 to 570. Each episode adds 30 MiB of files. | Pass † |  |
| Examples in the guides | W12 and a fresh clone, empty folders | Run the code blocks | All work as printed | 46 blocks ran as printed. 4 more need CARLA or a running simulator and are covered by other tests. | Pass † |  |
| Notebooks and demos of the checkout | Fresh clone, Python 3.12.12, newest libraries | All cells of the four notebooks in parts, `cosim_example.py`, `v2x_veins_example.py` | All cells run | All cells ran, in 15 parts. In the 5G part, 1,073 of 1,141 replayed messages reached the car. `v2x_veins_example.py`: 60 of 60 messages arrived. `cosim_example.py`: 100 ticks with up to 6 vehicles driven by CARLA. | Pass † | The Autoware demo needs its own containers. Only its 24 offline tests ran. |

### C18 Additional transportation tasks

Each of the three validated C18 tasks has a [description](reinforcement-learning.md#tasks), a [learning curve](reinforcement-learning.md#learning-curves), rules to compare with and an example. The [other five environments](metsr-package-roadmap.md#remaining-c18-environments) are deferred.

| Test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence |
| --- | --- | --- | --- | --- | --- | --- |
| `TaxiDispatch-v0` | W12, WS for New York City, LA with Apptainer | `test_live_tasks.DispatchTest`, `NewYorkDispatchTest` | Double assignments and expired requests are refused. Every passenger is counted once. | 14 tests | Pass | [Curve](images/TaxiDispatch-v0.png), [episodes](results/TaxiDispatch-v0-comparison.csv), [trace of one episode](results/TaxiDispatch-v0-episode.json). PPO ties with the best rule. |
| `EVCharging-v0` | W12, WS for New York City, LA with Apptainer | `test_live_tasks.ChargingTest`, `NewYorkChargingTest` | Capacity, queues, taper, target level, return to service, other electric vehicles | 14 tests | Pass | [Curve](images/EVCharging-v0.png), [episodes](results/EVCharging-v0-comparison.csv), [trace of one episode](results/EVCharging-v0-episode.json). PPO stays below the `price-aware` rule. |
| `TrafficSignal-v0` | W12, LA with Apptainer | `test_live_tasks.SignalTest` | Yellow and all-red times, minimum green, queues, and delay against an independent count | 12 tests | Pass | [Curve](images/TrafficSignal-v0.png), [episodes](results/TrafficSignal-v0-comparison.csv), [trace of one episode](results/TrafficSignal-v0-episode.json). PPO beats the best rule. |
| A task written by a user | W12, outside the checkout | [custom_task.py](../tutorials/custom_task.py) and `metsr.register_task` | It runs, is compared and exported. A scenario that does not fit is refused before a start. | Works. The refusal takes 0.03 s. | Pass † | [Change a task](reinforcement-learning.md#change-a-task) |

## Acceptance journeys

All journeys ran with the installed wheel outside the checkout.

| Journey | Build and platform | Test | What was shown | Result |
| --- | --- | --- | --- | --- |
| Core Python | W12, core installation and source distribution on Python 3.10.6 | `test_live_journeys.CoreTest` | Import, Town05, ten ticks, query, close. Attach to the simulator of another program and leave it running. | 1 test with each installation, pass |
| Dashboard and maps | W12 | `test_live_dashboard.ImportedMapTest`, `BuiltInMapTest` | Import a map on the page, choose center and zoom, check the alignment, run, pause, record, export as Python and JSON, open the replay from another folder and on "another computer" | 2 tests |
| Radio and telemetry | W12 | `test_live_dashboard.ServicesTest`, `test_live_journeys.MessageTest` | All combinations of Kafka and radio. Send a message on the page, find it in the trace, replay it. | 2 tests |
| Learning and comparison | W12, LA with Apptainer | `test_live_journeys.LearningTest` | Only the command line: train PPO, load it, compare it with two rules on new seeds with one and three workers, export. Both give the same table. | 1 test |
| Combined run | W12 | `test_live_journeys.CombinedTest` | Imported map, traffic, page, radio and a controller that listens. The page, the environment and the files agree about one moment. | 1 test |
| Co-simulation | WC | `test_live_carla` | CARLA in lock step with camera and radio, ended with nothing left behind | 6 tests pass † |

## Skipped tests

| Where | Skipped | Reason | Where it ran |
| --- | --- | --- | --- |
| W12 and W10, offline | 5 | The maps of the repository are not in the package | WS, none skipped |
| W12, live | 3 | The New York City data is not in the package | WS |
| L, offline | 110 | 95 live tests, 7 that need a radio bridge, 6 that need CARLA and 2 that need the built files | W12 and WC |
| Core installation and source distribution, live | 1 | Training needs the `sb3` extra | W12 and LA |
| WC, original suites | 58 | 42 need driving models or their libraries, 9 need Pyinstrument, 4 run on Linux only, and 3 need the right to make symbolic links | Not run. They were skipped before the package existed, too. |
| L, original suites | 12 | 8 need CARLA, 3 need adtk and scikit-learn, 1 needs SUMO | WC |

## Not verified

- **GitHub's machines.** The [workflow](../.github/workflows/tests.yml) was rehearsed in local Linux containers. It has not run on GitHub, and the
  Windows jobs ran only as the same commands on a Windows computer.
- **A cluster.** Apptainer ran in a privileged container. Singularity, job schedulers and shared file systems were not tried.
- **The licensed SAE J2735 schemas.** UPER encoding was tested with a small schema written for the tests.
- **Training on a GPU**, macOS, Firefox and Safari.
- **CARLA 0.9.16** and the large maps Town11 to Town13. The adapter refuses these maps.
- **The published `nyc` download** (124 MB). New York City was tested with the files of the checkout. `carla-towns` was downloaded and verified.

## Repeat the checks

Prepare the platform with the guides for [installation](installation.md), [radio](v2x.md) and [CARLA](carla.md), then run from the checkout:

```bash
# Offline: package, original suites, distributions
python -m unittest discover -s src/metsr/tests -t src
for suite in clients/tests models/tests utils/tests utils/dashboard/tests omnetpp_bridge/tests configs/scenic_config/tests demo/scenic_dashboard/tests; do
  python -m unittest discover -s "$suite"
done
python -m build && METSR_DIST=dist python -m unittest metsr.tests.test_distribution

# Live: simulators in Docker, a browser, and for some modules a radio bridge or CARLA
export METSR_LIVE_TESTS=1 METSR_BRIDGE_DIR=/path/to/omnetpp_bridge METSR_CARLA=localhost:2000
for module in session dashboard journeys telemetry radio connected tasks training carla; do
  python -m unittest metsr.tests.test_live_$module
done

# Time and memory, with nothing else running
python -m metsr.tests.speed session workers prolonged
```

Put `PYTHONPATH=src` in front if the package is not installed. The [development guide](development.md#check-a-real-simulator) lists what each
live module needs. A skipped test leaves its feature unchecked, so read the reasons with `-v`.
