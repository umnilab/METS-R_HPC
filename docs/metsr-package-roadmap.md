# METS-R Python package and dashboard roadmap

**Goal** — A researcher can install `metsr[full]`, run the same experiment from Python or `metsr dashboard`, train a controller, and reproduce a comparison from the saved run. A core-only install can launch or connect to METS-R without the optional stack.

## METS-R 2.0 progress at the pause

**Paused on 31 December 2026 at C18.** C00–C17 are implemented. Three of the eight environments proposed for C18 have passed their task checks. The other five environments, C19 and C20 are [future work](#future-work) with no scheduled start.

The current package supports Python and CLI experiments, the browser dashboard, custom GeoJSON maps and initial views, recording and replay, Kafka, V2X and co-simulation. Researchers can train and evaluate controllers with Gymnasium and Stable-Baselines3, including parallel simulations on one machine.

| Available environment | Introduced in | What the controller decides |
|---|---|---|
| [TaxiRebalancing-v0](reinforcement-learning.md#taxi-rebalancing) | C12 | Where to reposition idle taxis |
| [ConnectedTrafficSignal-v0](reinforcement-learning.md#observe-through-a-radio) | C16 | Which phase to show and, in control mode, how often vehicles transmit |
| [TaxiDispatch-v0](reinforcement-learning.md#taxi-dispatch) | C18 | Which taxi should serve each request |
| [EVCharging-v0](reinforcement-learning.md#ev-charging) | C18 | When and where to charge electric taxis |
| [TrafficSignal-v0](reinforcement-learning.md#traffic-signal) | C18 | Which phase to show at a junction |

**Latest validation.** [435 package tests passed](validation.md#checks-after-the-c18-review) after fixes to installation, vector actions, startup recovery, episode duration and radio coverage. Four tasks have [PPO curves and comparisons](reinforcement-learning.md#learning-curves).

**Open validation checks.** C00 still needs a second developer to repeat the first run, C08 needs a colleague to replay a bundle on another computer, and C17 needs a hosted GitHub Actions run. See the [status table](validation.md#status) and [verification limits](validation.md#not-verified).

The [package reference](api.md), [installation guide](installation.md) and [development guide](development.md) describe the current checkout.

## How to use the checklist

- The **Requires** column records dependencies. If work resumes, use the relevant checkpoint and its existing evidence.
- Check off implementation and validation separately. Mark a **Pass** box only after attaching evidence. A skipped integration test leaves that capability unverified. A fake simulator can validate the protocol, but a live gate needs the specified runtime.
- Record the command or manual procedure, expected and observed results, test counts, skips, platform, commit, simulator image digest, viewer/bridge revisions, seed, and artifact paths where applicable. Keep failure logs and link each fix to its regression test.
- C17 defines the integrated release checks. Repeat the affected checks when shipping additions to the package.

| Checkpoint | Requires | Main deliverable |
|---|---|---|
| [C00](#c00-baseline-and-public-contracts) | — | Baseline, fixtures and public contracts |
| [C01](#c01-installable-package) | C00 | Core package, extras and compatibility |
| [C02](#c02-scenarios-data-and-configuration) | C01 | Portable scenarios and datasets |
| [C03](#c03-simulation-lifecycle) | C02 | `launch()`, `connect()` and cleanup |
| [C04](#c04-portable-maps) | C02 | GeoJSON, SUMO and coordinate validation |
| [C05](#c05-custom-maps-in-mets-r-vis) | C04 | Viewer support for live and replay maps |
| [C06](#c06-simulation-clock-and-shared-state) | C03 | One scheduler and consistent snapshots |
| [C07](#c07-dashboard-entry-point) | C05, C06 | Dashboard launcher, panels and commands |
| [C08](#c08-recording-replay-and-reports) | C07 | Portable experiment records |
| [C09](#c09-kafka-telemetry) | C06 | Independent telemetry integration |
| [C10](#c10-v2x-radio-and-message-delivery) | C06 | Four radio backends and delivery records |
| [C11](#c11-dashboard-integrations-and-co-simulation) | C08, C09, C10 | Live V2X and CARLA/Scenic integration |
| [C12](#c12-first-gymnasium-environment) | C06 | Taxi rebalancing and custom tasks |
| [C13](#c13-policies-and-benchmarks) | C12 | Heuristics, optimization and evaluation |
| [C14](#c14-stable-baselines3-training) | C08, C13 | Training, checkpoints and dashboard metrics |
| [C15](#c15-parallel-simulations) | C13, C14 | Local vector environments and worker monitoring |
| [C16](#c16-v2x-aware-learning) | C11, C14 | Communication-aware observations and actions |
| [C17](#c17-integrated-release) | C09, C15, C16 | Tested distribution and reproducible walkthroughs |
| [C18](#c18-additional-transportation-tasks) | C17 | Paused after 3 of 8 tasks passed. [Five future environments](#remaining-c18-environments) |
| [C19](#c19-multi-agent-control) | C17 | Future work — multiple controllers in one world |
| [C20](#c20-remote-workers-and-hpc) | C17 | Future work — distributed experiments and recovery |

**Repository responsibilities** — METS-R_HPC owns the Python package, dashboard, configuration, and bridge adapters. METSR_VIS owns the dynamic viewer loader and browser behavior. The existing OMNeT++ bridge lives under [omnetpp_bridge](../omnetpp_bridge/README.md). Open a METS-R_SIM change only for a demonstrated missing server capability, such as an unavailable reseed operation. Document the minimum compatible simulator version and a tested fallback for each such change.

## C00 Baseline and public contracts

**Build**

- [x] Inventory the public methods in `METSRClient.list_apis()`, imports used by tutorials and demos, configuration inheritance, WebSocket messages, visualization versions, and ownership of each server or process. Save representative request/response fixtures.
- [x] Agree on the public objects `Simulation`, `Map`, `Dashboard`, `V2X`, `MetsrEnv` and results. Specify `launch`, `connect`, `make`, `make_vec_env`, `evaluate` and `benchmark` signatures, time units, exception types, reset behavior, and which calls return live resources.
- [x] Select four repeatable fixtures. Use a tiny fake server for protocol faults, Town05 for launch and clocks, a seeded four-zone fleet for RL, and a synthetic projected network for geographic coordinates. Add a small moving vehicle set for radio tests. Document how to generate inputs without a private checkout.
- [x] Define the supported Python, OS, simulator, viewer and radio combinations. Choose performance budgets before changing code. Record hardware, warmup, sample count and tolerances for elapsed time, RPCs per decision, peak memory and dashboard overhead.

**Validate before proceeding**

- [x] Run the [existing test commands](#verification-commands) and record counts, existing failures and dependency-related skips. Identify tracked tests that will run from a fresh clone.
- [x] Run [first_run.py](../tutorials/first_run.py) against a pinned image. Record initial/final ticks, resource ownership and startup timings. Capture a short trajectory and representative live frame.
- [x] Repeat a seeded baseline and identify which outputs must match exactly and which require documented tolerances. Save totals, event order and field names for later comparisons.

- [ ] **Pass** — A second developer can reproduce the ten-tick run and locate the reference fixtures, test report, compatibility matrix and performance budget. *Open: needs a second developer. Everything they have to find is in place.*

**Evidence** — [Validation report, C00](validation.md#c00-baseline-and-public-contracts), 31 December 2026. The performance budgets were set with the first measurements of the package, not before the code changed.

## C01 Installable package

**Build**

- [x] Check distribution-name availability. Add `pyproject.toml`, package metadata, a `src/metsr` namespace, version reporting, a wheel and source distribution. Reserve the `metsr` command and implement `--help` and `--version`.
- [x] Move or adapt the client, query/control mixins, configuration, launcher, diagnostics and visualization helpers under the package. Replace checkout-relative imports and paths. Preserve existing checkout imports with compatibility shims and document their retirement policy.
- [x] Keep core dependencies minimal. Define `dashboard`, `viz`, `kafka`, `v2x`, `rl` and `sb3` extras, with `full` resolving all supported optional Python dependencies together. Specify separately installed Java/Docker, native radio, CARLA, Scenic, model and data prerequisites. Document any platform-specific exclusions.
- [x] Implement lazy imports and `metsr.check_installation()`. Package small templates and assets as resources. Keep imports free of downloads, working-directory changes and service startup.

**Validate before proceeding**

- [x] Build both distributions. Install each in a fresh environment and run from outside the repository, including a path with spaces. Remove the source checkout from the import path and inspect the wheel contents.
- [x] Install core alone, every extra separately and `metsr[full]` together on the supported matrix. Run `pip check` and exercise the corresponding imports. Confirm missing optional features give a targeted install hint.
- [x] Import with Docker, Kafka and network access unavailable. Check that sockets, processes, files and the working directory remain unchanged. Run the original client and API suites through legacy imports and compare signatures with C00.

- [x] **Pass** — Both distributions install cleanly, the core works offline, and the full dependency set resolves in one environment for each advertised platform.

**Evidence** — [Validation report, C01](validation.md#c01-installable-package), 31 December 2026.

## C02 Scenarios, data and configuration

**Build**

- [x] Separate scenario inputs from tasks. Add `list_scenarios()`, `list_tasks()`, `list_policies()` and a compatibility lookup covering maps, data and supported controls. Preserve existing [JSON inheritance](run-configuration.md).
- [x] Specify precedence for defaults, parent files, child files and explicit overrides. Normalize names such as `demand_factor` and `rh_demand_factor`, reject conflicting aliases, and replace library-level `sys.exit` calls with actionable exceptions.
- [x] Make paths relative to their config or explicit data root. Support read-only inputs, thin runs, unique writable output directories and independent worker seeds/ports. Save the resolved config, data versions, seed and image digest with each run.
- [x] Provide a small redistributable example. Implement `datasets.list_available()`, download, cache, integrity verification and local registration for larger data. Record source, version, attribution and redistribution permission for each bundled dataset.

**Validate before proceeding**

- [x] Load inherited Town05 and NYC configurations from unrelated working directories. Compare generated properties with the current implementation. Test recursion cycles, missing files, invalid step sizes, conflicting overrides, occupied ports and mismatched seed counts.
- [x] Test a clean download, offline cache hit, interrupted download, corrupt file, unknown dataset and write-protected data root. Confirm inputs remain unchanged and unsuccessful downloads never replace valid data.
- [x] Resolve the same scenario through Python and a saved JSON file. Compare effective settings after excluding generated paths and timestamps. Verify an incompatible task fails before creating a process.

- [x] **Pass** — The same saved inputs reproduce equivalent properties without depending on the checkout location or mutable shared data.

**Evidence** — [Validation report, C02](validation.md#c02-scenarios-data-and-configuration), 31 December 2026.

## C03 Simulation lifecycle

**Build**

- [x] Wrap [preparation and launch](../utils/simulation_launch.py) in `metsr.launch()`. Support Docker first, then the existing local Java and Apptainer paths. Add `metsr.connect()` for already running servers. Expose the underlying client and current query/control methods.
- [x] Implement context management, `tick`, time-based advancement, `reset`, `close` and explicit termination. Track which processes, sockets, files and ports the session owns. Make cleanup idempotent and roll back partial launches.
- [x] Carry forward bounded connection and response deadlines, command IDs, startup timings and fatal diagnostics. Define when reset can reuse a process and when a new seed or changed configuration requires relaunch.

**Validate before proceeding**

- [x] Test successful startup, late heartbeat, malformed response, timeout, duplicate reply, fatal JVM error, slow Docker probe, container removal and interrupted startup. Verify retrying a mutation applies it once.
- [x] Run Town05 from the installed package. Check `tick(10)` advances exactly ten ticks and `advance_seconds(1)` advances ten at 0.1 s per tick. Compare a query and a control response with C00.
- [x] Reset twice, switch configuration, then close twice. Repeat with an exception inside the context and a failed replacement launch. Check for orphan processes, open ports and stale errors.
- [x] Attach to a second, externally started server, disconnect and reconnect. Confirm closing the attached session leaves the server responsive. Repeat the launch smoke test for every advertised backend.

- [x] **Pass** — An installed-package example replaces the setup in `first_run.py` and all ownership, reset and error-path checks pass on the supported runtimes.

**Evidence** — [Validation report, C03](validation.md#c03-simulation-lifecycle), 31 December 2026. Apptainer ran in a Linux container, not on a cluster.

## C04 Portable maps

**Build**

- [x] Define `metsr.Map` and a versioned `map.json` with a map name, version, GeoJSON path, optional SUMO `.net.xml`, ID field, opening center and zoom, trajectory origin, and optional zone, charging, building and thumbnail assets. Support registration, listing, import, export and replacement by version.
- [x] Accept WGS84 `[longitude, latitude]` in decimal degrees. Validate finite coordinates, geometry and IDs. Support `LineString` and `MultiLineString`, preserve string IDs including negative signs and leading zeros, and map custom ID fields to `properties.id`. Specify how each layer handles missing IDs.
- [x] Treat camera center/zoom, trajectory encoding origin (`initial_x`, `initial_y`), and the network projection/offset as separate settings. Fit bounds by default. Distinguish an explicit zero from an omitted value. Resolve the actual encoded origin from each recording or live manifest.
- [x] Add a preview that compares GeoJSON with SUMO edges using `projParameter` and `netOffset`. Report unmatched links, suspicious shifts and coordinate units. Allow display-only maps. Require a routable network to start a new traffic simulation.
- [x] Validate uploaded packages before registration. Reject path traversal, missing members, duplicate names without confirmation and unsupported sizes. Store an immutable copy or a versioned reference in each run.

**Validate before proceeding**

- [x] Recheck all nine GeoJSON/SUMO pairs in [data/CARLA](../data/CARLA). The current reference set has 2,776 matching feature IDs. Check duplicates, missing IDs and geometry separately.
- [x] Measure endpoint distances on each CARLA town. Use a deliberately shifted synthetic network to verify that the preview reports the direction and magnitude of a mismatch.
- [x] Test automatic fit, explicit center/zoom, origin `(0, 0)`, reversed coordinates, projected meters passed as degrees, malformed geometry, duplicate IDs, a missing network and a large Town12 file. Verify the preview remains usable and errors identify the offending feature.
- [x] Round-trip sample positions through the [binary encoder](../utils/visualization/protocol.py) and viewer decoder. Check per-axis error against half a quantization unit plus floating-point tolerance. Change the camera and confirm decoded positions stay fixed.
- [x] Export and import on a second machine or directory. Confirm paths resolve within the package, the registered version survives a restart, and a failed import leaves the previous map intact.

- [x] **Pass** — A user can register an unfamiliar map, see the correct extent, distinguish preview-only from launch-ready inputs and inspect spatial or ID mismatches before starting a run.

**Evidence** — [Validation report, C04](validation.md#c04-portable-maps). All nine CARLA towns have a median endpoint distance below 2 m. The synthetic shift test detects an offset of 2 m west and 17 m north.

## C05 Custom maps in METS-R Vis

**Build**

- [x] Agree on a versioned map descriptor between HPC and METSR_VIS. Serve the chosen map through the dashboard and support a viewer entry such as `?MapConfig=/maps/my-city/map.json`. Keep numeric `Map` IDs and stream and vehicle selection parameters working.
- [x] Update the viewer source to load runtime GeoJSON, normalize features, apply the opening view and rebuild the road index against `roadIdDictionary`. Make initial load, map switching, reset view and follow-vehicle behavior consistent. Support missing metrics without assigning them to another road.
- [x] Use the same loader for live and recorded trajectories. Package or pin compatible viewer assets, decoder workers and styles. Document offline behavior and a clear error if the installed viewer cannot read a requested map version.

**Validate before proceeding**

- [x] In a real browser, load a new map without rebuilding the viewer. Test initial center, automatic bounds, zoom, pan, reset, ego follow and switching twice while an earlier load is delayed. The last selection must win.
- [x] Stream known vehicles and two roads with distinct speeds, flows and energy values. Verify tooltips by road ID, including reordered features and an unknown ID. Repeat at the same recorded tick in replay.
- [x] Test built-in map IDs 8 and 14, retired IDs, existing visualization versions 8 and 9, a missing file, invalid descriptor, a disconnected stream and a map with no active vehicles. Verify no silent fallback to an unrelated map.
- [x] Run the existing viewer and motion tests. Save browser screenshots and the matching viewer build identifier for one built-in map and one imported map in both live and replay modes.

- [x] **Pass** — A new user map works in both modes with the same coordinates and road metrics. Existing dashboard links and legacy recordings still work.

**Evidence** — [Validation report, C05](validation.md#c05-custom-maps-in-mets-r-vis), 31 December 2026. The viewer change is a [patch in this repository](../viewer/README.md). METSR_VIS does not have it yet.

## C06 Simulation clock and shared state

**Build**

- [x] Give the session sole responsibility for advancing the simulator. Represent traffic ticks, radio exchanges, metric sampling, display frames and RL decisions as integer tick schedules. Document start/end sampling, simultaneous events, partial final intervals and invalid cadence handling.
- [x] At a decision boundary apply the action once, advance to the next due tick, read state, resolve radio events due by that time, calculate metrics and expose the next observation. Publish display updates independently of the browser's speed.
- [x] Share compatible snapshots by episode, tick, coordinate system, ownership-qualified identity, completeness and requested fields. Distinguish an observed empty fleet from a failed query. Invalidate snapshots and event cursors on reset, load or reconnect.
- [x] Use [advance_and_snapshot](../models/control_APIs/control_simulation.py) for supported ride-hailing steps when no intermediate work is due. Provide an equivalent fallback. Record RPC counts, wait times and actual tick deltas.

**Validate before proceeding**

- [x] With a 0.05 s tick, 0.1 s radio interval, 0.5 s metric interval and 5 s decision, verify 100 ticks, 50 exchanges, 10 samples and one decision, excluding the initial sample. Run many intervals and check for drift.
- [x] Test a non-integral cadence, paused simulation, partial horizon, delayed reply, duplicate command, reset mid-run and a final event on the decision boundary. Check ordering and that actions and rewards occur once.
- [x] Compare optimized and fallback traces on the same seed. Count fleet queries when consumers coincide. Verify projected radio coordinates are never reused as geographic display coordinates and stale or incomplete snapshots never become valid observations.
- [x] Repeat with dashboard off, on, slow and disconnected. Verify identical action/tick traces and domain metrics within C00 tolerances. Compare throughput and memory against the recorded budget.

- [x] **Pass** — All consumers see their scheduled state, display load cannot change simulation results, and no intermediate radio or decision event is skipped.

**Evidence** — [Validation report, C06](validation.md#c06-simulation-clock-and-shared-state), 31 December 2026.

## C07 Dashboard entry point

**Build**

- [x] Implement `metsr dashboard`, `dashboard=True` and `metsr.Dashboard(...)` using [shared dashboard utilities](../utils/dashboard/README.md). Expose the local URL, explicit browser opening, live monitoring and interactive control. Start without CARLA, Kafka or a running simulator.
- [x] Build the experiment form for scenario, map import/preview, demand, fleet, controllers, seed, time step, horizon, resources and output. Add optional settings as their modules become available. Allow launching, attaching, exporting resolved JSON and generating an equivalent Python example.
- [x] Add map, traffic, ride-hailing, energy, performance and experiment panels. Register optional training, V2X and CARLA panels. Support configurable cadence and visibility, clear units, empty/error states, bounded update queues and reconnect.
- [x] Queue start, pause, resume, single step, reset and stop against a session/run ID. Acknowledge commands after application. Make monitoring read-only by default for training and external sessions. Restrict local file serving and uploads to allowed assets.

**Validate before proceeding**

- [x] Launch the installed CLI outside the checkout. Create a Town05 run and a custom-map run through the form. Re-run exported JSON and Python examples and compare effective settings, initial view and tick traces.
- [x] Test double-clicks, stale commands after reset, two browser tabs, occupied ports, refresh, browser closure and reconnect. Verify pausing freezes simulation time and single step advances exactly the requested interval.
- [x] Compare panel values to known simulator responses. Fold panels and confirm display-only work stops while required metrics continue. Check a slow browser, unavailable optional features and invalid uploads.
- [x] Exercise keyboard navigation, readable contrast, small laptop and wide screens. Confirm failures explain the recovery action and sessions close without leaving servers or containers running.

- [x] **Pass** — A new user can launch, inspect, control, export and reproduce a run entirely from the dashboard. Python and dashboard runs agree on the same configuration.

**Evidence** — [Validation report, C07](validation.md#c07-dashboard-entry-point), 31 December 2026.

## C08 Recording, replay and reports

**Build**

- [x] Define a run directory with a versioned manifest, resolved config, map reference, software versions, seeds, timestamps, units, trajectory chunks, metrics, events, optional video and completion status. Reserve locations for radio traces, policy checkpoints and worker logs.
- [x] Expose `save_report`, `dashboard.replay` and `dashboard.compare`. Provide a self-contained HTML metrics report, CSV export and a portable replay bundle. Document which assets each export includes.
- [x] Align plots, trajectory frames, optional camera video and events by simulation time. Preserve run-local and external clock offsets. Flush records before teardown and mark partial runs explicitly.

**Validate before proceeding**

- [x] Record a live run, move its bundle, stop all simulators and replay it offline. Compare first, middle and last ticks, vehicle IDs, positions, map extent and totals. Test seek, pause, playback speed and replay of a different map.
- [x] Generate a report from a hand-calculated two-run fixture. Compare chart values, CSV, final counters, missing values, labels and units. Open the HTML with network access disabled.
- [x] Interrupt recording, remove a chunk and supply an unsupported version. Confirm recovery reports the last valid tick, incomplete results remain labeled and a failed export cannot overwrite an earlier good run.

- [ ] **Pass** — A colleague can reproduce the recorded view and reported metrics without the original workstation, running simulator or an active dashboard. *Open: needs a colleague with another computer. The same steps work from another folder on this one, without the simulator.*

**Evidence** — [Validation report, C08](validation.md#c08-recording-replay-and-reports), 31 December 2026.

## C09 Kafka telemetry

**Build**

- [x] Separate Kafka telemetry settings from the radio backend. Define how legacy `v2x` Booleans map to existing simulator telemetry and how conflicting settings are reported. Preserve existing [Kafka topics and broker options](v2x.md).
- [x] Package the producer and consumer adapters, topic setup, readiness checks, timeouts, shutdown and optional local service management. Support external brokers. Document topic schemas, run identification, consumer offsets and handling of duplicates or lag.

**Validate before proceeding**

- [x] Run the Kafka client suite. With a dedicated broker, publish and consume known BSM, travel-time and energy records. Verify units, vehicle identity, simulation time and separation of two runs.
- [x] Start with telemetry disabled, disconnect a broker, restart it and test a slow consumer. Verify the configured failure policy, observability of any gaps, bounded buffering and clean shutdown. Check that an existing broker stays available.
- [x] Confirm telemetry works with no OMNeT++ bridge. Execute the four combinations of Kafka and radio at C11 once both implementations are available.

- [x] **Pass** — Kafka works independently, existing configurations retain their documented behavior, and a telemetry fault cannot silently change the simulation clock.

**Evidence** — [Validation report, C09](validation.md#c09-kafka-telemetry), 31 December 2026.

## C10 V2X radio and message delivery

**Build**

- [x] Expose `metsr.V2X`, backend discovery and readiness diagnostics around [V2XCollector](../utils/dashboard/v2x.py), [VeinsClient](../clients/VeinsClient.py) and the existing process manager. Allow collection with no dashboard or Kafka.
- [x] Support managed per-trial processes and externally owned endpoints. Verify backend identity during handshake and each exchange. Record the reported implementation, radio seed, scenario clock, bridge clock, capabilities and logs.
- [x] Implement ego-neighbor and bounded all-pairs traffic, transmit limits, continuous traffic, `send_bsm`, broadcast, per-receiver inboxes and summaries. Preserve sender identity, recipient, packet ID, send time, receive time, payload and loss reason.
- [x] Support J2735-aligned JSON and optional UPER with matching user-supplied schemas. Separate requested receiver deliveries, physical transmissions, modeled transmissions, pending, dropped and received events. Define delivery rate over resolved links and the latency percentile window.
- [x] Preserve full JSONL traces and bounded display history. Define end-of-run handling of pending packets, duplicate deliveries and late packets from a prior episode. Never silently replace an unavailable backend.

**Validate before proceeding**

- [x] With a fake bridge, inject successful, delayed, lost, duplicate, out-of-order and unresolved packets. For three received, one dropped and two pending links, verify a 75% resolved delivery rate. With no resolved links the rate is unavailable. Recompute latency statistics from the same window.
- [x] Verify unicast, a broadcast to several receivers, selection radius, disappearing vehicles, private/public ID collisions, empty selection, capacity exhaustion, codec errors, timeouts and a reported backend mismatch.
- [x] Use the [bridge setup guide](../omnetpp_bridge/README.md) to run each row below with a pinned build and known traffic. Retain handshake, radio log, packet trace and summary per backend.

| Backend | Required native check |
|---|---|
| `abstract` | Verify deterministic analytical delay/loss fixtures and label results as modeled. |
| `veins` | Verify IEEE 802.11p reception events and distinguish a broadcast transmission from its receiver outcomes. |
| `sim5g_pc5` | Verify LTE D2D multicast and UE capacity over all distinct identities in a trial. Report the implemented fidelity limits. |
| `sim5g_uu` | Verify the infrastructure-mediated path and its implementation token. Inspect receiver events and reported timing. |

- [x] Repeat identical managed trials with fresh processes and clocks. Attach twice to an external bridge and verify clock continuity, run-local isolation and that disconnecting never terminates it. Require a fresh external instance for independent trials when state cannot rewind.

- [x] **Pass** — Each advertised backend has a verified native trace. The summary agrees with packet evidence, and radio operation is independent of the UI.

**Evidence** — [Validation report, C10](validation.md#c10-v2x-radio-and-message-delivery), 31 December 2026. UPER was tested with a small schema written for the tests, because the licensed schemas were not available.

## C11 Dashboard integrations and co-simulation

**Build**

- [x] Add radio backend selection, ownership, cadence and limits to the launcher. Provide a live communication map, inbox/outbox, send-once and continuous controls, delivery counters, latency and trace export. Route manual transmissions through the scheduler.
- [x] Keep CARLA and Scenic extensions separate from the general dashboard. Adapt the [Scenic runner](../demo/scenic_dashboard/support/experiment_runner.py) and [CARLA integration](carla.md) for cameras, LiDAR where available, ego telemetry, recording, scenario controls and outcomes.
- [x] Verify map versions, local/projected meters versus geographic degrees, ego identity, actor lifecycle and fixed time steps at startup. Allow a co-simulator to own the clock through an explicit adapter.

**Validate before proceeding**

- [x] Run a small moving fleet with Kafka/radio both off, Kafka only, radio only and both on. Repeat with the dashboard closed and open. Check service ownership, event counts and the absence of duplicate messages.
- [x] Send a message in both directions from the UI. Verify the receiver, time, status and latency against the JSONL trace. Hide the panel and freeze its event log. Confirm radio exchanges and recording continue. Reject old-run commands and departed vehicles.
- [x] Run existing Scenic dashboard, camera, cadence and bridge tests. In a compatible CARLA/Scenic environment run one short synchronized case, compare projected positions, control timing, video frames and recorded outcomes. Test mismatched steps, server loss and teardown.
- [x] Start a plain METS-R run without any optional co-simulation installation. Verify import, launch and replay still succeed.

- [x] **Pass** — Communication and co-simulation work through the shared session with one clock owner. Closing an optional panel leaves the experiment intact.

**Evidence** — [Validation report, C11](validation.md#c11-dashboard-integrations-and-co-simulation), 31 December 2026.

## C12 First Gymnasium environment

**Build**

- [x] Implement `metsr.make()` and `MetsrEnv` with declared observation/action spaces, `reset(seed, options)`, `step(action)`, `render()` and `close()`. Define hooks for observing state, applying actions, computing reward and overriding a reward function.
- [x] Specify `TaxiRebalancing-v0`. Use a fixed zone ordering, idle supply, waiting requests, future supply and time features. Specify how bounded actions become integer repositioning commands, handle ties and available stock, and keep dispatch and charging behavior fixed across policies.
- [x] Build a four-zone fixture with explicit fleet, request stream, travel times and expected outcomes. Add a larger [NYC RL configuration](../configs/metsr_config/run_interactive_NYC_RL.json) example. It starts with zero taxis and no endogenous ride-hailing demand, so initialize supply, demand and the controllers the scenario delegates.
- [x] Define reward terms with units and signs, including waiting, abandonment and empty travel. Use interval changes for cumulative counters. Report raw components, actual moves, rejections, seed and tick range in `info`.
- [x] Define task termination versus a time-limit truncation. Propagate seeds to the simulator, requests and policy. Document relaunch when required. Surface connection or server failures as errors.

**Validate before proceeding**

- [x] Run the Gymnasium and SB3 environment checkers. Verify reset and step signatures, shapes, dtypes, bounds, finite rewards and deterministic zone ordering, including nonconsecutive zone IDs.
- [x] Calculate one four-zone transition by hand and compare requests, vehicle movements and every reward term. Check no-op, oversized and invalid actions, empty zones, an unreachable destination, partial command acceptance and request expiration.
- [x] With 0.2 s ticks and 300 s decisions, verify 1,500 ticks per step. A one-hour time limit should truncate after 12 decisions absent earlier termination. Confirm final observations and that no extra action is applied.
- [x] Repeat the same seed and actions across resets and a fresh process. Change the seed and verify the intended stochastic inputs change. Check for leaked vehicles, pending requests and stale totals.
- [x] Run a short live NYC case with nonzero fleet and requests. Verify a custom reward changes the returned reward while leaving the underlying transition unchanged.

- [x] **Pass** — The reference task passes both environment checkers and produces auditable transitions on the small and NYC fixtures.

**Evidence** — [Validation report, C12](validation.md#c12-first-gymnasium-environment), 31 December 2026.

## C13 Policies and benchmarks

**Build**

- [x] Define a `predict(observation, deterministic=...)` interface and adapter for learned, heuristic and optimization controllers. Include recurrent state/reset handling where supported.
- [x] Implement no-rebalancing, greedy and min-cost-flow baselines. Document assumptions, feasibility constraints, solver dependencies and deterministic tie breaking. Give compared policies the same permitted observations.
- [x] Add `metsr.evaluate()` and `metsr.benchmark()` with matched scenario/seed pairs, separate training and evaluation seeds, per-episode results, summaries, plots and CSV export. Define served demand, abandonment, waiting-time denominator, empty distance and energy metrics.

**Validate before proceeding**

- [x] Compare each baseline to a known four-zone solution. Verify vehicle conservation, inaccessible routes, zero supply, excess demand, deterministic ties and no-op behavior.
- [x] Run two policies on the same seeds in reversed order. Confirm identical starting demand/fleet, independent results and a single result for each policy/seed pair. Report incomplete episodes explicitly.
- [x] Recompute totals, per-seed differences and aggregate statistics manually from a small fixture. Test zero denominators, unmatched seeds and failed runs. Check console, CSV and plot values agree.

- [x] **Pass** — One command produces a repeatable comparison whose metrics can be traced to individual episodes and source events.

**Evidence** — [Validation report, C13](validation.md#c13-policies-and-benchmarks), 31 December 2026.

## C14 Stable-Baselines3 training

**Build**

- [x] Add a minimal PPO example for the reference environment, including `MultiInputPolicy` for dictionary observations, `learn`, `predict`, save, load, evaluation and a short CPU smoke configuration. Keep SB3 optional.
- [x] Implement `DashboardCallback`. Record training progress, episode reward, available loss/entropy fields, throughput and transport metrics. Label optimizer updates, environment steps and simulated seconds separately.
- [x] Save policy metadata, task version, zone ordering, observation/action schemas, normalization state and training seeds. Specify what a checkpoint restores, including which simulator state must be saved separately.

**Validate before proceeding**

- [x] Train through at least two complete rollout/update cycles. Check for valid actions, finite losses and rewards, policy parameter updates and episode resets. Keep smoke-test success independent of whether PPO beats a baseline.
- [x] Reload in a clean process and compare deterministic predictions on fixed observations. Resume training and confirm counters advance. Reject incompatible zone ordering or observation dimensions.
- [x] Run identical evaluation episodes with and without the callback. Match reported reward and transportation totals to the recorded episode. Disconnect the browser mid-rollout and verify training continues.
- [x] Compare the saved policy and a heuristic on held-out seeds through C13. Verify both use identical evaluation conditions and neither modifies the training dataset.

- [x] **Pass** — A user can train, save, reload, monitor and evaluate a real SB3 policy from the installed package.

**Evidence** — [Validation report, C14](validation.md#c14-stable-baselines3-training), 31 December 2026.

## C15 Parallel simulations

**Build**

- [x] Implement `metsr.make_vec_env()` with one simulation, process budget, WebSocket, seed, port and run directory per worker. Share only read-only input data. Create clients inside workers and support process spawning on Windows.
- [x] Adapt the single-environment Gymnasium API to SB3 vector reset/step behavior. Preserve terminal observations, timeout information, per-worker reset details and deterministic seed allocation.
- [x] Provide one dashboard per experiment. Aggregate metrics with explicit denominators, allow selecting a worker to view, and keep worker commands and outputs isolated. Define failure, cancellation and retry behavior.

**Validate before proceeding**

- [x] Compare one vector worker to a single environment using identical actions. Run two and four workers, including simultaneous resets, unequal episode lengths and one early termination. Check shapes, final observations and isolation.
- [x] Run a vector PPO update. Compare the same policy and seed set sequentially and in parallel. Check exactly one episode record per planned run and verify aggregate metrics against worker totals.
- [x] Force a port collision, startup failure and mid-step worker exit. Ensure errors identify the affected worker, surviving sessions follow the configured policy and cleanup leaves no owned services or temporary locks.
- [x] Record wall time, simulated seconds per wall second, memory and RPCs for one, two and four workers on the same hardware. Repeat with dashboard aggregation. Compare with C00 and report the point where scaling stops improving.

- [x] **Pass** — Parallel evaluation preserves per-seed results, vector training handles resets correctly and resource use is documented.

**Evidence** — [Validation report, C15](validation.md#c15-parallel-simulations), 31 December 2026.

## C16 V2X-aware learning

**Build**

- [x] Define `monitor`, `observe` and `control` modes. Monitoring collects evidence only. Observation mode supplies messages received by the decision time. Control mode adds supported communication actions with explicit scheduling and resource limits.
- [x] Implement a small `ConnectedTrafficSignal-v0` fixture with a fixed intersection, known signal transitions, connected vehicles and a defined receiver. Specify how the chosen backend represents that receiver. If roadside units are unsupported, use an explicit supported receiver model and document its limits.
- [x] Add bounded message arrays, receiver scope, age, validity masks and expiry. Keep ground truth for evaluation separate from policy inputs. Log transportation and communication reward terms individually.
- [x] Support a joint mobility/communication experiment with controllable message cadence or recipient selection. Validate each requested action against backend capabilities. Define an SB3-compatible action encoding for the reference example.

**Validate before proceeding**

- [x] Replay a packet received just before, exactly at and just after a decision boundary. Verify visibility only at or after delivery. Test lost, duplicate, expired, pending and cross-episode messages. Check masks and age at each decision.
- [x] Change a hidden neighbor's true state without delivering a new message. Verify the agent's message observation remains unchanged. Compare radio disabled versus monitor mode using the same traffic policy and seed.
- [x] Test legal signal transitions, invalid recipient, message-budget exhaustion, backend failure and a manual UI send during a training episode. Reject or explicitly record interventions. Verify the reward against a hand-calculated event sequence.
- [x] Run a rollout using the analytical backend and at least one packet-level backend. Compare policy input timestamps, actions and rewards against saved traces. Record differences in modeled versus simulated delivery.

- [x] **Pass** — Packet timing affects only the intended observations and actions. An independent reader can reconstruct what the agent knew at each decision.

**Evidence** — [Validation report, C16](validation.md#c16-v2x-aware-learning), 31 December 2026.

## C17 Integrated release

**Build**

- [x] Add continuous integration for import, builds, unit tests and deterministic fixtures. Run browser, Docker, Kafka, native radio and co-simulation jobs on compatible hosts. Track which combinations were actually verified.
- [x] Publish installation instructions in the release candidate, a migration guide for existing imports/JSON, public API documentation, compatibility tables, troubleshooting and examples for core, custom maps, dashboard, radio, training and comparison.
- [x] Prepare a versioned wheel, source distribution, asset manifest, release notes and supported dependency matrix. Review bundled data, viewer, model and software redistribution permissions. Keep credentials, machine-specific paths, large checkpoints and generated sessions out of the distributions.

**Validate before proceeding**

- [x] From a clean environment, install the candidate wheel with `[full]`, run dependency checks and complete the following acceptance journeys with documented prerequisites. Repeat the core-only journey from the source distribution.

| Journey | Acceptance evidence |
|---|---|
| Core Python | Import offline, start Town05, advance ten ticks, query a vehicle, close, then attach to an external server and leave it running. |
| Dashboard and maps | Import a new map, set center/zoom, validate alignment, launch, pause, record, export Python and reopen the replay from another directory. |
| Radio and telemetry | Run the Kafka/radio matrix, send a BSM from the UI, reconcile the receiver trace and replay the communication results. |
| RL and benchmarking | Train a small PPO policy, reload it, compare against two baselines on the same held-out seeds, repeat with multiple workers and export results. |
| Combined run | Use an imported map with compatible traffic, dashboard, radio and a connected controller. Compare received messages, displayed metrics and the saved episode at the same tick. |
| Co-simulation | Start a compatible CARLA/Scenic case, record its camera and radio data, end the trial and verify resource ownership. |

- [x] Repeat a representative run through multiple resets and a prolonged session. Track memory, open handles, output growth, tick drift and display overhead against C00. Test interruption at startup, during execution and while saving.
- [x] Verify the source checkout's original tutorials, notebooks and demos still work within their documented prerequisites. Compare behavior against C00. Check every published example from a clean directory and inspect all test skips.

- [ ] **Pass** — The candidate has evidence for every advertised capability. Document unresolved limitations and withhold unsupported claims. Package publication is a separate release action. *Open: the checks pass here, but the workflow has not run on GitHub, and C00 and C08 wait for a second person.*

**Evidence** — [Validation report, C17](validation.md#c17-integrated-release), 31 December 2026. The workflow was rehearsed in local Linux containers.

## C18 Additional transportation tasks

**Paused with three tasks validated.** The table records the C18 environments available in METS-R 2.0. Each uses the C12 environment hooks and has a versioned task, a compatible scenario, a baseline and a runnable example.

| Task | Decision model | Validated cases |
|---|---|---|
| `TaxiDispatch-v0` | Assign eligible taxis to waiting requests. | Double assignment, expired requests, partial failures and passenger accounting |
| `EVCharging-v0` | Choose chargers and dispatch eligible vehicles. | Capacity, queues, state of charge, taper, target level, service resumption and other vehicle classes |
| `TrafficSignal-v0` | Choose phases with minimum durations. | Intergreen timing, disallowed transitions, queue changes and delay at a scripted intersection |

- [x] Expose these tasks through Python and the dashboard with dependencies and incompatible combinations listed.
- [x] Run the C12 checker, seeding, reset and invalid-action tests, scripted episodes, learner rollouts and paired baseline comparisons for these three tasks.
- [x] Register a [custom environment](../tutorials/custom_task.py) outside the checkout, run it through `make`, evaluate a baseline, override the reward and export its configuration. Verify that incompatible scenarios fail before launch.

**Evidence** — [C18 validation and task traces](validation.md#c18-additional-transportation-tasks) and [checks after the review](validation.md#checks-after-the-c18-review), 31 December 2026.

## Future work

These items are deferred. The designs, dependencies and validation criteria below are retained for a future planning cycle.

### Remaining C18 environments

| Future task | Build the decision model | Required domain test |
|---|---|---|
| `DynamicPricing-v0` | Apply bounded zonal multipliers to seeded demand. | Verify demand response, price at booking, cancellation, revenue and zero-demand intervals against a fixed ledger. |
| `EcoRouting-v0` | Select feasible routes using travel and energy costs. | Check connectivity, lane restrictions, unreachable destinations and trip-level energy accounting. |
| `BusScheduling-v0` | Adjust departures or headways within fleet constraints. | Check vehicle reuse, missed departures, capacity, waiting time and headway regularity. |
| `LaneManagement-v0` | Apply time-bounded access rules by vehicle category. | Check eligibility before, during and after a rule and verify routing respects the active restrictions. |
| `JointMobilityCommunication-v0` | Promote the C16 joint-control example to a versioned benchmark. | Hold mobility constant while changing message actions, then reverse the experiment. Verify independent cost components and joint limits. |

**Checklist for each future environment**

- [ ] Use the C12 hooks and register a versioned task in Python and the dashboard. Document compatible scenarios, dependencies, data license, setup, controller ownership, observation and action spaces, units, reward formula, decision interval and termination rules. Supply a simple baseline and a runnable example.
- [ ] Repeat C12's checker, seeding, reset and invalid-action tests. Run a scripted episode with a known result, one supported learner rollout, a paired baseline comparison and the domain test above.
- [ ] **Pass per task** — Attach a fixture, checker output, trace, metrics comparison and example before marking that environment complete.

### C19 Multi-agent control

**Future task · Requires C17.** C15 runs independent simulations in parallel. C19 would let multiple agents control one shared simulation.

**Build**

- [ ] Define agent IDs, grouping, shared versus local observations, per-agent rewards, entry/exit, missing actions, conflict resolution and a shared terminal condition. Document how simultaneous actions are committed once per joint decision.
- [ ] Add a two-intersection example with a shared traffic world. Expose agent selection in the dashboard and record individual actions and joint performance.

**Validate before proceeding**

- [ ] Reverse action submission order. Verify the same transition under the declared conflict policy and exactly one world advance. Test an absent agent, an invalid action, a departing agent and a reset.
- [ ] Confirm one agent cannot see another's private observations or undelivered packets. Compare aggregate reward with the documented individual contributions and rerun the example on held-out seeds.

- [ ] **Pass** — Joint decisions are reproducible, each agent receives only its permitted inputs, and the single-agent API remains compatible.

### C20 Remote workers and HPC

**Future task · Requires C17.** Extend the local workers from C15 to run experiments across hosts and recover interrupted jobs.

**Build**

- [ ] Extend C15 with a serializable job description covering image digest, input hashes, scenario, task, policy version, seed, resources, timeout and artifact destination. Support remote attachment and a documented cluster submission path such as Apptainer.
- [ ] Add worker health, unique job and attempt IDs, bounded retries, cancellation, result collection and resume from completed episodes. Display progress and host-specific resource use without requiring a browser on each worker.

**Validate before proceeding**

- [ ] Run the same seed matrix locally and across at least two workers on separate hosts. Compare results by policy/seed and verify data versions, unique output paths and host attribution.
- [ ] Interrupt a worker and the coordinator independently. Resume the batch, reject duplicate completions, distinguish retries from new seeds and verify no valid results are overwritten. Confirm cancellation preserves unrelated jobs.
- [ ] Compare throughput, startup, network transfer, memory and storage against C15. Test missing inputs, incompatible image versions, limited resources and loss of dashboard connectivity.

- [ ] **Pass** — A distributed batch survives interruption and produces one validated result per planned experiment with complete provenance.

## Verification commands

These commands apply to the **current checkout**. Run the relevant suites from the repository root. The [development guide](development.md) lists native prerequisites and narrower discovery commands.

```bash
python -m unittest discover -s clients/tests -v
python -m unittest discover -s models/tests -v
python -m unittest discover -s utils/tests -v
python -m unittest discover -s utils/dashboard/tests -v
python -m unittest discover -s configs/scenic_config/tests -v
python -m unittest discover -s demo/scenic_dashboard/tests -v
python -m unittest discover -s omnetpp_bridge/tests -v
python -m unittest discover -s src/metsr/tests -t src -v
```

The last line runs the tests of the package. Its live, browser, radio and CARLA tests are skipped until you [prepare what they need](development.md#check-a-real-simulator).

Run `python tutorials/first_run.py` separately when Docker is available. This launches a live simulator. For later gates, use the [visualization](visualization.md), [V2X](v2x.md), [CARLA](carla.md) and [Scenic dashboard](../demo/scenic_dashboard/README.md) guides to prepare the required runtimes.

Build from the repository root with `python -m build`. In a fresh virtual environment outside the checkout, use the actual wheel path in place of the example below. Repeat in a separate environment for core and each extra.

```bash
python -m pip install "/path/to/metsr-VERSION-py3-none-any.whl[full]"
python -m pip check
python -c "import metsr; print(metsr.__version__)"
metsr --version
```

## Checkpoint evidence template

Copy this into the issue or pull request for each checkpoint. Use one row per test or supported runtime combination.

| Checkpoint and test | Build, platform and seed | Command or steps | Expected | Observed and counts | Result | Evidence or blocking issue |
|---|---|---|---|---|---|---|
| C03 / live clock | Commit, image digest, OS, seed 42 | Launch Town05 and call `tick(10)` | End tick minus start tick equals 10 | Pending | Pending | Attach run manifest and log |

Record the reviewer and date when the checkpoint passes. If a dependency changes, rerun the affected checks and link the updated evidence.
