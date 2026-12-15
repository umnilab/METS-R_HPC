This is the repository for the HPC module of [METS-R SIM](https://github.com/umnilab/METS-R_SIM). Docker is required, and it is highly recommended to start with the tutorials in the [`tutorials/`](tutorials/) folder. For the latest instructions, please refer to the online [document](https://umnilab.github.io/METS-R_doc).

## Setup

1. Install Python 3.10 or newer, then install the Python dependencies from the repository root:

   ```bash
   pip install -r requirements.txt
   ```

2. Install Docker:

   - Windows/macOS: install [Docker Desktop](https://docs.docker.com/get-started/introduction/get-docker-desktop/).
   - Linux: install Docker Engine and Docker Compose using the Docker instructions for your distribution.

3. Enable localhost access for Docker host networking. METS-R launches the simulator container with Docker host networking (`--net=host`) so the Python clients can connect to simulator ports on `localhost`.

   - Docker Desktop: open **Settings > Resources > Network**, turn on **Enable host networking**, then apply and restart Docker Desktop.
   - Linux Docker Engine: host networking is available by default.

4. Confirm that Docker and Docker Compose are available:

   ```bash
   docker --version
   docker-compose --version
   ```

## Client APIs

Query and control methods are grouped by topic in
[`models/query_APIs/`](models/query_APIs/) and
[`models/control_APIs/`](models/control_APIs/), such as
`query_public_vehicles.py` and `control_taxi.py`. Continue calling them on
`METSRClient` instances, for example `client.query_taxi()` or
`client.reposition_taxi(4, zoneID=3)`.

List every public client API without starting
or connecting to a simulator:

```python
from clients.METSRClient import METSRClient

for api in METSRClient.list_apis():
    print(f"{api['name']}{api['signature']}: {api['description']}")

taxi_controls = METSRClient.list_apis(category="control", topic="taxi")
```

Each entry includes `name`, `signature`, `description`, `category`, `topic`, and
the defining `module`. Categories are `query`, `control`, and `client`; topics
match the topic filenames without the `query_` or `control_` prefix. Client
methods such as `start_viz()` and `render()` remain available. Their live stream
startup, frame queries, browser delivery, and shutdown are implemented in
[`utils/visualization/client.py`](utils/visualization/client.py), inherited by
`METSRClient` without forwarding wrappers.

The live manifest includes `stepSize`, the simulation seconds per tick (for
example, `"stepSize": 0.1`). `start_viz()` reads it from the client configuration
or `Data.properties`, with a 0.1-second fallback when neither is available.
Use `start_viz(step_size=0.05)` to override it. `tickInterval` separately specifies
the number of simulation ticks between frames. Callers should pass their configured simulation timestep explicitly.

[`clients/METSRClient.py`](clients/METSRClient.py) implements client state and
workflows directly: configuration tracking and reset/restart decisions, connection
and readiness, request/response retries, RPC profiling, API discovery, and resource
cleanup. Read this file to follow a request, inspect client configuration or
counters, or understand a restart.

Keep implementations to three structural layers: **class → API method →
implementation with shared helpers**. Put the workflow directly in the method;
extract helpers for repeated operations, and avoid chains of single-use private
methods. For example, `send_msg()` validates and sends its request,
`send_receive_msg()` handles retries, and `reset()` contains both the reset and
restart paths. Shared connection, handshake, profiling, and encoding operations
remain helpers. The visualization queries and browser wait used by both rendering
and dashboards are public methods: `query_visualization_vehicles()` and
`wait_for_visualization_client()`.

New simulator commands belong in the query/control topic modules. Core connection
and request logic belongs in `METSRClient.py`; visualization state and behavior
belong in `utils/visualization/`. The client explicitly initializes visualization,
restores it after a restart, and stops it on close. Stateless configuration and
path helpers, log readers, and launch utilities belong in the modules below.

### December 2026 simulator APIs

The client follows [METS-R SIM's updated response schema](https://github.com/umnilab/METS-R_SIM#query-response-schema).
Routes now use `segmentIds` (or `segmentIdLists` for K routes), including physical
roads and connectors. Fetch assigned routes with `query_vehicle_route()`;
`query_cosim_vehicle()` and `query_boundary_vehicle()` no longer include routes.
`activeRoads` and `coSimRoad` identify segments through their `data` records.
Distances are in meters, and ordinary vehicle responses report `entryWaitSeconds`.
For entering queues, compare each item's `departureTick` with the response's
`tick`; a null deadline means entry is unavailable. Time eligibility does not
guarantee an entrance gap.

New lane APIs are `query_lane_access(lanes=None)` and
`set_access_controlled_lane(policies)`. Use existing physical SUMO lane IDs:

```python
client.set_access_controlled_lane({
    "laneOrigId": "edge_0",  # replace with a lane in your network
    "defaultAllowedVehicles": ["all"],
    "rules": [{"beginTick": 100, "endTick": 200,
               "allowedVehicles": ["bus", "microtransit"]}],
})
permissions = client.query_lane_access("edge_0")
```

Policies replace the entire previous policy. Mixed results have response status
`partial`; inspect each record for errors. Route queries accept
`access_category="bus"` (also `private_gv`, `private_ev`, `taxi`, or `microtransit`).
Without a category, the simulator routes for private gasoline vehicles.

`add_taxi`, `add_bus`, `generate_trip`, `generate_trip_between_roads`, and
`initialize_cosim_vehicle` now accept keyword-only `vehicle_mass` (kg),
`battery_capacity` (kWh), `initial_soc` (fraction 0–1), `meters_per_kwh`, and
`energy_parameters` (a dictionary using the simulator's coefficient names).
Values may be scalar or one per request record. Omitted values preserve defaults;
new trips for existing vehicles retain their original parameters. `add_bus`
also accepts `service_type="MICROTRANSIT"` or `"FIXED_ROUTE"`.

Run configurations can set `lane_access_file` to a JSON policy file under
`data/`, and `roundabout_lateral_acceleration` in m/s² (default 2.5).

Recorded simulator trajectories and the live client stream use binary **v9**, which includes each
vehicle's `roadId` as an internal simulation segment ID. It is not an index into
`roadIdDictionary`. Older v8 recordings omitted those bytes even when advertised
in their schemas. The manifest summary exposes `vehicle_road_id_encoding` for
v9. Live query responses do not expose the internal ID, so live frames use `-1`
when it is unavailable. Link records still use dictionary indices.

The locally mirrored dashboard viewer automatically adapts its manifest
validation and binary worker for v9, including cached viewer assets. Existing
v8 recordings remain readable. A separately hosted viewer must also support v9.

Run the opt-in Docker compatibility check with:

```bash
python clients/tests/smoke_latest_sim.py
```

It pulls `ghcr.io/umnilab/mets-r_sim:java25`, starts an isolated Town05 instance without
CARLA or Kafka, exercises queries, stepping, vehicle creation, lane policies,
snapshot restoration, live binary streaming, and recorded trajectory output,
then removes its own container.
The report at `output/latest_sim_validation.json` records the exact image digest,
completed checks, and console errors. See [verification details](clients/tests/README.md).

[`utils/util.py`](utils/util.py) exposes the implementation functions directly
for notebooks and experiment scripts: read configuration, prepare directories,
launch runs, and start/stop visualization. It adds no forwarding wrappers.
Only its Kafka workflow and visualization URL builder are implemented there.
The imported functions have these homes:

| Module | Responsibility |
| --- | --- |
| `utils/primitives.py` | Small value conversions, payload helpers, and socket probes. |
| `utils/configuration.py` | Stateless configuration loading, path normalization, option lookup, and property reading. |
| `utils/simulation_setup.py` | Per-instance properties, data directories, and thin-run preparation. |
| `utils/simulation_commands.py` | Java classpaths, JVM/JFR options, and container resource arguments. |
| `utils/simulation_handles.py` | Launch ownership, timing records, and scoped cleanup. |
| `utils/simulation_launch.py` | Local Java, Docker, and Apptainer launch workflows. |
| `utils/simulation_diagnostics.py` | Read fatal JVM log excerpts and startup phase timings; the client owns caching and polling. |
| `utils/visualization/` | Client visualization methods, binary protocol encoding, file servers, trajectory discovery, and the shared cleanup registry. |

Implementation code imports these modules directly. Helper-only exports from
`clients.METSRClient` have been removed; import helpers from their owning utility
modules. Private helpers formerly imported from `utils.util` also belong here, such as
`utils.simulation_setup._property_override_value` and
`utils.visualization.protocol._viz_chunk`.

The shared Scenic experiment runtime lives in [`scenic_integration/`](scenic_integration/),
with its own [module guide](configs/scenic_config/scenarios/README.md#records-and-implementation-notes).

## Unit tests

The Python test suites use the standard-library `unittest` runner; no separate
test framework is required. Run the commands below **from the repository root**,
using the Python environment where you installed `requirements.txt`. These tests
use mocks, fake simulator objects, and offline fixtures. You do not need running
METS-R, CARLA, or OMNeT++ servers, or Docker containers.

### Run a suite

Choose the suite for the area you changed, or run each command for broader
coverage. Use these explicit discovery paths instead of relying on discovery
from the repository root to find every suite. `-v` prints each test name and result.

```bash
# Client connections, lifecycle, and communication contracts
python -m unittest discover -s clients/tests -v

# Query/control API payloads and responses
python -m unittest discover -s models/tests -v

# Configuration, launch helpers, visualization, and camera utilities
python -m unittest discover -s utils/tests -v

# Shared dashboard components and import boundaries
python -m unittest discover -s utils/dashboard/tests -v

# Scenic runtime, controller adapters, and scenario behavior
python -m unittest discover -s configs/scenic_config/tests -v

# Transit planning, demand generation, and dashboard HTTP behavior
python -m unittest discover -s demo/transit_dashboard/tests -v

# Transit co-simulation, route handling, and CARLA visualization contracts
python -m unittest discover -s demo/transit_cosim/tests -v

# Radio bridge file generation and launch arguments; requires Bash
python -m unittest discover -s omnetpp_bridge/tests -v
```

The transit dashboard also has JavaScript tests. With Node.js 18 or newer,
run these without installing npm packages or opening a browser:

```bash
node --test demo/transit_dashboard/tests/test_app.js
```

### Run selected tests

Use `-p` to select a test file, a dotted Python name to select one test, or
`-k` to filter test names. Add `-f` to stop at the first failure:

```bash
# One file
python -m unittest discover -s clients/tests -p "test_client_lifecycle.py" -v

# One test method
python -m unittest -v clients.tests.test_client_lifecycle.ClientLifecycleTests.test_constructor_waits_for_ready_before_registration

# Tests whose names contain "restart", stopping at the first failure
python -m unittest discover -s clients/tests -k restart -v -f
```

### Optional dependencies and results

Some tests require optional Python packages, local agent sources, or map assets
and are skipped when those prerequisites are unavailable. To exercise the Scenic
co-simulation checks, use an environment with the CARLA Python API and the
METSRSim Scenic fork described in the [Scenic guide](configs/scenic_config/scenarios/README.md).
Checks against installed PCLA agents may also require PyTorch and a PCLA checkout;
set `PCLA_HOME` to that checkout when needed. The bridge script tests use Bash
(Git Bash on Windows) and skip if it is unavailable. None of these offline checks
requires starting the corresponding simulator.

`OK` means the selected tests passed. `OK (skipped=N)` means the executed tests
passed, but the skipped cases were not checked; `-v` shows their reasons.
`FAILED` includes the failing test names and tracebacks and returns a nonzero
exit status. If the result says `Ran 0 tests`, check your working directory,
discovery path, and filename filter before treating the run as a successful check.

## Repository layout

```text
configs/
  metsr_config/     # METS-R run configurations
  scenic_config/    # Scenic scenarios, configuration, and tests
scenic_integration/ # Shared Scenic runtime and simulator adapters
tutorials/          # basic_tutorial.ipynb and advanced_commands.ipynb
demo/               # Versioned application demos and examples
  transit_dashboard/ # Birmingham stop/line/demand planning dashboard
  transit_cosim/    # Town12 Scenic + CARLA visualization extension
  scenic_dashboard/ # METS-R Scenic co-simulation integration
utils/dashboard/    # Reusable dashboard components and profiling requirements
```

For another experiment or application, import the reusable components from
`utils.dashboard`; see the [component guide](utils/dashboard/README.md) for an
independent example and configuration contracts. The shared package does not
import demo launchers. The Scenic experiment dashboard, assets, orchestration,
and tests live in [`demo/scenic_dashboard/`](demo/scenic_dashboard/README.md).
The dashboard's simulation adapters are included in its `support/` package.
Core clients, shared utilities, and the Scenic runtime remain available to all
demos.

## Tutorials and demos

The introductory notebooks are in [`tutorials/`](tutorials/); other runnable examples are in [`demo/`](demo/). Run commands from the repository root so relative paths such as `configs/...`, `data/...`, and `docker/...` resolve correctly. The Python demo entry points resolve repository imports and default paths when launched from another folder.

Recommended starting point:

```bash
jupyter lab tutorials/basic_tutorial.ipynb
```

If JupyterLab is not installed:

```bash
pip install jupyterlab
jupyter lab tutorials/basic_tutorial.ipynb
```

Continue with:

- [`tutorials/advanced_commands.ipynb`](tutorials/advanced_commands.ipynb): command patterns and longer workflows.
- [`demo/security_examples.ipynb`](demo/security_examples.ipynb): security and attack-scenario examples.
- [`demo/security_sim5g_v2x_examples.ipynb`](demo/security_sim5g_v2x_examples.ipynb): Simu5G V2X security examples.

Runnable demo scripts:

```bash
# CARLA/METS-R co-simulation example
python demo/cosim_example.py -r configs/metsr_config/run_cosim_CARLAT5.json -v

# Town05 BSM example; start one OMNeT++ radio backend first
python demo/v2x_veins_example.py -r configs/metsr_config/run_v2x_veins_Template.json
```

## New: CARLA Visualization Integration

This repository now includes enhanced CARLA visualization functionality that allows you to:

- **Start a dedicated CARLA instance** for METS-R simulation visualization
- **Display METS-R vehicles in real-time** within the CARLA environment
- **Automatically synchronize** vehicle positions between METS-R simulation and CARLA
- **Manage vehicle lifecycle** (spawning, updating, cleanup) automatically

### Quick Start with CARLA Visualization

```bash
# Start simulation with CARLA visualization
python demo/cosim_example.py -r configs/metsr_config/run_cosim_CARLAT5.json -v

# Use a different CARLA co-simulation config
python demo/cosim_example.py -r configs/metsr_config/run_cosim_CARLAT1.json -v
```

CARLA settings such as `carla_dir`, `carla_host`, `carla_port`, and `carla_map` are defined in the selected run config under [`configs/metsr_config/`](configs/metsr_config/). `onConnector` becomes false when a vehicle leaves the connector.
Native vehicles near downstream road entries are exposed by
`query_boundary_vehicle(boundary_dist=6.0)` (wire message
`boundaryVehicle`, simulator handler `queryBoundaryVeh`). The updated handler
requires a top-level `boundaryDist` in meters, which the client always sends:

```python
controlled = metsr.query_cosim_vehicle()["data"]
boundary = metsr.query_boundary_vehicle(boundary_dist=6.0)["data"]
if boundary:
    boundary_poses = metsr.query_vehicle(
        id=[vehicle["vehicleId"] for vehicle in boundary],
        private_veh=[vehicle["isPrivate"] for vehicle in boundary],
        transform_coords=True,
    )["data"]
```

Boundary records use the co-simulation vehicle schema but retain native
road/lane IDs and `controlMode="native"`. METS-R selects vehicles strictly less
than `boundary_dist` meters from their current lane's entry, independent of vehicle
length. The distance must be finite and non-negative; zero selects no vehicles.
The client supplies a **6 m default** for existing no-argument calls.`step_carla_metsr_cosim`
automatically mirrors these blockers before each CARLA tick, even with
`display_all=False`, and removes them when they leave the boundary. Their
CARLA actors have autopilot and physics disabled and follow METS-R poses.
Only externally owned vehicles send poses through `teleport_cosim_vehicle`.

## Packet-level V2X Backends

`omnetpp_bridge/` contains separate implementations as several radios:

- `Veins80211p` dynamically creates real Veins 5.3.1
  `Nic80211p`/`Mac1609_4`/`PhyLayer80211p` vehicles driven by METS-R mobility.
- `Sim5gCv2xPc5` uses Simu5G 1.4.4's runnable LTE D2D multicast stack for a
  direct, eNodeB-scheduled transmission and reports each UE receive event.
- `Sim5gCellularUu` as the infrastructure-mediated NR Uu path.
- `AbstractOmnetpp` is available for fast analytical tests.

Build and start exactly one radio backend from WSL:

```bash
cd ~/src/METS-R_HPC/omnetpp_bridge

# Real Veins 802.11p
bash ./build_veins.sh
bash ./run_veins_80211p.sh

# Or network-controlled Simu5G LTE D2D/PC5
bash ./build_sim5g.sh
bash ./run_sim5g_pc5.sh
```

Then run the broadcast BSM example:

```bash
python demo/v2x_veins_example.py \
  -r configs/metsr_config/run_v2x_veins_Template.json \
  --vehicle_source town05_seed --ticks 5
```

The default data format remains a json explicitly labelled `SAE J2735-aligned`.
For real ASN.1/UPER bytes, install `requirements-j2735.txt`, supply your
revision-matched SAE ASN.1 modules, and select strict
`veins_j2735_codec=uper`. See [J2735 UPER setup](omnetpp_bridge/j2735_uper.md) and the
[radio backend guide](omnetpp_bridge/README.md) for requirements, commands, and
the exact fidelity boundaries.

## License

Copyright (c) 2026 UMNILAB.

This repository is licensed by UMNILAB under the Creative Commons Attribution 4.0 (CC BY 4.0) International License. See [LICENSE](LICENSE).
