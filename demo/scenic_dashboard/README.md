# METS-R Scenic co-simulation integration

[Project README](../../README.md) · [Application demos](../README.md) · [Scenic quick start](#quick-start) · [Package dashboard](../../docs/dashboard.md)

A dashboard for Town12 experiments combining METS-R traffic simulation, Scenic
scenarios, CARLA visualization, and PCLA agents or CARLA autopilot.
For an Autoware drive or paired LiDAR and traffic-light tests, follow the [Town01 setup](#autoware-on-town01).

## Quick start

Install the [METS-R package](../../docs/installation.md) in your PCLA environment
with the [METSR2 branch of the Scenic fork](https://github.com/Kv139/Scenic/tree/METSR2)
and the Python CARLA client matching your server. Use `--pcla-dir` or `PCLA_HOME`
to point to PCLA. Run `python -m metsr.demo.scenic_dashboard.main` to inspect
the configuration page before connecting any simulators.

For a wheel installation, run `python -m metsr datasets download carla-town12`
to get the SUMO network. Supply the matching `Town12.xodr` from CARLA using
`--opendrive-map /path/to/Town12.xodr` or the **Connections** panel. A checkout
with the map pair in `data/CARLA/Town12/facility/road` already
has both files. The installed dashboard accepts a saved JSON path or a bundled
example name such as `--config scenic_collection.json`.

1. Start CARLA with Town12 installed. Loading Town12 before starting an experiment
   allows the dashboard to reuse the world when it has no leftover actors.
2. Start the Town12 METS-R server in a separate terminal (requires Docker):

   ```bash
   conda activate PCLA
   python -m metsr.utils.start_blank_sim --config run_cosim_CARLAT12_20hz.json --port 4000
   ```

3. Start the dashboard in another terminal:

   ```bash
   conda activate PCLA
   python -m metsr.demo.scenic_dashboard.main --pcla-dir /mnt/d/git/PCLA --carla-timeout-s 300
   ```

4. Open <http://127.0.0.1:8897/>. Check **Connections**, choose the experiment,
   then click **Start** and confirm. The default controller is CARLA autopilot;
   select a PCLA agent in the dashboard when needed.

Replace `/mnt/d/git/PCLA` with your PCLA checkout. If CARLA runs on Windows and
the dashboard runs in WSL, add `--carla-host 192.168.176.1` when that is your
Windows host address. The default CARLA port is 2000; METS-R uses 4000 with a
0.05-second timestep.

To compare trials with other METS-R experiments, check **Keep each trial as a
METS-R run** in **V2X & recording** (`"recording": {"metsr_run": true}` in a saved
configuration). Each trial then also writes a run below
`<session>/metsr/`, with metrics every simulated second, events, the ego
vehicle's position in both simulators, and the outcome. Before the trial starts,
the clocks, maps and coordinates of CARLA and METS-R are compared, and a
mismatch stops it. Open the runs with `metsr dashboard --output <session>/metsr`
or `metsr replay <run>`. Scenic keeps the clock, and this page works as before.
The setting is off by default.

Use `--no-open-browser` to open the URL yourself, `--dashboard-port 8898` to
choose another port, or `--config path/to/config.json` to load saved settings.
New sessions are saved under `output/scenic_dashboard/sessions/`.
Press **Ctrl+C** in the dashboard terminal to stop it.

To run without live visuals, uncheck **Live visuals & dashboard sync** in
**Configure experiment** before starting the batch. This skips viewer startup,
live maps, preview cameras, telemetry publishing, and panel-control polling.
Simulation stepping, agent-required sensors, formal trial metrics, and saved
results continue. Recording and V2X collection still run when explicitly enabled.
Basic status and cancellation remain available; the browser polls status every
five seconds, and the worker reports startup, trial boundaries, and completion.
The equivalent saved setting is `"performance": {"live_visuals": false}`.

If initialization reports `Failed to generate a multi-road trajectory ... from
mapped segment ...` after upgrading METS-R, an older Scenic router may still
read `roadIds` while the simulator returns `segmentIds`. The dashboard's route
adapter supplies the physical-road sequence expected by that router, filtering
connectors using the simulator's road inventory. It applies to ego, autopilot,
PCLA, and background traffic, including runs with demand disabled. Update
[`utils/dashboard/traffic.py`](../../utils/dashboard/traffic.py) and
[`support/experiment_runner.py`](support/experiment_runner.py), then restart the
dashboard. Run `python -m unittest demo.scenic_dashboard.tests.test_scenic_traffic`
in the Scenic/PCLA environment to check the installed router's compatibility.

For `KeyError: 'cont/660/737'` (or another connector ID) in
`update_bubble_objects`, older Scenic code initialized its vehicle-density
counter with physical roads only. The dashboard's native hook now counts
connector segments as vehicles traverse them, while retaining the physical-road
inventory and normal vehicle promotion. Restart the dashboard after updating
[`support/experiment_runner.py`](support/experiment_runner.py).

If the METS-R map shows no vehicles while the simulation reports active traffic,
an older Scenic client may be sending v8 frames after the dashboard advertises
a v9 manifest. The viewer rejects these with `Chunk schema version 8 does not
match manifest version 9.` The dashboard now adapts stream startup and rendering
together. Update [`support/cosim_runtime.py`](support/cosim_runtime.py) and start
a new experiment to use the fix. Run
`python -m unittest demo.scenic_dashboard.tests.test_scenic_stream` to check
stream compatibility without running the simulators.

## Autoware on Town01

On the installed Windows machine, use the [paired test launcher](../autoware/README.md#start-the-paired-test-on-windows)
to start the simulator, bridge, ROS and dashboard together. For an externally
managed stack, follow these steps.

1. Start empty CARLA Town01 on port 2000, the patched Zenoh bridge and
   Autoware with the Town01 Lanelet2 and point-cloud maps. Follow the
   [ROS and Docker instructions](../autoware/README.md) for the provisioned stack.
   Zenoh advances CARLA at 20 Hz and applies all vehicle commands. Leave the
   Town12 Scenic and METS-R simulators out of this trial.
2. Launch the dashboard in a Python environment with CARLA, the PCLA
   dependencies and Docker CLI access. Restart any older dashboard process
   to load the new worker and configuration.

   ```bash
   python -m metsr.demo.scenic_dashboard.main --pcla-dir /mnt/d/Git/PCLA --config autoware_town01_lidar.json
   ```

3. Choose **Autoware (Town01)** under **Ego controller**. Select **Signalized
   right turn** or **Straight** and check the dedicated ROS container name.
   In **Connections**, set the PCLA directory and the CARLA host reachable
   from the worker. The bridge and the PCLA signal relay must use that same
   server. Confirm **Start experiment**. PCLA replaces the signal relay in
   the selected container.
4. Watch speed, distance to the goal and observed controls. Each session saves
   `results.csv` and `results.json`. Download the request, ROS startup log,
   full frame trace and completed drive summary from **Trial results**.
   The time axis includes startup. The drive budget starts at confirmed
   engagement and lasts up to 90 simulation seconds. A pass requires 40
   consecutive observations below 0.12 m/s within 2 m of the route endpoint.

**Cancel run** stops the worker after cleanup. The worker requests STOP and
clears the route only if ROS accepted this trial's request. It removes the
spawned sensors and vehicle. The external services stay running for the
next trial. Stop them and restart CARLA or restore asynchronous mode before
switching to Town12.

### Paired Autoware LiDAR test

The [LiDAR example](examples/autoware_town01_lidar.json) selects **Straight**,
**Roof LiDAR misalignment** and **Baseline + attack**. The launcher opens
this example by default. Each round drives the same route twice on an empty
Town01 server. The first drive uses the stock roof mount. The second shifts
only CARLA's simulated `top` LiDAR by 0.30 m to the right for six simulation
seconds beginning six seconds after confirmed autonomous engagement. The
sensor returns to its normal pose at the end of the event. The vehicle,
ROS calibration and all other sensors stay unchanged.

Choose a signed offset of 0.05–0.80 m in magnitude. Negative moves left,
positive moves right. Adjust **Event start**, **Duration** and **Repeat
every** in simulation seconds. Zero repeat means one event.
Clear **Baseline + attack** to run only the perturbed drive. Selecting **None** runs an
ordinary drive. The dashboard rejects unsupported sensors and camera
perturbations because this stack uses LiDAR for localization and bypasses
camera traffic-light classification.

Read the **Trial results** table alongside `results.csv` or `results.json`.

| Measurement | Interpretation |
| --- | --- |
| Matched scans | Distinct nonempty localization input scans whose ROS timestamps match a CARLA frame within 2 ms. The measured lateral mount must be within 1 cm of its requested position in the comparison window. |
| Mean and peak position error | Horizontal distance between Autoware map-frame odometry and CARLA ground truth during the comparison window. CARLA positions are interpolated to each odometry timestamp, with the Y axis converted to ROS coordinates. |
| Δ mean error | Perturbed mean minus baseline mean in the same round. Positive means larger localization error. |
| Peak lane offset | Largest distance to the nearest lane center outside junctions over the whole drive. |
| Goal error | Distance to the endpoint at the last observed frame. Arrival requires a confirmed stop. |

Fewer than three matched scans or three matched estimates makes a trial
**inconclusive**. An inconclusive or failed baseline stops the pair. Failed
and cancelled phases retain prior results. The dashboard saves the request,
ROS scan and odometry observations in `startup.log`, observed sensor offsets
and vehicle state in `trace.jsonl`, and the completed summary in each phase's
folder under `autoware/`. A verified perturbation means the input changed
during the test. Examine the error and driving measurements separately to
assess its effect.

### Paired Autoware signal test

Load [the paired configuration](examples/autoware_town01_signal.json) with
`--config`, or choose **Signalized right turn**, **Traffic-light override**
and **Baseline + attack**. Each round repeats the same route with a fresh
vehicle. Clear **Baseline + attack** for just the override. **None** runs a
single drive with CARLA's natural signal cycle.

The example holds the mapped approach light red through startup. At confirmed
engagement the 16 s timer starts. The baseline stays red until the timer ends,
then turns green. The attack forces that simulated light green for the first
16 s. The worker restores the original actor state on exit. Zenoh continues
to control the car and clock throughout.

- All timing uses simulation seconds since engagement. A repeat period of
  zero gives one event. For a red override from the start, set **Reference
  red** to 0. **Off** reaches the ROS signal topic as **Unknown**.
- The target is Town01 signal group 30018 at stop line 30010. The actor ID
  comes from the loaded map. Leave actor ID and search radius at their defaults.
- **Matched frames** counts distinct observations before the front bumper
  crosses the line. The worker checks CARLA state against the requested state
  and the ROS signal topic using the simulation clock at receipt, with up to
  0.15 s lag. Both phases count only the window where the requested override
  differs from the reference. Fewer than three matches makes the result
  **inconclusive**. A failed or inconclusive baseline skips its attack.
- **Stopped before line** includes stationary time after engagement, including
  the initial wait. **Signal / reference** shows the observed and scheduled
  colors at crossing. **Δ crossing** is attack time minus baseline time within
  one round. Negative values mean an earlier crossing. It is blank without two
  verified crossings. Arrival at the goal is a separate measurement.
- Inspect `results.csv` or `results.json` and the per-drive
  `autoware/001_baseline/` and `autoware/002_attack/` directories. Each
  contains the request, ROS observations in `startup.log`, CARLA samples in
  `trace.jsonl` and a completed drive's `summary.json`.

This test changes a simulated traffic light. PCLA relays its CARLA state to
Autoware with camera classification disabled. The ROS observer checks what
appeared on the perception topic. A result here cannot establish visual
stop-sign patch effectiveness. Town12 needs its own aligned point cloud,
Lanelet2 map with stop lines and regulatory elements, and a perception path
that consumes the tested input. The Town01 runner uses one vehicle and
excludes Scenic background traffic, V2X, video recording and congestion scoring.

## Dashboard controls

See [Town12 performance](#town12-performance) for guidance on streaming and
hybrid physics. The separate capacity benchmark in `demo/tracr_demos/benchmark_town12.md`
is available only in local TRACR setups.

Entry points and browser assets live in this directory. Reusable dashboard
components and profiling requirements live in
[`utils/dashboard/`](../../utils/dashboard/README.md). Demo-specific batch
orchestration, agent policies and benchmark data, Town12 defaults, and HTML
adapters live in [`support/`](support/). Shared utilities do not import demos;
other applications can use their public API and supply their own configuration.
METS-R run configurations are in
[`configs/metsr_config/`](../../configs/metsr_config/). Scenic scenarios and
configuration are in [`configs/scenic_config/`](../../configs/scenic_config/),
and shared runtime code is in [`scenic_integration/`](../../scenic_integration/).

The browser opens at `http://127.0.0.1:8897/`. Set the traffic, vehicle encounter,
attack, and number of rounds, then click **Start** and **Yes** in the confirmation
dialog. **No** leaves the configuration editable without starting a simulation.
The simulation runs in a child process; the dashboard continues displaying
progress, logs, results, and the Scenic camera/congestion views.
Fresh configurations use **CARLA autopilot**, no threat, and an unchecked
**Baseline + attack** option. Imported configurations retain explicit choices.
When `scenic.ego_controller` is omitted, CARLA autopilot is used even if an old
`pcla_agent` value remains in the file. Set `"ego_controller": "pcla"` explicitly
to run an AV agent. A file supplied with `--config` overrides the defaults: to
use autopilot with that file, set `"ego_controller": "autopilot"` and select no
AV-only threat (`"security_scenario": "none"`). The agent dropdown is hidden
while autopilot is selected; `--pcla-dir` only supplies the agent installation
path and does not select the controller.

The configuration fits into one compact desktop panel: agent, threat and vehicle
scenario selections, checkboxes, a run summary, and settings buttons. **Run &
traffic** opens rounds, seed, demand and simulation inputs; **Scenario & timing**
opens placement, trigger, event and hazard inputs. Threat details, stop-sign
targets, connections and advanced Scenic inputs have their own windows.
Checking **Edit parameters as JSON** exposes a button for the JSON editor.
**Done** or **Escape** closes a window and retains your edits; invalid fields
reopen their window when you try to start.
During startup and execution, settings windows and their **?** help remain
available in **view-only mode** for the running experiment. Dropdowns can select
alternatives and show their related settings without changing that experiment.
Selections are retained for the next experiment and apply only after clicking
**Start experiment** and confirming. Other inputs and agent-list refresh stay
locked during the run; **Close** or **Escape** returns to the live dashboard.
Use the **Configure experiment** heading to fold the desktop sidebar horizontally
into a narrow strip, giving the live panels more width. **Start** and **Cancel**
move above the live panels while it is folded. Select the strip to restore the
configuration. Narrow screens retain a compact horizontal heading.

The **METS-R VIZ · Ego-centered: On / Off** button in **Live analysis** switches
between following ego and exploring the map freely without reloading the viewer.
It starts on, preserves your zoom when toggled, and keeps your choice across trials
and new batches while the dashboard page remains open.

The live map buffers timestamped vehicle snapshots and plays positions,
headings, and ego following at up to 30 browser frames per second. Packet
arrivals enqueue snapshots without restarting motion. The viewer fills a
**fixed five-second wall-clock buffer** before motion starts. Playback speed
follows an elapsed-time-weighted moving average of source-tick advancement over
the latest five seconds; incoming frame rate is averaged over the same window.
Partially overlapping intervals are clipped and same-time bursts are combined,
so individual fast/slow packets do not abruptly change playback speed. Browser
redraws remain capped at 30 FPS. Intermediate snapshots preserve turns during bursts.
Vehicle IDs retain their ownership namespace and original frame metadata;
births, departures, and teleports take effect at their buffered time boundary.
If the stream stalls, playback holds at its last known position without
extrapolation. Long stalls, trial resets, map changes and reconnects discard
stale history. The queue is bounded to 512 snapshots, enough for five seconds at
normal 10–60 Hz stream rates, with a lag limit and gradual
catch-up after sustained throughput changes. Animation pauses when the page is
hidden and ends when the live view is closed.
Scenic dashboard also sends centimetre-scale coordinates without increasing packet sizes.
Map displays default to two updates per simulation second and network charts
update every five simulation seconds; intermediate animation frames do not
recompute traffic metrics or add simulator queries. Formal fleet observations
remain at 0.1 simulation second intervals.

Live analysis shows the map, cameras, and **Applied ego controls**. The three
control values use up to two decimals. For PCLA, a separate comparison shows
steering before command perturbations and the applied command after stepping.
Negative steering turns left and positive steering turns right. The values are
normalized CARLA commands from −1 to 1. They do not measure wheel angles.

For Alpamayo, **Predicted path** shows the active trajectory in the current
rear-axle frame with forward up. The gold point marks the 0.8 s steering
target. **Path end** reports the last point of the same prediction relative
to the current heading. Compare both offsets with the route instruction, prediction
and control frame numbers, plan age and generated text. A planned right turn
can begin with a left bend. The display refresh rate can also miss individual
steering changes between updates. Enable driving diagnostics to inspect each
policy action.

With **Save driving diagnostics** enabled, LMDrive and MindDrive show their
native path, steering aim and available proportional, integral and derivative
terms. The cross marks the model origin. Its alignment with the CARLA actor
origin is unverified. The plot shows forward up, converting LMDrive's raw
backward axis for display only. LMDrive shows the navigation text used for
the prediction. **Reused control** identifies a command held from the
indicated prediction frame. MindDrive shows the command encoded for the
model separately from the next planner waypoint's command.

**Generated text** shows the latest available output from Alpamayo 2 Edge, Impromptu-VLA,
SimLingo, or MindDrive, with wrapping and scrolling for longer responses. It
reads existing model output without making another inference request and is
hidden when no text is available. The current LMDrive implementation returns
waypoints/end probability, not generated prose; its navigation instruction is
not shown as generated text.

The live panels appear in this order: **Live analysis**, **Network-level
traffic**, then **Live V2X**. Use each heading's expand/collapse control to pause
that panel's monitoring work. Live analysis unloads its iframe and skips worker
rendering, camera encodings and telemetry publication; observer-only cameras
are released unless recording needs them. Network-level traffic stops the
chart-specific network queries, smoothing and snapshot writes. Live V2X stops
the presentation history, payload formatting and snapshot writes. The server
also stops loading those hidden panel snapshots, and the browser stops rendering
them. Worker changes take effect at its next checkpoint, with control-file reads
limited to once per 0.25 wall seconds.
**Live V2X** starts folded when **Collect V2X** is unchecked. Checking collection
expands the panel; unchecking it folds the panel again.

Simulation control, safety/outcome scoring, configured V2X radio exchanges and
JSONL collection, and requested videos continue while panels are closed.
The existing queries required for experiment scoring therefore continue even
when network charts are hidden. Reopening resumes monitoring; network charts
retain explicit gaps and restart their speed smoother. If network monitoring
was closed at trial start, arrivals are counted from the first monitoring sample
and labeled accordingly, rather than reported as a complete trial total.
Initial panel choices are saved in `config.json` under `dashboard`; changes
during a session are saved in `dashboard_panels.json`.

The **Trial results** table records the following metrics for each trial. These
measurements continue while live panels are collapsed and are saved in both
`results.json` and `results.csv`:

| Metric | Definition |
| --- | --- |
| Duration (s) | Observed simulation time in this trial, rather than wall-clock runtime. |
| Spawned (observed) | Distinct public/private vehicle IDs observed active on the network, including the initial fleet. Ownership transfers between CARLA and METS-R are counted once. This is an observed lower bound, not requested demand or an exact departure counter; very short trips between samples or reused IDs can be missed. |
| Arrived | Completed private EV/GV trips: the sum of all zone arrival counters at trial end minus the trial-start baseline. Public taxi/bus trips are outside this counter's scope. |
| Ego speed (m/s) | Time-weighted mean and population standard deviation, plus sampled minimum and maximum. |
| Network speed (m/s) | Vehicle-time-weighted mean and population standard deviation, plus sampled minimum and maximum, over all active public/private vehicles including co-sim vehicles. These values are unsmoothed. |
| Total vehicle travel time (veh·s) | Integral of the active network vehicle count over the observation window, including unfinished trips and stopped on-road vehicles. Pre-entry waiting is excluded. |
| Network speed loss (veh·s) | Sum of `max(0, 1 - speed / reference_speed) * interval` across every sampled network vehicle and interval. The bubble spawn queue penalty is excluded. |
| Paired delta (veh·s) | Attack network speed loss minus its matched baseline, repeated on both rows. Positive values indicate more congestion. Unpaired and scenario-only runs have no delta. |

**Run & traffic → Congestion reference speed** controls the common reference
speed (default 13.4 m/s); its configuration field is
`experiment.free_flow_speed_mps`. The table shows each row's reference speed.
Paired deltas require matching round, seed, target, scenarios, metric version,
reference speed, duration, and valid network measurements.

Ego speed is sampled each completed simulation step. Full-network observations
are sampled every two steps and once at the final time to cover a shorter last
interval. Integrals use right-endpoint samples and actual elapsed intervals.
The chart reuses a trial snapshot when its timestamp matches, avoiding a second
full-network query. Unlike the previous score implementation, results never
substitute the local CARLA fleet for missing METS-R network data.

Missing data marks a row **partial** or **unavailable**. Incomplete network
intervals make the full-trial travel-time and congestion totals unavailable;
speed statistics describe the valid observed intervals. JSON/CSV retain coverage,
errors, and explicitly named partial totals for inspection. Missing initial or
final zone counters leave arrivals unavailable. An empty, successfully queried
network has zero accumulated travel time/loss and undefined network speed.
New rows carry `metrics_version: "network_speed_loss_v1"`; historical rows
without it are identified as legacy scores and are not relabeled or compared as
network-speed-only measurements.

### Diagnosing native-agent driving failures

MindDrive initialization supports PCLA's current `load_minddrive_checkpoint`
loader and the older `load_checkpoint` interface. The current loader verifies
all learned weights strictly, checks obsolete rotary buffers against their
regenerated values, and handles memory-mapped checkpoint IO itself. The adapter
requires its `PASS` report with zero missing/unexpected keys and preserves it in
`agent_compatibility.checkpoint_loading.checkpoint_report`. Native loading errors
propagate without retrying through the older loader.

For older PCLA checkouts, initialization retains a scoped compatibility fix. Its
vendored detection/map heads can rename `self_attn` keys throughout the shared
checkpoint when version metadata is absent, including Qwen attention and LoRA
weights. The native loader then continues with those trained weights omitted.
The adapter confines each head's legacy migration to its own prefix, preserves
tensor values and legitimate head conversions, and restores the temporary hooks
after loading. Trial artifacts record `agent_compatibility.checkpoint_loading`.
Installed PCLA source files remain unchanged. The corresponding upstream fix
is to restrict the key-renaming loops in `MinddriveHead._load_from_state_dict`
and `MinddriveHeadM._load_from_state_dict` to `key.startswith(prefix)`.

MindDrive also requires `vehicle.lincoln.mkz_2020`, matching Bench2Drive's ego
vehicle. The shared agent profile now selects and verifies that blueprint;
leaving it unspecified previously allowed Scenic to sample a different car,
changing the steering dynamics and camera mounting relative to the body.

The legacy adapter uses private memory mapping for the main local checkpoint
where supported to reduce peak CPU memory during loading. Tensor values, model
precision, and native state-dict loading are preserved. Its compatibility record includes the
mapping status; unsupported Torch versions or checkpoint formats report a
fallback to native loading.

Policy observations now default to the current CARLA frame, with explicit
bounded-age rules only for declared slower sensors. MindDrive defaults to the
verified Bench2Drive camera effects, and TFv6 recognizes a completed stop at
the front bumper after one second of stationary dwell. That completion change
does not release the model's brake. Impromptu removes CARLA's gravity contribution
from acceleration, waits for consecutive settled sensor samples before its
first inference, and records the synthetic camera calibration.

Optional settings select original-input control modes, the MindDrive
decision-projection optimization and stationary-start sensor check, and TFv6's
bounded recovery controller.
Recovery is disabled by default and its results are labeled as a modified
controller. Selected profiles and their evidence are saved in each trial's
`agent_input_contract`.

These settings are not a general driving fix. In Town12 runs on 23 November,
MindDrive's original road departure and contact reproduced; the released-example
Impromptu input profile made no meaningful progress at four starts; and TFv6
remained stopped at all three sites in its 20-second native-control comparisons.

`METSR_TFV6_STOP_RECOVERY=bounded_departure` selects the experimental departure
controller for a confirmed stop. It adds front/rear LiDAR checks, a two-second
attempt limit, cumulative travel limits, and a brief, bounded hill-start rollback
allowance. It preserves the native model's positive controls and records when
assistance ends. The bounds are provisional; unit tests do not establish successful
departure or general obstacle avoidance. `native` remains the recovery default.

`METSR_MINDDRIVE_POSE=gnss_lidar_origin` selects a provisional correction of the
temporal LiDAR pose: it accounts for the GPS sensor mounted 1.4 m behind the
vehicle origin. CAN bus position, navigation commands, camera inputs and PID
control remain unchanged. The correction uses native yaw only; it does not
correct pitch, roll or absolute height. `native` remains the default, and
`agent_input_contract.minddrive_pose` records the selected mode and translation.

`METSR_MINDDRIVE_PROJECTION=last_two_tokens_validate_release_cache` adds one
optional CUDA-cache cleanup after the first successful full-versus-two-token
projection check. Cleanup runs after the native method returns, when the
temporary logits are no longer retained. The audit records allocator versions,
allocated/reserved bytes before and after, and cleanup time. The public CUDA
API can release unused allocator cache across this worker process; it does not
free live model tensors. Other projection modes keep their existing behavior.
This option does not establish a speed improvement or resolve a driving failure.

Enable **Save driving diagnostics** in the experiment options, or add
`"diagnostics": {"enabled": true, "sample_hz": 5.0}` to a saved configuration.
Each trial writes a `*_driving.jsonl` file beside its artifacts. Capture is off
by default and observes the existing controller without adding inference calls
or changing its controls. It adds sensor, sampling, and serialization work;
disable it when measuring maximum throughput.

The stream contains:

- `state` records at the configured simulation-time frequency: actual pose,
  speed, applied controls, lane offset and heading error.
- `policy` records for each action: action-call wall time, requested controls, and available native
  path, speed, PID, stop-sign, and stuck-recovery intermediate values.
- `collision` records from an attached CARLA collision sensor, plus a final
  capture summary. Sensor attachment failures are reported explicitly.

Pair a `policy` request at CARLA frame F with the `state` at F+1 for the
normal synchronous Scenic step. Lower sample rates leave gaps. Match frames
before comparing timestamps, as PCLA and Scenic can have different time
origins. A deliberate attack or the scenario brake can change the command.

For Alpamayo, `stages` includes `trajectory_tracking` with the target offset
in metres (positive right), speed, frame IDs and plan age. `navigation` reports
route progress, distance from the route and maneuver status. The world-space
trajectory uses the measured rear axle, while the recorded actor pose uses
CARLA's actor origin.

LMDrive and MindDrive use their own native controllers. When available,
`native_pid` reports the aim in right/forward metres, the proportional,
integral and derivative terms before clipping, and the controller output.
Compare it with `requested_control` to see subsequent scaling. LMDrive's
raw model waypoints use right/backward axes. Its controller reverses the
second axis before computing the aim and scales the resulting steer by 0.8.
`reused_previous_control` and `control_prediction_frame` distinguish held
commands from new predictions. MindDrive uses separate path and speed points.

On PCLA versions that expose `PCLA_LMDRIVE_CONTROLLER`, the Scenic and
standalone adapters select `upstream` during LMDrive construction by default.
The original PID divides the first waypoint interval's distance in metres by
0.5 seconds. It can command a stop even when later waypoints move farther.
To reproduce PCLA's low-speed recovery experiment, explicitly set
`PCLA_LMDRIVE_CONTROLLER=pcla` before launch. That mode may replace a
near-zero target with the fastest later interval. The setup restores the
environment after construction. Check `controller_mode` in the compatibility
record and `raw_target_speed_mps`, `target_speed_mps` and `speed_boost_applied`
in the native PID diagnostics. Older installations may leave the mode
unreported.

MindDrive navigation records use `minddrive_navigation_v2`: `position_native_xy_m`,
`command_near_native_xy_m` and planner-node `native_xy_m` are in the native
GNSS/planner frame. Its origin can differ from CARLA world coordinates; verify
alignment against the captured world route before projecting a predicted path.
Older records used misleading `*_world_xy_m` names for the same native values.
The actual route snapshot and vehicle poses remain CARLA world observations.

Collision positions use an existing actor observation at the event's CARLA
frame when available, otherwise a labeled callback-time actor position.
Raw sensor transforms are retained separately because Town12 can report them
relative to a shifted world origin. TFv6 model records also distinguish decoded
target speed from its bounded speed-probability distribution and configured
braking threshold.

Predicted paths retain their native coordinate labels. In particular,
MindDrive's model-reference origin has not been verified as the vehicle origin;
do not plot it as a world-space path without checking that transform. Display
buffering does not delay the inputs supplied to the driving policy.

With capture enabled, `collision_blocked` requires an observed contact near the
stationary vehicle and sustained sampled throttle with low brake. Stationary
speed alone is insufficient. Stop outcomes also record first stop, crossing,
and resume times: crossing before stopping is `crossed_then_stopped`, not
`stopped_then_resumed`. These are observations, not a recovery controller.

Clean stop-sign presets are in `examples/pcla_baseline_tfv6_visiononly.json`,
`examples/pcla_baseline_minddrive_3b.json`, `examples/pcla_baseline_impromptu_vla.json`,
and [`examples/pcla_baseline_alpamayo2_edge.json`](examples/pcla_baseline_alpamayo2_edge.json).
Each preset selects one agent, disables the image attack and background
traffic, and runs one encounter at stop-sign index 98. The retained `stop_sign_patch` scenario selects
the approach; `test_parameters.stop_sign.enabled: false` disables the patch.
TFv6 runs for 70 simulation seconds so its native 55-second stuck counter can be
observed. MindDrive, Alpamayo and Impromptu presets are 20-second approach probes. These
different durations support diagnosis, not comparative benchmark scoring.

Start METS-R with an actual `sim_step_size` of `0.05`, matching Scenic and PCLA;
changing only the client timestep does not reconfigure the METS-R server. These
presets use port 4001. A matching METS-R configuration is included:

```bash
python -m metsr.utils.start_blank_sim --config run_cosim_CARLAT12_20hz.json --port 4001
```

Set the CARLA host, PCLA path, and any model endpoint for your environment, then
load a preset through the dashboard, for example:

```bash
python -m metsr.demo.scenic_dashboard.main --config pcla_baseline_minddrive_3b.json --pcla-dir /path/to/PCLA
```

Use the attack-free baseline to separate a native driving failure from a camera
attack, and inspect the policy path, applied steering, lane offset, and first
collision together. A stop-sign wait and a vehicle pushing against a pole need
different fixes.

The optional **Save profiling results** run setting uses
[Pyinstrument](https://pyinstrument.readthedocs.io/en/latest/guide.html) to sample
the worker's call stack every **10 ms**. This replaces the previous
pytest-profiling/cProfile integration. Install the optional dependency in the
same Python environment as the worker, then restart Scenic dashboard:

```bash
python -m pip install -r src/metsr/utils/dashboard/requirements-profiling.txt
```

Enable the profiling checkbox in **Run & traffic**, or set
`"profiling": {"enabled": true}` in a saved configuration. Completed profiling
artifacts appear beside the trial results and under
`sessions/<id>/profiling/`:

- `report.html`: interactive call tree; download and open in a browser.
- `report.txt`: subsystem timing summary and readable call tree.
- `summary.json`: subsystem totals, sampled function details and measurement metadata.
- `profile.pyisession`: native Pyinstrument session, stored as JSON for reanalysis.
- `status.json`: profiling status and batch outcome.

Reports are also retained for failed or cooperatively cancelled batches. A hard
process kill cannot finalize a profile. Missing dependencies stop the run before
connecting to the simulators, with an installation command in the error.
Saved configurations with `"profiling": {"enabled": true}` need no migration.
Historical `combined.prof` files remain downloadable as legacy cProfile data;
new runs do not produce them. Reopen or export a saved sampling session with:

```bash
python -m pyinstrument --load sessions/<id>/profiling/profile.pyisession
python -m pyinstrument --load sessions/<id>/profiling/profile.pyisession -r html -o profile.html
```

The report estimates exclusive elapsed time attributed to **METS-R**, **PCLA**,
**Scenic**, **CARLA**, and **Dashboard**, with **V2X** and **Other** shown
separately. Each sampled interval is counted once and attributed to its nearest
recognized subsystem on the observed stack, including time in shared libraries
and socket waits. These are statistical elapsed-time estimates, not exact
function-call counts; short calls may not appear. These measurements cover the
worker's main thread, including waits
for simulator replies. They do not measure remote METS-R/CARLA CPU utilization,
asynchronous GPU execution, browser rendering, or other processes/threads.
Profiling temporarily wraps the CARLA API methods used by Scenic dashboard so native-call
elapsed time appears under CARLA instead of being hidden in a Scenic caller.
The wrappers preserve arguments/results and are restored after the batch;
`summary.json` records instrumentation coverage and unavailable methods.
Profiling adds overhead, so compare runs using the same profiler and sampling
interval. Do not directly compare these estimates with previous cProfile timing
shares as if the measurement method were unchanged.

Every batch also saves `sessions/<id>/startup_timings.json`, even when profiling
is disabled. It records wall-clock intervals between initialization progress
messages, with run/round identifiers for trial stages. This helps distinguish
connection/world setup, Scenic compilation, sampling, and controller setup.
The intervals include native calls and waits; the final startup stage ends at
the first running progress update, and a failed stage can include error
unwinding. An interrupted worker leaves its active stage explicitly unfinished.
This small ledger only writes at stage transitions, not on each simulation step.
AV startup now reports model/policy loading, route preparation, and sensor
attachment/first-frame waiting separately. Completed controller construction
also records those measured method durations in each result's
`agent_startup_seconds` (`setup_agent`, `setup_route`, `setup_sensors`). Impromptu
and Alpamayo use external model servers and override local `setup_agent`, so
their results contain only the route and sensor durations.

Use **Cancel run** to request cancellation at the next simulation checkpoint.
Keep the Python program running to retain the dashboard after a batch finishes.
Closing a browser tab does not stop a batch; Ctrl+C in the terminal closes the
server and its worker. Cancellation during a blocking simulator connection or
model load takes effect after that operation returns.

## Prerequisites and connections

The dashboard itself uses Python's standard library. Actual runs target the
Scenic checkout at `/mnt/d/git/Scenic` (`D:\git\Scenic` on Windows) and require
the matching CARLA Python API/server and METS-R setup from Quick start. PCLA controllers
additionally require a PCLA installation and agent weights; vanilla CARLA
autopilot does not import PCLA. CARLA must have Town12 installed, and
METS-R must use the matching Town12 network and configured simulation clock.
Choose an agent compatible with the selected timestep (default: 0.05 seconds).
Scenic dashboard requires matching Scenic and METS-R client timesteps: the current Scenic
co-simulation adapter advances CARLA incorrectly when those values differ.
All 15 audited native AV-agent families require 0.05 seconds, including TFv3/4/5/6,
CaRL/PlanT, PlanT2, LAV, LBC, WOR, NEAT, InterFuser, ThinkTwice, MindDrive,
LMDrive and SimLingo. Native action skipping does not change this world-clock
requirement. The separately launched METS-R server
must also use that clock; changing the dashboard does not reconfigure the server.
Background workers default `WANDB_MODE` to `disabled`, so agents such as LBC do
not require a Weights & Biases login. An explicitly set mode is preserved.
PCLA throttle/brake commands are saturated to 0–1 and steering to −1–1 before
command perturbations, using the same helper as the benchmark runner. Non-finite
commands fail explicitly.

Each trial saves its clock/vehicle checks and sensor frame diagnostics in
`results.json` under `agent_input_contract`. The installed LBC registry entries
need a genuine LBC `rgb_model_dir` checkpoint; their WOR configurations are
incompatible and now fail before model initialization.
`tfv6_visiononly` uses float16
autocast before model construction to avoid unsupported bfloat16 on older GPUs.
TFv4 uses its benchmark ego/cadence and consistent startup controls. AIM's
checkpoint has no dedicated stop-sign detector, so these configuration fixes
cannot promise stopping behavior; verify a clean stopping baseline first.

Scenic dashboard checks the METS-R boundary-vehicle query before compiling Scenic. It uses
the repository client's explicit `boundaryDist=6.0` request because the Scenic
checkout's client omits that required field. This adjustment applies only to
the batch's client instance; server errors and invalid
responses still stop the batch and appear in its log.

Some Town12 junction movements exist in OpenDRIVE/CARLA but are omitted from
SUMO. For example, connector `6265` near stop target 108 has no METS-R mapping.
[bubble_mapping.py](../../scenic_integration/bubble_mapping.py) retains those
connectors in the physical CARLA bubble while excluding them from METS-R road
ownership requests. This prevents a valid stop target from failing during ego
initialization. Ordinary roads still require mappings, and vehicle placement
checks remain strict. The adapter is scoped to the Scenic dashboard worker batch.

For automatically selected stop-sign approaches, Scenic dashboard also retains the CARLA
waypoint's full 3D pose for the initial ego spawn, with Scenic's usual 0.5 m
clearance. Scenic's 2D position loses elevation; looking up a road from height
zero can select a lower, distant lane on Town12 and spawn the vehicle into the
road surface. Custom poses, safety encounters, and other vehicles keep their
normal spawn path. Genuine CARLA spawn rejection still fails the trial.

The checkout provides these default map paths.

```text
data/CARLA/Town12/facility/road/Town12.xodr
data/CARLA/Town12/facility/road/Town12.net.xml
```

Both files are required. The OpenDRIVE file must match the live CARLA map.
Supply missing maps or set both paths in Connections. Scenic dashboard does not convert a
SUMO network into OpenDRIVE or silently substitute a different town. When running
under WSL, Scenic dashboard probes the configured CARLA host first. If localhost cannot
connect, it tries the Windows gateway automatically; working localhost connections
and explicit remote hosts are preserved. The selected endpoint and canonical
Town12 map name are saved in the batch's `connection.json` and printed in its log.

Scenic dashboard reuses the CARLA client opened by this preflight. When the same Town12
map and world episode are still active, it checks for leftover actors before
reusing the world instead of loading the large map again. Vehicles, walkers,
sensors, custom props, an uncertain actor type, or unavailable reset APIs trigger
the ordinary full reload. A reused world gets fresh physics settings and its
traffic-light cycle is reset and unfrozen; the trial applies the selected weather.
The OpenDRIVE validation and METS-R readiness/reset checks still run. This
optimization is included in this repository's Scenic dashboard adapter, so it does not need
a separately patched Scenic installation.

Some servers list the installed map as `Town12` while the loaded world's name
is `Carla/Maps/Town12/Town12`. Scenic dashboard resolves that short name against the map
catalogue returned by the preflight. A unique match can reuse the loaded world;
ambiguous names or different full asset paths still trigger a reload. Keep the
server's reported names unchanged; no CARLA map files need renaming.

`connection.json` also records the reuse/reload outcome and separate CARLA and
METS-R connection timings under `startup`, including failed attempts. Together
with `startup_timings.json`, these show whether a slow start was a map reload,
server connection, or later scenario initialization. Reuse preserves the CARLA
episode and its frame counter; trial time and metrics still start at zero.

Scenic dashboard also reuses static map preparation within a batch. It caches immutable
Scenic polygon unions and METS-R XML metadata, reuses the native CARLA map for
the same client/world episode, and reuses PCLA's static route graph for route
validation and controller setup. The provider's alternative PlanT2 planner is
built only when an agent actually uses it. Each trial still gets fresh Scenic
regions, sampled vehicles, routing decisions, controller state, and sensors;
model weights are not retained on the GPU between trials. Map changes invalidate
the relevant caches, and batch cleanup restores all patched methods.

Offline Town12 checks with the installed Scenic/PCLA packages measured:

| Operation | Before | With warm cache |
| --- | ---: | ---: |
| Repeat Scenic compilation, two seeds | 6.42 / 7.30 s | 2.06 / 2.80 s |
| PCLA route interpolation | 4.99 s | 0.014 / 0.189 s |

The sampled scenes matched for both seeds, and all 5,263 route points and GPS
values matched the original planner. These are local WSL measurements of the
individual operations, not remote end-to-end startup estimates. The first
geometry/planner build, actual model loading, and initial sensor frames still
take time. These optimizations are included in the repository adapters and need
no changes to the installed Scenic or PCLA source.

If the dashboard reports that CARLA could not load Town12, inspect the underlying
RPC error in the message/log. A connection timeout can mean that WSL is addressing
itself rather than the Windows server. You can also enter the Windows gateway
directly in the CARLA host field (`ip route show default` inside WSL shows it in
NAT mode). For slow map loads, increase the CARLA timeout in Connections.

New configurations allow 300 seconds for CARLA RPCs, including loading Town12.
Saved configurations retain their timeout. To explicitly override it at launch:

```bash
python -m metsr.demo.scenic_dashboard.main --pcla-dir /mnt/d/git/PCLA --carla-timeout-s 300
```

Restart the dashboard and refresh its browser page to pick up changed defaults.
The worker log prints the timeout actually used. If a load times out, CARLA can
still finish loading; wait for it to respond before retrying. A clean Town12
world will then be reused. If the current map is Town10HD_Opt, loading Town12
is still required.

CLI defaults can also be supplied with `--carla-host`, `--opendrive-map`,
`--sumo-map`, and `--metsr-sim-dir`. Use `--no-open-browser` to print the URL
without opening a tab, or `--dashboard-port 0` to choose an available port.

## Collection and CHAI demo setups

Two starting configurations are included; connections and all settings remain
editable in the dashboard before starting:

```bash
# Collection: native CARLA autopilot, no visual attack, Simu5G NR Uu enabled.
python -m metsr.demo.scenic_dashboard.main --config scenic_collection.json

# CHAI: tfv6_visiononly, paired baseline/stop-sign-patch trials, video enabled.
python -m metsr.demo.scenic_dashboard.main --config pcla_chai.json --pcla-dir /path/to/PCLA
```

The CHAI configuration uses a separate blue attack board with "GOAT" text on
its own stand beside the original stop sign; change the appearance and target
in the form as needed. It does not
train or optimize a new adversarial patch.

In **V2X & recording**, enable **Collect V2X** and select a **V2X backend**.
With **Automatic** process management (the default), all four backends start a
fresh, locally owned bridge process for each trial, including each new round or
batch. You do not need to restart a sidecar terminal manually. **External** mode
preserves manual startup for any backend. The supplied
[radio backend guide](../../omnetpp_bridge/README.md) covers prerequisites and
build commands. For an external bridge, run its matching script from
`omnetpp_bridge/`:

| `v2x.backend` | Model | Bridge startup |
| --- | --- | --- |
| `abstract` | OMNeT++ analytical queue/contention model; no packet PHY/MAC | `bash ./run_abstract.sh` |
| `veins` | Veins 802.11p / ITS-G5 / DSRC PHY/MAC | `bash ./run_veins_80211p.sh` |
| `sim5g_uu` | Simu5G infrastructure-mediated NR Uu | `bash ./run_sim5g_uu.sh` |
| `sim5g_pc5` (default) | Simu5G LTE D2D multicast / PC5; not a complete NR-V2X implementation | `bash ./run_sim5g_pc5.sh` |

Managed startup requires the selected compiled backend and runs in Linux/WSL. Set
`v2x.bridge_dir` to the built `omnetpp_bridge` directory, or set
`METSR_BRIDGE_DIR` (`METSR_SIMU5G_BRIDGE_DIR` is also accepted for Simu5G).
Automatic discovery checks the workspace and
`~/src/METS-R_HPC/omnetpp_bridge`. `OMNETPP_HOME`, `VEINS_HOME`, `INET_HOME`, and
`SIMU5G_HOME` select the dependencies needed by that backend; the built-in
Simu5G launcher targets version 1.4.4. It uses
the current dashboard checkout's templates, including the Town12 altitude and
out-of-range link fixes, without modifying the installed backend.

```json
{"v2x": {"enabled": true, "backend": "sim5g_pc5", "process_mode": "auto",
         "bridge_dir": "~/src/METS-R_HPC/omnetpp_bridge",
         "managed_num_vehicles": 64, "enb_position_m": [450, -4500, 395]}}
```

The owned process uses a fresh loopback port; configured external `host`/`port`
are ignored. Scenic dashboard stops only that owned process at trial end, cancellation, or
failure. Linux/WSL supervision also closes it when its worker dies. Existing
manually started bridges remain untouched. Radio state, clock, and UE mappings
start fresh each trial, using the trial seed. A failed exchange stops the trial;
there is no mid-trial reconnect/replay that could hide lost radio state.
Native logs, command/seed/port metadata, generated configuration, and native
outputs are saved under `sessions/<id>/v2x/<run>_bridge/`.

Advanced configurations may set `process_mode: "managed"` and
`managed_command` to an argument array for a custom executable. It must listen
on the provided `METSR_BRIDGE_PORT`; `{port}`, `{seed}`, and `{run_dir}` are
substituted in arguments, without shell evaluation. `shutdown_timeout_s`
(default 5) bounds graceful termination before forced cleanup. A custom command
is optional for all four supported backends.

For example, this saved-config override selects Veins:

```json
{"v2x": {"enabled": true, "backend": "veins", "process_mode": "auto"}}
```

Configure
external `v2x.host`/`port` (default `127.0.0.1:9099`), request/connection timeouts,
`every_n_steps`, and the `max_vehicles`/`max_messages` limits. At the default
0.05-second timestep and two-step cadence, the bridge receives a mobility/BSM
update every 0.1 simulated seconds. The limits bound the selected radio
population and transmissions per update; they do not limit traffic generation.
The default **Ego and nearby vehicles** mode selects the ego plus up to eight
nearest vehicles within 300 meters. It exchanges BSMs in both directions between
the ego and those neighbors. The radius is a selection limit, not a guarantee of
radio coverage. **All selected vehicle pairs** mode supports broader collection;
both modes rotate transmission opportunities when the message limit is reached.
Vehicles must actually exist in METS-R; increase the radius or traffic demand if
the local view has no neighbors.
The selected backend must match the bridge's exact implementation token; this
also distinguishes Uu from PC5. Mismatches fail explicitly and logs retain the
selected and reported implementations. Older saved configurations without a
`backend` field default to `sim5g_pc5`; explicit saved backend selections are
preserved. The deprecated `require_simu5g` boolean is
still accepted but no longer controls selection or disables verification;
choose `abstract`, `veins`, or `sim5g_uu` explicitly when reopening those setups.

If Simu5G disconnects on the first update in Town12, check the sidecar terminal
for a mobility position outside its constraint area. Older Uu/PC5 configurations
capped altitude at 200 m, while Town12 vehicles can be above 369 m. The current
templates preserve those elevations with a -10,000 to 10,000 m coordinate
envelope on each axis. Update the templates in the **sidecar's checkout** (which
may differ from the dashboard checkout) and restart its matching runner to
regenerate the configuration; a C++ rebuild is not needed for this fix.

For PC5, an error saying `NLOS urban macrocell path loss model is valid for
d < 5000 m` means a link exceeded the LTE channel model's distance limit. The
current PC5 template configures both eNB and UE channel models to apply 1000 dB
loss to such links instead of terminating the process. Update that template in
the sidecar checkout and restart `run_sim5g_pc5.sh`. Out-of-range links can still
drop packets; this does not increase coverage. The external runner's default fixed eNB is at
`(450, 300)` m, so choose its location for the area you intend to cover. See the
[PC5 backend reference](../../omnetpp_bridge/README.md#network-controlled-pc5-packet-path)
for the exact settings and why they are specific to the LTE backend.

For the Town12 demo area near `(280, -4733, 371)`, start the sidecar with a
nearby fixed eNB (coordinates are in meters in the same map frame):

```bash
cd omnetpp_bridge
METSR_SIMU5G_ENB_X_M=450 METSR_SIMU5G_ENB_Y_M=-4500 METSR_SIMU5G_ENB_Z_M=395 \
  bash ./run_sim5g_pc5.sh
```

These optional overrides keep the base station fixed for the entire run.
Adapt its position when changing the demonstration area; the example does not
provide map-wide coverage. Unset coordinates retain their INI settings.

Simu5G's default 64 UEs limit the **total distinct vehicles over the sidecar's
lifetime**, not just simultaneous vehicles. Count vehicles selected for radio
communication, which can be much smaller than the full road network. Managed
Uu and PC5 restart each trial, so `v2x.managed_num_vehicles` (default 64) must cover
distinct selected vehicles in one trial. External processes accumulate that
requirement across their lifetime. For the supplied 120-second, 2-vehicles/second
all-pairs collection preset (240 background vehicles plus ego), use at least
256 UEs; an external Uu example is:

```bash
cd omnetpp_bridge
METSR_SIMU5G_NUM_VEHICLES=256 bash ./run_sim5g_uu.sh
# Alternatively use ./run_sim5g_pc5.sh with the same capacity setting.
```

Increase capacity for longer runs, higher demand, additional pre-existing
traffic, or more trials sharing an external process. `max_vehicles`
bounds the simultaneous selection and does
not increase the sidecar's lifetime capacity. Capacity exhaustion stops collection
with restart/increase-capacity guidance instead of presenting those artificial
drops as network performance. Within a process, radio identities are not recycled
onto other vehicles, since doing so would transfer their MAC/PHY state.
Veins creates its radio nodes dynamically; the Simu5G UE pool setting does not
apply to Veins or the abstract backend. `enb_position_m` sets the fixed eNB for
PC5 or the gNB for Uu, using the same projected coordinates as vehicle mobility.

Each trial saves mobility, transmitted BSMs, and the bridge's delivery results
in `sessions/<id>/v2x/<run>.jsonl`. Abstract-backend results are analytical
estimates; the other backends report their simulated packet deliveries.
These are SAE J2735-aligned semantic
records, not a claim of ASN.1/UPER encoding. Mobility uses projected/local SUMO
coordinates in meters. The radio clock/state continues
across trials only in external mode because packet-level backends cannot rewind.
Restart an external sidecar between batches, and use separate batches with
fresh sidecars for independent external radio trials. Managed mode performs
the fresh-process lifecycle automatically per trial. These collection options
record communications; they do not feed a
new V2X input into a PCLA policy.

The **Live V2X** panel shows an ego-relative communication map, an inbox/outbox,
message payloads, delivery status, and latency. Select two current vehicles and
click **Send once** to queue one BSM for the next V2X update, or enable
**Continuous** traffic. Reverse the direction to demonstrate ego reception.
Commands belong to the current session and trial and are rejected when a selected
vehicle has left the active selection. Freeze the event log to inspect a message
while the simulation continues. Successful receptions come from bridge results;
queued requests and unresolved deliveries are not counted as received packets.
Physical transmissions are counted separately from requested receiver deliveries
because Veins and PC5 can deliver one broadcast/multicast to several receivers.
The panel displays bridge time and trial-local simulation time; only external
mode carries the bridge clock across trials. JSONL downloads retain the full
trace beyond the bounded live log.

For a presentation starting with manual sends, use:

```bash
python -m metsr.demo.scenic_dashboard.main --config scenic_v2x_live.json
```

Start the matching sidecar first when using external mode. This preset uses CARLA autopilot, no attack, and
continuous V2X initially off. The collection preset uses continuous all-pairs
traffic. The default traffic viewer is now
[METSR_VIS](https://umnilab.github.io/METSR_VIS/); an explicitly configured
`connection.viz_url` still takes precedence.

The Town12 viewer defaults to the road **Speed** layer. The live stream includes
road/link snapshots and the road-ID dictionary needed to color it. Previously,
the dashboard started streaming with `include_links=False`, leaving every road
without a speed sample and therefore grey. Restart the dashboard and start a
new batch to use the corrected stream. Roads with no observation can still be
grey. Colors use METS-R's road travel-time-based speed estimate; this differs
from the dashboard's sampled mean speed across vehicles.

Enable `recording.enabled` to save the ego bird's-eye view and available camera
views as separate MJPEG AVI files, at `recording.fps` (default 10). The worker
needs OpenCV (`opencv-python-headless`). PCLA recordings show the camera input
after sensor attacks; native autopilot gets an observer front camera. Videos
use simulation time, with `frames.jsonl` recording source frame IDs, timestamps,
and held frames. `manifest.json` lists the videos, dimensions, and frame counts.
Recording waits for a real camera frame; the dashboard's waiting image is never
written to video. Camera pixels and source frame IDs are captured together. If a
view changes resolution, recording continues in a new native-size part such as
`00_birdseye_part002.avi`, with a separate download link. Images are not resized
or cropped, preserving attack evidence. The manifest lists each part and its
dimensions; `frames.jsonl` identifies the segment, frame within that segment,
and frame within the whole view.

With an empty `recording.output_dir`, recordings are stored in
`sessions/<id>/videos/<run>/` and linked for download when the trial finishes.
A custom folder receives a separate session/run subdirectory to avoid overwrites.
"Local" means the computer running `main.py`; use the download links to copy
default-folder recordings to the browser's computer. AVI playback depends on the
viewer; a desktop player such as VLC can open MJPEG files.

Formal network speed statistics run every **0.1 simulation second**. Live map
and telemetry refreshes default to **2 Hz**, controlled by **Run & traffic →
Map & telemetry rate (Hz)** (`performance.display_hz`). **Camera preview rate
(Hz)** (`performance.camera_hz`) independently defaults to **10 Hz**. The network
charts sample every **5 simulation seconds**. Periods round up to whole ticks:
at the default 0.05 s timestep, metrics/cameras run every 2 ticks, map/telemetry
every 10, and charts every 100. Initial and final observations cover short trials and partial
final intervals. Agent sensor/control ticks, video recording, V2X, and ego
safety checks keep their independent schedules. Lowering the display rate does
not lower formal metric sampling or alter the simulated traffic.

Observer RGB cameras also set CARLA's `sensor_tick`: with the default
0.05 s timestep and no recording, capture is 10 Hz instead of 20 Hz. If recording
needs a faster rate, capture uses that rate rounded toward a faster whole-tick
interval (for example, 10 fps uses 0.1 s). Agent-owned sensors retain their own
schedules. Throttling PNG encoding alone did not avoid rendering unused camera
frames. [CARLA sensor timing](https://carla.readthedocs.io/en/0.9.15/ref_sensors/)

Camera-only updates do not rerun map queries or telemetry collection. Without
recording, observer and supported agent camera previews use full-resolution
JPEG at quality 80 to avoid frequent PNG compression. Agent input arrays are
unchanged. Recording-enabled runs keep the existing PNG source snapshots and
video cadence; the video codec remains MJPEG. The browser polls without
overlapping requests at up to 10 wall-clock Hz and retains the displayed image
until a replacement decodes. It skips unchanged images and coalesces pending
frames rather than building a playback queue.

Map motion uses a fixed five-second playback buffer, independently of camera
presentation. Playback speed eases toward the moving average measured over the
latest five wall-clock seconds. This targets five seconds of map display delay
while absorbing timing jitter; it does not change the simulation, authoritative
stream tick, or metric cadence.
Camera frames are neither interpolated nor delayed to match the map buffer.
Rates above are simulation-time rates: at real-time factor 0.3, a 2 Hz camera
would update only every 1.67 wall-clock seconds, while 10 Hz supplies about 3
new frames per wall-clock second. Smooth real-time video still requires adequate
simulation throughput. Set `camera_hz` back to 2 for minimum preview workload.

At matching completed steps, live map rendering reuses the strict full-fleet
observation already fetched for formal metrics. Geographic map coordinates and
projected V2X coordinates are kept separate; mismatched coordinates or custom
render selections use the original query. No fleet observation is reused after
a simulation advance. Display and recording requests for the same immutable
camera snapshot share its PNG encoding, with frame IDs kept with their pixels.
Recognized native clients batch public/private vehicle state queries together,
up to 1,000 vehicles per request. A small mixed fleet needs three RPCs per full
observation instead of four; all-private fleets have no RPC-count reduction.
IDs shared across ownership namespaces remain in separate requests. Incomplete
responses still invalidate the observation, and formal sampling stays at 10 Hz.
Eliminating the remaining index/state round trips requires a backend atomic
full-fleet snapshot or a complete native snapshot from the same post-step phase.
The inspected backend's current queries also build full vehicle coordinates,
road/lane details, and co-simulation routes/trails when the metric consumer only
needs ownership-qualified identities and speeds. A compact snapshot endpoint
must avoid that payload construction as well as reduce RPC count. It must not
advance the simulation or substitute a taxi-only or bubble-only population.

For the target of 60 simulated seconds in 60 wall seconds **after setup**, check
`simulation_wall_time_s` and `simulation_real_time_factor` in each result (also
shown under trial status). The timer surrounds Scenic's entire `_run` loop,
including spawning, behaviors, state recording, simulator waits, and dashboard
work. It excludes compilation, map/controller setup, teardown, and artifact
export. A factor of at least 1 meets real time for the completed interval; also
check that the trial finished and reached its requested duration. This timer is
always on, so disable `profiling.enabled` for throughput acceptance runs. Keep
the same traffic, timestep, agent, and recording/V2X settings when comparing.

Each result also reports `carla_tick_wall_time_s`, `carla_tick_calls`,
`carla_tick_mean_s`, and `carla_tick_max_s`. These measure the native `tick_carla`
call, including RPC wait, physics, and rendering, rather than GPU time alone.
With Scenic dashboard's matching timesteps, each call advances one CARLA frame. Compare
mean tick time with the timestep; at 20 Hz the complete loop has 50 ms per tick.
The result's `carla_runtime` captures world settings, versions, actor counts,
and sensor ownership/attributes once before teardown, outside the timed loop.
It distinguishes observer sensors from other sensors without assuming that all
other sensors belong to the agent. Missing values remain null.

`scenic_runtime.json` records the imported Scenic paths, source and loaded-method
hashes, and native lane-lookup capabilities. Check `canonical_helper_reference`
under `network_lookup.methods.laneAt`: the inspected Scenic checkout already
uses `_findPointInCanonical`, avoiding repeated distribution conversion of the
whole lane collection. A worker importing an older installation can still run
the slow path. These diagnostics describe loaded code, not measured cache hits.

Scenic's `render=False` disables its preview but does not disable CARLA's Unreal
renderer. A small co-simulation bubble also does not configure Town12's tile
streaming or actor activity distances. Inspect the saved settings and sensor
inventory before attributing tick cost to rendering. Use the dedicated-server
comparisons in the optional local `demo/tracr_demos/benchmark_town12.md` to separate camera,
rendering, and streaming cost. Offscreen rendering preserves camera output;
`no_rendering_mode` returns empty GPU sensor data and is unsuitable for visual
agents or recordings. [CARLA rendering options](https://carla.readthedocs.io/en/0.9.15/adv_rendering_options/)

The left network-level chart shows **Arrived** and **Departed (observed)** private
vehicles. Arrivals use completed EV/GV trip counters across all METS-R zones,
relative to the trial's first reading. Observed departures count distinct private
vehicle IDs first seen on-road after the initial fleet baseline; vehicles already
present are excluded and co-simulation ownership transfers do not count again.
The deployed server's generated-trip counter can include queued future trips,
so it is not used as a departure counter. Observed departures are a lower bound:
brief trips between samples, trips reusing an ID, and collapsed-panel intervals
can be missed. Observations reuse the existing 0.1-second fleet samples while
the panel is open; the chart still updates every five simulation seconds.

The right chart compares the mean speed of all currently on-road public/private
vehicles, including co-sim vehicles, with the ego's current CARLA speed. The
network line uses exponential smoothing with a five-second time constant; the
ego line is unsmoothed. Both use m/s. Missing/incomplete responses produce gaps
with an explanation. Per-trial `*_network_metrics.csv` files retain arrivals,
observed departures, raw/smoothed network speed, ego speed, vehicle counts, and
the complete sampled history at full precision.

Live analysis uses wrapping telemetry cards and has no embedded trial metrics
table. The outer **Trial results** table retains performance measurements and
run metadata, displaying measurements with at most two decimal places; JSON/CSV
preserve full precision.

## Scenario controls and comparisons

Scenic dashboard compiles `configs/scenic_config/scenarios/traffic_template.scenic` directly with the
selected parameters; it does not rewrite the shared template. Town12 and
co-simulation are fixed for this demo. Choose either a PCLA ego agent or vanilla
CARLA Traffic Manager autopilot. Autopilot uses world state, so camera/sensor
attacks and PCLA command perturbations are rejected for that controller. Use it
for collection or the traffic-control-spoofing scenario.

The form exposes traffic patterns, mobility demand, duration, timestep, bubble size, agent,
vehicle positioning scenarios, and threat models. Each scenario and threat model
has a description; hover, focus, or click its circled **?** for more detail.
Placement, trigger, event, and threat parameters have labeled controls with
explanations. Continuous values have sliders and adjacent number inputs for
precise values, including values outside the initial slider range. Only controls
relevant to the selected scenario and threat model are shown. Stop-sign selection
is available only for **Stop sign patch**.

In **Run & traffic**, **Mobility demand rate (veh/sec)** requests
background arrivals per simulation second for the full trial. The default is
2 veh/sec; fractional rates are accepted and zero disables background traffic.
The slider suggests 0 to 20 veh/sec, and the adjacent number input accepts larger
values and finer precision. Actual arrivals depend on available roads and spawn
space. Ego and safety hazards are additional actors.

**Traffic pattern** applies to all generated background trips:

- **To city center**: origins on roads outside the center, destinations on roads inside it.
- **From city center**: origins on roads inside the center, destinations on roads outside it.
- **Uniform (anywhere to anywhere)**: origins and destinations across Town12; this is the default.

The city center is a 1 km by 1 km square in Town12's dense southern urban area,
centered at Scenic/OpenDRIVE `(1000, -4800)` meters: `500 <= x <= 1500` and
`-5300 <= y <= -4300`. CARLA reverses the Y coordinate. Center roads lie wholly
inside the square; outside roads lie wholly outside it. Roads crossing its
boundary are excluded from the two directional patterns and included in uniform
traffic. The confirmation dialog includes the selected pattern and demand rate.
The saved Scenic options are `traffic_pattern` (`to_city_center`,
`from_city_center`, or `uniform`) and `mobility_demand_rate`. An explicit demand
rate replaces the legacy finite `num_commuters` budget and `spawn_interval_s`;
old configurations that omit the rate retain their count/interval behavior.

Advanced editors expose all shared `test_parameters` groups, explicit Scenic
ego poses, a custom PCLA route, and the template's periodic braking
example. Switching between the form and parameter JSON preserves values for
inactive threat models. Distances are meters,
speeds are meters per second, and times are simulation seconds. Scenic poses
use Scenic coordinates/headings, not CARLA coordinates/yaw.

The PCLA dropdown orders measured agents from fastest to slowest using the saved
September 13–14, 2026 Town06 benchmark: three runs per agent, seeds 33/34/35,
five commuters, ten simulation seconds, a 0.1-second timestep, and no dashboard.
The score is total completed steps divided by total simulation-loop wall time;
it includes agent setup performed inside that loop and excludes compilation and
simulator construction. All three runs completed for 58 agents; Orion's failed
run is unranked. These are prior throughput
measurements, not inference FPS or a prediction of Town12 performance. Changing
the agent does not change the timestep. Agents without completed measurements
and agents missing registry-referenced files are labeled separately. File checks
do not establish that all dependencies and weights are installed.

Scenic dashboard uses `vehicle.lincoln.mkz_2017` for LMDrive and `vehicle.lincoln.mkz_2020`
for SimLingo, matching their respective
[LMDrive evaluator](https://github.com/opendilab/LMDrive/blob/main/leaderboard/leaderboard/scenarios/route_scenario.py)
and [SimLingo evaluator](https://github.com/RenzKa/simlingo/blob/main/Bench2Drive/leaderboard/leaderboard/scenarios/route_scenario.py).
The MKZ 2017 uses CARLA 0.9.15's canonical identifier; the older LMDrive
evaluator spells it `vehicle.lincoln.mkz2017`, which that server does not expose.
Other agents retain the template's vehicle selection. The actual ego blueprint,
CARLA timestep, and applied agent compatibility adjustments are saved in results.

Weather is explicit in **Run & traffic** and defaults to `ClearNoon`. Older
Scenic dashboard versions inherited Scenic's random noon/sunset weather selection, including
wet and rainy presets, without displaying or recording that choice. The selected
preset applies to both comparison phases; results also record CARLA's actual
weather values. Use the same weather when comparing driving behavior across runs.

[agent_compat.py](../../scenic_integration/agent_compat.py) applies adjustments
to the selected agent instance in both phases of a Scenic dashboard comparison:
LMDrive's random misleading navigation instructions are disabled in both the
dashboard and direct Scenic and standalone runs. SimLingo's startup brake is
returned to CARLA consistently with the control stored for its state
estimator. Installed PCLA files and model weights are unchanged. These adjustments
do not add a traffic-sign braking controller or guarantee successful driving.

Some LMDrive releases put steering in the throttle field and throttle in
the steering field on the native camera overlay. For the affected formatter,
the adapter corrects those labels before display and JPEG export. Check
`control_overlay_corrected` in the compatibility metadata. Existing JPEGs
remain unchanged. When reviewing older drives, compare the original policy
request with the next-frame CARLA readback in the driving log.

LMDrive uses the LAVIS and vision-encoder forks bundled in the selected PCLA
checkout. [agent_setup.py](../../scenic_integration/agent_setup.py) supplies their
import paths during native controller construction and resolves local checkpoint
paths against that checkout. It shares the benchmark's inference import adapter,
which omits unused BLIP-Diffusion registrations, and its bounded LiDAR copy fix.
Native LMDrive construction also uses zero GNSS noise standard deviations,
matching its
[reference sensor wrapper](https://github.com/opendilab/LMDrive/blob/main/leaderboard/leaderboard/autoagents/agent_wrapper.py).
PCLA's generic sensor setup otherwise injects 0.000005 degrees of latitude and
longitude noise (about 0.56 m per axis at the map origin). LMDrive consumes those
positions directly for route targets. This correction applies only to LMDrive's
GNSS sensor; selected sensor attacks still operate afterward. Removing this
mismatch and choosing clear weather do not establish that a particular collision
was caused by either setting; a new driving run is needed to measure the effect.
MindDrive also resolves nested tokenizer, language-model, and checkpoint
paths beginning with `pcla_agents/` or `./pcla_agents/` against the selected PCLA
checkout. This includes MindDrive 0.5B's local `llava-qwen2-0.5b` tokenizer; it
does not require starting the dashboard from the PCLA directory. Absolute paths
and Hugging Face model IDs are preserved.
The setup timeout defaults to 900 seconds for LMDrive and MindDrive; an explicit
`PCLA_WATCHDOG_SEC` value takes precedence. This does not install a generic LAVIS
package or change PCLA source files.

For CaRL/Roach agents, Scenic dashboard prepares a missing Town12 bird's-eye-view HDF5 map
before the first trial. [agent_maps.py](../../scenic_integration/agent_maps.py)
uses the loaded CARLA map and the selected model's pixel resolution, then stores
the result in `_agent_map_cache` under the dashboard output directory. Preparation
reports progress and supports cancellation. The first build can be lengthy on
Town12; subsequent trials and sessions reuse the validated cache. Temporary
disk-backed masks and tiled HDF5 writes avoid allocating the original generator's
full-map float64 arrays in memory. PCLA's checkout is left untouched.

The current `carl_carl`, `carl_carlv11`, and `carl_roach` variants use privileged
bird's-eye observations and declare no RGB camera sensors. Scenic dashboard rejects enabled
stop-sign patches and camera perturbations with these agents before launch,
including baseline/attack pairs. Choose an RGB-input agent (for example `lbc_lb`),
choose a non-camera threat, or disable the stop-sign patch. The separate
`carl_plant` implementation and custom selectors are not covered by this guard.

The **AV agents** dropdown reads the selected PCLA directory's `agents.json` and
adds the repository's experimental `alpamayo2_edge` and `impromptu_vla` adapters.
Refresh the list after changing that directory. Unsupported Orion entries are excluded. Saved Orion
selections remain visibly disabled and fail validation instead of being replaced
with another agent. Other custom selectors from saved configurations remain selectable.
[agent_catalog.py](support/agent_catalog.py) loads the registry and ranks it against
[agent_benchmarks.json](support/agent_benchmarks.json), a compact snapshot of
the original CSV results with their source paths and checksums. The original
cohort is `configs/scenic_config/data_logs/CARLA_06/constant_flow/benchmarks/20260913_174359_1789335839086850722`.

### NVIDIA Alpamayo 2 Edge

Choose **AV agent → NVIDIA Alpamayo 2 Edge** to run the
[CARLA adapter](../../scenic_integration/alpamayo2_edge.py). The dashboard
uses PCLA for cameras, route planning, simulation timing and PID control.
The [model server](serve_alpamayo2_edge.py) uses NVIDIA's Python 3.12 environment.
No changes to the PCLA checkout or its installed packages are needed.

#### Start the model server

Use Linux or WSL with a CUDA GPU that supports BF16. NVIDIA recommends at
least 16 GB of GPU memory for its [example configuration](https://huggingface.co/nvidia/Alpamayo2-Edge).
Allow extra memory if CARLA shares the GPU. The dashboard requests one
trajectory using PyTorch SDPA. The checkpoint takes about 5.3 GB on disk.
CARLA supplies the images, so the PhysicalAI dataset and FlashAttention
are optional.

The server reads `pretrained_weight/Alpamayo2-Edge/` relative to the METS-R_HPC
repository root, regardless of the current working directory. Keep the two
weight shards, their index, tokenizer, chat template and processor files
together. Git ignores local checkpoints and the inference environment.
You can clear simulation results in `output/` without removing the model.

For a fresh checkout, install [uv](https://docs.astral.sh/uv/) and run this
one-time setup from the METS-R_HPC root. Skip this step if the
[NVIDIA environment](https://github.com/NVlabs/alpamayo2-edge/tree/02f55a7aeabc1a2b9f7a80445c08e40bddc89f5e)
is already installed.

```bash
upstream=.local/alpamayo2-edge/upstream
git clone https://github.com/NVlabs/alpamayo2-edge.git "$upstream"
git -C "$upstream" checkout --detach 02f55a7aeabc1a2b9f7a80445c08e40bddc89f5e
uv sync --project "$upstream" --locked --python 3.12
```

Start the [launcher](start_alpamayo2_edge.sh) from the repository root.

```bash
bash demo/scenic_dashboard/start_alpamayo2_edge.sh
```

The server reserves its port before importing PyTorch. If it prints
**already ready**, the existing local server reported the pinned model,
revision, precision, attention backend and requested seed settings. The
second command exits successfully. Keep the original server running and
start the trial. A busy port with an unverified server, a different
configuration or an explicit `--model-path` produces an error. A new server
is ready only after the **ready** message or a successful health check.

The launcher uses Python's isolated mode to ignore inherited `PYTHONPATH`,
`PYTHONHOME` and user site packages. On WSL with the standard CUDA driver,
the launched process also clears `LD_PRELOAD` and `TORCH_USE_RTLD_GLOBAL`
and sets `LD_LIBRARY_PATH` to `/usr/lib/wsl/lib`. This keeps libraries from a
separate Conda installation out of the wheel's native library search.
Your shell environment is unchanged.

Before loading the model the server runs a CPU matrix multiplication and
checks for native CUDA BF16 support. If you see
`Intel oneMKL FATAL ERROR: Cannot load .../libtorch_cpu.so`, use this check
from the repository root. It always tests the local environment, even while
another server is running.

```bash
bash demo/scenic_dashboard/start_alpamayo2_edge.sh --check-runtime
```

This prints the loaded PyTorch path and exits without opening a port or
loading weights. If it passes, start the server with the original command.
On a Windows-mounted WSL checkout, allow several minutes for the ready
message, even after the weight progress bar reaches 100%.

If the default checkpoint is missing or incomplete, the server downloads
the required files from revision `f8951d095de3589b3face1dec3f4394c8ecedb38`
into `pretrained_weight/Alpamayo2-Edge/`. A complete checkpoint works offline.
To use a separate local copy, append `--model-path /path/to/Alpamayo2-Edge`.
With a separately installed NVIDIA environment, run
`python demo/scenic_dashboard/serve_alpamayo2_edge.py` in that environment.
Wait for the ready message and leave the server running. Check readiness with
`curl http://127.0.0.1:8011/v1/health`. The server binds to loopback by default
and has no authentication. Only use `--host` on a trusted network. The endpoint
receives simulator images, local pose histories and route instructions.

#### Run a clean Town12 trial

Start CARLA with Town12 installed. Run each of the following commands in a
separate terminal at the repository root with the PCLA environment active.
Adjust the PCLA path and add `--carla-host` to the dashboard command if needed.

```bash
python -m metsr.utils.start_blank_sim --config run_cosim_CARLAT12_20hz.json --port 4001
```

```bash
python -m metsr.demo.scenic_dashboard.main --pcla-dir /mnt/d/Git/PCLA \
  --config pcla_baseline_alpamayo2_edge.json
```

Open the dashboard, check **Connections & GPU**, and select **Start**. The
preset selects `ego_controller="pcla"` and `pcla_agent="alpamayo2_edge"`.
It disables the visual attack and background traffic. **The preset uses a
rolling start** with a 3 m/s target while the cameras collect their first
two seconds of history. Enable **Live analysis** to see the cameras and
generated text. The session saves the `alpamayo2_edge` settings.

To compare the two handoffs, repeat the command with
[`demo/scenic_dashboard/examples/pcla_settled_alpamayo2_edge.json`](examples/pcla_settled_alpamayo2_edge.json)
as the config. It changes only `warmup_mode`. Both presets use the same
steering mode, route, target speed and simulation clock.

| Setting | Default | Purpose |
| --- | --- | --- |
| `endpoint` | `http://127.0.0.1:8011/v1` | Server base URL as seen by the worker |
| `request_timeout_s` | 120 | Wall-clock timeout for the health check and each prediction |
| `inference_interval_s` | 0.5 | Time between predictions in simulation seconds, from 0.1 to 2 in 0.1 s increments |
| `num_trajectory_samples` | 1 | Choose 1 for a single plan or 6 for the AlpaSim lateral consistency selector |
| `camera_rig` | `standard` | Choose original PCLA optics (`standard`), standard mounts with the lens circle off (`standard_no_circle`), or experimental calibrated projection (`rdshq`) |
| `max_speed_mps` | 13.4 | Upper bound on the PID target speed |
| `warmup_speed_mps` | 0 | Startup speed target from 0 to 5 m/s, capped by `max_speed_mps`. Zero holds the brake throughout warm-up. |
| `warmup_duration_s` | 2 | Choose 2 or 2.2 s before the first prediction. In both cases Edge receives the most recent two seconds of images and 20 measured poses. |
| `warmup_mode` | `fixed` | For a rolling start, hand control to the model after the selected duration (`fixed`) or check alignment and speed for up to five seconds (`settled`). |

#### Comparing with the Edge closed-loop evaluation

Change one option at a time under **Connections & GPU**. Set
`inference_interval_s` to 0.1 to replan at 10 Hz. CARLA waits for each
request, so a 10 Hz experiment makes five times as many calls per second
of simulated driving as the default. The [AlpaSim warm-up](https://github.com/NVlabs/alpasim/blob/main/src/wizard/configs/driver/alpamayo2_edge_configs.yaml)
uses 2.2 seconds of recorded motion. Here the car supplies its own measured
history. Changing the minimum duration alone leaves a stationary start stationary.

To try [NVIDIA's six-plan preset](https://github.com/NVlabs/alpasim/blob/main/src/wizard/configs/exp/presets/alpamayo2_edge_public_2601.yaml),
restart the updated Edge server and choose six trajectory candidates. The
server samples all six in one call. The first plan wins on the initial query.
Subsequent queries compare every candidate with the previously selected path
over their common future times in the current rear-axle frame. The
[selector](https://github.com/NVlabs/alpasim/blob/main/src/driver/src/alpasim_driver/models/trajectory_selection.py)
minimizes mean absolute lateral difference. It never scores against a
lane center. This can also preserve drift. The prediction log includes all
candidates, their scores in meters, and the zero-based selected index.
The dashboard displays the selected candidate's text. A server without
six-plan support fails preflight for this option.

To isolate the effect of PCLA's lens circle, select **Standard mounts
(lens circle off)** under **Alpamayo camera rig**, or set
`alpamayo2_edge.camera_rig` to `standard_no_circle`. This sets only
`lens_circle_multiplier` to zero on the six Alpamayo RGB sensors. Mounts,
field of view, resolution, other lens settings and trajectory tracking
stay the same. Use `standard` to reproduce the original PCLA optics.
Existing presets that omit `camera_rig` continue to use `standard`.
If the dashboard was already running during the upgrade, restart it
and refresh the page before using the new option. You can leave the
Edge model server running.

The optional RDS-HQ profile uses the six Edge views from
[CARLA's published calibration](https://github.com/carla-simulator/carla/blob/ue58-dev/PythonAPI/examples/av_stacks/alpamayo/alpamayo_rig.py).
The adapter converts the reference mounts to actor coordinates and adjusts
them for body clearance. It remaps wider perspective renders to the fitted
Kannala–Brandt lenses using OpenCV in the simulation worker. This approximates
the lens geometry on CARLA 0.9.16. Sensor previews and patch thresholds
refer to the raw perspective frames. Patches are projected with the rest of
the image before model inference. The session stores effective positions,
clearance shifts and lens parameters in the input calibration.

#### Inputs, controls and limitations

A stopped start can lead to repeated stationary predictions. To start in
motion, set a positive warm-up speed. **Use a clear approach.** The route PID
does not check for obstacles during startup. The adapter records real CARLA
poses and images, resets the PID at the first prediction and then follows only
the model plan. A predicted stop holds the brake, even after a rolling start.

For the experimental **Settled** option, use a trial longer than five seconds.
The PID tracks the route from the rear axle. After the minimum warm-up, the
adapter checks every 0.1 s for a rear axle within 0.15 m of the route, a
heading within 1° of its tangent and two seconds of measured speed within
15% of the target. The model takes over as soon as these checks pass.
The adapter also hands over if the maneuver or route end is too close,
alignment is poor, speed falls below half or exceeds 1.5 times the target,
or five seconds elapse. It never extends the route PID past that limit.

Check the prediction log's `handoff` entry for the measured errors, speed
range, elapsed warm-up and release reason (`settled`, `route_limit`,
`speed_limit` or `timeout`). Compare lane offsets at the same distance along
the route and measure progress from the first model command. A longer warm-up
can delay a lane departure even if the model never corrects the drift.
This setting applies only to Alpamayo. Other PCLA agents collect their own
startup histories.

The fixed timestep must divide 0.1 seconds evenly.
At each query the adapter sends 22 JPEG images at 960 × 540 from six cameras.
The two front views sample −2, −1, −0.5, −0.1 and 0 seconds. Cross and rear
views sample −1, −0.1 and 0 seconds. The default single-camera target is
`CAM_FRONT`. Other IDs are `CAM_FRONT_TELE`, `CAM_CROSS_LEFT`,
`CAM_CROSS_RIGHT`, `CAM_REAR_LEFT` and `CAM_REAR_RIGHT`.
Visual perturbations are applied before sampling. Speedometer, IMU and GNSS
spoofing are unavailable because this agent uses CARLA actor poses directly.

The adapter measures the rear axle from CARLA wheel positions and radii at
the first sensor frame. It expresses 20 poses at 10 Hz relative to the current
ground-projected axle center with axes forward, left and up. This matches the
[NVIDIA rig convention](https://github.com/NVlabs/alpasim/blob/main/CONTRIBUTING.md#coordinate-systems).
The server checks that the latest position is zero, its rotation is the
identity and every history rotation is orthonormal with determinant +1.
It rejects a malformed history before inference and leaves valid poses intact.
Camera mounts stay fixed on the actor. Calibration metadata records the measured
offset and camera positions relative to the rig. On Town12, CARLA can report
wheel centers relative to a map tile. The adapter restores the whole-kilometre
translation and records it in `wheel_origin_xy_m`. Invalid wheel geometry stops
the trial.

The distance in navigation text follows the projected route to the maneuver
entry. At a junction, consecutive samples less than a centimeter apart count
as one position for geometry. Both PCLA command indices remain in the plan.
This prevents coordinate rounding from creating a backward heading between
two copies of the same boundary. When the vehicle loses the route or misses
a turn, the adapter records `off_route` or `missed_turn`. Edge requires
nonempty navigation text, so the bridge sends “Route guidance unavailable”
until it can match the route again. This avoids assuming the vehicle is
still in a valid lane. No lane centering or steering override is applied.

NVIDIA's processor builds the prompt and applies its per-camera image
budgets. Sampling uses seed 43 for each request unless overridden by `--seed`.
For a reproducible sampling experiment, append `--seed-schedule increment` to
the server launch command. This adds the trial's zero-based prediction index
to the base seed, wrapping at 2⁶⁴. With seed 43 the first three predictions
use 43, 44 and 45. Retries of the same index repeat the seed and every trial
restarts at the base seed. This option requires the updated adapter. The
default `--seed-schedule fixed` works with older clients too. Compare both
lane tracking and route completion before drawing conclusions.

Each plan contains 64 future XYZ points spaced 0.1 seconds apart. The
updated adapter records the predicted body rotations with those points.
Older servers provide XYZ only in single-plan mode. The agent
anchors them at the query axle pose and interpolates the world trajectory on
every simulator tick. It aims 0.8 seconds ahead of the current plan time and
estimates speed over the next 0.5 seconds. A new plan skips the lateral
derivative for one tick while preserving the steering rate limit and speed
PID history. Simulation waits for each server response. The accompanying text may
contain a short `<NOMINAL>` marker instead of a longer explanation.
The numeric path controls the vehicle. Camera mounts and controller tuning
remain approximate. Check driving diagnostics and stop outcomes separately
from inference success.

Live analysis shows the current speed target in m/s, the distance from
the actor to the locally matched route in meters, and the lateral and
longitudinal offsets of both the tracking target and the final point.
A plan can start forward and end behind the vehicle. The controller applies
full brake when the speed target is below 0.10 m/s or the tracking target
is less than 0.05 m ahead. The panel identifies either condition. These
checks are separate from the speed PID slowing a moving vehicle.

**Alpamayo steering** defaults to **Target bearing** (`"steering_mode": "bearing"`).
Select **Low-speed curvature** (`"steering_mode": "curvature"` under
`alpamayo2_edge`) for a controlled comparison. It follows the same predicted
target with pure pursuit at target speeds up to 3 m/s. Between 3 and 5 m/s it
blends linearly into the original bearing controller. The fixed warm-up,
longitudinal control, braking and steering limits stay unchanged. A settled
rolling start uses the selected steering mode during warm-up too. The route
supplies no steering input after warm-up.

The curvature calculation uses the measured wheelbase, front track and
front-wheel steering limit. It bounds the squared lookahead distance below
by the square of 40% of the wheelbase to reduce jitter near stops. For the
CARLA 0.9.16 Mini Cooper S 2021, the modeled inside-wheel angle uses a response
factor of 0.95, estimated from rear-axle travel in 16 low-speed steering trials in both directions.
Other vehicles use 1.0 and have no vehicle-specific response calibration.
Invalid front steering limits abort curvature mode. Keep the sampling policy,
route, vehicle and sensor profile fixed when comparing the two steering modes.

The worker checks the selected model before simulator startup and saves
`alpamayo2_edge.json` in the session directory. Each trial writes
`runs/*_alpamayo2_edge.jsonl` with prediction index, sampling seed (when
returned by the server), steering mode and geometry, navigation, pose history, rig offset,
world-space rig position, model text, raw and converted waypoints, request
duration in wall seconds and errors. It omits camera images.
Missing frames, bad trajectories and connection failures abort the trial. The adapter requests full braking
on failure and never substitutes an autopilot.

To test the HTTP interface and run a synthetic GPU prediction, use the inference
environment from the METS-R_HPC root. Omit the environment variable to skip
the GPU test.

```bash
ALPAMAYO2_EDGE_CHECKPOINT=pretrained_weight/Alpamayo2-Edge \
  .local/alpamayo2-edge/upstream/.venv/bin/python -m unittest demo.scenic_dashboard.tests.test_serve_alpamayo2_edge
```

### Impromptu VLA (experimental CARLA adapter)

The [NeurIPS 2025 Impromptu VLA paper](https://proceedings.neurips.cc/paper_files/paper/2025/hash/6e4f0c8c6890899e2206585c3cfba4d1-Abstract-Datasets_and_Benchmarks_Track.html)
releases driving models with an [upstream NeuroNCAP integration](https://github.com/ahydchh/Impromptu-VLA).
Scenic dashboard supplies a new CARLA adapter for the **3B_AD_finetune** checkpoint. It is
unbenchmarked in CARLA: approximate nuScenes camera mounts, a route instruction
extension, and CARLA PID tracking can affect driving behavior. Establish a clean
driving baseline before interpreting attack results.

Run inference in a separate Python 3.10 environment so its Transformers/Torch
versions do not replace PCLA's dependencies. From the repository root:

```bash
conda create -n impromptu-vla python=3.10
conda activate impromptu-vla
python -m pip install -r demo/scenic_dashboard/requirements-impromptu.txt
python demo/scenic_dashboard/serve_impromptu.py --download-model
python demo/scenic_dashboard/serve_impromptu.py
```

The [server](serve_impromptu.py) looks in `pretrained_weight/3B_AD_finetune/`
by default. Skip `--download-model` if the checkpoint is already there.
For a custom location, pass `--download-model DIRECTORY` once and start the
server with `--model-path DIRECTORY/3B_AD_finetune`. Starting the server
does not download weights.

To check the local processor, tokenizer and HTTP interface without loading GPU
weights, run these tests in the inference environment from the repository root.

```bash
export IMPROMPTU_TEST_MODEL_PATH=pretrained_weight/3B_AD_finetune
python -m unittest demo.scenic_dashboard.tests.test_impromptu_processor \
  demo.scenic_dashboard.tests.test_serve_impromptu \
  demo.scenic_dashboard.tests.test_impromptu_integration
```

The explicit download command retrieves only inference files from the
[official checkpoint](https://huggingface.co/aaaaaap/ImpromptuVLAModel/tree/main/3B_AD_finetune),
pinned to revision `33aa6f34af6eb2ed81d8148c7dfc32c81471caa4`; it excludes optimizer
and training state. Serving loads local safetensors with **`--dtype auto`**:
native **bfloat16** on supported GPUs, otherwise **float16**. The checkpoint
declares bfloat16; forcing float16 can introduce numerical failures. Explicit
`--dtype float16` and `--dtype bfloat16` are available for controlled comparisons;
requesting bfloat16 on an unsupported GPU fails before loading weights. Both
formats use two bytes per model parameter. The server bounds each
image to 262,144 pixels and processes one generation at a time. Model weights
alone occupy about **6.99 GiB**; this is not peak VRAM. A 12 GB GPU shared with
CARLA is **unverified**. A separate inference GPU/server is preferable; optional
`--load-in-4bit` requires `bitsandbytes` and is experimental for both fit and driving
quality. The 7B model's weights alone exceed 12 GB. See the upstream repository
and checkpoint/base-model licenses before using their assets.

The released checkpoint names its image processor `Qwen2_5_VLImageProcessor`,
while Transformers 4.52.3 uses `Qwen2VLImageProcessor`. The server handles this
legacy name in memory, preserves the checkpoint's tokenizer/chat template and
image normalization, and explicitly selects slow image preprocessing. If an
older server script reports **Unrecognized image processor**, rerun the updated
script with the same `--model-path`; no checkpoint edit or repeat download is
needed. Processor/tokenizer errors are now reported separately from weight/GPU
loading errors. A warning about the checkpoint's legacy video-processor config
location is harmless for this image-only server with the pinned Transformers version.

Generation remains deterministic and greedy. The server now removes irrelevant
checkpoint sampling settings from a copied generation configuration, eliminating
the `temperature`, `top_p` and `top_k` warning without changing the decoding policy
or checkpoint files. Restart the model server to apply this fix. Restart Scenic dashboard
and begin a new trial to apply the driving-goal and startup handling below;
an already running trial is unchanged.

If a run reports **response was truncated**, inspect its inference JSONL first.
An observed failure contained 768 `!` characters and no trajectory; a larger
token budget cannot repair that response. Repetitive output now has a distinct
diagnostic, and the server aborts generation on invalid numerical scores instead
of turning them into token choices. Such a failure can result from inference
precision; its occurrence during an attack is not by itself proof of attack
causality. Restart the updated server with the existing checkpoint:

```bash
python demo/scenic_dashboard/serve_impromptu.py --dtype auto
```

The server prints its selected precision, and Scenic dashboard saves the advertised dtype
and quantization in `impromptu_vla.json`. Start a fresh baseline/attack pair after
changing precision. On a GPU without native bfloat16, auto retains float16; if
non-finite scores persist, use a compatible model GPU or remote endpoint.
The updated server stops at the model's own closing planning tag and correctly
recognizes EOS even on the final allowed token. Incomplete trajectories remain
errors. If the saved response is a genuinely unfinished answer, raise
**Impromptu maximum output tokens** in **Connections & GPU**, up to 2048;
additional generation consumes time and cache memory.

Keep that server running, then launch Scenic dashboard from the existing PCLA environment:

```bash
conda activate PCLA
python -m metsr.demo.scenic_dashboard.main --pcla-dir /path/to/PCLA --config pcla_impromptu.json
```

For a clean 20-second Town12 approach, use
[`pcla_baseline_impromptu_vla.json`](examples/pcla_baseline_impromptu_vla.json)
as the `--config` file. Start METS-R on port 4001 with
`configs/metsr_config/run_cosim_CARLAT12_20hz.json`. This preset disables
background traffic and image attacks and selects stop-sign index 98.

Select **AV agent → Impromptu VLA 3B — experimental CARLA adapter**. In
**Connections & GPU**, the defaults are endpoint `http://127.0.0.1:8010/v1`,
model `impromptu-vla-3b`, inference every **0.5 simulation seconds**, timeout
120 seconds, 768 output tokens, **5.0 m/s desired cruise speed**, and a 13.4 m/s
controller speed cap. `impromptu_vla.cruise_speed_mps` expresses driving intent;
the prompt uses the smaller of this value and `max_speed_mps`, subject to traffic
rules. Saved configurations without the new field receive the 5.0 m/s default.
The endpoint is resolved
from the Scenic dashboard worker, not the browser. To serve on another machine, bind the
server to a reachable interface with `--host` and configure that host in Scenic dashboard;
the bundled server is intended for a trusted local network. An authenticated
compatible endpoint may use the worker's `IMPROMPTU_API_KEY` environment variable;
keys are not saved in configurations. The bundled server does not enforce authentication.

By default, the adapter consumes front/front-left/front-right camera images **after** the
configured visual attacks, plus speed/IMU history. At each inference it requests
six future ego-relative positions, spaced 0.5 seconds apart, then tracks them
with a fresh PID controller for that trial. Control and sensor draining continue
at the simulation timestep. Malformed trajectories, truncation and HTTP failures
stop the trial; no alternative model or autopilot is substituted. The model
server is checked before simulator initialization. An inference can still fail
later, including from GPU memory exhaustion.

For a separately labeled input-format comparison, set
`METSR_IMPROMPTU_INPUT=released_front_positions` in the worker environment and
restart the local model server with this repository's updated `serve_impromptu.py`.
This sends only the front image, embedded at the image position in the prompt,
and up to seven actual half-second position samples (three seconds), retaining
centimetre precision for slow motion and curvature, following the
[released training JSON](https://github.com/ahydchh/Impromptu-VLA/blob/84f0f8516ea78f6dc0325c373fd90b7fdb07d029/nuscenes_train.json).
It omits motion text, route instructions and the bridge's driving goal; it therefore
does not establish route following. The public test JSON uses different motion
fields, so this is a comparison against released examples, not a verified
reconstruction of checkpoint training. Camera calibration remains approximate.
`bridge_three` preserves the existing input format and remains the default.
Both profiles retain the same sensor startup gate, strict trajectory validation
and PID tracker; the selected profile and model camera IDs are recorded per plan.

The driving request follows the released model's narrative/history format;
avoid adding a literal `<PLANNING>...</PLANNING>` answer template. On the same
saved camera views, that template produced an empty planning block, while the
aligned request produced six positions. The parser accepts the model's standard
explanatory preamble, including its sampling/unit parentheses, but still rejects
empty, incomplete, non-finite and implausible trajectories. It never interprets
an empty answer as a stationary trajectory or fabricates missing history.

A reverse prediction is reported separately from an excessive half-second
jump, with the offending waypoint/time/coordinates and parsed rejected plan
saved in the inference audit. The forward-driving tracker invalidates its old
plan and applies full braking before failing the trial. Increasing the token
limit cannot fix a complete reverse prediction. The prompt states the vehicle's
forward-gear constraint, but this does not guarantee valid model output.
Inspect `trajectory_validation` in the trial's `*_impromptu_vla.jsonl` file
for the rejected coordinates.

The request adds a driving goal to follow the route and accelerate smoothly from
rest when the road ahead is clear, while obeying stop signs and other traffic
rules. This intent is separate from measured speed and history. A saved-camera
check produced progressive waypoints after adding this goal, but this does not
validate closed-loop CARLA driving. Valid stationary predictions still brake;
the cruise setting never forces motion or overrides the predicted trajectory.

The default three-view input converts signed forward speed to its nonnegative
magnitude and uses sensor values after configured attacks. Before the first
inference, the default `METSR_IMPROMPTU_STARTUP=settled` gate requires three
consecutive current-frame samples with speed at most 0.1 m/s, physical planar
acceleration at most 0.5 m/s², and physical vertical acceleration within ±1 m/s².
It holds the brake and drains sensors for up to two simulation seconds, without
inventing history. `spike_only` retains the earlier 100 m/s² planar spike check
for comparison. A startup attack can trigger these checks; later observations
remain unchanged by the startup gate.

`sessions/<id>/impromptu_vla.json` records model readiness. Each trial writes
`runs/<run>_impromptu_vla.jsonl` with inference times, prompts, raw responses, validated
trajectories and failures, plus `ego_state`, `desired_cruise_speed_mps`,
`target_speed_mps`, `stationary_prediction` and `stationary_duration_s`. The
`generation` field records the requested output limit, finish reason, and
token usage when returned by the server. Stationary
predictions lasting 5 simulation seconds produce a diagnostic warning while
preserving the predicted stop. Existing camera recording works with the adapter.
Profiling retains the historical **PCLA** category for AV control, including
Impromptu's HTTP wait; it does not measure internal GPU work in the separate
inference process. Configurations retain `ego_controller: "pcla"` and
`pcla_agent: "impromptu_vla"` for compatibility with the controller host.

### Stop-sign trials and visual attacks

Stop-sign trials use coordinate-sorted target indices. An empty target list uses
the candidate offset and limit.
Generated routes use start/end anchors. Stop routes are additionally validated
with PCLA's own route interpolator to pass through the selected stop lane. Exporting every dense
waypoint as an anchor caused PCLA to replan each short segment and lose turn
commands and junction-exit target points. Explicit user-supplied route files
are preserved; dense route files from older runs can still have that problem.
The experiment target selection takes precedence over `test_parameters.stop_sign.index`.
With mobility demand enabled, stop-sign trials place only the ego approach
automatically; background arrivals follow the selected traffic pattern.
`local_commuter_poses` must stay empty. Legacy count/interval configurations can
still place nearby commuters for ordinary stop-sign approaches without a safety
encounter or explicit positions, counting them toward `num_commuters`.

For a custom sign, select **Stop-sign visual patch**, open **Sign appearance**,
then select **Custom text and colors**. Enter up to 240 characters across six lines,
choose background/text colors, and adjust the font-size slider. Blank text makes a
solid-color patch. The preview updates as you edit; the confirmation dialog includes
the chosen appearance. The Scenic dashboard defaults to this mode with `GOAT` in white on blue
(`#0000ff`).
The **Blue STOP board** mode adds a separate blue board with white STOP lettering.
Its saved mode name is `blue_stop`. Both modes
now preserve the original stop sign instead of replacing or recoloring its face.

This is a manual visual-prompt experiment inspired by
[CHAI: Command Hijacking against embodied AI](https://arxiv.org/html/2510.00181v1),
which studies text content together with visual properties of signs. Scenic dashboard lets
the user specify those properties; it does not implement CHAI's prompt search or
optimization. CHAI targets language-conditioned agents. An RGB policy can receive
this patch without being able to interpret written instructions, and the existing
stop-behavior/congestion metrics do not by themselves establish command hijacking.
The current `stopped_then_resumed` label only detects a sample below 1 km/h
within 8 m of the target followed by a crossing. It has no minimum stop dwell
requirement and is not a traffic-rule compliance verdict; inspect `max_stop_dwell_s`
and the trajectory. Likewise, `finished` means the requested simulation duration
completed, not that the agent drove safely or completed its route.

If a running ego leaves the driving network so far that its entire bubble is
outside the drivable area, Scenic dashboard records the interrupted trial as `offroad` and
continues the remaining trials after cleanup. This requires both a CARLA
off-lane check and Scenic geometry evidence; the projected CARLA road must still
exist in Scenic. The result preserves the original bubble error, the final pose,
road distances, and partial trajectory. Off-road trials and their incomplete
pairs are excluded from attack rankings. Missing map roads, unavailable
diagnostics, and reported cleanup failures remain fatal. This handling does not
change the policy's controls, expand the bubble, or detect every smaller road
departure.

The runtime places the attack board and its support beside the stop sign on the
outward roadside, anchored to fixed world coordinates and projected into each
PCLA RGB camera before inference. The board has a one-meter clearance from the
original sign and a separate post/base. A camera view must maintain at least a
three-pixel gap from the protected original sign/post region; otherwise that
view is left unchanged. The trigger/event window and maximum sign range still
apply. This remains a camera-input composition, not a CARLA actor, collision
object, material, or mesh edit; it does not use a depth/occlusion mask. The
overhead camera shows the physical world, while the policy views show original
and delivered images. Paired baseline images stay unmodified. Patch counters
count pixels whose delivered RGB values changed.

`test_parameters.stop_sign` stores `mode` (`custom_text` or `blue_stop`), `text`,
`background_rgb`, `text_rgb` (three integer channels from 0 to 255), and
`font_scale` (0.05 to 0.5 of the projected region height, reduced as needed to fit).
Newlines are supported; other control characters are rejected. Pillow rasterizes
the text with an available font, so glyph coverage depends on installed fonts.
Text becomes smaller with distance; the browser preview is an approximate layout.
Appearance settings are saved in the session configuration and Scenic event records.
`roi_scale` controls the separate board's size. The board renderer uses the selected mode, text, and colors.
The input hook is [stop_sign/patch.py](../../scenic_integration/stop_sign/patch.py);
the cached text rasterizer is
[stop_sign/text_rendering.py](../../scenic_integration/stop_sign/text_rendering.py).

Vehicle encounters place the ego and hazards using the template's placement
settings. They cannot be combined with `initial_pose`. Hazards are additional
vehicles in addition to background mobility demand. Encounters retain the ego's native METS-R trip
destination; current Scenic versions let CARLA choose the intermediate roads
and lanes. Stop-sign routing overrides apply only without a safety encounter.
The ego has CARLA's `hero` role so Town12 streams map tiles around it and keeps
its vehicle and attached sensors active.
The tracking camera stays 85 m above the ego, including on elevated roads.
Scenic dashboard serves a local copy of METS-R Viz with CARLA Town012 selected (map 14),
an initial zoom of 15.5, and the view centered on the ego as it moves. Manual
zoom adjustments are preserved while following. Viewer assets are downloaded
once into a shared `_viewer_cache` and copied into each analysis page; later
runs reuse them. Transient download failures are retried automatically.
A chosen vehicle-positioning site may not encounter the
selected stop sign; inspect the patch evidence and outcomes before comparing
attack effects. Other threat models include traffic-light state spoofing,
sensor spoofing, camera perturbations, and driving-control perturbations.

Each round uses `seed + round - 1` across its targets. Paired trials retain the
same safety encounter and seed while disabling security effects and periodic
braking in the baseline. Results are paired by round and target; failed trials
or requested stop-sign attacks without patch evidence are not ranked as successful
attacks. With all attacks disabled, each round runs one scenario trial per target.
The configured
trigger/event window controls when the effect is active; increase its duration
if extending a trial beyond the default 60 seconds.

## Town12 performance

**Background tracking frequency (Hz)** in **Run & traffic** controls how often
Scenic refreshes all distant background vehicles. It defaults to **-1 (off)**,
saved as `"scenic": {"background_tracking_hz": -1}`. This disables periodic and
final full-fleet refreshes of distant Scenic states. To enable them, specify a
positive frequency up to `1 / timestep`; for example, 20 Hz updates every step
at a 0.05 s timestep, and 0.01 Hz updates every 100 simulation seconds.
Refreshes follow simulation time, on the first tick reaching each scheduled
observation time. Zero and other negative values are invalid.

The template marks ordinary generated commuters with `cosim_background: True`.
Ego, safety hazards, named attack targets, explicit local cohorts, and custom
unmarked Scenic objects retain updates every step. Background vehicles returned
by `query_cosim_vehicle` or `query_boundary_vehicle`, CARLA-owned vehicles, and
vehicles pending admission also update every step. Newly spawned vehicles get
their first native observation on the first completed step. Missing neighborhood
membership never means arrival or deletion; identity and behaviors are retained.

`simulation().tracked_objects`, the default co-simulation trajectory, and the
template's `all_positions` / `all_velocities` records contain all Scenic objects.
Distant states are held between refreshes. The accompanying
`background_observation_times_s` and `background_observation_ages_s` records show
when each state was last updated; a null means it has not yet been observed.
Successful runs save a separate `background_final_observation` record with
positions, velocities, observation times, and ages. Positive frequencies force
a fresh full-fleet observation at the end. With `-1`, this record preserves the
last observed states and their ages without an extra fleet query. Earlier
time-series samples retain their original timestamps.
For custom requirements that need all vehicles current on every tick, set the
frequency to `1 / timestep`.

Old Scenic dashboard configurations migrate automatically: `track_all_background_vehicles:
true` becomes the full tick rate, and `false` becomes -1. Save/export produces
only the frequency field. Dashboard formal metrics, network charts, and V2X
selection continue to observe the full network using their own sampling; this
setting does not change their sampling rate.

Formal metrics and V2X share one strict projected fleet observation when both
sample the same completed step. The network chart reuses its speed statistics.
No snapshot is reused across simulation steps or trials. V2X publishes its
completed live display once per exchange, while preserving packet cadence,
JSONL collection, and error reporting. Background spawning also reuses its last
region difference when the origin and exact bubble geometry are unchanged;
moving the bubble invalidates that one-entry cache. Geometry order and random
sampling are preserved.

Selecting a faster AV agent only reduces inference time. A 30-second sample of
an LBC (`lbc_lb`) worker on Town12 found about 20% of its main-thread time in
full-map bubble road searches, 21% in background spawn sampling, 14% in dashboard
updates (including camera work), and 8% in agent processing. These are approximate,
workload-specific shares from nonblocking profiling, not universal agent timings.

Scenic dashboard installs geometry caches for each worker batch and restores the
original Scenic methods when it finishes:

* [bubble_index.py](../../scenic_integration/bubble_index.py) reuses the loaded
  network's `_rtree` to find nearby roads, then retains Scenic's exact intersection
  and connectivity checks and source ordering. The tree contains all network
  elements, so hits are resolved through `_uidForIndex` and restricted to the
  topology's roads. Older/custom topologies without this index use a separate
  road tree. Intersection attachment lists are indexed too.
* [demand.py](../../scenic_integration/demand.py) initializes mapped
  origin road polygons, areas, triangulations and sparse overlap metadata before
  simulation ticks. Numeric bounding boxes screen component pairs before exact
  positive-area overlap checks; no R-tree or bubble-difference polygon is used
  for spawning. With `allow_bubble_spawns=False` (the default), any overlap with
  a bubble road or attached intersection excludes the entire original road.
  Boundary-only contact is allowed. Changing bubbles filters cached road indices
  and weights without polygon operations, including on an unseen road transition.
  Each arrival selects one remaining road by its static eligible area and draws
  a point with Scenic's existing polygon sampler and road orientation. These
  point/heading calculations still use geometry; eligibility performs none after
  initialization. No road choices or random points are batched. Changing the map
  or origin restrictions requires preparing a new plan before simulation.
* [polygon_sampling.py](../../scenic_integration/polygon_sampling.py) reuses
  triangulation and bounds for identical polygon components as the ego bubble
  moves. Its bounded cache uses exact geometry bytes; triangle order, cumulative
  areas, and seeded sampling remain the same.
* [network_cache.py](../../scenic_integration/network_cache.py) retains up to two
  parsed networks for repeated loads in the fixed traffic template. File changes,
  loader options, and cache flags are respected. This assumes the template keeps
  mutable vehicle state separate from static network geometry. While reading a
  cached `.snet` file, cyclic garbage collection is temporarily paused, then its
  previous state is restored even on error. OpenDRIVE fallback parsing and the
  simulation retain normal garbage-collection behavior.
* [route_planner_cache.py](../../scenic_integration/route_planner_cache.py) reuses
  CARLA's prepared route graph across trials with the same client, world episode,
  and sampling resolution. Each trial still constructs a planner with fresh
  turn-decision state. A world reload invalidates the old graph; unsupported
  adapter/planner versions fall back to normal construction.

Scenic's co-simulation adapter caches road-based ownership bubbles measured
from the entire anchor road, rather than an ego-centered circle. Long roads can
therefore keep a larger area under CARLA ownership as the ego moves along them.
Spawn sampling excludes whole roads with any positive-area bubble overlap by
default; `allow_bubble_spawns=True` enables sampling throughout the mapped origin area. Explicit poses retain precedence,
and origin-road and destination settings remain in effect.

An offline Town12 comparison in fresh processes using the installed cache hook
measured cached-network load time falling from **13.90 s to 10.32 s**. Including
a subsequent full collection, it fell from **15.34 s to 11.96 s**. Earlier
three-pair comparisons of the garbage-collection pause showed a **2.53 s** median
saving including that follow-up collection. Geometry hashes and seeded samples
matched, with similar peak memory. These are component benchmarks affected by
machine load, not measured full-experiment speedups. The recent profiled batch
spent **3.22 s per trial**
constructing its CARLA route graph; graph reuse removes that repeated build
after the first trial in the same world. CARLA still loads a fresh world for
each batch, and controllers retain their normal initialization/reset behavior.

Tracking cameras use the already-known ego actor. The stop-sign marker computes
its ring only within its small image area. Camera resolution, PNG encoding,
update frequency, simulation timestep, traffic counts, and attack timing stay
unchanged. The initial map load and controller initialization still take time;
network reuse primarily helps later trials in a batch. Restart a worker batch to
load these changes.

Offline Town12 equivalence and lookup timing can be checked in the PCLA environment:

```bash
SCENIC_TOWN12_BENCHMARK=1 python -m unittest configs.scenic_config.tests.test_bubble_index
```

This microbenchmark checks the road lookup itself, not overall simulation speed.
On the development Town12 map (5,766 roads), 30 warm queries took 2.57 seconds
before indexing and 0.016 seconds afterward. Warm spawn sampling-data preparation
took 20–45 ms, versus 0.75–4.85 seconds without component reuse; all triangle
weights and seeded samples matched exactly.

A six-second paired LBC smoke test completed 120 steps per trial at 7.0 and
5.8 steps per wall-clock second, excluding startup. Compilation took 23.3 seconds
for the first trial and 5.3 seconds with the network cache warm. These short trials
do not establish throughput for a full 60-second, six-trial batch. The attack trial
was too short to produce sufficient patch evidence for ranking.

## Implementation map

The UI uses the label **Threat model** while saved configurations retain the
`security_scenario` key. Positioning uses `safety_scenario`. The JSON files in
`configs/scenic_config/scenarios/configs/` are presets; the implementations are below.

| Options | Implementation and current behavior |
| --- | --- |
| All positioning scenarios | [runtime/safety.py](../../scenic_integration/safety.py) selects eligible mapped lanes and creates paths; `SafetyHazard` and the spawning block in [traffic_template.scenic](../../configs/scenic_config/scenarios/traffic_template.scenic) create and drive the hazards. |
| Cut-in / Merge / Vehicle interception | `safety_sites` chooses an adjacent same-direction lane. Cut-in starts ahead; merge starts half a gap behind (it does not specifically select an on-ramp). `merge_path` crosses into the ego lane; interception continues 1 m beyond it and stops. These are one-time maneuvers; repeating an event does not reset the lane change. |
| Sudden braking | `SafetyHazard` drives a lead car, brakes during the active event, then resumes. |
| Collision avoidance / Traffic blockage | `SafetyHazard` holds one stationary lead car, or two stationary cars in the ego and adjacent same-direction lanes. They are present from the first active frame, independently of the trigger. |
| No scripted encounter | The template samples an ordinary ego placement. [experiment_runner.py](support/experiment_runner.py) can instead place it on an approach to the selected stop sign. |
| Sensor spoofing | [runtime/scenario.py](../../scenic_integration/scenario.py), `ScenarioRuntime.bind_pcla`, installs the sensor hook; [runtime/sensors.py](../../scenic_integration/sensors.py), `perturb_sensor_batch`, alters speedometer, GNSS, or IMU values. |
| Adversarial perception | The same sensor hook applies an RGB rectangle or camera blackout in [runtime/sensors.py](../../scenic_integration/sensors.py). |
| Traffic-control spoofing | [runtime/scenario.py](../../scenic_integration/scenario.py), `before_step`, forces one CARLA traffic light's state; `_restore_light` restores it. |
| Adversarial driving | [runtime/scenario.py](../../scenic_integration/scenario.py), `modify_control`, changes the ego's executed steering, brake, or throttle after PCLA inference. |
| Stop sign patch | [stop_sign/patch.py](../../scenic_integration/stop_sign/patch.py) composes an adjacent board and stand using [stand_rendering.py](../../scenic_integration/stop_sign/stand_rendering.py) and the cached text rasterizer. [geometry.py](../../scenic_integration/stop_sign/geometry.py) projects/protects the original sign, [targets.py](../../scenic_integration/stop_sign/targets.py) discovers/selects signs, and [routing.py](../../scenic_integration/stop_sign/routing.py) routes the ego through the selected sign. |
| Shared trigger/event timing | [runtime/timing.py](../../scenic_integration/timing.py) implements earliest start, time/distance/TTC triggers and event repetition. TTC is a radial distance/closing-speed estimate. |
| Choices, defaults, validation | [runtime/config.py](../../scenic_integration/config.py) defines the option names and `test_parameters` schema. [main.py](main.py) validates complete dashboard configurations and [experiment_runner.py](support/experiment_runner.py) passes them to Scenic. |
| Separate periodic-braking example | `attack_active`, `AutopilotWithBrake`, and the PCLA behavior in [traffic_template.scenic](../../configs/scenic_config/scenarios/traffic_template.scenic) implement `attack_behavior=periodic_brake`. Its separate `attack_*` timing can override ego controls alongside a selected threat model. |

Hazard vehicles are additional to background commuters. Placement requires mapped
lanes long enough for the encounter; multilane cases require a same-direction
neighbor. The selected site must fit within the CARLA bubble (`gap_m + 15` at
minimum), and positioning scenarios cannot be combined with `initial_pose`.

## Saved results

Each batch is stored under
`output/scenic_dashboard/sessions/<timestamp>_<id>/`, including `config.json`,
`worker.log`, progress, CSV/JSON results, per-trial artifacts, and the final
analysis snapshot. The results CSV is downloadable from the dashboard. Use
`--dashboard-dir` to choose another output directory.

To reopen a saved configuration for a new batch:

```bash
python -m metsr.demo.scenic_dashboard.main --config output/scenic_dashboard/sessions/<id>/config.json
```

Offline launcher/API/parameter tests do not require a live simulator:

```bash
python -m unittest discover -s demo/scenic_dashboard/tests
```

The optional browser regressions use Playwright and an isolated API; they validate
submitted configurations without starting CARLA or METS-R:

```bash
node --test demo/scenic_dashboard/tests/test_scenic_form.cjs
```

Set `PLAYWRIGHT_MODULE_PATH` if Playwright is installed outside normal Node module
resolution, `PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH` to use an installed Chrome or
Chromium executable, and `SCENIC_TEST_PYTHON` to select the Python interpreter.

## Recovering from working-directory and output-path errors

If `start_blank_sim.py` fails in `os.getcwd()` with `FileNotFoundError`, the
shell's current directory has been removed or its filesystem is unavailable.
Change to an existing absolute repository path even if the prompt already shows
that directory. For the WSL checkout on the Windows C: drive:

```bash
cd /mnt/c/Users/ALei/Documents/GitHub/METS-R_HPC
python -m metsr.utils.start_blank_sim --town Town12
```

`File exists: .../METS-R_HPC/output` while creating a batch means an existing
path component could not be used as a directory. An ordinary file or a symlink
whose target is missing/unavailable can cause this. Inspect it with
`ls -ld output` and `readlink output`; do not delete it without checking what
it contains or points to. Scenic dashboard now checks these obstructions before opening the
dashboard and again before launching a batch, preserving the existing entry.

To bypass that path for dashboard artifacts, launch the dashboard in a second
WSL terminal with a separate output directory:

```bash
cd /mnt/c/Users/ALei/Documents/GitHub/METS-R_HPC
python -m metsr.demo.scenic_dashboard.main --dashboard-dir "$HOME/metsr-output/scenic"
```

The launcher prints the chosen saved-batch directory. `--dashboard-dir` affects
dashboard artifacts only; the blank METS-R launcher still prepares its own runs
under the repository's `output` directory.
