# Town12 transit and ride-hailing dashboard

This extends [`demo/transit_dashboard`](../transit_dashboard/README.md) with the
Town12 road network, a persistent Scenic simulation, and CARLA visualization.
The shared co-E3T interface includes Routes/Stops tabs, a scrollable stop order,
aligned schedule controls, and a responsive map/editor layout. It also reuses
the calculated demand totals, taxi dispatch, scores and export. METS-R owns all
travel, boarding, waiting and service outcomes. CARLA mirrors native bus poses
with physics and autopilot disabled. Selecting another bus changes the RGB
camera target without changing that bus's controller or restarting the simulation.
The CARLA application spectator stays anchored over the service area.

Run from the repository root:

```powershell
python -m demo.transit_cosim --preview
```

Open <http://127.0.0.1:8091>. Preview needs no simulation servers, Scenic, or
CARLA; it previews the plan and demand, and does not fabricate performance scores.
When Town12 files are unavailable, it shows the shared schematic preview.

For a live run, install repository requirements, then
`python -m pip install -r demo/transit_cosim/requirements.txt` and the CARLA Python
wheel matching your CARLA server. Use a CARLA build that includes Town12 and the
matching `data/CARLA/Town12/facility/road/Town12.net.xml` network. Start CARLA
separately and load Town12. The optional `--load-world` flag explicitly reloads
the map; normally the demo attaches to the existing CARLA map. Leave the
simulator clocks exclusively to this dashboard.

```powershell
python -m demo.transit_cosim --waiting-passengers
```

For CARLA running on Windows and the dashboard in WSL, use the Windows address
reachable from WSL. If Town12 is already loaded, omit `--load-world`, for example:

```bash
python -m demo.transit_cosim --launch --carla-host 192.168.176.1 --carla-port 2000
```

`--load-world` forces a map reload even when Town12 is already loaded; CARLA
destroys existing actors during that reload. See
[CARLA Client.load_world](https://carla.readthedocs.io/en/0.9.16/python_api/#carla.Client).
The demo allows **300 seconds** for this operation, then restores the ordinary
30-second RPC timeout. To explicitly reload with a different loading budget:

```bash
python -m demo.transit_cosim --launch --carla-host 192.168.176.1 --carla-port 2000 --load-world --carla-load-timeout 600
```

The initial `Connection established!` message comes from METS-R. CARLA startup
now separately reports the server version, map loading, map metadata, and renderer
setup. A **connection check** failure means CARLA did not answer its version RPC;
increasing the map-load timeout does not fix that. A **loading Town12** timeout
can leave CARLA still loading: wait for it to finish, then retry without
`--load-world` to avoid restarting the load. Startup errors retain CARLA's
original error text. Camera polling and simulation refresh intervals are unchanged.

The default live mode (also selected by `--launch`) first calls the shared
`clear_all()` utility, stopping all running METS-R Docker containers and
process-local helper servers, just like `transit_dashboard`. It waits for the
METS-R port to be released, then uses `read_run_config`, `prepare_sim_dirs`, and
`run_simulation_in_docker` with [`config.json`](config.json) to launch a fresh
Town12 instance. Failed cleanup or an occupied METS-R port aborts startup.
On exit it cleans up only the instance it launched.

Use `--attach` to connect to an existing METS-R server without clearing or
launching instances. That server must already use this config, at 0.1 seconds
per tick; attaching does not verify its timestep or map. `--preview` also skips
all simulator cleanup. Host/port overrides are available for METS-R, CARLA and
the dashboard. See `--help`.

The HTTP port is reserved before either simulator is initialized. If port 8091
is occupied, startup exits with a clear message before changing METS-R or CARLA.
Stop the existing dashboard or use `--port 8092`. For concurrent experiments,
start separate simulators and use `--attach` with distinct simulator and HTTP
ports; default launch clears other METS-R instances even on different ports.

1. Review or edit the four example stops and line. Stop labels are illustrative,
   not real Town12 points of interest. The starter stop roads lie in sequence on
   a connected 2.49 km downtown road cycle in the central lower part of the map,
   around SUMO `(230, -4690)` / CARLA `(230, 4690)`. Stop roads are `-524`,
   `-681`, `350`, and `522`. The bundled `route_links` are authoritative: the
   same directed roads are drawn on the map and sent to METS-R using
   `add_bus_route(..., paths=...)` / `addBusRouteWithPath`, including the return
   from the last stop to the first. Reliable enforcement also requires the
   native queued-departure fix described below.
2. Review the **Taxi fleet** field (300 by default), then apply the plan to create
   native METS-R zones, bus route/runs and taxis. Use `--taxi-count 50` to start
   with a smaller fleet setting, or `--taxi-count 0` for buses only. The fleet is
   created when the plan is applied. Taxis appear as green markers on the 2D
   dashboard map once METS-R provides their positions; CARLA mirrors buses.
3. Choose uniform demand or upload the JSON format documented by the Birmingham
   dashboard. `--demand path/to/demand.json` loads it at startup. Stop IDs are
   `stop-1` through `stop-4` in the supplied plan. Keep automatic taxi dispatch
   checked to assign available taxis as the simulation advances.
4. Advance the simulation. Both views refresh every **5 simulation seconds**
   by default. METS-R still integrates at 0.1 seconds per tick: each five-second
   batch advances 50 ticks, reads bus poses, and renders one CARLA frame.
5. Switch between **Service network** and **CARLA visualization** in the Network
   overview panel. The CARLA tab shows a live RGB camera over the route. Choose
   a bus in **Follow bus** to track it from above, or select **Network overview**
   to return to the downtown route. The CARLA application spectator stays fixed;
   following applies to the dashboard's RGB camera. The same tab also shows a
   six-camera grid for the selected bus: **Front left / Front / Front right**
   and **Rear left / Rear / Rear right**. Scroll inside the CARLA panel to see
   all views. Advance after selecting a bus to receive its first frames.
6. Export scores and demand/plan state. Stop with Ctrl+C to destroy the demo's
   display actors, restore CARLA world settings, and close owned connections.

The cameras reuse TRACR Scenic dashboard's shared infrastructure: the overhead sensor uses
`utils.cosim_support.CarlaSensorPanel`, and the bus rig uses the adjacent
`CarlaSurroundCameras` utility with the same immutable RGB frame format. The
six rigidly attached cameras sit just outside the bus's bounding box, each at
480 x 270 resolution with a 100-degree field of view. JPEG encoding and decoded
image replacement use `utils.dashboard.preview`, as in Scenic dashboard's camera grid.
See [CARLA's sensor attachment documentation](https://carla.readthedocs.io/en/0.9.16/core_sensors/#spawning).
The local dashboard serves cached camera frames through `/api/carla`; its cursor
includes every camera's frame so a late sensor callback still reaches the UI.
Camera reads remain responsive during a simulation advance and never tick either
simulator. Frames arrive after advancing the simulation; pausing keeps the last
frame visible. Only the selected bus gets these six sensors. Switching buses
releases the previous rig and clears its images; choosing **Network overview**
releases all six. An off-road bus has no camera rig until it appears in CARLA.
Preview mode explains that a live session is required. Only the demo's cameras
and display actors are destroyed on exit.

### Camera stability on Town12

Native bus positions advance by up to five seconds between CARLA display frames.
The RGB camera follows these sampled positions, but the spectator remains over
the service area and only moves when the stop layout changes. CARLA can use the
spectator as a large-map streaming source when no ego actor is present; keeping
it fixed avoids repeatedly moving that source with the selected bus. See
[CARLA WorldSettings](https://carla.readthedocs.io/en/0.9.16/python_api/#carla.WorldSettings).

If following still causes rendering instability, use a fixed RGB overview too:

```powershell
python -m demo.transit_cosim --camera-mode fixed
```

This fixes the overhead RGB camera; the selected bus's six attached views still
follow the bus. Choose **Network overview** to release the six-camera rig when
diagnosing rendering instability. The default is `--camera-mode follow`. Both modes retain the
five-second refresh interval and one CARLA tick per native batch; they do not
add render ticks or alter METS-R demand, dispatch, or vehicle movement.
If CARLA still exits, inspect its fatal log entry: a renderer/GPU error needs
different diagnosis from a client timeout. Camera anchoring alone does not
establish or rule out the cause of an Unreal Engine crash.

The **Advance by** field defaults to 5 seconds in this demo. Longer advances
still refresh native snapshots, taxi dispatch and CARLA at most five simulation
seconds apart; the browser receives the final network state when that advance
finishes. Demand boundaries and shorter requested advances can end a batch
earlier. Scenic retains its 0.1-second clock/records, while CARLA's clock is used
only for rendering the sampled poses. CARLA's physics timestep stays at 0.1
seconds. The camera tab fetches after each completed advance and polls every
five wall-clock seconds during a longer advance; reading it never steps either
simulator. The Birmingham dashboard retains its 30-second default.

Restart the demo to use the relocated starter plan. An explicit `--plan` still
loads that saved plan's original stops. For CARLA on Windows with the dashboard
in WSL, pass `--carla-host` with the Windows host address reachable from WSL.

For fixed bus paths, `utils.transit_routes` validates directed connections and
splits the displayed loop at its stops. Invalid supplied traces are rejected
before simulator mutation. Moving/reordering stops removes the old trace; the
server then computes a distance-based directed loop once, displays it, and pins
that same path when you apply the plan. The closing stop is repeated only in
the native timetable, preserving the four editable stops and demand pairs.
An internal one-stop holding route lets newly created buses pick up a scheduled
run with explicit paths before starting service; METS-R's initial `addBus` trip
otherwise uses its own unscheduled route. Startup positioning and charging
remain native simulator behavior. Restart with a fresh SIM and apply the plan
again to replace routes created before this change.

Known native simulator issue, reproduced with an isolated live Town12 run:
`METS_R/src/mets_r/mobility/ElectricBus.java`, in `reachDest()`, calls
`departure()` immediately before `updateRoute(path)`. `Vehicle.departure()`
can queue the bus for road re-entry and clear its current road. Consequently
`Vehicle.updateRoute()` rejects the explicit path with "current road is null",
and the bus uses dynamic routing on admission. The native fix must retain the
scheduled segment through queuing and apply it after road admission (including
the `rerouteAndSetNextRoad()` path). Departures should also use the specified
stop road: the first live test departed on `524` instead of `-524`. Copy the
scheduled path before assigning it to a vehicle, since vehicle traversal mutates
its remaining route. This is a METS-R_SIM Java fix, followed by rebuilding the
simulator/image; sending `addBusRouteWithPath` alone does not resolve it.

Uniform demand remains **per eligible stop pair**. With the four supplied stops,
the forward bus line has 6 origin/destination pairs and taxis have 12 ordered
pairs. The default 1 bus passenger + 1 taxi passenger per pair therefore creates
**18 requests / 18 passengers every 60 simulation seconds**. There is a batch
at time 0, so at 1,230 seconds there have been 21 batches and 378 requests.
The demand card shows the calculated requests, passengers, mode breakdown and
hourly rate; the active summary shows batches generated. Increasing passengers
per pair above 1 changes each request's party size, while 0 disables that mode.
Bus pairs shared by multiple lines are counted once. Results distinguish
generated requests from generated passengers.

Fractional rates use seeded sampling for every eligible pair at each interval:
`0.25` gives a 25% chance of one passenger, while `1.25` gives one passenger plus
a 25% chance of a second. Zero-passenger samples create no request. The demand
card shows **expected** totals; the active summary and performance panel show
actual sampled counts. For this four-stop plan, bus `0.25` and taxi `0.1`
average **2.7 requests / passengers per interval** (6 x 0.25 + 12 x 0.1).

Set **Sampling seed** in the dashboard or use `--demand-seed 123` (default 42).
This is independent of `--seed`, which controls the simulator/Scenic setup.
A `seed` field in demand JSON overrides the demand CLI default. The same plan,
rates and seed reproduce the demand sequence across step sizes and pauses.
Both demos accept the shared fractional example:

```powershell
python -m demo.transit_cosim --preview --demand demo/transit_dashboard/examples/fractional_demand.json
```

The Town12 starter plan stays local to Town12; the Birmingham reference route's
road IDs do not apply here. As in the shared dashboard, newly selected stop roads
must have both incoming and outgoing connections, and the route is checked for
reachability before deployment.

[`town12.scenic`](town12.scenic) is a deliberately small visualization scenario:
Scenic owns the synchronized clock and samples the waiting-queue spacing; its
ego is a scheduling marker, not a second road vehicle. Driving actions are
rejected by the adapter. This uses Scenic's documented
[Simulator/Simulation interface](https://docs.scenic-lang.org/en/latest/modules/scenic.core.simulators.html),
the shared Scenic lifecycle helper and `utils.carla_util` pose/spawn/cleanup
helpers. The generic two-way co-simulation step is inappropriate here because
it can transfer dynamics to CARLA. No co-simulation roads are activated and no
CARLA poses are written to METS-R.

Waiting passengers are optional decorative actors driven by the latest native
bus queue passenger counts. They do not enter the vehicle simulation or affect
scores. Their counts update at dashboard snapshots, not every rendering tick.
Queues are capped at 12 people per stop and 120 overall (`--max-passengers`),
placed on nearby CARLA sidewalks, and hidden where no suitable sidewalk exists.
The panel reports display warnings. The default bus model is
`vehicle.mitsubishi.fusorosa` when available; otherwise the installed Sprinter
or another available vehicle is used. `--bus-blueprint` selects a particular
installed model. CARLA model availability and bus dimensions depend on the
installed CARLA version; these are visual substitutes, not METS-R capacity inputs.

Contract tests run without live servers:

```powershell
python -m unittest discover -s demo/transit_cosim/tests -v
```

They exercise shared dashboard integration, per-pair demand, fleet defaults,
startup/port cleanup, authority separation, camera switching, actor retirement,
passenger caps, world-setting restoration and the Scenic worker's step/error
lifecycle with fake simulator objects. A complete live run additionally requires
the external METS-R SIM, Scenic and CARLA installations.
