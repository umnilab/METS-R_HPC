# Birmingham transit dashboard

An editable local transit planner backed by METS-R SIM. It creates stops with
`add_zone`, routes with `add_bus_route`, buses/runs with `add_bus` and
`add_bus_run`, passenger requests with the bus and taxi request APIs, and taxis
with `add_taxi`. Available taxis are dispatched to pending request IDs; METS-R
controls movement, bus boarding, trip completion, and abandonment.

The Birmingham dashboard defaults to **300 taxis**, distributed evenly across
the stop zones when you apply the plan. Change **Taxi fleet** before applying
to use a different number (0–1,000). Taxis appear as small green circles; buses
remain orange squares. Positions for the complete fleet are queried in one
batch in the same projected coordinates as the road map. Parked vehicles may
overlap; the fleet summary reports total taxis, mapped taxis, availability,
pickups, and occupied trips. Preview mode does not invent vehicles.

Run commands from the repository root with Python 3.10 or later. Preview and
the HTTP interface use the standard library; loading the geographic Birmingham
stops also uses `pyproj`, already included in `requirements.txt`. Live mode requires the
repository dependencies and a current METS-R SIM image with the transit APIs.

```powershell
# Clear existing METS-R containers and launch a fresh simulation (default).
python -m demo.transit_dashboard

# Plan / demand preview, with no simulator and no invented service scores.
python -m demo.transit_dashboard --preview

# Explicit launch mode has the same automatic cleanup behavior.
python -m demo.transit_dashboard --launch --sim-port 4000

# Or attach to a fresh simulation started using this demo's config.
python -m demo.transit_dashboard --attach --sim-port 4000
```

Open **http://127.0.0.1:8090**. Use `--port` to change the dashboard port.
The HTTP port is reserved before any simulator cleanup or startup. If another
dashboard is already using it, startup exits with an explanation and leaves
the simulator untouched. Stop the previous dashboard with **Ctrl+C** in its
terminal before starting a replacement. A background dashboard continues to
hold its port even after its browser tab is closed.
The default mode and `--launch` call the same `clear_all()` cleanup used by
`utils/start_blank_sim.py --clear-all`: they stop running METS-R containers and
process-local helper servers, wait for the simulator port to close, then launch
a fresh simulation. A cleanup failure or a port still in use prevents launch.
On exit, the dashboard cleans up the simulator it created.
`--preview` and `--attach` skip startup cleanup; `--attach` closes its client on
exit and leaves the existing simulator running. Do not attach to a simulation
already advanced by another controller. Attachment does not verify the remote
map: its network and step size must match `--config`/`--network-file`.

The supplied config selects
`data/Birmingham/facility/road/birmingham_final.net.xml`, which exists in the
local Birmingham data bundle and is intentionally Git-ignored. It inherits the
shared interactive template and starts with empty zones and fleets so all
demand belongs to this experiment. Install that Birmingham SUMO asset or pass
`--network-file` for an equivalent network. Live mode fails clearly when the
network is unavailable; preview then uses an explicitly labelled schematic.
The older general Birmingham config names different files and is not used.

The default plan loads the first entry, **100_36_1**, from the bundled
[stop_to_link_mapping.json](stop_to_link_mapping.json), copied unchanged from
[umnilab/coE3T](https://github.com/umnilab/coE3T/blob/main/input/Birmingham_transit_data/stop_to_link_mapping.json)
on 2026-11-30 (Git blob `cb4d48c2d431d056e03ed76773e62b0d3f20d802`).
Its 18 stops retain source order and assigned road IDs. Longitude/latitude is
converted using the SUMO network projection, without its normalization offset.
The map highlights its 268 reference link entries. These contain disconnected
jumps and direction changes, so they are displayed as individual road segments;
METS-R still calculates valid driving paths between the ordered stops.
The mapping contains no timetable: the editable defaults remain 2 buses,
600-second headways, and 12 departures. `--scenario` overrides this starter plan.
Other networks and schematic previews retain the generic starter plan.

## Workflow

The map and plan editor share a stable-height workspace. Switch between **Routes**
and **Stops** in the editor. The stop sequence scrolls inside its panel; arrow
buttons reorder the draft, and **Update line** commits it. Clicking a stop name
in the sequence or a stop on the map opens its details.

1. Inspect the first Birmingham route and its stops. Enable **Add stops on map**
   and click to snap a new stop to the
   nearest road with both incoming and outgoing connections. Roads missing
   either direction remain visible but are excluded from stop placement and
   starter stops. Manual road IDs and imported plans follow the same rule.
   Select a stop to rename it, edit coordinates, or remove it. Coordinates
   are projected SUMO meters **with `netOffset` removed**, matching METS-R's
   transformed-coordinate API.
2. Create lines and choose their stops in travel order. Set bus fleet size,
   headway in seconds, and number of departures. Press **Update line** after
   editing. Create a separate directional line for reverse trips. The map's
   solid lines show the imported reference route. Moving/removing its stops or
   changing their order clears that overlay and shows a dashed stop sequence.
   Renaming stops or changing the schedule preserves the reference route.
   METS-R calculates the actual road paths.
   Current SIM's `add_bus` also gives each new bus an initial run starting about
   60 seconds after spawning, using each zone's nearest departure road. The
   configured headways and explicit stop roads apply to subsequent scheduled
   runs. Treat the initial fleet traversal as a warm-up; it is not guaranteed
   to have the requested spacing.
3. Choose uniform demand, or upload a JSON file. The default produces one bus
   passenger for every forward pair served by a line and one taxi passenger for
   every distinct stop pair every 60 seconds. Duplicate bus OD pairs shared by
   multiple lines are generated once. Set either passenger count to zero to
   disable that mode. Bus route selection is done by SIM from the stop pair;
   the current bus-request API does not force a named route.
   The **per-pair rate preview** shows the resulting requests and passengers per
   interval, the bus/taxi pair breakdown, and an hourly rate before applying.
   A positive whole-number setting creates one request per eligible pair; its passenger
   setting controls the size of that request. Fractional settings sample a whole
   passenger count for each pair and interval using the **Sampling seed**.
   The preview labels fractional totals as expected averages and shows actual
   sampled totals separately. For the default 18-stop line, there are
   153 forward bus pairs and 306 directed taxi pairs: **459 requests per interval**
   with both rates set to 1. Batches at 0, 60, ..., 1,200 seconds give
   **21 × 459 = 9,639 requests at 1,230 seconds**. Raising passengers per pair
   above 1 increases passenger totals, while the number of requests stays the same.
   The performance panel displays requests and passengers separately.
4. **Apply plan to simulation** creates zones, routes, fleets, and scheduled
   runs. Advance a step or run continuously; pause takes effect after the
   current bounded step. Demand is generated at its own event ticks, including
   when a large dashboard step crosses several demand intervals. Bus service
   is automatic; taxi dispatch can be automatic or triggered manually.
5. Export experiment JSON for configuration, snapshots, and score history, or
   CSV for scores. Save/load the plan separately to compare scenarios. Restart
   with a fresh simulator for each new experiment; applied stops and lines are
   locked to prevent accidentally creating duplicate service. Failed partial
   deployments also require a fresh simulator because SIM's creation APIs are
   not transactional.

Before creating any zones, deployment checks for existing simulator route names
and directed road paths between consecutive stops. These checks leave the plan
editable on failure. If a line already exists in METS-R, restart with a fresh
simulator. For an unreachable stop pair, move a stop to a connected road or change
the stop order; nearby roads may have different travel directions or missing
connections in the SUMO network. Reapply the corrected plan without restarting
when validation stopped it before any simulator changes.

## Custom demand

Uniform demand accepts decimal passenger rates from 0 to 100. Each eligible
pair, each interval, gets `floor(rate)` passengers plus one with probability
equal to the fractional part, using a uniform random draw. A rate of `0.25`
therefore produces one passenger with 25% probability and none otherwise;
`1.25` produces one passenger with 75% probability or two with 25% probability.
Each nonzero sample creates one request. Expected passengers per pair equal
the rate; expected requests per pair equal `min(rate, 1)`.

Set **Sampling seed** in the interface, or pass `--demand-seed 123` to either
demo. The default is 42; seeds are integers from 0 to 4294967295. A demand JSON
`seed` overrides the CLI default. The same plan (including stop/line order),
demand settings and seed reproduce the sequence in preview and live mode,
independent of step size, pauses, or refreshes. Demand uses its own generator,
independent of simulator and Scenic randomness. The seed is included in exported
experiment JSON; change it before the first simulation step.

Load [examples/fractional_demand.json](examples/fractional_demand.json) for a
reproducible example, usable with either demo:

```json
{
  "mode": "uniform",
  "interval_seconds": 60,
  "bus_passengers_per_od": 0.25,
  "taxi_passengers_per_od": 0.1,
  "max_wait_seconds": 600,
  "seed": 42
}
```

For the 18-stop starter line this averages **68.85 requests and passengers per
interval** (153 x 0.25 + 306 x 0.1). Individual batches vary. The active summary
reports the actual number of sampled requests/passengers and processed batches,
including batches with no requests.

Load [examples/demand.json](examples/demand.json) in the interface, or:

```powershell
python -m demo.transit_dashboard --launch --demand demo/transit_dashboard/examples/demand.json
```

```json
{
  "mode": "events",
  "max_wait_seconds": 600,
  "events": [
    {"time_seconds": 0, "origin": "stop-1", "destination": "stop-3", "passengers": 4, "mode": "bus"},
    {"time_seconds": 30, "origin": "stop-4", "destination": "stop-2", "passengers": 1, "mode": "taxi"}
  ]
}
```

`origin`/`destination` use planner stop IDs, not simulator zone IDs. Bus OD pairs
must follow a created line; taxis may connect any distinct stops. Events are
sorted by time, and generated once in the half-open interval advanced by each
step. An event exactly at a step's end is injected at the start of the next
step. Non-grid times are rounded up to the next simulation tick. Upload demand
before the first step; changing it mid-experiment is rejected. Explicit events
still require integer passenger counts. Maximum wait is
converted from seconds to ticks before passing it to METS-R.

## Scores and extension

The service score is **100 × completed passengers / injected passengers**.
Completion and abandonment use baseline-subtracted cumulative zone passenger
counters, not disappearing requests or API response `status`. Pending wait is
the request-weighted mean `currentWaitingTime` converted to seconds; it is not
the mean wait of completed trips. Missing simulator counters produce `null`,
never an inferred zero. Preview shows demand and queue growth but leaves
completion, abandonment, and service scores unavailable. Stops additionally
expose `bus_waiting` for the Town12 waiting-passenger visualization.

`utils.transit.TransitService` owns demand validation, orchestration, and
metrics; `server.make_server`/`server.serve` expose the same UI for both demos.
The optional visualizer provides `advance_ticks`, `on_snapshot`, `state`,
`select_vehicle`, and `close`. This allows the Town12 Scenic extension to own
the stepping loop while METS-R remains responsible for service simulation.
Vehicle selection uses the last complete fleet snapshot and remains available
while a simulation step runs; it never submits a parallel METS-R query.

```powershell
python -m unittest discover -s demo/transit_dashboard/tests -v
# Optional frontend checks with Node.js 18 or later; no npm packages required.
node --test demo/transit_dashboard/tests/test_app.js
```

Tests cover default-route loading/projection, saved-plan overrides, reference-route
rendering and editing, automatic startup cleanup, occupied launch ports, stop road eligibility,
duplicate route names, directed connectivity,
coordinate offsets, request timing, forward-only bus demand,
dispatch filtering, partial deployment failure, unsupported counters, score
baselines, visualizer selection, and the local HTTP contract. Live map routing
and CARLA rendering require their respective runtimes.
