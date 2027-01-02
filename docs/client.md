# Query and control the simulator

Use a `METSRClient` for each running simulator. The [client example](../tutorials/first_run.py)
shows how to open a connection. The [basic](../tutorials/client_commands/basic_tutorial.ipynb)
and [advanced](../tutorials/client_commands/advanced_commands.ipynb) client notebooks
combine queries and controls into longer experiments. For the same commands inside
`with metsr.launch(...)`, use the [package notebooks](../tutorials/README.md#use-the-package-in-jupyter).

A session of the [`metsr` package](api.md) has every method on this page. It also starts and stops the simulator:

```python
import metsr

with metsr.launch("town05", seed=42) as session:
    session.tick(10)
    print(session.query_tick())
```

Read `session` for `client` in the examples below. Let the session advance the time with `tick` or `advance_seconds`, because recording,
radio and dashboard depend on it. `session.client` is the client itself.

## Discover methods offline

You can inspect the API without launching Docker. It works with the [package](installation.md) installed, or from the repository root.

```python
from metsr.clients.METSRClient import METSRClient

for api in METSRClient.list_apis(category="control", topic="taxi"):
    print(f"{api['name']}{api['signature']}")
    print(api["description"])
```

Omit both filters to list every public method. Categories are `query`,
`control` and `client`. The topic usually matches the module filename
without its `query_` or `control_` prefix. Each entry includes the
defining `module` as well as the name, signature, description and filters.

## Connect to a large network

The client allows 50 seconds by default for the connection and readiness
handshake together. New York City can take longer, especially when several
simulators start together. Raise `max_connection_wait` for a slow launch.
`timeout` controls subsequent requests and caps the readiness wait unless
you set `startup_ready_timeout` on the configuration. All three use seconds.
Pass the run directory as `sim_folder` so the client can detect a failed
container while waiting.

```python
client = METSRClient(
    host=config.metsr_host, port=config.ports[0], sim_folder=sim_dirs[0],
    timeout=300, max_connection_wait=300,
)
```

## Inspect and change a run

In a notebook with an open `client`, compare the tick before and after an
advance. `tick(n)` waits for the simulator to reach the requested tick.

```python
before = client.query_tick()
client.tick(10)
print(client.query_tick() - before)
```

`client.reset()` resets the simulation and synchronizes the clock.
Supplying a different configuration to `client.reset(config_json=...)`
can restart the simulator. Use `client.terminate()` when the experiment ends.

### Choose a vehicle position

Use `pos_ref` to choose which point on the vehicle a coordinate describes.
For a 4 m vehicle facing east on level ground with its front at `(10, 5)` in local meters,
the three options give these positions.

| `pos_ref` | Point | Example `(x, y)` |
| --- | --- | --- |
| `"frontBumper"` (default) | Front of the vehicle | `(10, 5)` |
| `"center"` | Half a vehicle length behind the front | `(8, 5)` |
| `"rearBumper"` | One vehicle length behind the front | `(6, 5)` |

For example, read and reapply the center of a private vehicle already under
co-simulation control. Use the same reference and coordinate system both ways.

```python
pose = client.query_vehicle(
    222, private_veh=True, transform_coords=True, pos_ref="center"
)["data"][0]
client.teleport_cosim_vehicle(
    222, x=pose["x"], y=pose["y"], z=pose["z"], bearing=pose["bearing"],
    speed=pose["speed"], private_veh=True, transform_coords=True, pos_ref="center",
)
```

Calls with explicit vehicle IDs accept a single reference or one per ID,
such as `pos_ref=["center", "rearBumper"]`. Fleet queries use one reference
for the entire result.

| Methods | What changes with `pos_ref` |
| --- | --- |
| `query_vehicle`, `query_taxi`, `query_bus`, `query_vehicle_route` | Current and previous coordinates and `distanceToSegmentEnd`, when present |
| `query_cosim_vehicle`, `query_boundary_vehicle` | Trail coordinates and segment distances. The boundary filter still uses the front bumper. |
| `query_available_taxis`, `query_almost_finished_taxis`, `query_ride_hailing_snapshot`, `advance_and_snapshot` | Taxi coordinates. For snapshots, request `field_mask="coordinates"` or `include_details=True`. |
| `initialize_cosim_vehicle`, `teleport_cosim_vehicle`, `teleport_digital_twin_vehicle` | Input coordinates or distance to segment end and corresponding response fields |
| `set_cosim_road` | Distance reported for a vehicle blocking road takeover |
| `dispatch_taxi` | Passing `pos_ref` explicitly requests coordinates in the dispatch response |

HPC sends your coordinates, distances and `pos_ref` to METS-R SIM. SIM uses
the vehicle's actual length, heading and, for native poses, road grade.
It calculates the requested point before returning local coordinates or
WGS84 longitude and latitude. Vehicle position records include `pos_ref`.
For a digital-twin coordinate teleport, supply `bearing` in degrees clockwise
from north or omit it to use the vehicle's current heading.

The front bumper determines segment membership. Center and rear distances
refer to the same segment end and may exceed the segment length while the
vehicle straddles a boundary. Trip endpoints and route metrics stay unchanged.
Use `query_vehicle` for the current pose. The `coordinateTrail` returned by
co-simulation and boundary queries contains waypoints, which can differ from
the current pose.

### Read routes and queues

Use `client.query_vehicle_route(id=..., private_veh=...)` to retrieve
an assigned route. Co-simulation and boundary queries omit routes.
The [simulator response reference](https://github.com/umnilab/METS-R_SIM/blob/master/docs/websocket-api.md)
defines the fields and replacements for older clients.

- `segmentIds` (or `segmentIdLists` for multiple routes) includes roads
  and connectors. Read segment identities in the `data` records of
  `activeRoads` and `coSimRoad`.
- Response distances use meters. `entryWaitSeconds` reports the remaining
  delay in ordinary vehicle records.
- Compare a queue item's `departureTick` with the response `tick`.
  A null deadline means entry is unavailable. Vehicles that have reached
  their deadline still need a gap to enter.

If `query_vehicle_route` returns `ROUTE_NOT_AVAILABLE` for a private
vehicle queued at its origin, request a forecast at the same tick.

```python
forecast = client.query_route_between_roads(
    origin, destination, vehicle_id=42, private_veh=True
)["data"][0]
print(forecast["segmentIds"], forecast["entryWaitSeconds"], forecast["travelTime"])
```

SIM uses the vehicle's current or queued position and lane permissions.
The forecast leaves the vehicle's route unchanged. Its eventual assignment
can differ. Both `travelTime` and `travelTimeP90` include the remaining entry
wait in seconds and can be null when entry is unavailable. For signalized
movements, `roadTravelTime` includes expected red-light delay on the
approach. Adding individual road times can therefore give a different total.

### Taxi requests and bus stops

Use `client.query_capabilities()["taxiPickupLocation"]` to inspect the pickup rule.
The client caches this read-only response until reconnect, reset or load. Pass `refresh=True`
to request it again. The [published simulator](installation.md#choose-a-simulator-image)
reports `"roadEntry"`.

- A taxi boards the rider at the start of the pickup road and drives it
  with the rider on board. Drop-off stays at the far end of the destination road.
- The bus serves each stop at the entrance of its designated road except the last stop,
  which it serves at the far end.
- After a dead-end drop-off, `query_taxi()` can include `lastDeparturableRoadId` and
  `deadEndRecoverySeconds`. The next route starts at the downstream end of that road.
  Zero seconds means the return is complete. Both keys are absent in ordinary operation.

`add_taxi_requests` selects pickup roads that taxis can reach and leave.
`add_taxi_requests_between_roads` keeps the endpoints you specify. A reachable dead end
can be a drop-off. Check every row of a batch, including a `partial` response.
If request creation or `dispatch_taxi` returns `action="notServable"`, the simulator has
removed that request. Do not retry its ID. A capacity refusal can leave a request pending.

The event journal can also report `notServable` after assignment. With aggregate output enabled,
the final `status` column in `RequestLog` distinguishes `arrived`, `ongoing`, `waiting`, `left`
and `not servable`. Each row represents one party. The [learning tasks](reinforcement-learning.md)
count these last requests under `not_servable`, separately from riders who gave up.

### Check passenger waiting times

`query_pending_requests()` and `query_request(reqID)` report
`currentWaitingTime` and `maxWaitTicks` in ticks. The simulator advances
waiting time at zone refreshes. With a ten-tick refresh interval, a request
with a 35-tick limit expires at 40 ticks of accumulated wait, even if the
party ahead of it can wait longer. Dispatch freezes the wait. Rematching
adds the time since dispatch once and preserves the original limit.

### Apply lane rules

Replace `edge_0` with a physical SUMO lane ID from your network. The rule
below restricts entry to buses and microtransit from tick 100 through 199.

```python
lane = "edge_0"
response = client.set_access_controlled_lane({
    "laneOrigId": lane,
    "defaultAllowedVehicles": ["all"],
    "rules": [{
        "beginTick": 100,
        "endTick": 200,
        "allowedVehicles": ["bus", "microtransit"],
    }],
})
print(response["data"])
print(client.query_lane_access(lane)["data"])
```

Each update replaces the entire policy for that lane. Check individual
records for errors, particularly when `status` is `partial`. Use
`access_category="bus"` on route queries to account for bus permissions.
The other categories are `private_gv` (default), `private_ev`, `taxi` and
`microtransit`.

### Send vehicles to charge

`go_charging` sends a vehicle to a station and lets it resume its trip
afterwards. Pass `veh_type=True` for private EVs and `False` for taxis and
buses.

```python
# The simulator picks the station and the vehicle picks the charger.
client.go_charging(taxi, veh_type=False)

# Use a DC fast charger (1) at a chosen station. Station IDs are negative.
station = client.query_chargingStation()["chargingStationIds"][0]
response = client.go_charging(ev, veh_type=True, charger_type=1, cs_id=station)
print(response["data"])
```

`charger_type` overrides the vehicle's own charging behavior. Use 0 for Level 2
or 1 for DC fast on private EVs and taxis; buses require 2. The vehicle then
charges only with that type. Without `cs_id`, it goes to the nearest station
that has it. Simulator images built before commit `9c8cd03` ignore
`charger_type`.

Check individual records for errors. A record fails if no suitable station
exists or if the vehicle is already on its way to charge. Its `errorCode` is
`INVALID_CHARGER_TYPE` if the vehicle cannot use `charger_type`, or
`CHARGER_TYPE_UNAVAILABLE` if the chosen station, or every station, lacks that
type.

### Set electric vehicle parameters

`add_taxi`, `add_bus`, `generate_trip`, `generate_trip_between_roads` and
`initialize_cosim_vehicle` accept the following keyword arguments.

| Argument | Value |
| --- | --- |
| `vehicle_mass` | Unladen mass in kg |
| `battery_capacity` | Battery capacity in kWh |
| `initial_soc` | Initial charge as a fraction from 0 to 1 |
| `meters_per_kwh` | Planning range in meters per kWh |
| `energy_parameters` | Dictionary of simulator energy model coefficients |

Provide a common value or one per request record. Omitting a value preserves
the default. A new trip for an existing vehicle keeps its parameters and
battery state. For `add_bus`, choose `service_type="MICROTRANSIT"` or
`service_type="FIXED_ROUTE"`.
