# Query and control the simulator

Use a `METSRClient` for each running simulator. The [first example](https://github.com/umnilab/METS-R_HPC/blob/master/tutorials/first_run.py)
shows how to open a connection. The [advanced notebook](https://github.com/umnilab/METS-R_HPC/blob/master/tutorials/advanced_commands.ipynb)
combines queries and controls into longer experiments.

## Discover methods offline

You can inspect the API without launching Docker. Run from the repository root
with the [client dependencies](installation.md) installed.

```python
from clients.METSRClient import METSRClient

for api in METSRClient.list_apis(category="control", topic="taxi"):
    print(f"{api['name']}{api['signature']}")
    print(api["description"])
```

Omit both filters to list every public method. Categories are `query`,
`control` and `client`. The topic usually matches the module filename
without its `query_` or `control_` prefix. Each entry includes the
defining `module` as well as the name, signature, description and filters.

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
