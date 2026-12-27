# Connect CARLA and Scenic

Use CARLA co-simulation when another simulator should control vehicles
on selected roads. To experiment with a Town05 road network in METS-R alone,
use the [first run](installation.md) instead.

## Launch the CARLA demo

1. Complete the [Python and Docker setup](installation.md). Install the
   `carla` Python package that matches your CARLA server build.
2. Check `docker compose version`. The [demo script](https://github.com/umnilab/METS-R_HPC/blob/master/demo/cosim_example.py)
   runs `docker compose up -d` on the [Compose file](https://github.com/umnilab/METS-R_HPC/blob/master/docker/docker-compose.yml).
   It starts the bundled services, including Kafka and PostgreSQL. Check
   for conflicts with existing services on ports 29092 and 5432.
3. In [the Town05 configuration](https://github.com/umnilab/METS-R_HPC/blob/master/configs/metsr_config/run_cosim_CARLAT5.json),
   override the inherited `carla_dir` with the path to your CARLA executable
   on Windows or launch script on Linux. Check `carla_host`, `carla_port`
   and `carla_map`. The demo attempts to load the selected world on a running
   CARLA server before starting its own local server.
4. From the HPC repository root, launch the demo. The trajectory file server
   uses port 8001. You can change it with `--viz_port`, but leave port 8000
   to CARLA's Traffic Manager.

```bash
python demo/cosim_example.py -r configs/metsr_config/run_cosim_CARLAT5.json -v
```

The demo synchronizes vehicle positions, creates and removes actors, and
uses the METS-R step size for CARLA. By default it marks all roads for
co-simulation. To specify a subset, pass `--no_all_cosim_roads` with
`--cosim_roads` and a comma-separated list of SUMO road IDs. Use
`--display_all` to mirror all private vehicles. `-v` enables verbose logging.

If you start CARLA yourself, keep its default rendering quality. On Town05,
servers started with `-quality-level=Low` crash at the first tick, once the
demo has moved the camera 300 m above the map. When CARLA goes away, its Python
library can end the demo without a traceback. The demo's METS-R container is
stopped in this case too.

When finished, interrupt the demo with **Ctrl+C**. If you started a dedicated
Compose stack for this experiment, stop it from the HPC root with
`docker compose -f docker/docker-compose.yml stop`. Leave shared services running.

## Convert a CARLA map

The bundled `.net.xml` networks are ready to use. Each demo reads the
configured `network_file` and its matching OpenDRIVE source. Town10 uses
`Town10.net.xml` and `Town10HD.xodr`. Use the same map version in CARLA.

After editing a source, regenerate its network from the HPC root. The
converter uses CARLA's offline map API and runs without a server.

```bash
python -m utils.map_converter data/CARLA/Town05/facility/road/Town05.xodr --force
```

To regenerate every bundled network, run
`python -m utils.map_converter --all-carla --force`. See the
[map converter](../utils/map_converter/README.md) for dependencies,
geometry checks, review items and OpenStreetMap support.

## Exchange front-bumper positions

Use the corresponding METS-R server with `routeProjection` support. The
bridge reads the CARLA bounding box relative to the actor and rotates its
local front offset into world coordinates. It keeps the base elevation and
reverses CARLA's Y axis for METS-R. Spawns and passive mirrors apply the
inverse offset. The demo measures its vehicle blueprint before seeding trips.
For existing vehicles, the bridge aligns the front even if the two vehicle
lengths differ. Verbose mode reports discrepancies over 5 cm.

The bridge already calculates the front bumper and sets `pos_ref="frontBumper"`.
When sending positions directly from another simulator, use
[`pos_ref="center"` or `pos_ref="rearBumper"`](client.md#choose-a-vehicle-position)
if that simulator measures from one of those points.

Use `initialize_metsr_vehicle_from_carla` in `utils.carla_util` to start a
private trip from a CARLA actor with its measured length. For subsequent
observations, `teleport_metsr_vehicle_from_carla` sends `frontBumper` with
`routeProjection` unless you explicitly supply a METS-R segment ID.
The demo supplies downstream road points to CARLA Traffic Manager. METS-R
uses the assigned route and front position to select the road or connector.
An `UNMATCHED` update keeps CARLA in control. If it persists, check the
assigned route and map pair. A native release ends CARLA pose writes.

## Distinguish controlled vehicles from nearby traffic

Use the connected client to inspect externally controlled vehicles and
native vehicles immediately downstream of co-simulation connectors.

```python
controlled = client.query_cosim_vehicle()["data"]
boundary = client.query_boundary_vehicle(boundary_dist=6.0)["data"]
if boundary:
    poses = client.query_vehicle(
        id=[vehicle["vehicleId"] for vehicle in boundary],
        private_veh=[vehicle["isPrivate"] for vehicle in boundary],
        transform_coords=True,
    )["data"]
```

The client sends `boundaryDist` in meters. The cutoff is finite and
non-negative, defaults to 6 m and excludes vehicles exactly at the limit.
Zero selects no vehicles. Distance is measured from lane entry independently
of vehicle length.

Boundary records keep their native road and lane IDs. Their `controlMode`
is `native` and `onConnector` is false. The bridge mirrors these vehicles
before each CARLA tick, even when `display_all` is false. Their actors
follow METS-R poses with autopilot and physics disabled. After release, the
bridge keeps a passive mirror until the front has travelled at least the
longer of the two vehicle lengths and the regular boundary query no longer
includes it. This also covers crossings over short links. Only controlled vehicles send
poses back through `teleport_cosim_vehicle`.

## Use Scenic scenarios

For scenario definitions, compatible dependencies and controller setup,
follow the [Scenic scenario guide](https://github.com/umnilab/METS-R_HPC/blob/master/configs/scenic_config/scenarios/README.md).
The [Scenic dashboard](https://github.com/umnilab/METS-R_HPC/blob/master/demo/scenic_dashboard/README.md) combines
experiment orchestration and visualization. The [shared runtime](https://github.com/umnilab/METS-R_HPC/tree/master/scenic_integration)
contains the simulator adapters used by these workflows.
