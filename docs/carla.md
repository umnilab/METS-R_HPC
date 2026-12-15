# Connect CARLA and Scenic

Use CARLA co-simulation when another simulator should control vehicles
on selected roads. To experiment with a Town05 road network in METS-R alone,
use the [first run](installation.md) instead.

## Launch the CARLA demo

1. Complete the [Python and Docker setup](installation.md). Install the
   `carla` Python package that matches your CARLA server build.
2. Check `docker-compose --version`. The [demo script](https://github.com/umnilab/METS-R_HPC/blob/master/demo/cosim_example.py)
   calls `docker-compose up -d` in the [docker directory](https://github.com/umnilab/METS-R_HPC/blob/master/docker/docker-compose.yml).
   It starts the bundled services, including Kafka and PostgreSQL. Check
   for conflicts with existing services on ports 29092 and 5432.
3. In [the Town05 configuration](https://github.com/umnilab/METS-R_HPC/blob/master/configs/metsr_config/run_cosim_CARLAT5.json),
   override the inherited `carla_dir` with the path to your CARLA executable
   on Windows or launch script on Linux. Check `carla_host`, `carla_port`
   and `carla_map`. The demo attempts to load the selected world on a running
   CARLA server before starting its own local server.
4. From the HPC repository root, launch the demo. The command sets the
   trajectory file server to port 8001, leaving 8000 for the traffic manager.

```bash
python demo/cosim_example.py -r configs/metsr_config/run_cosim_CARLAT5.json --viz_port 8001 -v
```

The demo synchronizes vehicle positions, creates and removes actors, and
uses the METS-R step size for CARLA. By default it marks all roads for
co-simulation. To specify a subset, pass `--no_all_cosim_roads` with
`--cosim_roads` and a comma-separated list of SUMO road IDs. Use
`--display_all` to mirror all private vehicles. `-v` enables verbose logging.

When finished, interrupt the demo with **Ctrl+C**. If you started a dedicated
Compose stack for this experiment, stop it from the HPC root with
`docker-compose -f docker/docker-compose.yml stop`. Leave shared services running.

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
follow METS-R poses with autopilot and physics disabled. The bridge removes
them when they leave the boundary. Only externally controlled vehicles send
poses back through `teleport_cosim_vehicle`.

## Use Scenic scenarios

For scenario definitions, compatible dependencies and controller setup,
follow the [Scenic scenario guide](https://github.com/umnilab/METS-R_HPC/blob/master/configs/scenic_config/scenarios/README.md).
The [Scenic dashboard](https://github.com/umnilab/METS-R_HPC/blob/master/demo/scenic_dashboard/README.md) combines
experiment orchestration and visualization. The [shared runtime](https://github.com/umnilab/METS-R_HPC/tree/master/scenic_integration)
contains the simulator adapters used by these workflows.
