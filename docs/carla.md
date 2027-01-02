# Connect CARLA and Scenic

Use CARLA co-simulation when another simulator should control vehicles
on selected roads. To experiment with a Town05 road network in METS-R alone,
use the [first run](installation.md) instead.

## Couple CARLA with a session

Start a CARLA server, and install the `carla` package of the same version
together with the packages for pictures and videos:

```bash
python -m pip install -e ".[carla]"
python -m pip install carla==0.9.15
```

An adapter then connects CARLA to a normal METS-R session. CARLA takes one
step for every METS-R tick, so scripts, environments and the dashboard's
pause and step buttons work as before.

```python
import metsr
from metsr.carla import Carla

carla = Carla(cameras=("front", "overhead"), lidar=True, record=["front"])
with metsr.launch("town05", cosimulator=carla, traffic={"vehicles": 6, "trips_per_hour": 600},
                  record=1, dashboard=True) as session:
    session.advance_seconds(60)
```

| Option of `Carla` | Meaning |
| --- | --- |
| `host`, `port`, `traffic_manager_port` | Where CARLA answers. The defaults are `localhost`, 2000 and 8000 |
| `town` | The CARLA map. By default, it comes from the scenario. Of CARLA's large maps, such as Town12, only the part near a hero vehicle is loaded, so [another program](#let-another-program-keep-the-clock) has to drive them |
| `roads` | METS-R roads whose vehicles CARLA drives, or `"all"` |
| `cameras`, `lidar` | Views of the ego vehicle: `front`, `chase` and `overhead`, and a laser scanner seen from above |
| `record` | Views to keep as H.264 videos in the run directory. This needs [ffmpeg](https://ffmpeg.org/), which `imageio-ffmpeg` brings along |
| `mirror_all` | Also show the private vehicles that METS-R drives |

The dashboard gets a CARLA panel with the pictures, the speed and controls of
the ego vehicle, the distances between both simulators, and menus for the
followed vehicle and the weather. Closing the panel, or the page, changes
nothing in the run. To choose the ego vehicle in advance, attach the adapter
yourself with `session.attach_cosimulator(carla, ego=7)`. Private and public
vehicles have separate numbers. `ego=(7, False)` is taxi or bus 7.

CARLA's Traffic Manager steers the shared vehicles along points of their METS-R
routes, but it does not change lanes to follow them. A vehicle in a lane that
does not lead to its next road takes another turn. METS-R then plans the rest
of the trip again from the road that the vehicle has reached, so its route can
be longer than planned. The panel and `run.json` count these trips.

### What is compared before the first step

| Check | Fails when |
| --- | --- |
| Time step | CARLA's fixed step differs from the METS-R tick |
| One clock | CARLA runs freely instead of waiting for each step |
| Map | The roads of the OpenDRIVE file beside the network differ from the server's |
| Coordinates | Road points of METS-R lie more than 3 m from CARLA's roads, for example because one side uses degrees |
| Leftover vehicles | CARLA still has vehicles of an earlier run |
| Ego vehicle | The chosen number belongs to the other kind of vehicle |

A failed check stops the launch with a `CoSimulationError` that lists every
difference. During the run, both simulators are compared every 0.5 s. A vehicle
that exists in only one of them for two samples is reported as an event. This
happens, for example, when another car stands where it should enter CARLA. If
CARLA stops answering, the run ends as failed. CARLA's own library can also end
the Python process. The METS-R container is stopped in this case too, and the
recorded files stay readable up to that moment.

### What a recorded run contains

With `record=`, the run directory gets these files besides the usual ones:

| File | Content |
| --- | --- |
| `cosimulation/ego.csv` | Position of the ego vehicle in both simulators and their distance, speed, throttle, brake and steering every 0.5 s |
| `video/<view>.mp4` | One frame per tick. A replay on the dashboard plays the videos in step with the map |
| `video/<view>.csv` | Tick, time and CARLA frame number of each video frame |
| `run.json` | Under `cosimulation`: the checks, the largest distance, and how many vehicles arrived, returned to METS-R, failed or collided with the ego vehicle, and how many trips were planned again. Under `clocks`: which side kept the clock and how CARLA's time relates to it |

### Let another program keep the clock

A program with its own simulation loop, such as Scenic, can stay in charge.
`metsr.cosim.follow` puts a session behind its METS-R client. Every
`client.tick()` of that program then also updates the recording, the metrics
and the dashboard, and only that program can advance the simulation.

```python
from metsr.carla import CarlaWorld
from metsr.cosim import follow

vehicles = lambda: {(7, True): ego_actor}  # The CARLA actors of METS-R vehicles.
with follow(client, "My loop", config="town05", record=1, adapter=CarlaWorld(world, vehicles)) as session:
    for _ in range(600):
        world.tick()
        client.tick()
```

`CarlaWorld` makes the same comparisons, but controls neither simulator. For a
simulator other than CARLA, derive an adapter from `metsr.cosim.CoSimulator`.

The older demo below does not use a session. It remains available.

## Launch the CARLA demo

1. Complete the [Python and Docker setup](installation.md). Install the
   `carla` Python package that matches your CARLA server build.
2. Check `docker compose version`. The [demo script](https://github.com/umnilab/METS-R_HPC/blob/master/demo/cosim_example.py)
   runs `docker compose up -d` on the [Compose file](https://github.com/umnilab/METS-R_HPC/blob/master/docker/docker-compose.yml).
   It starts the bundled services, including Kafka and PostgreSQL. Check
   for conflicts with existing services on ports 29092 and 5432.
3. Start a Town05 server on `127.0.0.1:2000`, or supply `--carla-dir` with the
   path to `CarlaUE4.exe` on Windows or `CarlaUE4.sh` on Linux. The demo tries
   the running server before launching a local server.
4. Run the installed demo from a writable directory. It uses the bundled
   Town05 configuration and network. The trajectory file server uses port 8001.
   Change it with `--viz_port` and leave port 8000 to CARLA's Traffic Manager.

```bash
python -m metsr.demo.cosim_example -v
```

For another map, pass `-r path/to/run.json`. Check `carla_host`, `carla_port`,
`carla_map` and `network_file`. Keep the matching OpenDRIVE file alongside
the SUMO network or set `xodr_file` relative to the JSON file. Without an
OpenDRIVE file the demo uses the active CARLA map for road checks.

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
Compose stack for this experiment, stop it with
`python -c "from metsr.utils.util import run_docker_compose; run_docker_compose('stop')"`.
Leave shared services running.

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

### Return to native driving without a position jump

The `Carla` adapter checks `smoothCoSimHandoff` when it claims roads. Look for
**Smooth handoff to METS-R** on the dashboard or `cosimulation.smooth_cosim_handoff`
in a recorded run's `run.json`. If the simulator does not advertise support,
the vehicle may snap to its projected position. To check directly, use
`session.query_capabilities().get("smoothCoSimHandoff", False)`.

On a supporting METS-R SIM build, the last CARLA front position, heading and speed
are the first native pose. The lane projection determines lane membership,
vehicle order and the remaining distance. The front follows a smooth curve
back to the native path as the vehicle drives. A stopped vehicle holds its
pose, including while waiting at the end of a lane. CARLA can take control
again there. If native driving continues, the merge can span the next segment.

The same behavior applies to a route crossing, an explicit handoff and
`release_cosim_road`. The simulator uses the lane-change duration, lateral
speed, vehicle length and incoming speed to set the merge distance. The
simulator measures gaps along the assigned lane. The correction does not
reserve another lane, so a vehicle released far off-center can briefly
overlap a vehicle in the adjacent lane.

When changing road ownership during a run, call `session.release_cosim_road`
and `session.set_cosim_road` through the session driving CARLA. After a
successful release, the adapter checks which vehicles returned to METS-R
before the next CARLA tick. It disables physics on those actors and mirrors
their native poses until the rear clears the boundary. Each coupled step
advances METS-R first and places the mirrors at the new native positions
before advancing CARLA. Both worlds still advance exactly once.

If CARLA reclaims a moving vehicle during that interval, the same actor
resumes from the last native pose and velocity and moves on the first CARLA
frame. A stopped vehicle holds its pose through that frame. If the mirror
has already cleared, the bridge creates a new actor with normal spawn
clearance and restores the native front bumper's elevation, when available,
before physics runs. Road changes sent through a separate connection bypass
the adapter's ownership notifications.

The [default Java 25 image](installation.md#choose-a-simulator-image) supports smooth
handoffs. The `metsr-sim:e1cd514` reference image predates this feature. If you set
`METSR_DOCKER_IMAGE` and `METSR_DOCKER_PULL` for the reference tests, unset both
before starting a CARLA experiment to use the default image.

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
follow the [Scenic scenario guide](../configs/scenic_config/scenarios/README.md).
The [Scenic dashboard](../demo/scenic_dashboard/README.md) combines
experiment orchestration and visualization. With **Keep each trial as a METS-R run**
in its **V2X & recording** settings, you can open, compare and export the trials with
`metsr dashboard` too. The [shared runtime](https://github.com/umnilab/METS-R_HPC/tree/master/scenic_integration)
contains the simulator adapters used by these workflows.
