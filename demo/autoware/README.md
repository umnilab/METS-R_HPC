# Autoware on CARLA Town01

[Project README](../../README.md) · [Application demos](../README.md)

Run a [paired LiDAR experiment](../scenic_dashboard/README.md#paired-autoware-lidar-test) or [traffic-light experiment](../scenic_dashboard/README.md#paired-autoware-signal-test) from the Scenic dashboard. The dashboard and standalone CLI also support single drives without perturbations. Both use PCLA's Tesla sensor kit, route interpolation, agent configuration and traffic-light bridge. A ROS service client verifies startup. The external Zenoh CARLA bridge owns the simulation clock and vehicle commands. Run only one trial at a time.

## What changes

- The CARLA bridge packs Autoware [PointXYZIRC](https://github.com/autowarefoundation/autoware_core/blob/main/common/autoware_point_types/include/autoware/point_types/types.hpp) fields at offsets 12, 13 and 14. It preserves XYZ, frames and timestamps. The build fixes the channel-count accessor in a private copy of carla-sys 0.13.0.
- The relay and ROS startup checker request reliable delivery of raw scans from the Zenoh DDS publisher. The relay republishes the same serialized bytes to the two ROS sensor inputs. This addresses fragment loss with the small Docker Desktop UDP buffers used here. ROS discovery stays on loopback. See [Autoware DDS configuration](https://docs.autoware.org/main/installation/additional-settings-for-developers/network-configuration/dds-settings/) for host tuning on other platforms.
- A launch-specific copy of the active AD API configuration increases diagnostic reporting from 1 Hz to 5 Hz. All diagnostic checks, stop thresholds and controller settings stay enabled as configured upstream.
- The bridge runs with `--slowdown 2`. It advances CARLA in one loop and publishes the vehicle state in another. At the default pace the second loop skipped 40–60% of the ticks on the test machine. Autoware then missed speed reports, withdrew autonomous mode and made short emergency stops. In one LiDAR pair the car had not moved off before the perturbation ended, so results recorded at the default pace can understate its effect. The longer pause between ticks leaves CARLA time to answer the bridge, and drives take less time overall.
- The host waits for the car to settle. The ROS client validates the point layout, live input streams and stationary history. It uses the actual CARLA pose in metres with Y and yaw negated, and waits for the initialization response. Three new map-frame estimates must each be within 1 m and 5 degrees of the spawn. The client checks the final perception stream, accepted lanelet route, trajectory and autonomous availability before requesting engagement. A brief diagnostic dropout can withdraw availability just before the request arrives. If Autoware rejects the request for that reason, the client waits until autonomous mode is offered again and repeats it. These tolerances gate the experiment only.
- The runner records the observed motion and controls for up to 90 simulated seconds after engagement. A pass requires confirmed engagement and 40 consecutive observations below 0.12 m/s within 2 m of the PCLA endpoint. The turn uses the front of the vehicle and Town01 stop line 30010. The traffic-light state comes from CARLA via PCLA, so this cannot assess camera classification or stop-sign compliance.

## Reproduce on the installed test machine

Tested with CARLA 0.9.16, PCLA `36faec28`, [Autoware CARLA launch](https://autoware-carla-launch.readthedocs.io/en/latest/) `86628e94`, Zenoh CARLA bridge `79752120`, Autoware 1.8.0 CUDA and ROS 2 Jazzy. The commands below reuse two dedicated, provisioned Docker containers on the `pcla-aw-test` network, the Town01 PCD and Lanelet2 files, and the existing PCLA checkout. They do not provision a new stack. Keep both containers dedicated to the test. The PCLA traffic-light helper replaces the previous injector in the ROS container.

### Start the paired test on Windows

With Docker Desktop running, leave CARLA ports 2000–2002 free and both test
containers stopped. The [Compose file](compose.yaml) mounts the launch scripts
and [local runtime](#local-runtime-and-container-recovery) read-only from
`demo/autoware/`. You can clean up simulation output independently. If a
mounted file is missing, the launcher names it before it starts CARLA.
Install [METS-R](../../docs/installation.md) in the same Python environment
as the CARLA client. The installed launcher includes the dashboard and
Town01 example. The provisioned containers still need their original host
mounts. For the local runtime below, set `PYTHONPATH` from the repository
root in PowerShell. Skip this line if those libraries are already installed.

```powershell
$env:PYTHONPATH=(Resolve-Path demo/autoware/runtime/libs).Path
C:/Python312/python.exe -B -m metsr.demo.autoware.launch_dashboard --carla-root G:/CARLA_0.9.16 --pcla-dir D:/Git/PCLA
```

The launcher opens a fresh offscreen Town01 world, starts the two containers,
checks the 20 Hz clock and ROS services, and opens a new dashboard on an
available localhost port. Use the URL printed in this terminal. Choose
**Start experiment** and confirm to run a baseline and a second drive with a
temporary 0.30 m lateral offset on the simulated roof LiDAR.
See [the comparison guide](../scenic_dashboard/README.md#paired-autoware-lidar-test)
for timing, evidence and interpretation. Press Ctrl+C in the terminal to close
the dashboard and stop the test stack. Closing the browser alone leaves it running.
For startup failures, inspect `/tmp/dashboard-bridge.log` in `pcla-aw-bridge` and
`/tmp/dashboard-ros.log` in `pcla-aw-test-ros`.

The installed native Zenoh bridge can query the wheels or the vehicle physics
just as CARLA removes the vehicle, even with batched actor cleanup. This appears
in the bridge log as `Actor could not be found` after `get_wheel_steer_angle` or
`get_physics_control`. The Windows launcher restarts the bridge after that
specific abort and gives up only after three aborts in quick succession. A new
`Bridge launch` line records each attempt. A trial interrupted by a simulator
timeout remains failed. If the clock stops, close the launcher and restart
the pair. Manually started bridges require a manual restart.

### Start the stack manually

Start a dedicated CARLA server on localhost port 2000. For a fresh server
that opens another town, run `python PythonAPI/util/config.py --map Town01`
from the CARLA installation before starting Zenoh. Loading a map replaces
the current world. Verify the server is empty and no other clients are driving it.
From the repository root in WSL, start the containers and run the bridge in one terminal.

```bash
docker start pcla-aw-bridge pcla-aw-test-ros
docker exec -e RUST_LOG=info pcla-aw-bridge bash -c '
  host=$(getent ahostsv4 host.docker.internal | head -1 | cut -d" " -f1)
  exec /tmp/bridge/target/release/zenoh_carla_bridge --mode ros2 --slowdown 2 \
    --zenoh-listen tcp/0.0.0.0:7447 --zenoh-config /config/zenoh-carla-bridge-conf.json5 \
    --carla-address "$host"'
```

In another WSL terminal, start the ROS processes. Compose already mounts the
local launcher, loopback settings and LiDAR relay.

```bash
docker exec -u aw pcla-aw-test-ros bash -lc 'cd ~/autoware_carla_launch && exec bash ./start_pcla_checked.sh'
```

Use Windows PowerShell from the repository root with Docker Desktop CLI access.
The following paths point to the installed Python 3.12 dependencies on this machine.
In a configured PCLA environment use its Python interpreter with the matching CARLA
package and omit the local `PYTHONPATH` override.

### Connect the dashboard to an already running stack

```powershell
$env:PYTHONPATH=(Resolve-Path demo/autoware/runtime/libs).Path
C:/Python312/python.exe -B -m metsr.demo.scenic_dashboard.main --pcla-dir D:/Git/PCLA --config autoware_town01_lidar.json
```

For a single drive with the natural signal cycle, use `autoware_town01.json`
or choose **None** under **Threat model**. Each dashboard batch saves one
session with all drive evidence under `autoware/`. Cancel through the
dashboard and wait for cleanup before starting another drive. When you launch
the stack manually, you also stop it manually.

### Standalone CLI

Use a new output directory per run. Leave both services running between trials to exercise respawn handling.

```powershell
$env:PYTHONPATH=(Resolve-Path demo/autoware/runtime/libs).Path
C:/Python312/python.exe -B -m unittest discover -s demo/autoware
C:/Python312/python.exe -B -u -m metsr.demo.autoware.run --pcla-root D:/Git/PCLA --route right --output output/aw-right
C:/Python312/python.exe -B -u -m metsr.demo.autoware.run --pcla-root D:/Git/PCLA --route straight --output output/aw-straight
```

Each trial saves its request, ROS startup events, and observed CARLA frames. Completed runs also save a summary. Check `startup.log` before interpreting a stationary run. The ROS launcher prints the directory containing Autoware, Zenoh and relay logs. Stop both services with `docker stop -t 6 pcla-aw-test-ros pcla-aw-bridge` when done. Return CARLA to asynchronous mode before using it without a tick owner.

## Local runtime and container recovery

Keep a backup of `demo/autoware/runtime/` and the local Docker image
`pcla-local/ros:town01-jazzy`. Git excludes the runtime. The image is a local
snapshot of the provisioned ROS container, including the built launch workspace,
models and PCLA traffic-light helper. A fresh clone alone cannot start the stack.

| Path under `runtime/` | Contents |
| --- | --- |
| `libs/` | Windows Python 3.12 packages including the CARLA 0.9.16 client |
| `town01/` | [Town01 map files](https://github.com/evshary/autoware_carla_launch/blob/86628e94/script/setup/download_map.sh) including the annotated Lanelet2 map, projector settings and point cloud |
| `map_info.json` | PCLA's Town01 traffic-light table |
| `config/` | Zenoh configuration from the installed launch workspace |
| `zenoh_carla_bridge`, `zenoh-bridge-ros2dds` | Patched CARLA bridge and ROS 2 DDS bridge for Linux |
| `bridge-src/` | Source for the CARLA bridge with the local LiDAR patch removed, ready for `build_bridge.sh` |

To restore a missing `libs/` on this machine, use the CARLA wheel from the
simulator installation. This Python interpreter already has NumPy, NetworkX,
PyYAML and pyparsing.

```powershell
C:/Python312/python.exe -m pip install --no-deps --target demo/autoware/runtime/libs G:/CARLA_0.9.16/PythonAPI/carla/dist/carla-0.9.16-cp312-cp312-win_amd64.whl websockets==17.4 py-trees==0.8.3 pydot==4.0.1 pyinstrument==5.1.4
```

If the containers are missing or the repository has moved, first close the
launcher and check that both dedicated containers are stopped. Run these
commands from the repository root in PowerShell. Compose resolves its bind
paths relative to `compose.yaml` and leaves the containers stopped.

```powershell
docker network inspect pcla-aw-test
# Only if the network is missing, run docker network create pcla-aw-test
docker compose -f demo/autoware/compose.yaml create --pull never
$env:PYTHONPATH=(Resolve-Path demo/autoware/runtime/libs).Path
C:/Python312/python.exe -B -c "from metsr.demo.autoware.launch_dashboard import check_stack; check_stack()"
```

The stopped originals on this machine are `pcla-aw-test-ros-before-move` and
`pcla-aw-bridge-before-move`. Their old bind paths are obsolete. If the ROS image
is lost, recreate it from the stopped original with
`docker commit pcla-aw-test-ros-before-move pcla-local/ros:town01-jazzy`.

## Rebuild the Rust bridge if needed

The active bridge uses the executable mounted from `runtime/`. To rebuild, use
the original container's cached Cargo dependencies, CARLA client and LLVM 12
in a separate local builder. Run from the repository root in WSL with the
stack stopped. The first command is only needed once. The build writes a
separate executable so you can preserve the working copy.

```bash
docker commit pcla-aw-bridge-before-move pcla-local/bridge-builder:0.9.16
docker run --rm --network none -v "$PWD/demo/autoware:/demo:ro" \
  -v "$PWD/demo/autoware/runtime:/export" pcla-local/bridge-builder:0.9.16 bash -ec '
  source /root/.cargo/env
  export LLVM_CONFIG_PATH=/usr/bin/llvm-config-12 CLANG_PATH=/usr/bin/clang-12
  export LIBCLANG_PATH=/usr/lib/llvm-12/lib LIBCLANG_STATIC_PATH=/usr/lib/llvm-12/lib
  export CARGO_TARGET_DIR=/tmp/bridge/target CARGO_NET_OFFLINE=true
  bash /demo/build_bridge.sh /demo/runtime/bridge-src /tmp/pcla-rebuild
  cp "$CARGO_TARGET_DIR/release/zenoh_carla_bridge" /export/zenoh_carla_bridge.new'
```

Town12 needs an aligned point cloud and Lanelet2 map with annotated signs and stop lines before it can be used for a comparable stop-sign experiment.
