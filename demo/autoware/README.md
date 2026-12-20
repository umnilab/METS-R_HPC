# Autoware on CARLA Town01

Run a [paired LiDAR experiment](../scenic_dashboard/README.md#paired-autoware-lidar-test) or [traffic-light experiment](../scenic_dashboard/README.md#paired-autoware-signal-test) from the Scenic dashboard. The dashboard and standalone CLI also support single drives without perturbations. Both use PCLA's Tesla sensor kit, route interpolation, agent configuration and traffic-light bridge. A ROS service client verifies startup. The external Zenoh CARLA bridge owns the simulation clock and vehicle commands. Run only one trial at a time.

## What changes

- The CARLA bridge packs Autoware [PointXYZIRC](https://github.com/autowarefoundation/autoware_core/blob/main/common/autoware_point_types/include/autoware/point_types/types.hpp) fields at offsets 12, 13 and 14. It preserves XYZ, frames and timestamps. The build fixes the channel-count accessor in a private copy of carla-sys 0.13.0.
- The relay requests reliable delivery from the Zenoh DDS publisher and republishes the same serialized bytes to the two ROS sensor inputs. This addresses fragment loss with the small Docker Desktop UDP buffers used here. ROS discovery stays on loopback. See [Autoware DDS configuration](https://docs.autoware.org/main/installation/additional-settings-for-developers/network-configuration/dds-settings/) for host tuning on other platforms.
- A launch-specific copy of the active AD API configuration increases diagnostic reporting from 1 Hz to 5 Hz. All diagnostic checks, stop thresholds and controller settings stay enabled as configured upstream.
- The host waits for the car to settle. The ROS client validates the point layout, live input streams and stationary history. It uses the actual CARLA pose in metres with Y and yaw negated, and waits for the initialization response. Three new map-frame estimates must each be within 1 m and 5 degrees of the spawn. The client checks the final perception stream, accepted lanelet route, trajectory and autonomous availability before requesting engagement. These tolerances gate the experiment only.
- The runner records the observed motion and controls for up to 90 simulated seconds after engagement. A pass requires confirmed engagement and 40 consecutive observations below 0.12 m/s within 2 m of the PCLA endpoint. The turn uses the front of the vehicle and Town01 stop line 30010. The traffic-light state comes from CARLA via PCLA, so this cannot assess camera classification or stop-sign compliance.

## Reproduce on the installed test machine

Tested with CARLA 0.9.16, PCLA `36faec28`, [Autoware CARLA launch](https://autoware-carla-launch.readthedocs.io/en/latest/) `86628e94`, Zenoh CARLA bridge `79752120`, Autoware 1.8.0 CUDA and ROS 2 Jazzy. The commands below reuse two dedicated, provisioned Docker containers on the `pcla-aw-test` network, the Town01 PCD and Lanelet2 files, and the existing PCLA checkout. They do not provision a new stack. Keep both containers dedicated to the test. The PCLA traffic-light helper replaces the previous injector in the ROS container.

### Start the paired test on Windows

With Docker Desktop running, leave CARLA ports 2000–2002 free and both test
containers stopped. The installed containers already have the bridge, relay
and ROS launcher described below. In PowerShell at the repository root, run

```powershell
$env:PYTHONPATH="output/pcla_diagnosis/autoware/libs;output/carla_diagnostic_python312"
C:/Python312/python.exe -B -m demo.autoware.launch_dashboard --carla-root G:/CARLA_0.9.16 --pcla-dir D:/Git/PCLA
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

The installed native Zenoh bridge can query the wheels just as CARLA removes
the vehicle, even with batched actor cleanup. This appears in the bridge log
as `get_wheel_steer_angle: Actor could not be found`. The Windows launcher
restarts the bridge after that specific abort up to twice per launch. A new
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
  exec /tmp/bridge/target/release/zenoh_carla_bridge --mode ros2 \
    --zenoh-listen tcp/0.0.0.0:7447 --zenoh-config /config/zenoh-carla-bridge-conf.json5 \
    --carla-address "$host"'
```

In another WSL terminal, install the local launcher and start the ROS processes.

```bash
docker cp demo/autoware/loopback.sh pcla-aw-test-ros:/tmp/pcla-loopback.sh
docker cp demo/autoware/lidar_relay.py pcla-aw-test-ros:/tmp/lidar_relay.py
docker cp demo/autoware/start_ros.sh pcla-aw-test-ros:/home/aw/autoware_carla_launch/start_pcla_checked.sh
docker exec pcla-aw-test-ros sed -i 's/\r$//' /tmp/pcla-loopback.sh /tmp/lidar_relay.py /home/aw/autoware_carla_launch/start_pcla_checked.sh
docker exec -u aw pcla-aw-test-ros bash -lc 'cd ~/autoware_carla_launch && exec bash ./start_pcla_checked.sh'
```

Use Windows PowerShell from the repository root with Docker Desktop CLI access.
The following paths point to the installed Python 3.12 dependencies on this machine.
In a configured PCLA environment use its Python interpreter with the matching CARLA
package and omit the local `PYTHONPATH` override.

### Connect the dashboard to an already running stack

```powershell
$env:PYTHONPATH="output/pcla_diagnosis/autoware/libs;output/carla_diagnostic_python312"
C:/Python312/python.exe -B demo/scenic_dashboard/main.py --pcla-dir D:/Git/PCLA --config demo/scenic_dashboard/examples/autoware_town01_lidar.json
```

For a single drive with the natural signal cycle, use `autoware_town01.json`
or choose **None** under **Threat model**. Each dashboard batch saves one
session with all drive evidence under `autoware/`. Cancel through the
dashboard and wait for cleanup before starting another drive. When you launch
the stack manually, you also stop it manually.

### Standalone CLI

Use a new output directory per run. Leave both services running between trials to exercise respawn handling.

```powershell
$env:PYTHONPATH="output/pcla_diagnosis/autoware/libs;output/carla_diagnostic_python312"
C:/Python312/python.exe -B -m unittest discover -s demo/autoware
C:/Python312/python.exe -B -u demo/autoware/run.py --pcla-root D:/Git/PCLA --route right --output output/aw-right
C:/Python312/python.exe -B -u demo/autoware/run.py --pcla-root D:/Git/PCLA --route straight --output output/aw-straight
```

Each trial saves its request, ROS startup events, and observed CARLA frames. Completed runs also save a summary. Check `startup.log` before interpreting a stationary run. The ROS launcher prints the directory containing Autoware, Zenoh and relay logs. Stop both services with `docker stop -t 6 pcla-aw-test-ros pcla-aw-bridge` when done. Return CARLA to asynchronous mode before using it without a tick owner.

## Rebuild the Rust bridge if needed

The prepared bridge container already has the corrected executable. The build uses a new directory and requires Cargo's cached dependencies, the CARLA 0.9.16 client and LLVM 12. Run it while the bridge process is stopped. Use a fresh output path on subsequent builds.

```bash
docker cp demo/autoware/build_bridge.sh pcla-aw-bridge:/tmp/build_bridge.sh
docker cp demo/autoware/carla-lidar.patch pcla-aw-bridge:/tmp/carla-lidar.patch
docker exec pcla-aw-bridge bash -c '
  source /root/.cargo/env
  export LLVM_CONFIG_PATH=/usr/bin/llvm-config-12 CLANG_PATH=/usr/bin/clang-12
  export LIBCLANG_PATH=/usr/lib/llvm-12/lib LIBCLANG_STATIC_PATH=/usr/lib/llvm-12/lib
  export CARGO_TARGET_DIR=/tmp/bridge/target CARGO_NET_OFFLINE=true
  sed -i "s/\r$//" /tmp/build_bridge.sh /tmp/carla-lidar.patch
  bash /tmp/build_bridge.sh /src/bridge /tmp/pcla-rebuild'
```

Town12 needs an aligned point cloud and Lanelet2 map with annotated signs and stop lines before it can be used for a comparable stop-sign experiment.
