#!/usr/bin/env bash
# Run as 'aw' inside the dedicated headless PCLA container.
set -eo pipefail
cd "$HOME/autoware_carla_launch"
source /opt/ros/jazzy/setup.bash
source /opt/autoware/setup.bash
# The kit's env.sh derives its root from $0. Install this launcher next to it.
source env.sh
source install/setup.bash
source /tmp/pcla-loopback.sh
test "$AUTOWARE_CARLA_ROOT" = "$PWD"
test -f "$CARLA_MAP_PATH/lanelet2_map.osm"
test -s "$CARLA_MAP_PATH/pointcloud_map.pcd"

# Leave all diagnostic checks and timeouts intact. The standard 1 s status
# period can exceed the stale limit by a tick. Publish AD API diagnostics
# (localization, routing and MRM delegate status) at 5 Hz.
log=autoware_log/headless_$(date '+%Y-%m-%d_%H-%M-%S')
mkdir -p "$log"
params="$PWD/$log/default_adapi.param.yaml"
python3 - "$params" <<'PY'
from pathlib import Path
import sys
import yaml
from ament_index_python.packages import get_package_share_directory

root = Path(get_package_share_directory("autoware_default_adapi_universe"))
path = root / "config/default_adapi.param.yaml"
config = yaml.safe_load(path.read_text())
config["/**"]["ros__parameters"]["diagnostic_updater"]["period"] = 0.2
Path(sys.argv[1]).write_text(yaml.safe_dump(config, sort_keys=False))
PY
router=${PCLA_ZENOH_HOST:-pcla-aw-bridge}
echo "Logs in $log, Zenoh host $router"
pids=()
cleanup() {
    for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT
python3 -u /tmp/lidar_relay.py >"$log/lidar.log" 2>&1 &
pids+=("$!")
ros2 launch autoware_carla_launch autoware_zenoh.launch.xml rviz:=false \
    default_adapi_param_path:="$params" \
    use_traffic_light_recognition:=false input/pointcloud:=/pcla/lidar \
    input_pointcloud:=/pcla/lidar >"$log/autoware.log" 2>&1 &
pids+=("$!")
"$AUTOWARE_CARLA_ROOT/external/zenoh-plugin-ros2dds/target/release/zenoh-bridge-ros2dds" \
    -n "/$VEHICLE_NAME" -d "$ROS_DOMAIN_ID" -c "$ZENOH_BRIDGE_ROS2DDS_CONFIG" \
    -e "tcp/$router:7447" -e "tcp/$router:7887" >"$log/zenoh_ros2dds.log" 2>&1 &
pids+=("$!")
wait -n "${pids[@]}"
