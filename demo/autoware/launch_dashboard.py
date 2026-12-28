"""Open a Town01 LiDAR experiment using the provisioned Docker Desktop stack."""
import argparse
from contextlib import ExitStack, contextmanager
from pathlib import Path
import re
import socket
import subprocess
import time

from demo.autoware.run import DEFAULT_CONTAINER, ROS, check_idle
from demo.scenic_dashboard import main as dashboard


BRIDGE = "pcla-aw-bridge"
EXAMPLE = Path(__file__).resolve().parents[1] / "scenic_dashboard/examples/autoware_town01_lidar.json"
BRIDGE_COMMAND = """
exec > /tmp/dashboard-bridge.log 2>&1
host=$(getent ahostsv4 host.docker.internal | head -1 | cut -d' ' -f1)
test -n "$host" || exit 1
# The native bridge can abort on a wheel or physics query racing CARLA actor teardown.
# Restart only this specific failure, after the previous tick owner has exited. Every
# removed car can cause it, so give up only after three aborts in quick succession.
# The slowdown gives CARLA time to answer the bridge between ticks. Without it the bridge
# skips ticks, and Autoware brakes whenever it misses speed reports.
launch=0
quick=0
while test "$quick" -lt 3; do
  launch=$((launch + 1))
  started=$SECONDS
  echo "Bridge launch $launch"
  /tmp/bridge/target/release/zenoh_carla_bridge --mode ros2 --slowdown 2 \
    --zenoh-listen tcp/0.0.0.0:7447 --zenoh-config /config/zenoh-carla-bridge-conf.json5 \
    --carla-address "$host" && exit 0
  status=$?
  test "$status" = 134 || exit "$status"
  tail -n 3 /tmp/dashboard-bridge.log |
    grep -qE '(get_wheel_steer_angle|get_physics_control): Actor could not be found' || exit "$status"
  if test $((SECONDS - started)) -lt 10; then quick=$((quick + 1)); else quick=0; fi
  sleep 1
done
exit 1
"""
ROS_COMMAND = """cd ~/autoware_carla_launch &&
exec bash ./start_pcla_checked.sh > /tmp/dashboard-ros.log 2>&1"""


def docker(*args):
    return subprocess.run(["docker", *args], check=True, stdout=subprocess.PIPE,
                          text=True, timeout=45).stdout.strip()


def check_mounts(name):
    """Name missing files now. Docker only fails after CARLA starts, without naming them."""
    sources = docker("inspect", "--type", "container", "--format",
                     '{{range .Mounts}}{{if eq .Type "bind"}}{{println .Source}}{{end}}{{end}}', name)
    # Docker Desktop can report Windows drives in native, VM or WSL form.
    missing = []
    for source in sources.splitlines():
        native = source.replace("\\", "/")
        drive = re.fullmatch(r"/(?:mnt|run/desktop/mnt/host|host_mnt)/([a-zA-Z])/(.+)", native)
        if drive:
            native = f"{drive[1].upper()}:/{drive[2]}"
        if re.match(r"^[a-zA-Z]:/", native) and not Path(native).exists():
            missing.append(native)
    if missing:
        raise RuntimeError(f"{name} cannot start without these files, which it mounts: "
                           f"{', '.join(missing)}. Restore them or recreate the container.")


def check_stack():
    check_idle()
    for port in (2000, 2001, 2002):
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", port))
            except OSError as exc:
                raise RuntimeError(f"CARLA port {port} is in use. Close the other simulator first.") from exc
    for name in (BRIDGE, DEFAULT_CONTAINER):
        state = docker("inspect", "--type", "container", "--format",
                       "{{.State.Status}} {{.HostConfig.NetworkMode}}", name)
        if state not in ("exited pcla-aw-test", "created pcla-aw-test"):
            raise RuntimeError(f"Expected a stopped {name} on pcla-aw-test, found {state}. "
                               "Use the ordinary dashboard for an already running stack.")
        check_mounts(name)


def stop_server(process):
    if process.poll() is None:
        process.terminate()
        process.wait(timeout=15)


def town01(carla, process):
    # Do not create the RPC client until CARLA has bound its port. A client
    # created during boot can keep timing out even after the server is up.
    deadline = time.monotonic() + 90
    while True:
        if process.poll() is not None:
            raise RuntimeError(f"CARLA exited with code {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", 2000), timeout=2):
                pass
            break
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)
    print("Connecting to CARLA...", flush=True)
    # The port opens well before the first map has loaded, which can take
    # longer than a minute. Keep asking while the server is alive.
    deadline = time.monotonic() + 180
    while True:
        client = carla.Client("127.0.0.1", 2000)
        client.set_timeout(20)
        try:
            world = client.get_world()
            break
        except RuntimeError:
            if process.poll() is not None:
                raise RuntimeError(f"CARLA exited with code {process.returncode}") from None
            if time.monotonic() >= deadline:
                raise
    client.set_timeout(60)
    if world.get_map().name.split("/")[-1] != "Town01":
        world = client.load_world("Town01")
    return client, world


def wait_for_services(world):
    required = {"/api/localization/initialize", "/api/routing/set_route_points",
                "/api/operation_mode/change_to_autonomous"}
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        services = docker("exec", "-u", "aw", DEFAULT_CONTAINER, "bash", "-lc",
                          ROS + "ros2 service list --no-daemon --spin-time 2")
        settings = world.get_settings()
        if (required.issubset(services.splitlines()) and settings.synchronous_mode
                and abs((settings.fixed_delta_seconds or 0) - .05) < 1e-6):
            world.wait_for_tick(10)
            return
        time.sleep(2)
    raise RuntimeError("Town01 clock or ROS services unavailable. Check /tmp/dashboard-bridge.log "
                       "and /tmp/dashboard-ros.log in the respective containers.")


@contextmanager
def start_stack(carla_root):
    import carla

    server = carla_root / "CarlaUE4/Binaries/Win64/CarlaUE4-Win64-Shipping.exe"
    if not server.is_file():
        raise FileNotFoundError(server)
    check_stack()
    with ExitStack() as cleanup:
        print("Starting offscreen CARLA on Town01...", flush=True)
        process = subprocess.Popen([str(server), "-RenderOffScreen", "-nosound", "-carla-rpc-port=2000"],
                                   cwd=carla_root, creationflags=subprocess.CREATE_NO_WINDOW)
        cleanup.callback(stop_server, process)
        _client, world = town01(carla, process)
        print("Starting the dedicated Zenoh and Autoware containers...", flush=True)
        for name in (BRIDGE, DEFAULT_CONTAINER):
            docker("start", name)
            cleanup.callback(docker, "stop", "-t", "6", name)
        docker("exec", "-d", "-e", "RUST_LOG=info", BRIDGE, "bash", "-ec", BRIDGE_COMMAND)
        docker("exec", "-d", "-u", "aw", DEFAULT_CONTAINER, "bash", "-lc", ROS_COMMAND)
        wait_for_services(world)
        yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--carla-root", type=Path, required=True)
    parser.add_argument("--pcla-dir", type=Path, required=True)
    parser.add_argument("--dashboard-port", type=int, default=0)
    parser.add_argument("--no-open-browser", action="store_true")
    args = parser.parse_args()
    if not (args.pcla_dir / "pcla_agents/autoware/autoware_agent.py").is_file():
        parser.error("The PCLA checkout must include the Autoware agent")
    options = ["--config", str(EXAMPLE), "--pcla-dir", str(args.pcla_dir.resolve()),
               "--dashboard-port", str(args.dashboard_port)]
    if args.no_open_browser:
        options.append("--no-open-browser")
    try:
        with start_stack(args.carla_root.resolve()):
            return dashboard.main(options)
    except KeyboardInterrupt:
        return 130
    except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
