"""Drive PCLA Autoware on an idle Town01 server with an external clock."""
import argparse
from contextlib import ExitStack
import json
import math
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

from metsr.demo import autoware

HERE = Path(autoware.__file__).resolve().parent
DEFAULT_CONTAINER = "pcla-aw-test-ros"
ROUTES = ("right", "straight")
DRIVE_SECONDS = 90
ROS = """source /opt/ros/jazzy/setup.bash &&
source /opt/autoware/setup.bash &&
cd ~/autoware_carla_launch && source env.sh 2>/dev/null &&
source install/setup.bash && source /tmp/pcla-loopback.sh && """


def map_pose(transform):
    p = transform.location
    return [p.x, -p.y, p.z, -math.radians(transform.rotation.yaw)]


def validate_options(route, container, reference_red_s=16):
    if route not in ROUTES:
        raise ValueError("Autoware route must be right or straight")
    if not isinstance(container, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", container):
        raise ValueError("Autoware requires a Docker container name")
    if (isinstance(reference_red_s, bool) or not isinstance(reference_red_s, (int, float))
            or not 0 <= reference_red_s < DRIVE_SECONDS):
        raise ValueError("Autoware reference_red_s must be between 0 and 90 seconds, excluding 90")


def check_idle():
    try:
        with urllib.request.urlopen("http://127.0.0.1:8897/api/status", timeout=4) as r:
            state = json.load(r)["state"]
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, ConnectionRefusedError):
            return
        raise
    if state not in ("idle", "finished", "done", "completed", "cancelled", "failed", "offline"):
        raise RuntimeError(f"Scenic dashboard is {state}")


def wait_until_settled(world, ego, checkpoint=lambda: None):
    # Spawn transforms are above the road. Require ten stationary ticks
    # including the vertical component before passing any pose to ROS.
    stable = 0
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        checkpoint()
        world.wait_for_tick(10)
        stable = stable + 1 if ego.get_velocity().length() < 0.1 else 0
        if stable >= 10:
            return
    raise RuntimeError("Ego did not settle before initialization")


def startup_events(log):
    for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict):
            yield event


def stopped_at_goal(samples):
    # Require a sustained stop under autonomous control to count a completed trip.
    return len(samples) >= 40 and all(r["autonomous_confirmed"] and r["goal_m"] < 2 and r["v"] < 0.12
                                      for r in samples[-40:])


def release_route(process, log, docker):
    # Closing stdin cancels the ROS client's waits, including on dashboard shutdown.
    # Never clear an existing route when preflight rejects a busy stack.
    process.stdin.close()
    process.wait(timeout=145)
    if not any(e.get("event") == "/api/routing/set_route_points" and e.get("success")
               for e in startup_events(log)):
        return
    for path, service in (("operation_mode/change_to_stop", "ChangeOperationMode"),
                          ("routing/clear_route", "ClearRoute")):
        command = f"timeout 15 ros2 service call /api/{path} autoware_adapi_v1_msgs/srv/{service} '{{}}'"
        reply = subprocess.run([*docker, ROS + command], timeout=22, check=True,
                               text=True, capture_output=True)
        if "success=True" not in reply.stdout:
            raise RuntimeError(f"{path} failed. {reply.stdout} {reply.stderr}")


def destroy_actors(client, command, ego, sensors):
    # Individual RPCs can let Zenoh enumerate the old Tesla between sensor
    # and vehicle removals, then query the wheels of an already deleted ego.
    actors = [actor for actor in [*sensors, ego] if actor.is_alive]
    if actors:
        results = client.apply_batch_sync([command.DestroyActor(a.id) for a in actors], False)
        errors = [r.error for r in results if r.error]
        if errors:
            raise RuntimeError("CARLA cleanup failed: " + ", ".join(errors))


def run_trial(pcla_root, route_name, container, output, *, host="127.0.0.1",
              checkpoint=lambda: None, report=lambda message, sample=None: None, signal_plan=None,
              lidar_plan=None):
    """Observe a bridge-owned drive. The dashboard and CLI supply their own lifecycle checks."""
    validate_options(route_name, container)
    if signal_plan and route_name != "right":
        raise ValueError("Town01 signal trials require the right turn")
    if lidar_plan and route_name != "straight":
        raise ValueError("Town01 LiDAR trials require the straight route")
    observe = bool(signal_plan or lidar_plan)
    checkpoint()
    if not (pcla_root / "pcla_agents/autoware/autoware_agent.py").is_file():
        raise ValueError("Select a PCLA directory containing pcla_agents/autoware/autoware_agent.py")
    sys.path.insert(0, str(pcla_root))
    import carla
    from leaderboard_codes.route_manipulation import interpolate_trajectory
    from pcla_agents.autoware.autoware_agent import AutowareAgent, _spawn_autoware_sensor_kit

    report("Checking the Town01 bridge and ROS container")
    client = carla.Client(host, 2000)
    client.set_timeout(15)
    world = client.get_world()
    road_map = world.get_map()
    settings = world.get_settings()
    if (road_map.name.split("/")[-1] != "Town01" or not settings.synchronous_mode
            or not math.isclose(settings.fixed_delta_seconds or 0, 0.05, abs_tol=1e-6)):
        raise RuntimeError("Start the external Zenoh bridge with CARLA on Town01 at 20 Hz first")
    world.wait_for_tick(10)
    docker = ["docker", "exec", "-i", "-u", "aw", container, "bash", "-lc"]
    subprocess.run([*docker, ROS + "test -e /tmp/pcla-loopback.sh"], check=True, timeout=25)
    turn = route_name == "right"
    spawn = road_map.get_spawn_points()[1 if turn else 2]
    target = next((p for p in road_map.get_waypoint(spawn.location).next(65)
                   if not turn or p.road_id == 18), None)
    if target is None:
        raise RuntimeError(f"Town01 has no matching endpoint for the {route_name} route")
    gps, route = interpolate_trajectory(world, [spawn.location, target.transform.location])
    if not route or route[-1][0].location.distance(target.transform.location) > 2.1:
        raise RuntimeError("No matching PCLA route")
    agent = AutowareAgent(str(pcla_root / "pcla_agents/autoware/config.yaml"))
    agent.container = container
    agent.set_global_plan(gps, route)
    agent._world = world
    goal = map_pose(route[-1][0])
    if not agent.traffic_lights or agent.checkpoints or agent.goal_override or agent.goal_ahead_m:
        raise RuntimeError("Use stock PCLA traffic lights and the unmodified route endpoint")
    light = None
    if turn:
        light = next((a for a in world.get_actors().filter("traffic.traffic_light")
                      if math.hypot(a.get_location().x-321.680115, a.get_location().y-136.132156) < 1), None)
        if light is None:
            raise RuntimeError("The signal for the Town01 right turn is missing")
    bp = world.get_blueprint_library().find("vehicle.tesla.model3")
    bp.set_attribute("role_name", "autoware_" + agent.vehicle_role)
    output.mkdir(parents=True, exist_ok=False)
    checkpoint()
    if any(a.type_id.startswith(("vehicle.", "walker.", "controller.", "sensor."))
           for a in world.get_actors()):
        raise RuntimeError("The test requires an empty world")
    report("Settling the Tesla at the Town01 spawn")
    ego = world.spawn_actor(bp, spawn)
    samples, sensors = [], []
    process = None
    engaged = None
    signal = None
    lidar = None
    try:
        wait_until_settled(world, ego, checkpoint)
        try:
            sensors = _spawn_autoware_sensor_kit(world, ego)
        except Exception:
            # PCLA returns its list only after every sensor has spawned.
            sensors = [a for a in world.get_actors().filter("sensor.*")
                       if a.parent is not None and a.parent.id == ego.id]
            raise
        checkpoint()
        if signal_plan:
            from metsr.demo.autoware.signals import ScenarioSignal, assess_signal
            signal = ScenarioSignal(light, carla.TrafficLightState, signal_plan)
            signal.advance(None)
        if lidar_plan:
            from metsr.demo.autoware.lidar import RoofLidar, assess_lidar
            lidar = RoofLidar(carla, sensors, ego, lidar_plan)
        agent._start_traffic_light_bridge()
        sn = world.wait_for_tick(10)
        origin = sn.timestamp.elapsed_seconds
        if ego.get_velocity().length() >= 0.1:
            raise RuntimeError("The spawned vehicle is no longer stationary")
        config = dict(start=map_pose(ego.get_transform()), goal=goal, time=origin,
                      wall_epoch=time.time(), timeout=120, drive_seconds=DRIVE_SECONDS)
        if signal:
            config["signal"] = signal_plan.request()
        if lidar:
            config["lidar"] = lidar_plan.request()
        print(config, flush=True)
        (output / "request.json").write_text(json.dumps(config, indent=2))
        report("Checking lidar, localization, route and autonomous readiness")
        script = (HERE / "ros_startup.py").read_text(encoding="utf-8")
        timeout = 450 if observe else 135
        with (output / "startup.log").open("w") as log:
            process = subprocess.Popen(
                [*docker, ROS + f'exec timeout {timeout} python3 -u -c "$1" "$2"', "startup", script, json.dumps(config)],
                stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT)
        wall = time.monotonic()
        with (output / "trace.jsonl").open("w") as trace:
            while time.monotonic() - wall < 420:
                checkpoint()
                sn = world.wait_for_tick(10)
                t = sn.timestamp.elapsed_seconds - origin
                actor = sn.find(ego.id)
                tf, vel, control = actor.get_transform(), actor.get_velocity(), ego.get_control()
                p = tf.location
                lane = road_map.get_waypoint(p)
                d = math.hypot(p.x - goal[0], p.y + goal[1])
                exited = process.poll() is not None
                if engaged is None and (exited or (observe and len(samples) % 3 == 0)):
                    events = list(startup_events(output / "startup.log"))
                    confirmed = next((e for e in events if e.get("event") == "engaged"), None)
                    if exited and (process.returncode or not confirmed or observe):
                        reason = next((e["reason"] for e in reversed(events) if e.get("reason")), "see startup.log")
                        raise RuntimeError(f"Autoware startup failed: {reason}")
                    if confirmed:
                        engaged = confirmed["sim"] - origin if observe else t
                elif observe and exited:
                    raise RuntimeError("Autoware observer exited during the drive. See startup.log")
                row = dict(t=round(t, 3), frame=sn.frame, wall=round(time.monotonic() - wall, 3),
                           autonomous_confirmed=engaged is not None, x=p.x, y=p.y, yaw=tf.rotation.yaw,
                           v=math.hypot(vel.x, vel.y), goal_m=d, road=lane.road_id, lane=lane.lane_id,
                           offset_m=math.hypot(p.x-lane.transform.location.x, p.y-lane.transform.location.y),
                           is_junction=lane.is_junction, throttle=control.throttle, steer=control.steer,
                           brake=control.brake, light=str(light.get_state()) if light else None)
                if turn:
                    row["to_line_x_m"] = 316.44245 - max(q.x for q in ego.bounding_box.get_world_vertices(tf))
                    row["light_actor"] = light.id
                if observe:
                    elapsed = None if engaged is None else round(max(0, t - engaged), 3)
                    row.update(signal.advance(elapsed) if signal else lidar.advance(elapsed, sn))
                    row["drive_s"] = elapsed
                samples.append(row)
                trace.write(json.dumps(row) + "\n")
                done = engaged is not None and (t-engaged >= config["drive_seconds"] or stopped_at_goal(samples))
                if len(samples) % 10 == 1 or done:
                    report("Autonomous drive" if engaged is not None else "Waiting for Autoware engagement", row)
                if len(samples) % 80 == 1:
                    print(f"{t:.1f}s   {d:.2f}m to goal   {row['v']:.2f}m/s   {row['light']}", flush=True)
                    trace.flush()
                if done:
                    break
    finally:
        with ExitStack() as cleanup:
            cleanup.callback(destroy_actors, client, carla.command, ego, sensors)
            if signal:
                cleanup.callback(signal.restore)
            if process is not None:
                cleanup.callback(release_route, process, output / "startup.log", docker)
            if lidar:
                cleanup.callback(lidar.restore)
    arrived = engaged is not None and stopped_at_goal(samples)
    result = dict(engaged_s=engaged, samples=len(samples), final=samples[-1], stopped_at_goal=arrived,
                  vmax=max(s["v"] for s in samples), closest_m=min(s["goal_m"] for s in samples),
                  max_offset_m=max((s["offset_m"] for s in samples if not s["is_junction"]), default=None),
                  travel_m=sum(math.hypot(b["x"]-a["x"], b["y"]-a["y"])
                               for a, b in zip(samples, samples[1:])))
    if signal:
        result["signal"] = assess_signal(signal_plan, samples, startup_events(output / "startup.log"),
                                         origin, engaged)
    if lidar:
        result["lidar"] = assess_lidar(lidar_plan, samples, startup_events(output / "startup.log"), origin)
    print(result)
    (output / "summary.json").write_text(json.dumps(result, indent=2))
    return result


def run(args):
    # The standalone CLI shares the default server with any existing dashboard.
    check_idle()
    last_check = time.monotonic()

    def checkpoint():
        nonlocal last_check
        if time.monotonic() - last_check >= 4:
            check_idle()
            last_check = time.monotonic()

    result = run_trial(args.pcla_root, args.route, args.container, args.output, checkpoint=checkpoint)
    return 0 if result["stopped_at_goal"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pcla-root", type=Path, required=True)
    parser.add_argument("--container", default=DEFAULT_CONTAINER)
    parser.add_argument("--route", choices=ROUTES, required=True)
    parser.add_argument("--output", type=Path, required=True)
    sys.exit(run(parser.parse_args()))
