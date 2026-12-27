"""One ROS client for a single stationary CARLA spawn. Run inside the ROS container."""
import json
import math
import select
import sys
import time
from collections import Counter


def seconds(stamp):
    return stamp.sec + stamp.nanosec * 1e-9


def fresh(now, stamp, floor):
    return stamp >= floor and -0.1 <= now - stamp <= 0.5


def pose_error(pose, target):
    x, y, _, yaw = target
    q = pose.orientation
    if abs(math.hypot(q.x, q.y, q.z, q.w) - 1) > 0.01:
        return math.inf, math.inf
    angle = math.atan2(2 * (q.w * q.z + q.x * q.y), 1 - 2 * (q.y**2 + q.z**2))
    return math.hypot(x - pose.position.x, y - pose.position.y), abs(math.degrees(
        math.remainder(angle - yaw, 2 * math.pi)))


def matches(pose, target):
    distance, degrees = pose_error(pose, target)
    return distance < 1.0 and degrees < 5.0


def check_lidar(cloud):
    import numpy as np
    fields = [(f.name, f.offset, f.datatype, f.count) for f in cloud.fields]
    if (fields != [('x', 0, 7, 1), ('y', 4, 7, 1), ('z', 8, 7, 1),
                   ('intensity', 12, 2, 1), ('return_type', 13, 2, 1), ('channel', 14, 4, 1)]
            or cloud.header.frame_id != 'velodyne_top_base_link' or cloud.is_bigendian
            or cloud.height != 1 or cloud.point_step != 16 or not cloud.width
            or cloud.row_step != cloud.width * 16 or len(cloud.data) != cloud.row_step):
        raise ValueError("Expected the PCLA roof lidar in little-endian PointXYZIRC")
    data = np.frombuffer(cloud.data, [('xyz', '<f4', 3), ('i', 'u1'), ('r', 'u1'), ('ch', '<u2')])
    if (not np.isfinite(data['xyz']).all() or not (data['r'] == 1).all()
            or data['ch'].max() >= 64 or (data['ch'][1:] < data['ch'][:-1]).any()):
        raise ValueError("Bad point payload. Check the CARLA bridge and carla-sys patches.")
    return dict(points=cloud.width, rings=int(np.unique(data['ch']).size),
                intensity=[int(data['i'].min()), int(data['i'].max())])


def main(config):
    import rclpy
    from rclpy.qos import QoSProfile, DurabilityPolicy, ReliabilityPolicy, qos_profile_sensor_data
    from autoware_adapi_v1_msgs.msg import LocalizationInitializationState, OperationModeState, RouteState
    from autoware_adapi_v1_msgs.srv import InitializeLocalization, SetRoutePoints, ChangeOperationMode
    from autoware_planning_msgs.msg import LaneletRoute, Trajectory
    from autoware_vehicle_msgs.msg import VelocityReport
    from geometry_msgs.msg import Pose, PoseWithCovarianceStamped
    from nav_msgs.msg import Odometry
    from rosgraph_msgs.msg import Clock
    from sensor_msgs.msg import PointCloud2

    rclpy.init()
    node = rclpy.create_node('pcla_checked_start')
    latched = QoSProfile(depth=1, durability=DurabilityPolicy.TRANSIENT_LOCAL)
    messages, stamps, counts = {}, {}, Counter()
    start, goal, spawn_time = config['start'], config['goal'], config['time']
    wall_start = time.monotonic()
    deadline = wall_start + config['timeout']
    observe_lidar = False

    def now():
        return seconds(messages['clock'].clock) if 'clock' in messages else -1.0

    def log(event, **data):
        print(json.dumps(dict(event=event, wall=round(time.monotonic()-wall_start, 2),
                              sim=round(now(), 3), **data)), flush=True)

    def receive(key, msg):
        if key == 'raw' and not counts[key]:
            log("lidar", **check_lidar(msg))
        if isinstance(msg, PointCloud2) and key != 'obstacles' and not msg.width:
            return
        counts[key] += 1
        messages[key] = msg
        if hasattr(msg, "header"):
            stamps[key] = seconds(msg.header.stamp)
        if observe_lidar and key == "ndt":
            log("ndt_scan", stamp=stamps[key], points=msg.width)
        elif observe_lidar and key == "odom":
            p = msg.pose.pose.position
            if msg.header.frame_id == "map" and math.isfinite(p.x) and math.isfinite(p.y):
                log("estimate", stamp=stamps[key], x=p.x, y=p.y)

    def watch(key, msg_type, topic, qos=qos_profile_sensor_data):
        node.create_subscription(msg_type, topic, lambda msg: receive(key, msg), qos)

    watch('clock', Clock, '/clock')
    watch('speed', VelocityReport, '/vehicle/status/velocity_status')
    # Match the relay's reliable Zenoh subscription. A lost UDP fragment can
    # otherwise stall the raw-scan check while the relay still receives scans.
    watch('raw', PointCloud2, '/sensing/lidar/top/pointcloud_raw_ex',
          QoSProfile(depth=5, reliability=ReliabilityPolicy.RELIABLE))
    watch('ndt', PointCloud2, '/localization/util/downsample/pointcloud')
    watch('perception', PointCloud2, '/perception/obstacle_segmentation/range_cropped/pointcloud')
    # The final cloud also needs localization. It may legitimately have no obstacles.
    watch('obstacles', PointCloud2, '/perception/obstacle_segmentation/pointcloud')
    watch('odom', Odometry, '/localization/kinematic_state')
    watch('init', LocalizationInitializationState, '/api/localization/initialization_state', latched)
    watch('mode', OperationModeState, '/api/operation_mode/state', latched)
    watch('state', RouteState, '/api/routing/state', latched)
    watch('route', LaneletRoute, '/planning/mission_planning/route', latched)
    watch('trajectory', Trajectory, '/planning/trajectory')
    signal = config.get("signal")
    if signal:
        from autoware_perception_msgs.msg import TrafficLightElement, TrafficLightGroupArray
        colors = {TrafficLightElement.RED: "Red", TrafficLightElement.AMBER: "Yellow",
                  TrafficLightElement.GREEN: "Green", TrafficLightElement.UNKNOWN: "Unknown"}

        def observe_signal(msg):
            if now() < spawn_time:
                return
            for group in msg.traffic_light_groups:
                if group.traffic_light_group_id == signal["group"] and group.elements:
                    color = colors.get(group.elements[0].color, "Other")
                    messages["signal"] = color
                    stamps["signal"] = now()
                    counts["signal"] += 1
                    log("signal", group=signal["group"], color=color)
                    break

        node.create_subscription(TrafficLightGroupArray,
                                 "/perception/traffic_light_recognition/traffic_signals",
                                 observe_signal, qos_profile_sensor_data)
    init = node.create_client(InitializeLocalization, '/api/localization/initialize')
    route = node.create_client(SetRoutePoints, '/api/routing/set_route_points')
    engage = node.create_client(ChangeOperationMode, '/api/operation_mode/change_to_autonomous')

    def status():
        details = dict(counts=dict(counts), ages={k: round(now()-s, 3) for k, s in stamps.items()})
        for key in ('init', 'state'):
            if key in messages:
                details[key] = messages[key].state
        if 'mode' in messages:
            details['mode'] = messages['mode'].mode
            details['available'] = messages['mode'].is_autonomous_mode_available
        if 'odom' in messages:
            details['pose_error'] = pose_error(messages['odom'].pose.pose, start)
        return details

    def check_cancelled():
        # The host keeps this pipe open while the ego belongs to the trial.
        if select.select([sys.stdin], [], [], 0)[0]:
            raise RuntimeError("Host cancelled Autoware startup")

    def wait(label, condition, *, pending_service=False):
        report = time.monotonic() + 8
        while not condition():
            if not pending_service:
                check_cancelled()
            if time.monotonic() >= deadline:
                raise TimeoutError(label)
            rclpy.spin_once(node, timeout_sec=0.2)
            if time.monotonic() >= report:
                log("waiting", step=label, **status())
                report += 10

    def call(client, request, retry_code=None):
        check_cancelled()
        future = client.call_async(request)
        # Always record the response to an in-flight route request so the
        # host can clear our own route even if cancelled during the call.
        wait(client.srv_name, future.done, pending_service=True)
        result = future.result().status
        log(client.srv_name, success=result.success, code=result.code, message=result.message)
        if not result.success:
            if result.code == retry_code:
                return False
            raise RuntimeError(f"{client.srv_name}: {result.message} ({result.code})")
        return True

    def pose(value):
        p = Pose()
        p.position.x, p.position.y, p.position.z, yaw = value
        p.orientation.z, p.orientation.w = math.sin(yaw/2), math.cos(yaw/2)
        return p

    def current(key, floor=spawn_time):
        return key in stamps and fresh(now(), stamps[key], floor)

    def inputs_ready():
        return (all(current(k) and counts[k] >= 3 for k in ('speed', 'raw', 'ndt', 'perception'))
                and (not signal or (current("signal") and messages["signal"] == signal["initial"]))
                and abs(messages['speed'].longitudinal_velocity) < 0.1)

    def localization_ok():
        return (inputs_ready() and current('odom', initialized_at)
                and messages['init'].state == LocalizationInitializationState.INITIALIZED
                and messages['odom'].header.frame_id == 'map'
                and matches(messages['odom'].pose.pose, start))

    def matching_route():
        if 'route' not in messages or messages['state'].state != RouteState.SET:
            return False
        r = messages['route']
        return (r.header.frame_id == "map" and r.segments and stamps['route'] >= routed_at - 0.1
                and matches(r.start_pose, start) and matches(r.goal_pose, goal))

    try:
        wait('sensors and AD API', lambda: inputs_ready() and now() - spawn_time > 5
             and all(k in messages for k in ('init', 'mode'))
             and messages['init'].state != LocalizationInitializationState.INITIALIZING
             and all(c.service_is_ready() for c in (init, route, engage)))
        # The mission planner can wait for odometry before publishing its first state.
        if (('state' in messages and messages['state'].state != RouteState.UNSET)
                or messages['mode'].mode != OperationModeState.STOP):
            raise RuntimeError("Expected an idle stack in STOP with no route")
        log('ready', **status())
        seed = PoseWithCovarianceStamped()
        seed.header.frame_id = 'map'
        seed.pose.pose = pose(start)
        for i, variance in enumerate([0.25, 0.25, 0.01, 0.01, 0.01, 0.0685]):
            seed.pose.covariance[7*i] = variance
        # A respawn resets the internal stop history. Only retry an explicitly
        # rejected request after more stationary data, never a pending call.
        for attempt in range(3):
            seed.header.stamp = messages['clock'].clock
            if call(init, InitializeLocalization.Request(pose=[seed]),
                    InitializeLocalization.Response.ERROR_UNSAFE if attempt < 2 else None):
                break
            retry_at = now() + 2
            wait('stationary history', lambda: inputs_ready() and now() >= retry_at)
        initialized_at = now()
        previous, good = initialized_at, 0
        while good < 3:
            wait('new localization samples', lambda: stamps.get('odom', 0) > previous)
            previous = stamps['odom']
            good = good + 1 if localization_ok() else 0
        log("localized", **status())
        wait('idle planner and localized clouds',
             lambda: 'state' in messages and localization_ok() and current('obstacles', initialized_at))
        if messages['state'].state != RouteState.UNSET or messages['mode'].mode != OperationModeState.STOP:
            raise RuntimeError("Stack no longer idle. Refusing to replace an existing route.")
        request = SetRoutePoints.Request()
        request.header.frame_id, request.header.stamp = 'map', messages['clock'].clock
        request.goal = pose(goal)
        routed_at = now()
        call(route, request)
        wait('matching lanelet route', matching_route)
        log("route", start_error=pose_error(messages['route'].start_pose, start),
            goal_error=pose_error(messages['route'].goal_pose, goal))
        def ready_to_engage():
            return (matching_route() and localization_ok() and current('obstacles', initialized_at)
                    and current('trajectory', routed_at) and messages['trajectory'].points
                    and messages['mode'].is_autonomous_mode_available)

        wait('ready to engage', ready_to_engage)
        # A diagnostic can drop out for a moment and withdraw the mode before our
        # request arrives. The car has not moved, so wait until it is offered again.
        while not call(engage, ChangeOperationMode.Request(), ChangeOperationMode.Response.ERROR_NOT_AVAILABLE):
            retry_at = now() + 0.5
            wait('ready to engage', lambda: ready_to_engage() and now() >= retry_at)
        wait('confirmed autonomous mode', lambda: messages['mode'].mode == OperationModeState.AUTONOMOUS
             and messages['mode'].is_autoware_control_enabled and not messages['mode'].is_in_transition)
        log('engaged', **status())
        observe_lidar = bool(config.get("lidar"))
        if signal or observe_lidar:
            # Remain a read-only observer until the host closes the trial pipe.
            while not select.select([sys.stdin], [], [], 0)[0]:
                rclpy.spin_once(node, timeout_sec=0.2)
            log("observer_closed")
    except Exception as exc:
        log('failed', reason=str(exc), **status())
        raise
    finally:
        node.destroy_node()
        rclpy.try_shutdown()


if __name__ == '__main__':
    main(json.loads(sys.argv[1]))
