"""Opt-in observations of native policy decisions, without changing controls.

``install_policy_diagnostics(pcla, selector, emit)`` emits one JSON-safe record
per host ``get_action`` and returns an idempotent restoration callback. Installing
this observer is explicit: normal runs perform no tensor copies or extra work.
No simulator calls, model evaluations, or imports of optional packages occur here.

Predictions retain their native coordinates. TFv6/SimLingo use ego forward/right
metres; MindDrive's PID consumes right/forward points in its model reference
frame, whose exact origin must not be silently treated as the CARLA actor origin.
LMDrive predicts right/backward and reflects the second axis inside its PID.
Impromptu and Alpamayo store CARLA world x/y. The caller owns pose/time association,
artifact storage, and collision observations.
"""
from __future__ import annotations

from collections import deque
from collections.abc import Mapping
import functools
from itertools import islice
import math
from time import perf_counter


_MAX_POINTS = 64
_MAX_SPEED_CLASSES = 64
_MAX_STAGES = 8
_MAX_DENSE_ROUTE_POINTS = 1024
_MAX_SPARSE_ROUTE_POINTS = 256
_MISSING = object()


def _number(value):
    if isinstance(value, bool):
        return value
    try:
        value = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) else None


def _scalar(value):
    """Copy at most one scalar from array/tensor metadata."""
    shape = getattr(value, "shape", ())
    if shape:
        if math.prod(int(size) for size in shape) != 1:
            return None
        value = value.reshape(-1)[0]
        if callable(getattr(value, "detach", None)):
            value = value.detach()
        if callable(getattr(value, "item", None)):
            value = value.item()
    return _number(value)


def _control(control):
    return {key: _number(getattr(control, key, None))
            for key in ("throttle", "brake", "steer")}


def _turn_terms(controller):
    """Reconstruct LMDrive/MindDrive's discrete PID from its post-step window."""
    window = getattr(controller, "_window", None)
    if not isinstance(window, deque) or not 2 <= len(window) <= 64:
        return None
    errors = [_number(value) for value in window]
    gains = [_number(getattr(controller, name, None)) for name in ("_K_P", "_K_I", "_K_D")]
    if None in errors or None in gains:
        return None
    # These native PIDs use the window mean and first difference, without dt.
    return dict(proportional=_number(gains[0] * errors[-1]),
                integral=_number(gains[1] * (sum(errors) / len(errors))),
                derivative=_number(gains[2] * (errors[-1] - errors[-2])),
                window_samples=len(errors))


def _xy(value):
    """Read two already-host-side coordinates, never a whole sensor array."""
    if value is None or len(value) < 2:
        return None
    return [_number(value[0]), _number(value[1])]


def _exact_vector(value, size):
    """Copy only one small, exactly shaped metadata vector; never sensor data."""
    if value is None:
        return None
    shape = getattr(value, "shape", None)
    if shape is not None:
        shape = tuple(int(dimension) for dimension in shape)
        if shape == (1, size):
            value = value[0]
        elif shape != (size,):
            return None
        if callable(getattr(value, "detach", None)):
            value = value.detach()
        if callable(getattr(value, "cpu", None)):
            value = value.cpu()
        value = value.tolist()
    else:
        if not isinstance(value, (tuple, list)):
            return None
        if len(value) == 1 and isinstance(value[0], (tuple, list)):
            value = value[0]
    if not isinstance(value, (tuple, list)) or len(value) != size:
        return None
    values = [None if isinstance(item, bool) else _number(item) for item in value]
    return values if all(item is not None for item in values) else None


def _tfv6_navigation(data):
    if not isinstance(data, Mapping):
        return None
    names = ("command", "next_command", "target_point_previous", "target_point", "target_point_next")
    if not any(name in data for name in names):
        return None
    commands = {name: _exact_vector(data.get(name), 6) for name in names[:2]}
    decoded = {}
    for name, values in commands.items():
        valid = values is not None and all(value in (0., 1.) for value in values) and sum(values) == 1.
        decoded[name] = (values.index(1.) + 1) if valid else None
    return dict(source="TFv6 closed_loop_inference.forward data before native inference",
                command_encoding="six-value one-hot; index+1 is CARLA RoadOption",
                command_curr=decoded["command"], command_next=decoded["next_command"],
                command_curr_status="captured" if decoded["command"] is not None else "unavailable_or_not_one_hot",
                command_next_status="captured" if decoded["next_command"] is not None else "unavailable_or_not_one_hot",
                command_one_hot=commands["command"], next_command_one_hot=commands["next_command"],
                target_point_previous_native=_exact_vector(data.get("target_point_previous"), 2),
                target_point_native=_exact_vector(data.get("target_point"), 2),
                target_point_next_native=_exact_vector(data.get("target_point_next"), 2),
                target_frame="native planner ego reference based on GNSS/Kalman position and compass; not actor origin",
                target_axes=["forward", "right"], target_units="m")


def _world_route(route, limit):
    """Copy cached Transform fields only; no actor/map/provider method calls."""
    if not isinstance(route, (tuple, list)):
        return dict(status="unavailable", points=[], total_points=None, truncated=False, limit=limit)
    points = []
    for index, (transform, command) in enumerate(islice(route, limit)):
        location = transform.location
        rotation = transform.rotation
        points.append(dict(index=index, x=_number(location.x), y=_number(location.y),
                           z=_number(location.z), yaw_deg=_number(rotation.yaw),
                           command=_number(getattr(command, "value", command))))
    return dict(status="captured", points=points, total_points=len(route),
                truncated=len(route) > limit, limit=limit)


def _speed_distribution(value):
    """Observe a single probability row, slicing before any CPU transfer."""
    if value is None:
        return None
    shape = getattr(value, "shape", None)
    if shape is not None:
        shape = tuple(int(size) for size in shape)
        if len(shape) == 2 and shape[0] == 1:
            value, shape = value[0], shape[1:]
        if len(shape) != 1:
            return None
        count = shape[0]
        if callable(getattr(value, "detach", None)):
            value = value.detach()
        value = value[:_MAX_SPEED_CLASSES]
        if callable(getattr(value, "cpu", None)):
            value = value.cpu()
        value = value.tolist()
    else:
        if not isinstance(value, (tuple, list)):
            return None
        if len(value) == 1 and isinstance(value[0], (tuple, list)):
            value = value[0]
        count = len(value)
        value = value[:_MAX_SPEED_CLASSES]
    probabilities = [_number(item) for item in value]
    if not probabilities or any(item is None for item in probabilities):
        return None
    return dict(probabilities=probabilities, total_classes=count,
                truncated=count > _MAX_SPEED_CLASSES)


def _points(value):
    """Slice before transferring tensors to CPU, bounding copies to 64 x 2."""
    if value is None:
        return None
    shape = getattr(value, "shape", None)
    if shape is not None:
        shape = tuple(int(size) for size in shape)
        if len(shape) == 3 and shape[0] == 1:
            value = value[0]
            shape = shape[1:]
        if len(shape) != 2 or shape[1] < 2:
            return None
        count = shape[0]
        if callable(getattr(value, "detach", None)):
            value = value.detach()
        value = value[:_MAX_POINTS, :2]
        if callable(getattr(value, "cpu", None)):
            value = value.cpu()
        value = value.tolist()
    else:
        if not isinstance(value, (tuple, list)):
            return None
        if (len(value) == 1 and isinstance(value[0], (tuple, list)) and value[0]
                and isinstance(value[0][0], (tuple, list))):
            value = value[0]
        count = len(value)
        value = value[:_MAX_POINTS]
    points = []
    for point in value:
        if not isinstance(point, (tuple, list)) or len(point) < 2:
            return None
        coordinates = [_number(point[0]), _number(point[1])]
        if any(number is None for number in coordinates):
            return None
        points.append(coordinates)
    return dict(points=points, total_points=count, truncated=count > _MAX_POINTS)


def _processor_state(processor):
    result = {}
    for name in ("stuck_detector", "force_move", "clear_stop_sign_cool_down",
                 "slower_stop_sign_count", "slower_for_stop_sign_cool_down"):
        if hasattr(processor, name):
            result[name] = _number(getattr(processor, name))
    boxes = getattr(processor, "stop_sign_buffer", ())
    if hasattr(processor, "bb_buffer"):
        history = processor.bb_buffer
        result["buffered_detection_count"] = len(history[-1]) if history else 0
    if boxes:
        box = boxes[-1]
        result["stop_box"] = {
            key: _number(getattr(box, key, None)) for key in ("x", "y", "w", "h", "norm")
        }
    config = getattr(processor, "config_test_time", None)
    if config is not None:
        result["settings"] = {
            key: _number(getattr(config, key, None)) for key in (
                "sensor_agent_creeping", "sensor_agent_stuck_threshold",
                "sensor_agent_stuck_move_duration", "slower_for_stop_sign",
                "slower_for_stop_sign_dist_threshold", "slower_for_stop_sign_cool_down",
            )
        }
    return result


def install_policy_diagnostics(pcla, selector, emit):
    """Observe bounded native predictions and control stages for this host only.

    Records have ``type='policy'``, ``requested_control``, ``predictions`` and
    ``stages``. ``prediction_status='unavailable_this_action'`` covers startup,
    repeated actions and uninstrumented models; stale predictions are not reused.
    ``carla_frame`` comes from the existing provider audit, never an extra RPC.
    Sink/inspection failures are isolated from policy execution. Native exceptions
    propagate unchanged after a best-effort failure record. Restore before native
    agent cleanup; restoration leaves subsequent third-party wrappers intact.
    """
    original_action = pcla.get_action
    agent = getattr(pcla, "agent_instance", None)
    selector = str(selector)
    family = selector.split("_", 1)[0]
    patches = []
    patched = set()
    active = None
    action_index = 0
    restored = False
    route_snapshot_captured = False
    last_lmdrive_request = None

    def observe(callback, *args):
        try:
            return callback(*args)
        except Exception as exc:
            if active is not None and len(active["diagnostic_errors"]) < 4:
                active["diagnostic_errors"].append(f"{type(exc).__name__}: {str(exc)[:180]}")
            return None

    def stage(value):
        if active is not None and len(active["stages"]) < _MAX_STAGES:
            active["stages"].append(value)

    def capture_alpamayo():
        def fields(data, numbers, strings):
            values = {name: _number(data.get(name)) for name in numbers}
            for name in strings:
                value = data.get(name)
                values[name] = value[:512] if isinstance(value, str) else None
            return values

        # Route progress is recomputed every tick, independently of the plan.
        navigation = getattr(agent, "navigation_diagnostics", None)
        if isinstance(navigation, Mapping):
            active["navigation"] = fields(
                navigation, ("progress_m", "route_error_m", "heading_error_deg", "distance_to_maneuver_m"),
                ("status", "maneuver"))
        tracking = getattr(agent, "latest_tracking", None)
        if not isinstance(tracking, Mapping):
            return
        if active["carla_frame"] is not None and tracking.get("control_frame") != active["carla_frame"]:
            return
        # The complete world trajectory is already in predictions. Keep only
        # the target relative to this tick and the frame IDs for joining logs.
        record = fields(tracking, ("plan_age_s", "target_speed_mps", "target_forward_m", "target_right_m",
                                   "requested_steer"), ("status", "navigation", "navigation_status"))
        if tracking.get("brake_reason"):
            record.update(fields(tracking, (), ("brake_reason",)))
        if "steering_mode" in tracking:
            record.update(fields(tracking, ("pursuit_steer",), ("steering_mode",)))
        for name in ("prediction_frame", "control_frame"):
            frame = _number(tracking.get(name))
            record[name] = int(frame) if isinstance(frame, float) and frame.is_integer() else None
        stage(dict(stage="trajectory_tracking", **record))

    def prediction(source, value, *, frame="ego", axes=("forward", "right"), **metadata):
        if active is None or len(active["predictions"]) >= 4:
            return
        points = _points(value)
        if points is not None:
            active["predictions"].append(dict(
                source=source, frame=frame, axes=list(axes), units="m", **points, **metadata,
            ))

    def patch(owner, name, make_wrapper):
        key = (id(owner), name)
        if owner is None or key in patched:
            return
        original = getattr(owner, name, None)
        if not callable(original):
            return
        own = vars(owner).get(name, _MISSING) if hasattr(owner, "__dict__") else _MISSING
        wrapper = make_wrapper(original)
        setattr(owner, name, wrapper)
        patched.add(key)
        patches.append((owner, name, own, wrapper))

    def forward_wrapper(original):
        @functools.wraps(original)
        def forward(*args, **kwargs):
            if active is not None:
                navigation = observe(_tfv6_navigation, kwargs.get("data", args[0] if args else None))
                if navigation is not None:
                    active["navigation"] = navigation
            result = original(*args, **kwargs)
            def capture():
                prediction("tfv6.pred_route", getattr(result, "pred_route", None))
                prediction("tfv6.pred_future_waypoints", getattr(result, "pred_future_waypoints", None))
                boxes = getattr(result, "pred_bounding_box_vehicle_system", None)
                detections = []
                if isinstance(boxes, (tuple, list)):
                    for box in boxes[:32]:
                        label = getattr(box, "clazz", None)
                        # LEAD's decoder returns plain integer class IDs;
                        # TransfuserBoundingBoxClass.STOP_SIGN has value 3.
                        if getattr(label, "name", "") == "STOP_SIGN" or _number(label) == 3:
                            detections.append({key: _number(getattr(box, key, None))
                                               for key in ("x", "y", "w", "h", "norm")})
                stage(dict(stage="model_control", control=_control(result),
                           target_speed_mps=_scalar(getattr(result, "pred_target_speed_scalar", None)),
                           target_speed_stage="decoded_after_native_brake_gate",
                           target_speed_distribution=_speed_distribution(
                               getattr(result, "pred_target_speed_distribution", None)),
                           brake_threshold=_scalar(getattr(getattr(
                               getattr(agent, "closed_loop_inference", None),
                               "config_open_loop", None), "brake_threshold", None)),
                           predicted_box_count=len(boxes) if isinstance(boxes, (tuple, list)) else None,
                           predicted_stop_boxes=detections))
            if active is not None:
                observe(capture)
            return result
        return forward

    def processor_wrapper(processor, label):
        def make(original):
            @functools.wraps(original)
            def adjust(*args, **kwargs):
                before = observe(_processor_state, processor) if active is not None else None
                result = original(*args, **kwargs)
                def capture():
                    inputs = {name: _scalar(args[index] if len(args) > index else kwargs.get(name))
                              for index, name in enumerate(("ego_speed", "current_throttle", "current_brake"))}
                    stage(dict(stage=label, inputs=inputs,
                               output=dict(throttle=_number(result[0]), brake=_number(result[1])),
                               before=before, after=_processor_state(processor)))
                if active is not None:
                    observe(capture)
                return result
            return adjust
        return make

    def pid_wrapper(original):
        @functools.wraps(original)
        def control_pid(*args, **kwargs):
            def before():
                if family == "minddrive":
                    path = args[0] if args else kwargs.get("path_waypoint")
                    speed = args[1] if len(args) > 1 else kwargs.get("speed_waypoint")
                    prediction("minddrive.path_waypoint", path, frame="model_reference",
                               axes=("right", "forward"), origin="native MindDrive planner reference; not actor origin")
                    prediction("minddrive.speed_waypoint", speed, frame="model_reference",
                               axes=("right", "forward"), origin="native MindDrive planner reference; not actor origin")
                elif family == "lmdrive":
                    # The native controller negates waypoint Y in its NumPy view.
                    # Snapshot the model output first, including for CPU tensors.
                    prediction("lmdrive.waypoints", args[0] if args else kwargs.get("waypoints"),
                               frame="model_reference", axes=("right", "backward"))
                    instruction = getattr(agent, "curr_instruction", None)
                    if isinstance(instruction, str):
                        active.setdefault("navigation", {})["instruction_input"] = instruction[:512]
                else:
                    prediction("simlingo.route_waypoints", args[0] if args else kwargs.get("route_waypoints"))
                    prediction("simlingo.speed_waypoints", args[2] if len(args) > 2 else kwargs.get("speed_waypoints"))
            if active is not None:
                observe(before)
            result = original(*args, **kwargs)
            def after():
                record = dict(stage="native_pid", output=dict(
                    steer=_number(result[0]), throttle=_number(result[1]), brake=_number(result[2])))
                if len(result) > 3 and isinstance(result[3], Mapping):
                    metadata = result[3]
                    record["target_speed_mps"] = _scalar(metadata.get("desired_speed"))
                    record["native_angles"] = {key: _scalar(metadata.get(key)) for key in (
                        "angle", "angle_target", "angle_final", "angle_last",
                    )}
                    if family in ("minddrive", "lmdrive"):
                        record["aim_axes"] = ["right", "forward"]
                        record["native_angle_units"] = "signed degrees / 90"
                        record["input_speed_mps"] = _scalar(metadata.get("speed"))
                        record["clipped_speed_error_mps"] = _scalar(metadata.get("delta"))
                        owner = agent if family == "lmdrive" else agent.pidcontroller
                        terms = observe(_turn_terms, getattr(owner, "turn_controller", None))
                        if terms is not None:
                            record["steer_terms_before_clip"] = terms
                    if family == "lmdrive":
                        record["raw_target_speed_mps"] = _scalar(metadata.get("raw_desired_speed"))
                        for name in ("controller_mode", "speed_boost_applied"):
                            if isinstance(metadata.get(name), (str, bool)):
                                record[name] = metadata[name]
                    for name in ("aim", "target"):
                        point = metadata.get(name)
                        if point is not None:
                            record[name + "_native"] = [_scalar(point[index]) for index in (0, 1)]
                stage(record)
            if active is not None:
                observe(after)
            return result
        return control_pid

    def capture_minddrive_routes():
        nonlocal route_snapshot_captured
        if active is None or route_snapshot_captured:
            return
        dense = getattr(agent, "dense_global_plan_world_coord", None)
        sparse = getattr(agent, "_global_plan_world_coord", None)
        if not dense and not sparse:
            return  # Retry if a custom host initializes its route later.
        active["route_plan_snapshot"] = dict(
            capture_phase="before_native_tick", source="cached native agent plans; no simulator RPC",
            frame="CARLA world", position_units="m", command_encoding="CARLA RoadOption value",
            dense=_world_route(dense, _MAX_DENSE_ROUTE_POINTS),
            downsampled=_world_route(sparse, _MAX_SPARSE_ROUTE_POINTS))
        route_snapshot_captured = True

    def tick_wrapper(original):
        @functools.wraps(original)
        def tick(*args, **kwargs):
            if active is not None and family == "minddrive":
                observe(capture_minddrive_routes)
            result = original(*args, **kwargs)

            def capture():
                if not isinstance(result, Mapping):
                    return
                if family == "lmdrive":
                    command = result.get("next_command")
                    active["navigation"] = dict(
                        source="native_tick_return", command_encoding="CARLA RoadOption value",
                        command_next=_number(getattr(command, "value", command)),
                        target_point_native=_xy(result.get("target_point")),
                        target_axes=["right", "backward"], target_units="m")
                    return
                navigation = dict(
                    schema="minddrive_navigation_v2",
                    source="native_tick_return", command_encoding="CARLA RoadOption value",
                    command_curr=_number(getattr(result.get("command_curr"), "value", result.get("command_curr"))),
                    command_near=_number(getattr(result.get("command_near"), "value", result.get("command_near"))),
                    command_near_status="captured_from_native_tick",
                    gps_lat_lon=_xy(result.get("gps")),
                    gps_status="native sign-corrected GNSS; no lever-arm correction",
                    position_native_xy_m=_xy(result.get("pos")),
                    position_frame="native_gnss_planner",
                    position_frame_note="Origin may differ from CARLA world; verify map alignment before projection",
                    compass_rad=_number(result.get("compass")),
                    command_near_native_xy_m=_xy(result.get("command_near_xy")))
                planner = getattr(agent, "_route_planner", None)
                route = getattr(planner, "route", None)
                if route is not None:
                    navigation["planner_after_tick"] = dict(
                        frame="native_gnss_planner",
                        phase="after native run_step advancement", remaining_nodes=len(route),
                        min_distance_m=_number(getattr(planner, "min_distance", None)),
                        max_distance_m=_number(getattr(planner, "max_distance", None)),
                        nodes=[dict(index=index, native_xy_m=_xy(node[0]),
                                    command=_number(getattr(node[1], "value", node[1])))
                               for index, node in enumerate(islice(route, 2))])
                active["navigation"] = navigation

            if active is not None:
                observe(capture)
            return result
        return tick

    def ensure_hooks():
        if family == "tfv6":
            patch(getattr(agent, "closed_loop_inference", None), "forward", forward_wrapper)
            for attribute, label in (("force_move_post_processor", "creep"),
                                     ("stop_sign_post_processor", "stop_sign")):
                processor = getattr(agent, attribute, None)
                patch(processor, "adjust", processor_wrapper(processor, label))
        elif family == "minddrive":
            patch(agent, "tick", tick_wrapper)
            patch(getattr(agent, "pidcontroller", None), "control_pid", pid_wrapper)
        elif family == "lmdrive":
            patch(agent, "tick", tick_wrapper)
            patch(agent, "control_pid", pid_wrapper)
        elif family == "simlingo":
            patch(agent, "control_pid", pid_wrapper)

    def finish_record(control, error):
        nonlocal last_lmdrive_request
        active["requested_control"] = _control(control) if control is not None else None
        active["agent_step"] = _number(getattr(agent, "step", None))
        contract = getattr(pcla, "_pcla_input_contract", {})
        active["carla_frame"] = _number(contract.get("last_carla_frame")) if isinstance(contract, Mapping) else None
        if family == "lmdrive":
            # Native tick advances navigation even when run_step returns the
            # previous control. Confirm reuse by identity, never by step parity.
            fresh = any(item.get("stage") == "native_pid" for item in active["stages"])
            reused = (not fresh and last_lmdrive_request is not None
                      and control is last_lmdrive_request[0])
            if not reused:
                last_lmdrive_request = ((control, active["carla_frame"])
                                        if fresh and control is not None else None)
            active["reused_previous_control"] = reused
            active["control_prediction_frame"] = last_lmdrive_request[1] if last_lmdrive_request else None
        if family == "minddrive" and isinstance(contract, Mapping):
            pose_audit = contract.get("minddrive_pose")
            if isinstance(pose_audit, Mapping):
                pose_record = dict(mode=pose_audit.get("mode"), status=pose_audit.get("status"),
                                   observation_current=False,
                                   corrected_calls=_number(pose_audit.get("corrected_calls")),
                                   failed_calls=_number(pose_audit.get("failed_calls")))
                observation = pose_audit.get("last_observation")
                tick_current = active.get("navigation", {}).get("source") == "native_tick_return"
                if (tick_current and isinstance(observation, Mapping)
                        and active["agent_step"] is not None
                        and observation.get("agent_step") == active["agent_step"]
                        and pose_audit.get("status") == "corrected"):
                    pose_record["observation_current"] = True
                    pose_record["agent_step"] = active["agent_step"]
                    for key in ("native_lidar_translation", "corrected_lidar_translation", "world_correction_xyz_m"):
                        value = observation.get(key)
                        pose_record[key] = ([_number(item) for item in value]
                                            if isinstance(value, (list, tuple)) and len(value) == 3 else None)
                # Persist each fresh correction with the policy trace, including
                # errors later in inference. A hard kill can lose final metadata.
                active["model_pose"] = pose_record
        if family in ("impromptu", "alpamayo2"):
            prediction(f"{family}.world_trajectory", getattr(agent, "_trajectory", None),
                       frame="carla_world", axes=("x", "y"),
                       prediction_time_s=_number(getattr(agent, "_prediction_time", None)))
        if family == "alpamayo2" and error is None:
            observe(capture_alpamayo)
        if family == "simlingo":
            active["recovery"] = {key: _number(getattr(agent, key, None))
                                  for key in ("stuck_detector", "force_move")}
        if (family == "minddrive" and error is None
                and any(item.get("stage") == "native_pid" for item in active["stages"])):
            # Native run_step adds navigation metadata only after PID returns.
            # A skipped action must not repeat its last command as fresh input.
            metadata = getattr(agent, "pid_metadata", None)
            if isinstance(metadata, Mapping):
                navigation = active.get("navigation")
                if navigation is None:
                    navigation = dict(command_encoding="CARLA RoadOption value",
                                      command_curr=_scalar(metadata.get("command")),
                                      command_near=_scalar(metadata.get("command_near")),
                                      command_near_status=("captured" if "command_near" in metadata
                                                           else "unavailable_in_native_pid_metadata"))
                else:
                    navigation["pid_metadata_command_curr"] = _scalar(metadata.get("command"))
                point = metadata.get("command_near_xy")
                if isinstance(point, (tuple, list)) and len(point) >= 2:
                    navigation["command_near_xy_native"] = [_scalar(point[index]) for index in (0, 1)]
                    navigation["command_near_xy_frame"] = "delta in native GNSS/planner frame"
                    navigation["command_near_xy_axes"] = ["native planner dx", "negative native planner dy"]
                    navigation["command_near_xy_units"] = "m"
                active["navigation"] = navigation
        active["prediction_status"] = "captured" if active["predictions"] else "unavailable_this_action"
        if error is not None:
            active["policy_error"] = dict(type=type(error).__name__, message=str(error)[:240])

    @functools.wraps(original_action)
    def get_action(*args, **kwargs):
        nonlocal active, action_index
        action_index += 1
        active = dict(type="policy", selector=selector, family=family,
                      action_index=action_index, carla_frame=None, requested_control=None,
                      prediction_status="unavailable_this_action",
                      predictions=[], stages=[], diagnostic_errors=[])
        observe(ensure_hooks)
        control = None
        error = None
        action_started = perf_counter()
        try:
            control = original_action(*args, **kwargs)
            return control
        except BaseException as exc:
            error = exc
            raise
        finally:
            active["native_action_wall_time_s"] = max(0.0, perf_counter() - action_started)
            observe(finish_record, control, error)
            # Recording cannot replace a native policy exception or action.
            try:
                emit(active)
            except Exception:
                pass
            active = None

    patch(pcla, "get_action", lambda original: get_action)

    def restore():
        nonlocal restored
        if restored:
            return
        restored = True
        for owner, name, own, wrapper in reversed(patches):
            if getattr(owner, name, None) is wrapper:
                if own is _MISSING:
                    delattr(owner, name)
                else:
                    setattr(owner, name, own)

    return restore
