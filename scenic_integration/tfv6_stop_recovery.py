"""Default-off, bounded native TFv6 creep after a verified completed stop.

This is a modified controller, not a neural-model improvement. It can release
the learned brake for one bounded attempt. The optional bounded_departure mode
adds provisional hill-start travel bounds, rear clearance and a stable model
handoff. Fresh post-attack raw LiDAR
adds a private obstacle gate because the native AND ego-removal mask discards
frontal points. Model inputs, native emergency checks and downstream stop
processing remain unchanged. This is not general intersection gap acceptance.
"""
from __future__ import annotations

import __future__
import ast
import functools
import hashlib
import inspect
import json
import math
import os
import textwrap
from types import CodeType

from .tfv6_stop_completion import _number, _restore_member, _MISSING, _STATIONARY_MPS


MODE_ENV = "METSR_TFV6_STOP_RECOVERY"
MODES = ("native", "bounded_creep", "bounded_departure")
_MARKER = "_metsr_stop_recovery_restore"
_DURATION = 20
_NEARBY_M = 20.
_MAX_SPEED_MPS = 1.
_DEPARTURE_DURATION = 40
_LAUNCH_ROLLBACK_SECONDS = .8
_LAUNCH_REVERSE_MPS = .08
_BACKWARD_TRAVEL_M = .03
_FORWARD_TRAVEL_M = .75
_CLEARANCE_M = 2.5
_SIDE_MARGIN_M = .25
_PHYSICAL_HEIGHT_M = (.2, 2.)
_HANDOFF_FRAMES = 3
_HANDOFF_MIN_TARGET_MPS = .5
_HANDOFF_MAX_BRAKE = .1
# Audited against PCLA upstream e353596a (2026-11-25). The TFv6 run_step
# change only supplies a town label when no CARLA world exists; model/control
# and emergency-processing order are unchanged.
_HASHES = {
    "force_adjust": "e8327b31bcff06eb818618eb0a80468988317b2c1d5b128a6d16b054636ad708",
    "run_step": "16b6be9912a51175d9a5645d923279bbcdccedc42adcc552aadf57d429b67383",
    "tick": "2bce513210fd1571a837249e4b7255384523bf943ada123708930382b0ce57b1",
    "base_tick": "4dae67a2fb41fa38e93c38535c5b431dbeae01de558b3b55c71326374224304e",
    "lidar_transform": "32856ff426f20677774d6e885085f10e2065385caecd6d556977459a41daac95",
    "rotation": "1ba0ddffcf82e7adaaabc93c47dac249c3d8f743492fb911d59058169b86f3c7",
}


def _ast_data(node):
    if isinstance(node, ast.AST):
        return [type(node).__name__, [(name, _ast_data(value)) for name, value in ast.iter_fields(node)
                                      if not (name == "type_params" and not value)]]
    if isinstance(node, list):
        return [_ast_data(value) for value in node]
    return ["ellipsis"] if node is Ellipsis else node


def _signature(code):
    return (code.co_code, tuple(_signature(value) if isinstance(value, CodeType) else value
                               for value in code.co_consts), code.co_names, code.co_varnames,
            code.co_argcount, code.co_posonlyargcount, code.co_kwonlyargcount, code.co_flags,
            code.co_freevars, code.co_cellvars, getattr(code, "co_exceptiontable", b""))


def _validate_source(method, key):
    function = inspect.unwrap(getattr(method, "__func__", method))
    try:
        module = ast.parse(textwrap.dedent(inspect.getsource(function)))
        node = module.body[0]
        digest = hashlib.sha256(json.dumps(_ast_data(node), separators=(",", ":"),
                                           ensure_ascii=True).encode()).hexdigest()
        if digest != _HASHES[key] or function.__code__.co_freevars not in ((), ("__class__",)):
            raise ValueError("source changed")
        qualification = function.__qualname__.split(".")
        if len(qualification) == 2 and qualification[0].isidentifier():
            # Preserve the original class context for every native method.
            # Python 3.10 embeds qualified comprehension names in co_consts;
            # zero-argument super() and private names also depend on this scope.
            wrapper = ast.parse(f"class {qualification[0]}:\n    pass\n")
            wrapper.body[0].body = [node]
            module = ast.fix_missing_locations(wrapper)
        elif len(qualification) != 1 or function.__code__.co_freevars:
            raise ValueError("unsupported native qualification")
        flags = sum(getattr(__future__, name).compiler_flag for name in __future__.all_feature_names)
        compiled = compile(module, function.__code__.co_filename, "exec", dont_inherit=True,
                           flags=function.__code__.co_flags & flags)
        codes = [compiled]
        while codes:
            candidate = codes.pop()
            if candidate.co_name == function.__name__:
                code = candidate
                break
            codes.extend(value for value in candidate.co_consts if isinstance(value, CodeType))
        else:
            raise ValueError("native function absent")
        if _signature(code) != _signature(function.__code__):
            raise ValueError("live bytecode changed")
    except Exception as exc:
        raise RuntimeError(f"Unsupported TFv6 bounded recovery {key}: native source/bytecode differs; "
                           "use native recovery until this version is audited") from exc
    return function


def _validate_native_contract(agent, processor):
    _validate_source(processor.adjust, "force_adjust")
    _validate_source(agent.run_step, "run_step")
    tick = _validate_source(agent.tick, "tick")
    base = tick.__globals__.get("BaseAgent")
    base_tick = _validate_source(getattr(base, "tick", None), "base_tick")
    utility = base_tick.__globals__.get("common_utils")
    transform = getattr(utility, "lidar_to_ego_coordinate", None)
    _validate_source(transform, "lidar_transform")
    _validate_source(getattr(utility, "euler_deg_to_mat", None), "rotation")
    return {"lidar_transform": transform, "source_hashes": dict(_HASHES)}


def _frame(value):
    number = _number(value)
    return int(number) if number is not None and number >= 0 and number.is_integer() else None


def _scalar(value):
    try:
        if hasattr(value, "item"):
            value = value.item()
        return _number(value)
    except (ValueError, TypeError, RuntimeError):
        return None


def install_tfv6_stop_recovery(pcla, contract, *, mode=None):
    """Install after bumper completion; return an idempotent instance restorer.

    An attempt is consumed on the frame immediately following each completion,
    including refused attempts. Clock discontinuities, unavailable observations,
    hazards or >1m/s speed terminate owned recovery. bounded_creep hands back at
    the first positive target; bounded_departure passes positive frames through
    unchanged and hands back after three consecutive targets >=0.5m/s. Its
    fixed time/travel budgets never reset. No retry occurs at that stop; the
    original 1100-frame stuck rule is retained.
    """
    if str(contract.get("selector", "")).split("_", 1)[0] != "tfv6":
        return lambda: None
    selected = os.environ.get(MODE_ENV, "native") if mode is None else mode
    if selected not in MODES:
        raise ValueError(f"{MODE_ENV} must be one of {MODES}; got {selected!r}")
    departure = selected == "bounded_departure"
    duration = _DEPARTURE_DURATION if departure else _DURATION
    agent = getattr(pcla, "agent_instance", None)
    processor = getattr(agent, "force_move_post_processor", None)
    original_adjust = getattr(processor, "adjust", None)
    if callable(getattr(original_adjust, "__dict__", {}).get(_MARKER)):
        raise RuntimeError("TFv6 bounded recovery adapter is already installed")
    audit = {"schema": "tfv6_stop_recovery_v1", "mode": selected, "status": "native",
             "modified_controller": selected != "native", "releases_model_brake": selected != "native",
             "changes_model_inputs": False, "general_stuck_threshold_frames": 1100,
             "attempted_stops": 0, "started_recoveries": 0, "last_reason": None,
             "last_attempt": None, "owned_recovery": False, "observation_errors": 0}
    if selected == "native":
        contract["stop_recovery"] = audit
        return lambda: None
    completion = contract.get("stop_completion", {})
    if (completion.get("mode") != "bumper_completion" or not completion.get("active")
            or _number(contract.get("fixed_delta_seconds")) != .05):
        raise RuntimeError("TFv6 bounded recovery requires active bumper_completion and a verified 0.05s clock")
    alignment = contract.get("sensor_alignment", {})
    modes = alignment.get("sensor_modes", {})
    if (alignment.get("mode") != "frame_aligned" or alignment.get("status") not in ("installed", "aligned")
            or alignment.get("restored") or not isinstance(modes, dict) or not modes
            or any(not isinstance(profile, dict) or profile.get("mode") != "exact_frame"
                   or profile.get("max_age_frames") != 0 for profile in modes.values())):
        raise RuntimeError("TFv6 bounded recovery requires an active frame_aligned collector "
                           "with exact-frame TFv6 sensors")
    required_sensors = frozenset(modes)
    if departure and not {"speed", "lidar1", "lidar2"}.issubset(required_sensors):
        raise RuntimeError("TFv6 bounded departure requires aligned speed and paired LiDAR sensors")
    inference = getattr(agent, "closed_loop_inference", None)
    original_forward = getattr(inference, "forward", None)
    original_tick = getattr(agent, "tick", None)
    training = getattr(agent, "training_config", None)
    expert = getattr(agent, "config_expert", None)
    config = getattr(processor, "config", None)
    settings = getattr(processor, "config_test_time", None)
    if (not all(callable(fn) for fn in (original_adjust, original_tick, original_forward))
            or not getattr(settings, "sensor_agent_creeping", False)
            or getattr(settings, "sensor_agent_stuck_threshold", None) != 1100
            or getattr(settings, "sensor_agent_stuck_move_duration", None) != _DURATION
            or getattr(settings, "sensor_agent_stuck_throttle", None) != .4
            or not getattr(training, "detect_boxes", False)
            or not getattr(training, "carla_leaderboard_mode", False)
            or getattr(settings, "throttle_modality", None) != "target_speed"
            or getattr(settings, "brake_modality", None) != "target_speed"
            or not getattr(training, "use_two_lidars", False)
            or not getattr(expert, "use_two_lidars", False)):
        raise RuntimeError("Unsupported TFv6 bounded recovery configuration: requires native 1100/20/.4 creep, "
                           "target-speed controls, enabled detections and paired LiDAR")
    import numpy as np
    poses = {}
    try:
        for name in ("lidar_rot_1", "lidar_rot_2", "lidar_pos_1", "lidar_pos_2"):
            trained = np.asarray(getattr(training, name), dtype=float)
            actual = np.asarray(getattr(expert, name), dtype=float)
            if trained.shape != (3,) or not np.isfinite(trained).all() or not np.array_equal(trained, actual):
                raise ValueError(f"inconsistent {name}")
            poses[name] = actual.tolist()
        first, second = poses["lidar_rot_1"], poses["lidar_rot_2"]
        if first[:2] != [0., 0.] or second[:2] != [0., 0.] or not math.isclose((first[2] - second[2]) % 360, 180):
            raise ValueError("paired LiDAR must cover opposite half scans")
        extents = [_number(getattr(config, "ego_extent_" + axis, None)) for axis in ("x", "y")]
        if any(value is None or value <= 0 for value in extents):
            raise ValueError("invalid extents")
        if any(_number(getattr(expert, "ego_extent_" + axis, None)) != value for axis, value in zip(("x", "y"), extents)):
            raise ValueError("inconsistent expert extents")
        bounds = {axis: [_number(getattr(config, f"safety_box_{axis}_{edge}", None))
                         for edge in ("min", "max")] for axis in ("x", "y", "z")}
        if any(lo is None or hi is None or lo >= hi for lo, hi in bounds.values()):
            raise ValueError("invalid safety box")
    except (ValueError, TypeError, AttributeError) as exc:
        raise RuntimeError(f"Unsupported TFv6 bounded recovery sensor geometry: {exc}") from exc
    native = _validate_native_contract(agent, processor)
    transform = native["lidar_transform"]
    original_cleanup = getattr(pcla, "cleanup", None)
    own_adjust = vars(processor).get("adjust", _MISSING)
    own_tick = vars(agent).get("tick", _MISSING)
    own_forward = vars(inference).get("forward", _MISSING)
    own_cleanup = vars(pcla).get("cleanup", _MISSING)
    audit.update(status="installed", active=True, duration_frames=duration, duration_s=duration * .05,
                 nearby_hazard_radius_m=_NEARBY_M, max_recovery_speed_mps=_MAX_SPEED_MPS,
                 reverse_tolerance_mps=_STATIONARY_MPS, stationary_start_speed_mps=_STATIONARY_MPS,
                 source_hashes=native["source_hashes"], safety_box=bounds,
                 lidar_poses=poses, ego_extents_m=extents,
                 supplemental_raw_lidar_gate=True, native_lidar_filter_issue="AND removes frontal corridor",
                 limitation="Frontal obstacle screening is not intersection gap acceptance")
    if departure:
        audit.update(schema="tfv6_stop_recovery_v2", provisional_bounds=True,
                     launch_reverse_limit_mps=_LAUNCH_REVERSE_MPS,
                     launch_rollback_window_s=_LAUNCH_ROLLBACK_SECONDS,
                     cumulative_backward_limit_m=_BACKWARD_TRAVEL_M,
                     cumulative_forward_limit_m=_FORWARD_TRAVEL_M,
                     model_handoff_frames=_HANDOFF_FRAMES,
                     model_handoff_min_target_mps=_HANDOFF_MIN_TARGET_MPS,
                     model_handoff_max_native_brake=_HANDOFF_MAX_BRAKE,
                     model_handoff_probability_condition="p_zero <= current verified native brake_threshold",
                     model_handoff_at_deadline="Exact deadline frame only; all current safety/motion gates and third qualified native frame required; no extra creep",
                     departure_clearance_m=_CLEARANCE_M, side_margin_m=_SIDE_MARGIN_M,
                     departure_height_m=list(_PHYSICAL_HEIGHT_M),
                     departure_cloud_frame="physical ego; native half-mount z offset undone privately",
                     motion_measurement="sum(max endpoint signed speed, 0) * verified dt; conservative sampled travel, not measured pose",
                     limitation="Provisional stationary-stop assistance; LiDAR screening is not intersection gap acceptance")
    active = True
    generation = 0
    raw = prediction = None
    last_adjust_frame = None
    seen_completion = _frame(completion.get("completed_stops")) or 0
    owned = False
    deadline = None
    motion = None
    positive_frames = 0

    def end(reason, frame=None):
        nonlocal owned
        if owned:
            processor.force_move = 0
            owned = False
            audit["owned_recovery"] = False
            audit["last_attempt"].update(end_frame=frame, reason=reason)
            if motion is not None:
                audit["last_attempt"]["motion"] = dict(motion)
            audit["last_attempt"]["end_observation"] = {
                "target_speed": (prediction or {}).get("target_speed"),
                "p_zero": (prediction or {}).get("p_zero"),
                "raw_status": (raw or {}).get("status"),
                "raw_safety_hits": (raw or {}).get("safety_hits"),
                "departure_front_hits": (raw or {}).get("departure_front_hits"),
                "departure_rear_hits": (raw or {}).get("departure_rear_hits"),
            }
            if departure and "last_handoff_qualification" in audit:
                audit["last_attempt"]["handoff_qualification"] = dict(audit["last_handoff_qualification"])
        audit["last_reason"] = reason

    def capture_raw(input_data):
        frame = _frame(contract.get("last_carla_frame"))
        record = {"last_frame": frame, "generation": generation, "status": "missing",
                  "point_count": 0, "safety_hits": None, "tick_ok": False}
        if frame is None:
            record["status"] = "missing_frame"
            return record
        clouds, physical_clouds = [], []
        if departure:
            speed_sample = input_data.get("speed")
            if (not isinstance(speed_sample, (tuple, list)) or len(speed_sample) != 2
                    or _frame(speed_sample[0]) != frame or not isinstance(speed_sample[1], dict)):
                record["status"] = "missing_current_speed"
                return record
            record["signed_speed_mps"] = _scalar(speed_sample[1].get("speed"))
            if record["signed_speed_mps"] is None:
                record["status"] = "invalid_current_speed"
                return record
        for index in (1, 2):
            sample = input_data.get(f"lidar{index}")
            if not isinstance(sample, (tuple, list)) or len(sample) != 2:
                record["status"] = "missing_raw_scan"
                return record
            if _frame(sample[0]) != frame:
                record["status"] = "stale_raw_scan"
                return record
            points = np.asarray(sample[1])
            if (points.ndim != 2 or points.shape[1] < 3 or points.shape[0] == 0
                    or points.dtype.kind not in "fiu" or not np.isfinite(points).all()):
                record["status"] = "invalid_raw_scan"
                return record
            cloud = transform(poses[f"lidar_rot_{index}"], poses[f"lidar_pos_{index}"],
                              (frame, points.copy()))
            if cloud.ndim != 2 or cloud.shape[1] != 3 or not np.isfinite(cloud).all():
                record["status"] = "invalid_transform"
                return record
            clouds.append(cloud)
            if departure:
                physical = cloud.copy()
                physical[:, 2] += poses[f"lidar_pos_{index}"][2] / 2
                physical_clouds.append(physical)
        combined = np.concatenate(clouds)
        # Private supplemental gate only: never mutate input_data or lidar_queue.
        exterior = combined[(np.abs(combined[:, 0]) > extents[0]) | (np.abs(combined[:, 1]) > extents[1])]
        record.update(point_count=len(combined), exterior_point_count=len(exterior))
        if len(exterior) == 0:
            record["status"] = "no_exterior_returns"
            return record
        inside = np.ones(len(exterior), dtype=bool)
        for index, axis in enumerate(("x", "y", "z")):
            inside &= (exterior[:, index] > bounds[axis][0]) & (exterior[:, index] < bounds[axis][1])
        record.update(status="valid", point_count=len(combined), safety_hits=int(inside.sum()))
        if departure:
            physical = np.concatenate(physical_clouds)
            physical = physical[(np.abs(physical[:, 0]) > extents[0])
                                | (np.abs(physical[:, 1]) > extents[1])]
            x, y, z = physical.T
            rear = x < -extents[0]
            front = x > extents[0]
            envelope = ((np.abs(y) <= extents[1] + _SIDE_MARGIN_M)
                        & (z >= _PHYSICAL_HEIGHT_M[0]) & (z <= _PHYSICAL_HEIGHT_M[1]))
            record.update(departure_rear_return_count=int(rear.sum()),
                          departure_front_return_count=int(front.sum()),
                          departure_rear_hits=int((envelope & rear & (x >= -extents[0] - _CLEARANCE_M)).sum()),
                          departure_front_hits=int((envelope & front & (x <= extents[0] + _CLEARANCE_M)).sum()))
        return record

    @functools.wraps(original_tick)
    def tick(*args, **kwargs):
        nonlocal raw, prediction, generation
        if not active:
            return original_tick(*args, **kwargs)
        generation += 1
        prediction = None
        try:
            raw = capture_raw(args[0] if args else kwargs.get("input_data", {}))
        except Exception as exc:
            raw = {"last_frame": _frame(contract.get("last_carla_frame")), "status": "capture_error",
                   "generation": generation, "tick_ok": False}
            audit["observation_errors"] += 1
            audit["last_observation_error"] = f"{type(exc).__name__}: {exc}"[:300]
        audit["raw_lidar"] = raw
        try:
            result = original_tick(*args, **kwargs)
        except BaseException:
            end("native_tick_failed", _frame(contract.get("last_carla_frame")))
            raise
        raw["tick_ok"] = True
        return result

    @functools.wraps(original_forward)
    def forward(*args, **kwargs):
        nonlocal prediction
        if not active:
            return original_forward(*args, **kwargs)
        prediction = None
        try:
            result = original_forward(*args, **kwargs)
        except BaseException:
            end("native_forward_failed", _frame(contract.get("last_carla_frame")))
            raise
        record = {"last_frame": _frame(contract.get("last_carla_frame")), "generation": generation,
                  "status": "missing", "detection_count": None, "target_speed": None, "p_zero": None}
        try:
            detections = result.pred_bounding_box_vehicle_system
            record["target_speed"] = _scalar(result.pred_target_speed_scalar)
            distribution = result.pred_target_speed_distribution
            if distribution is not None:
                values = distribution.detach().float().cpu().numpy() if hasattr(distribution, "detach") else np.asarray(distribution)
                if (values.ndim != 2 or values.shape[0] != 1 or values.shape[1] < 2
                        or not np.isfinite(values).all() or np.any(values < 0) or np.any(values > 1)
                        or not math.isclose(float(values.sum()), 1., abs_tol=.02)):
                    raise ValueError("unusable target-speed probability distribution")
                record["p_zero"] = _scalar(values[0, 0])
            if isinstance(detections, (list, tuple)):
                hazards = []
                record.update(detection_count=len(detections), signed_extent_count=0,
                              first_signed_extent_box=None)
                for index, box in enumerate(detections):
                    clazz = _number(getattr(box, "clazz", None))
                    x, y = _number(getattr(box, "x", None)), _number(getattr(box, "y", None))
                    width, height = _number(getattr(box, "w", None)), _number(getattr(box, "h", None))
                    invalid = [name for name, value in (("x", x), ("y", y), ("w", width), ("h", height))
                               if value is None]
                    if clazz is None or clazz not in range(8):
                        invalid.append("clazz")
                    scalars = dict(index=index, type=type(box).__name__[:80], clazz=clazz,
                                   x=x, y=y, w=width, h=height)
                    if invalid:
                        record["first_invalid_box"] = dict(scalars, invalid_fields=invalid)
                        raise ValueError("unusable predicted box fields: " + ",".join(invalid))
                    # Native CenterNet's WH regression is unconstrained. NMS
                    # constructs rectangles using +/-w and +/-h, so signed
                    # extents describe the same corners as their magnitudes.
                    # hypot retains a conservative enclosing radius without
                    # modifying or discarding the native prediction.
                    if width < 0 or height < 0:
                        record["signed_extent_count"] += 1
                        if record["first_signed_extent_box"] is None:
                            record["first_signed_extent_box"] = scalars
                    # All nearby light detections veto: these classes carry no color.
                    if clazz != 3 and math.hypot(x, y) - math.hypot(width, height) <= _NEARBY_M:
                        hazards.append(int(clazz))
                record.update(status="valid", detection_count=len(detections),
                              nearby_classes=sorted(set(hazards)), nearby_detection_count=len(hazards))
        except Exception as exc:
            record["status"] = "invalid_prediction"
            audit["observation_errors"] += 1
            audit["last_observation_error"] = f"{type(exc).__name__}: {exc}"[:300]
        prediction = record
        audit["fresh_prediction"] = record
        return result

    def gate(frame, speed, throttle, brake):
        nonlocal motion
        if not completion.get("active") or not completion.get("completion_latched"):
            return "completion_inactive"
        current_alignment = contract.get("sensor_alignment", {})
        delivered = current_alignment.get("last_delivered_frames", {})
        if (frame is None or current_alignment is not alignment
                or alignment.get("mode") != "frame_aligned" or alignment.get("status") != "aligned"
                or alignment.get("restored") or _frame(alignment.get("last_requested_frame")) != frame
                or not isinstance(delivered, dict) or frozenset(delivered) != required_sensors
                or any(_frame(value) != frame for value in delivered.values())):
            return "sensor_batch_not_aligned"
        if (raw is None or raw.get("last_frame") != frame or not raw.get("tick_ok")
                or raw.get("generation") != generation or raw.get("status") != "valid"):
            return "raw_lidar_unavailable"
        if raw["safety_hits"]:
            return "raw_lidar_obstacle"
        if departure:
            if not raw.get("departure_rear_return_count") or not raw.get("departure_front_return_count"):
                return "departure_scan_coverage_unavailable"
            if raw["departure_rear_hits"]:
                return "rear_lidar_obstacle"
            if raw["departure_front_hits"]:
                return "departure_front_obstacle"
        if (prediction is None or prediction["last_frame"] != frame or prediction["generation"] != generation
                or prediction["status"] != "valid"):
            return "prediction_unavailable"
        if prediction["nearby_classes"]:
            return "nearby_detection"
        if not getattr(training, "detect_boxes", False) or not getattr(training, "carla_leaderboard_mode", False):
            return "detector_disabled"
        target, probability = prediction["target_speed"], prediction["p_zero"]
        if target is None or target < 0 or probability is None or not 0 <= probability <= 1:
            return "invalid_model_stop"
        if target > 0 and not (departure and owned):
            return "model_recovered"
        threshold = _number(getattr(settings, "brake_threshold", None))
        if threshold is None or (probability <= threshold and not (departure and owned)):
            return "model_stop_unconfirmed"
        speed, throttle, brake = _scalar(speed), _scalar(throttle), _scalar(brake)
        if speed is None:
            return "invalid_speed"
        if departure and not math.isclose(raw["signed_speed_mps"], speed, rel_tol=0, abs_tol=1e-6):
            return "speed_observation_mismatch"
        reverse_limit = _STATIONARY_MPS
        if departure and owned:
            if motion is None or frame != motion["last_frame"] + 1:
                return "motion_discontinuity"
            previous_speed = motion["last_speed_mps"]
            motion.update(last_frame=frame, last_speed_mps=speed,
                          elapsed_s=(frame - motion["start_frame"]) * .05,
                          cumulative_backward_m=motion["cumulative_backward_m"] + max(0., -previous_speed, -speed) * .05,
                          cumulative_forward_m=motion["cumulative_forward_m"] + max(0., previous_speed, speed) * .05)
            audit["motion"] = dict(motion)
            # The allowance ends after the launch window, or as soon as forward
            # movement is established. It is never reset by model oscillation.
            if not motion["forward_motion_seen"] and motion["elapsed_s"] < _LAUNCH_ROLLBACK_SECONDS:
                reverse_limit = _LAUNCH_REVERSE_MPS
            if speed > .1:
                motion["forward_motion_seen"] = True
            audit["motion"] = dict(motion)
            if motion["cumulative_backward_m"] + max(0., -speed) * .05 > _BACKWARD_TRAVEL_M:
                return "rollback_distance_limit"
            if motion["cumulative_forward_m"] + max(0., speed) * .05 > _FORWARD_TRAVEL_M:
                return "forward_distance_limit"
        if speed < -reverse_limit:
            return "reverse_motion"
        if speed > _MAX_SPEED_MPS:
            return "speed_limit"
        if throttle is None or brake is None or not 0 <= throttle <= 1 or not 0 <= brake <= 1:
            return "invalid_model_control"
        if (throttle > .05 or brake < .9) and not (departure and owned):
            return "model_control_recovered"
        try:
            cloud = np.asarray(processor.lidar_buffer[-1])
            if cloud.ndim != 2 or cloud.shape[1] < 3 or not np.isfinite(cloud).all():
                return "native_lidar_unavailable"
        except Exception:
            return "native_lidar_unavailable"
        return None

    def alignment_snapshot(frame):
        state = contract.get("sensor_alignment", {})
        delivered = state.get("last_delivered_frames", {})
        return {"mode": state.get("mode"), "status": state.get("status"),
                "last_requested_frame": _frame(state.get("last_requested_frame")),
                "current_frame": frame, "restored": bool(state.get("restored", False)),
                "delivered_sensor_count": len(delivered) if isinstance(delivered, dict) else None,
                "current_frame_sensor_count": sum(_frame(value) == frame for value in delivered.values())
                if isinstance(delivered, dict) else None}

    @functools.wraps(original_adjust)
    def adjust(*args, **kwargs):
        nonlocal owned, deadline, seen_completion, last_adjust_frame, motion, positive_frames
        if not active:
            return original_adjust(*args, **kwargs)
        frame = _frame(contract.get("last_carla_frame"))
        contiguous = frame is not None and last_adjust_frame is not None and frame == last_adjust_frame + 1
        speed = args[0] if args else kwargs.get("ego_speed")
        throttle = args[1] if len(args) > 1 else kwargs.get("current_throttle")
        brake = args[2] if len(args) > 2 else kwargs.get("current_brake")
        count = _frame(completion.get("completed_stops")) or 0
        new_completion = count > seen_completion
        abort_brake = False
        # At the exact departure deadline, a third qualified native decision
        # may relinquish assistance after all current gates below. It cannot
        # extend assistance; late or discontinuous frames still stop here.
        at_departure_deadline = owned and departure and contiguous and frame == deadline
        if owned and (not contiguous or (frame >= deadline and not at_departure_deadline)):
            abort_brake = departure
            end("discontinuous_frame" if not contiguous else "deadline", frame)
        reason = None
        if owned or new_completion:
            reason = gate(frame, speed, throttle, brake)
        if owned and reason:
            abort_brake = departure
            end(reason, frame)
        if new_completion:
            seen_completion = count
            audit["attempted_stops"] += 1
            last = completion.get("last_completion") or {}
            attempt = {"completion_id": count, "completion_frame": last.get("carla_frame"),
                       "observed_frame": frame, "start_frame": None, "deadline_frame": None,
                       "end_frame": None, "reason": None, "completion": dict(last),
                       "speed_mps": _scalar(speed), "model_throttle": _scalar(throttle),
                       "model_brake": _scalar(brake), "native_force_move_before": processor.force_move,
                       "native_stuck_detector_before": processor.stuck_detector,
                       "prediction": dict(prediction or {}), "raw_lidar": dict(raw or {}),
                       "alignment": alignment_snapshot(frame)}
            audit["last_attempt"] = attempt
            if not contiguous or frame != (_frame(last.get("carla_frame")) or -2) + 1:
                reason = "not_immediately_after_completion"
            elif (_number(last.get("dwell_s")) or 0) < 1.:
                reason = "insufficient_completed_dwell"
            elif _scalar(speed) is None or abs(_scalar(speed)) > _STATIONARY_MPS:
                reason = reason or "not_stationary_at_start"
            elif _number(processor.force_move) != 0:
                reason = "native_creep_already_active"
            elif (_number(processor.stuck_detector) is None
                  or processor.stuck_detector + duration + 1 >= 1100):
                reason = "general_stuck_threshold_near"
            if reason:
                attempt["reason"] = reason
                audit["last_reason"] = reason
            else:
                owned = True
                deadline = frame + duration
                processor.force_move = duration
                if departure:
                    positive_frames = 0
                    motion = dict(start_frame=frame, last_frame=frame, last_speed_mps=_scalar(speed),
                                  elapsed_s=0., cumulative_backward_m=0., cumulative_forward_m=0.,
                                  forward_motion_seen=False)
                    audit["motion"] = dict(motion)
                audit["owned_recovery"] = True
                audit["started_recoveries"] += 1
                audit["last_reason"] = "started"
                attempt.update(start_frame=frame, deadline_frame=deadline, reason="started")
        last_adjust_frame = frame
        model_passthrough = False
        if owned and departure:
            # Positive/non-stopping model frames retain their exact native
            # controls. Ownership and travel/time budgets persist across them;
            # Three consecutive departure targets with released native brake
            # and a non-stopping native probability gate relinquish it.
            # Native live_002 had five0.40..0.49m/s targets followed by zeros;
            # merely positive does not establish sustained departure intent.
            target = prediction["target_speed"]
            model_passthrough = target > 0 or _scalar(throttle) > .05 or _scalar(brake) < .9
            threshold = _number(settings.brake_threshold)  # Already verified by the current-frame gate.
            qualified = (target >= _HANDOFF_MIN_TARGET_MPS and _scalar(brake) <= _HANDOFF_MAX_BRAKE
                         and prediction["p_zero"] <= threshold)
            positive_frames = positive_frames + 1 if qualified else 0
            audit["last_handoff_qualification"] = dict(
                frame=frame, target_speed_mps=target, native_brake=_scalar(brake),
                p_zero=prediction["p_zero"], brake_threshold=threshold,
                qualified=qualified, consecutive_frames=positive_frames)
            audit["departure_model_frames"] = positive_frames
            if positive_frames >= _HANDOFF_FRAMES:
                end("sustained_model_recovery", frame)
            elif at_departure_deadline:
                abort_brake = True
                end("deadline", frame)
            elif model_passthrough:
                processor.force_move = 0
            else:
                processor.force_move = deadline - frame
            audit["last_phase"] = "native_model" if model_passthrough else "native_creep"
        if owned:
            processor.force_move = min(processor.force_move, deadline - frame)
        try:
            result = original_adjust(*args, **kwargs)
        except BaseException:
            end("native_adjust_failed", frame)
            raise
        if abort_brake:
            audit["last_abort_control"] = {"frame": frame, "throttle": 0., "brake": 1.}
            return 0., 1.
        if owned:
            audit["last_native_output"] = {"frame": frame, "throttle": _scalar(result[0]),
                                           "brake": _scalar(result[1]), "force_move": processor.force_move}
            if not model_passthrough and _scalar(result[1]) is not None and _scalar(result[1]) >= .9:
                end("native_emergency_brake", frame)
            elif not departure and processor.force_move <= 0:
                end("native_interval_ended", frame)
        return result

    def restore():
        nonlocal active
        if not active:
            return
        if owned:
            end("restored", _frame(contract.get("last_carla_frame")))
        audit["restored"] = True
        active = False
        audit["active"] = False
        _restore_member(processor, "adjust", own_adjust, adjust)
        _restore_member(agent, "tick", own_tick, tick)
        _restore_member(inference, "forward", own_forward, forward)
        if callable(original_cleanup):
            _restore_member(pcla, "cleanup", own_cleanup, cleanup)

    def cleanup(*args, **kwargs):
        restore()
        return original_cleanup(*args, **kwargs)

    if callable(original_cleanup):
        cleanup = functools.wraps(original_cleanup)(cleanup)
    setattr(adjust, _MARKER, restore)
    processor.adjust = adjust
    agent.tick = tick
    inference.forward = forward
    if callable(original_cleanup):
        pcla.cleanup = cleanup
    contract["stop_recovery"] = audit
    return restore
