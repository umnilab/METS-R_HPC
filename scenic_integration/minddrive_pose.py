"""Opt-in correction of MindDrive's temporal LiDAR pose origin.

Training uses the recorded physical ``world2lidar`` for ego_pose, independently
of CAN bus position. Native inference instead treats the GPS at x=-1.4 m as the
vehicle origin before multiplying lidar2ego (x=-.39 m). Correct only that planar
lever arm; retain native GPS/CAN bus, route commands, cameras and PID controls.
This is a yaw-only sensor estimate, not full attitude or absolute-height parity.
"""
from __future__ import annotations

import ast
from collections.abc import Mapping
import functools
import inspect
import os
import textwrap
from types import CodeType
import weakref

from .minddrive_projection import (
    _ast_hash, _code_signature, _method_context, _FUTURE_FLAGS,
)


MODE_ENV = "METSR_MINDDRIVE_POSE"
MODES = ("native", "gnss_lidar_origin")
# PCLA 36faec2 adds only a post-control _record_diagnostics call to the
# audited run_step. Keep both exact bodies subject to live-code verification.
_RUN_STEP_AST_HASHES = (
    "9ee84202683a5f1f1df1476f28a68148b3977c2e04b970553bb90f88e1a4c0ca",
    "0bfa96831278a8eb3e70f9189c34213a8079c4656ce94427a9b7a7c8431bc4ee",
)
_MARKER = "_metsr_minddrive_pose_restore"
_MISSING = object()


def _verify_native(method):
    function = inspect.unwrap(getattr(method, "__func__", method))
    if (not inspect.isfunction(function) or function.__closure__
            or function.__name__ != "run_step"):
        raise RuntimeError("Unsupported MindDrive pose: native run_step is not inspectable")
    try:
        module = ast.parse(textwrap.dedent(inspect.getsource(function)))
    except (OSError, TypeError, IndentationError, SyntaxError) as exc:
        raise RuntimeError("Unsupported MindDrive pose: native source is unavailable") from exc
    if len(module.body) != 1 or not isinstance(module.body[0], ast.FunctionDef):
        raise RuntimeError("Unsupported MindDrive pose: unexpected run_step structure")
    module.body[0].decorator_list = []
    digest = _ast_hash(module.body[0])
    if digest not in _RUN_STEP_AST_HASHES:
        raise RuntimeError(f"Unsupported MindDrive pose run_step AST {digest}; use native mode")
    module, _ = _method_context(module, function)
    compiled = compile(module, function.__code__.co_filename, "exec",
                       flags=function.__code__.co_flags & _FUTURE_FLAGS, dont_inherit=True)
    candidates = [compiled]
    while candidates:
        code = candidates.pop()
        if code.co_name == "run_step":
            if _code_signature(code) != _code_signature(function.__code__):
                raise RuntimeError("Unsupported MindDrive pose: live run_step differs from source")
            return digest
        candidates.extend(value for value in code.co_consts if isinstance(value, CodeType))
    raise RuntimeError("Unsupported MindDrive pose: run_step code was not found")


def correct_lidar_pose(results, lidar2ego):
    """Return a shallow input copy with only temporal pose translations changed.

    Validate the exact native relationship first, including all redundant pose
    fields. An already corrected or inconsistent input must never be shifted a
    second time. Arrays handed to the original pipeline are independent copies.
    """
    import numpy as np

    if not isinstance(results, Mapping):
        raise RuntimeError("MindDrive pose requires the native pipeline input mapping")
    expected_lidar = np.array([[0., 1., 0., -.39], [-1., 0., 0., 0.],
                               [0., 0., 1., 1.84], [0., 0., 0., 1.]])

    def array(value, shape, name):
        try:
            data = np.asarray(value, dtype=np.float64)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(f"Invalid MindDrive pose {name}") from exc
        if data.shape != shape or not np.isfinite(data).all():
            raise RuntimeError(f"Invalid MindDrive pose {name}")
        return data

    mount = array(lidar2ego, (4, 4), "lidar2ego")
    supplied_mount = array(results.get("lidar2ego"), (4, 4), "input lidar2ego")
    if not (np.allclose(mount, expected_lidar, rtol=0., atol=1e-8)
            and np.allclose(supplied_mount, mount, rtol=0., atol=1e-8)):
        raise RuntimeError("Unsupported MindDrive pose LiDAR mount")
    bus = array(results.get("can_bus"), (18,), "can_bus")
    yaw = bus[16]
    c, s = np.cos(yaw), np.sin(yaw)
    ego_rotation = np.array([[c, -s, 0.], [s, c, 0.], [0., 0., 1.]])
    native_ego = np.eye(4)
    native_ego[:3, :3] = ego_rotation
    native_ego[:2, 3] = bus[:2]
    expected = native_ego @ mount
    pose = array(results.get("ego_pose"), (4, 4), "ego_pose")
    inverse = array(results.get("ego_pose_inv"), (4, 4), "ego_pose_inv")
    rotation = array(results.get("l2g_r_mat"), (3, 3), "l2g_r_mat")
    translation = array(results.get("l2g_t"), (3,), "l2g_t")
    # Native inverse_matrix_egopose_numpy deliberately stores float32. Compare
    # against that representation, not an unrealistically exact I at Town12's
    # kilometre-scale world coordinates.
    expected_inverse = np.eye(4, dtype=np.float32)
    expected_inverse[:3, :3] = pose[:3, :3].T
    expected_inverse[:3, 3] = -pose[:3, :3].T @ pose[:3, 3]
    if not (np.allclose(pose, expected, rtol=0., atol=1e-7)
            and np.allclose(inverse, expected_inverse, rtol=0., atol=1e-7)
            and np.allclose(rotation, pose[:3, :3], rtol=0., atol=1e-7)
            and np.allclose(translation, pose[:3, 3], rtol=0., atol=1e-7)):
        raise RuntimeError("MindDrive pose fields do not match the verified native GPS-origin construction")
    correction = ego_rotation @ np.array([1.4, 0., 0.])
    corrected = pose.copy()
    corrected[:3, 3] += correction
    corrected_inverse = np.eye(4, dtype=np.float32)
    corrected_inverse[:3, :3] = corrected[:3, :3].T
    corrected_inverse[:3, 3] = -corrected[:3, :3].T @ corrected[:3, 3]
    updated = dict(results)
    updated.update(ego_pose=corrected, ego_pose_inv=corrected_inverse,
                   l2g_t=corrected[:3, 3].copy())
    evidence = {"native_lidar_translation": pose[:3, 3].tolist(),
                "corrected_lidar_translation": corrected[:3, 3].tolist(),
                "world_correction_xyz_m": correction.tolist()}
    return updated, evidence


def install_minddrive_pose(pcla, contract, *, mode=None):
    """Install an instance pipeline adapter; return an idempotent restorer."""
    if str(contract.get("selector", "")).split("_", 1)[0] != "minddrive":
        return lambda: None
    selected = os.environ.get(MODE_ENV, "native") if mode is None else mode
    if selected not in MODES:
        raise ValueError(f"{MODE_ENV} must be one of {MODES}; got {selected!r}")
    agent = getattr(pcla, "agent_instance", None)
    original = getattr(agent, "inference_only_pipeline", None)
    if callable(getattr(original, "__dict__", {}).get(_MARKER)):
        raise RuntimeError("MindDrive pose adapter is already installed")
    audit = {"schema": "minddrive_pose_v1", "mode": selected, "status": "native",
             "active": False, "corrected_calls": 0, "failed_calls": 0,
             "changed_fields": ["ego_pose", "ego_pose_inv", "l2g_t"] if selected != "native" else [],
             "changes_can_bus": False, "changes_navigation": False, "changes_pid": False,
             "attitude_scope": "native yaw only; pitch, roll and absolute height are not corrected",
             "gps_mount_ego_xyz_m": [-1.4, 0., 0.], "lidar_mount_ego_xyz_m": [-.39, 0., 1.84],
             "training_pose_source": "B2D_minddrive_Dataset.get_data_info: inverse physical world2lidar",
             "can_bus_source": "Bench2Drive prepare_B2D: annotation x,y; native GPS CAN bus retained unchanged",
             "last_observation": None}
    contract["minddrive_pose"] = audit
    if selected == "native":
        return lambda: None
    if (type(agent).__name__ != "MinddriveAgent" or not callable(original)
            or getattr(agent, "step", None) != -1 or getattr(agent, "initialized", None) is not False):
        raise RuntimeError("MindDrive pose requires a pristine native MinddriveAgent")
    source_hash = _verify_native(getattr(agent, "run_step", None))
    specs = agent.sensors()
    gps_specs = [spec for spec in specs if spec.get("id") == "GPS"]
    expected_gps = dict(type="sensor.other.gnss", x=-1.4, y=0., z=0., roll=0., pitch=0., yaw=0.)
    if (len(gps_specs) != 1 or any(gps_specs[0].get(key) != value for key, value in expected_gps.items())):
        raise RuntimeError("MindDrive pose requires the verified native GPS mount")
    alignment = contract.get("sensor_alignment", {})
    if (alignment.get("mode") != "frame_aligned" or alignment.get("restored")
            or alignment.get("status") not in {"installed", "aligned"}
            or any(alignment.get("sensor_modes", {}).get(tag, {}).get("mode") != "exact_frame"
                   for tag in ("GPS", "IMU"))):
        raise RuntimeError("MindDrive pose requires exact-frame GPS and IMU alignment")
    own_pipeline = vars(agent).get("inference_only_pipeline", _MISSING)
    original_cleanup = getattr(pcla, "cleanup", None)
    own_cleanup = vars(pcla).get("cleanup", _MISSING)
    host_ref = weakref.ref(pcla)
    if inspect.ismethod(original_cleanup):
        cleanup_ref = weakref.WeakMethod(original_cleanup)
    elif callable(original_cleanup):
        try:
            cleanup_ref = weakref.ref(original_cleanup)
        except TypeError:
            cleanup_ref = lambda: None
    else:
        cleanup_ref = lambda: None
    agent_ref = weakref.ref(agent)
    try:
        native_pipeline_ref = weakref.ref(original)
    except TypeError:
        native_pipeline_ref = lambda: None
    active = True
    audit.update(status="installed", active=True, run_step_ast_sha256=source_hash)

    def pipeline(results):
        owner = agent_ref()
        if owner is None:
            raise RuntimeError("MindDrive pose agent has already been released")
        if not active:
            # A later wrapper may retain this function after restoration. Never
            # dispatch through the owner's current pipeline: it can call us back.
            native_pipeline = native_pipeline_ref()
            if native_pipeline is None:
                raise RuntimeError("MindDrive native pipeline has already been released")
            return native_pipeline(results)
        try:
            updated, observation = correct_lidar_pose(results, owner.lidar2ego)
            result = original(updated)
        except BaseException:
            audit["failed_calls"] += 1
            audit["status"] = "failed"
            raise
        audit["corrected_calls"] += 1
        audit["status"] = "corrected"
        observation["agent_step"] = int(owner.step)
        audit["last_observation"] = observation
        return result

    def restore():
        nonlocal active, original, own_pipeline, original_cleanup, own_cleanup
        if not active:
            return
        active = False
        audit.update(active=False, restored=True)
        owner = agent_ref()
        if owner is not None and getattr(owner, "inference_only_pipeline", None) is pipeline:
            if own_pipeline is _MISSING:
                delattr(owner, "inference_only_pipeline")
            else:
                owner.inference_only_pipeline = own_pipeline
        host = host_ref()
        if host is not None and callable(original_cleanup) and getattr(host, "cleanup", None) is cleanup:
            if own_cleanup is _MISSING:
                delattr(host, "cleanup")
            else:
                host.cleanup = own_cleanup
        # functools.wraps retains a bound cleanup method (and hence the host and
        # model). A retained pipeline/restore/outer wrapper must not keep it alive.
        if hasattr(cleanup, "__wrapped__"):
            del cleanup.__wrapped__
        original = own_pipeline = None
        original_cleanup = own_cleanup = None

    def cleanup(*args, **kwargs):
        delegate = original_cleanup if callable(original_cleanup) else cleanup_ref()
        restore()
        if delegate is None:
            raise RuntimeError("MindDrive cleanup host has already been released")
        return delegate(*args, **kwargs)

    setattr(pipeline, _MARKER, restore)
    agent.inference_only_pipeline = pipeline
    if callable(original_cleanup):
        pcla.cleanup = functools.wraps(original_cleanup)(cleanup)
    return restore
