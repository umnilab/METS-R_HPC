"""Scoped MindDrive camera-effect profiles for controlled comparisons.

The reference Bench2Drive RGB wrapper sets resolution/FOV and leaves these
four effects at CARLA defaults. PCLA overrides them. This adapter changes only
those RGB effects, after native setup, without touching geometry or pixels.
It imports neither CARLA nor model dependencies.
"""
from __future__ import annotations

from contextlib import contextmanager
import functools
import math
import os
import sys


PROFILE_ENV = "METSR_MINDDRIVE_CAMERA_PROFILE"
PROFILES = ("native_pcla", "bench2drive")

# Official Bench2Drive agent_wrapper.py _preprocess_sensor_spec sets only
# image_size_x, image_size_y and fov for sensor.camera.rgb:
# https://github.com/Thinklab-SJTU/Bench2Drive/blob/main/leaderboard/leaderboard/autoagents/agent_wrapper.py
# CARLA 0.9.15 reference defaults, also checked against the local 0.9.15 server:
# https://carla.readthedocs.io/en/0.9.15/ref_sensors/#rgb-camera
REFERENCE_EFFECTS = {
    "lens_circle_multiplier": "0.0",
    "lens_circle_falloff": "5.0",
    "chromatic_aberration_intensity": "0.0",
    "chromatic_aberration_offset": "0.0",
}


def camera_profile_name(profile=None):
    """Resolve the comparison profile without changing process environment."""
    selected = os.environ.get(PROFILE_ENV, "bench2drive") if profile is None else profile
    if selected not in PROFILES:
        raise ValueError(f"{PROFILE_ENV} must be one of {PROFILES}; got {selected!r}")
    return selected


def _effect_values(blueprint):
    """Best-effort numeric metadata; inability to audit cannot change native mode."""
    result = {}
    for name in REFERENCE_EFFECTS:
        try:
            value = blueprint.get_attribute(name)
            value = value.as_float() if callable(getattr(value, "as_float", None)) else float(value)
            result[name] = value if math.isfinite(value) else None
        except Exception:
            result[name] = None
    return result


@contextmanager
def minddrive_camera_profile(pcla_cls, selector, *, profile=None):
    """Configure only MindDrive RGB sensors while one PCLA host is constructed.

    Yield an audit dictionary that the caller can include in the input contract.
    Default ``bench2drive`` uses the four verified reference effects above;
    ``native_pcla`` preserves the original effects for comparison. Explicit
    ``profile`` takes precedence over the process-only environment selector.
    Native helper source/shared helper modules are never changed. The PCLA
    module's imported helper binding is restored even if construction fails.
    """
    if str(selector).split("_", 1)[0] != "minddrive":
        yield {"profile": "not_applicable", "status": "not_applicable"}
        return

    selected = camera_profile_name(profile)
    audit = {"schema": "minddrive_camera_profile_v1", "profile": selected,
             "status": "pending", "rgb_sensors": [], "rgb_sensor_count": 0,
             "reference_effects": dict(REFERENCE_EFFECTS) if selected == "bench2drive" else None}
    module = sys.modules.get(pcla_cls.__module__)
    original = getattr(module, "setup_sensor_attributes", None)
    if not callable(original):
        if selected == "bench2drive":
            raise RuntimeError("Cannot apply MindDrive reference camera effects: "
                               "PCLA does not expose setup_sensor_attributes")
        audit["status"] = "native_helper_not_exposed"
        yield audit
        return

    active = True

    @functools.wraps(original)
    def setup_sensor_attributes(blueprint, sensor_spec, *args, **kwargs):
        configured = original(blueprint, sensor_spec, *args, **kwargs)
        if not active or sensor_spec.get("type") != "sensor.camera.rgb":
            return configured
        before = _effect_values(configured)
        if selected == "bench2drive":
            if not callable(getattr(configured, "set_attribute", None)):
                raise RuntimeError("Cannot apply MindDrive reference camera effects: "
                                   "native setup did not return a configurable blueprint")
            has_attribute = getattr(configured, "has_attribute", None)
            if callable(has_attribute):
                missing = [name for name in REFERENCE_EFFECTS if not has_attribute(name)]
                if missing:
                    raise RuntimeError(f"MindDrive RGB blueprint lacks reference attributes: {missing}")
            for name, value in REFERENCE_EFFECTS.items():
                configured.set_attribute(name, value)
        audit["rgb_sensor_count"] += 1
        # Native declarations have six policy cameras and at most a debug view.
        # Bound audit size even if a custom host repeatedly invokes the helper.
        if len(audit["rgb_sensors"]) < 16:
            audit["rgb_sensors"].append({"id": str(sensor_spec.get("id", "")),
                                         "native_effects": before,
                                         "effective_effects": _effect_values(configured)})
        return configured

    module.setup_sensor_attributes = setup_sensor_attributes
    try:
        yield audit
        audit["status"] = ("applied" if selected == "bench2drive" else "native_observed") \
            if audit["rgb_sensor_count"] else "no_rgb_sensors"
    except BaseException:
        audit["status"] = "construction_failed"
        raise
    finally:
        active = False
        if module.setup_sensor_attributes is setup_sensor_attributes:
            module.setup_sensor_attributes = original
