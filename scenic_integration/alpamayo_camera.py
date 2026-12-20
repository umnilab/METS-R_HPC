"""Optional camera profiles for CARLA 0.9.16 Alpamayo Edge.

Render a perspective image large enough to contain the rays of each target
lens. Remap the image *after* Scenic sensor taps and before encoding for the
model. The dashboard and stop-sign compositor use the raw perspective specs.
This approximates the calibrated optics, not the UE5.8 ray-traced renderer.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import math
import sys

from .agent_camera_profile import REFERENCE_EFFECTS
from .alpamayo_tracking import rear_axle_offset


_SOURCE = ("https://github.com/carla-simulator/carla/blob/ue58-dev/"
           "PythonAPI/examples/av_stacks/alpamayo/alpamayo_rig.py")
_WIDTH, _HEIGHT = 960, 540
_CLEARANCE_M = .08
_NEUTRAL = {**REFERENCE_EFFECTS, "lens_k": "0.0", "lens_kcube": "0.0"}


@dataclass(frozen=True)
class _Camera:
    tag: str
    # Public seven-camera RDS-HQ validation calibration, omitting rear tele
    # (ID 4) as in the NVIDIA Edge trajectory loader. Positions are in metres
    # from the rear axle, with angles in the convention used by _SOURCE.
    xyz_flu: tuple
    yaw_left_pitch_up_roll_right_up: tuple
    nominal_fov: int
    focal: float
    principal: tuple
    kb: tuple
    # The wider perspective FOV must cover even the extreme fisheye corners.
    # More source pixels on wide views preserve central detail after remapping.
    source_width: int
    source_fov: float


_CAMERAS = {
    "1": _Camera("CAM_FRONT", (1.696904, -.010188, 1.435701), (-.489230, -.443195, -.155228),
                 120, 925.540742, (957.85292258, 537.02554301),
                 (-.041555584, .067146887, -.078102726, .031954250), 1920, 136.),
    "6": _Camera("CAM_FRONT_TELE", (1.667030, .073855, 1.443884), (-.872023, .575408, .244831),
                 30, 3687.248370, (966.87830919, 548.33546092),
                 (.058971681, -1.359812221, 23.21701466, -149.2217783), 960, 31.),
    "0": _Camera("CAM_CROSS_LEFT", (2.472564, .937820, .917814), (66.083303, -.909268, .289044),
                 120, 921.978679, (965.79980657, 546.77842273),
                 (-.020325173, .015561344, -.019556958, .008121544), 1280, 138.),
    "2": _Camera("CAM_CROSS_RIGHT", (2.478202, -.954542, .928658), (-66.837341, 1.410818, .175652),
                 120, 917.283211, (960.73577164, 539.01147371),
                 (-.007380577, -.015709779, .017383842, -.007038902), 1280, 138.),
    "3": _Camera("CAM_REAR_LEFT", (2.028755, 1.039446, .885386), (151.680637, -3.134268, -.666026),
                 70, 1570.851575, (976.85215933, 562.69828079),
                 (-.033947816, .401793972, -1.702209054, 2.126361486), 960, 77.),
    "5": _Camera("CAM_REAR_RIGHT", (2.007933, -1.005456, .896404), (-162.200838, -1.211118, -.535919),
                 70, 1560.629773, (970.96068574, 549.93512723),
                 (.009383454, .079461877, -.582353954, .775536694), 960, 77.),
}


@contextmanager
def neutral_camera_optics(pcla_class):
    """Apply the selected overrides only to marked Alpamayo RGB sensors."""
    module = sys.modules[pcla_class.__module__]
    original = getattr(module, "setup_sensor_attributes", None)
    if not callable(original):
        raise RuntimeError("Alpamayo camera overrides require PCLA setup_sensor_attributes")

    def configure(blueprint, spec, *args, **kwargs):
        configured = original(blueprint, spec, *args, **kwargs)
        if spec.get("type") != "sensor.camera.rgb":
            return configured
        if spec.get("_alpamayo_rds_hq"):
            for key, value in _NEUTRAL.items():
                configured.set_attribute(key, value)
        elif spec.get("_alpamayo_no_circle"):
            configured.set_attribute("lens_circle_multiplier", "0.0")
        return configured

    module.setup_sensor_attributes = configure
    try:
        yield
    finally:
        if module.setup_sensor_attributes is configure:
            module.setup_sensor_attributes = original


def _projection(camera):
    """Map each target pixel to a source pixel via its calibrated optical ray."""
    import numpy as np

    # Invert the Kannala–Brandt radius on its monotone interval. Work at the
    # calibration's 1920x1080 scale, including the off-axis principal point.
    u = np.arange(_WIDTH) * (1920 / _WIDTH) - camera.principal[0]
    v = np.arange(_HEIGHT)[:, None] * (1080 / _HEIGHT) - camera.principal[1]
    radius = np.hypot(u, v)
    theta = np.linspace(0., math.radians(camera.nominal_fov / 2 * 1.25), 4097)
    rho = camera.focal * theta * np.polynomial.polynomial.polyval(theta**2, (1., *camera.kb))
    if np.any(np.diff(rho) <= 0.) or radius.max() > rho[-1]:
        raise ValueError(f"Invalid RDS-HQ lens calibration for {camera.tag}")
    angle = np.interp(radius, rho, theta)
    width = camera.source_width
    height = width * 9 // 16
    focal = width / (2 * math.tan(math.radians(camera.source_fov / 2)))
    scale = focal * np.divide(np.tan(angle), radius, where=radius > 0,
                              out=np.full_like(radius, 1 / camera.focal))
    xy = np.empty((_HEIGHT, _WIDTH, 2), dtype=np.float32)
    xy[..., 0] = width / 2 + u * scale
    xy[..., 1] = height / 2 + v * scale
    if not (np.isfinite(xy).all() and xy.min() >= 0 and xy[..., 0].max() < width - 1
            and xy[..., 1].max() < height - 1):
        raise ValueError(f"Incomplete RDS-HQ lens coverage for {camera.tag}")
    return xy


class RDSHQCameraRig:
    """Read actor geometry once before PCLA attaches cameras. Never tick CARLA."""

    def __init__(self, actor):
        import numpy as np

        pose = np.asarray(actor.get_transform().get_matrix(), dtype=float)
        if pose.shape != (4, 4) or not np.isfinite(pose).all():
            raise ValueError("Invalid Alpamayo camera actor transform")
        self._offset = rear_axle_offset(actor.get_physics_control().wheels, pose)
        # Local vertices include the box's own rotation and offset in the actor.
        box = np.array([[v.x, v.y, v.z] for v in actor.bounding_box.get_local_vertices()])
        if box.shape != (8, 3) or not np.isfinite(box).all() or np.any(np.ptp(box, axis=0) <= 0.):
            raise ValueError("Invalid Alpamayo camera vehicle bounding box")
        low, high = box.min(axis=0), box.max(axis=0)
        self._specs = {}
        self._maps = {}
        self.calibration = {
            "source": _SOURCE, "projection": "perspective_to_kannala_brandt",
            "model_image_size_wh": [_WIDTH, _HEIGHT], "calibration_size_wh": [1920, 1080],
            "mount_rear_axle_xyz_m": self._offset.tolist(), "body_clearance_m": _CLEARANCE_M,
            "actor_body_bounds_m": [low.tolist(), high.tolist()], "lenses": {},
        }
        for key, camera in _CAMERAS.items():
            dx, left, dz = camera.xyz_flu
            x, y, z = (self._offset + [dx, -left, dz]).tolist()
            yaw_left, pitch_up, roll_right_up = camera.yaw_left_pitch_up_roll_right_up
            # The reference raises both windshield cameras above the roof.
            # Side cameras on a wider CARLA vehicle can also end up in the
            # body. Clear that side only, keeping the calibrated sight line.
            y0, z0 = y, z
            if key in ("1", "6"):
                z = max(z, float(high[2]) + _CLEARANCE_M)
            elif low[0] <= x <= high[0] and low[2] <= z <= high[2]:
                y = (min(y, float(low[1]) - _CLEARANCE_M) if left > 0
                     else max(y, float(high[1]) + _CLEARANCE_M))
            self._specs[key] = {
                "type": "sensor.camera.rgb", "id": camera.tag, "_alpamayo_rds_hq": True,
                "x": x, "y": y, "z": z, "yaw": -yaw_left, "pitch": pitch_up,
                "roll": -roll_right_up, "width": camera.source_width,
                "height": camera.source_width * 9 // 16, "fov": camera.source_fov,
            }
            self.calibration["lenses"][key] = {
                "nominal_fov_deg": camera.nominal_fov, "focal_px": camera.focal,
                "principal_px": list(camera.principal), "kb": list(camera.kb),
                "reference_xyz_flu_m": list(camera.xyz_flu), "clearance_shift_yz_m": [y-y0, z-z0],
            }

    def validate_offset(self, offset):
        """Reject stale pre-attachment wheel data when fresh poses become available."""
        if not math.dist(offset[:2], self._offset[:2]) <= .05:
            raise ValueError("Alpamayo rear axle moved relative to the actor after camera attachment")

    def sensors(self):
        return [dict(spec) for spec in self._specs.values()]

    def project(self, key, pixels):
        """Return a model view in BGR, leaving the source BGRA/BGR frame untouched."""
        import numpy as np

        camera = _CAMERAS[key]
        spec = self._specs[key]
        pixels = np.asarray(pixels)
        if (pixels.dtype != np.uint8 or pixels.ndim != 3 or pixels.shape[2] not in (3, 4)
                or pixels.shape[:2] != (spec["height"], spec["width"])):
            raise ValueError(f"Unexpected RDS-HQ camera frame format for {camera.tag}")
        try:
            import cv2
        except ImportError as exc:
            raise RuntimeError("Alpamayo RDS-HQ camera projection requires OpenCV") from exc
        if key not in self._maps:
            self._maps[key] = _projection(camera)
        return cv2.remap(pixels, self._maps[key], None, cv2.INTER_LINEAR)[..., :3]
