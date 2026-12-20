"""Select an Alpamayo 2 Edge trajectory for one trial.

The public AlpaSim Edge benchmark scores all overlapping points by absolute
lateral distance to the last selected plan. See NVlabs/alpasim at 8f5b8941,
src/driver/src/alpasim_driver/models/trajectory_selection.py (CLOSEST_LATERAL)
and src/wizard/configs/exp/presets/alpamayo2_edge_public_2601.yaml.
"""
from __future__ import annotations

from dataclasses import dataclass
import math


@dataclass(frozen=True)
class _PreviousPlan:
    time_us: int
    world_xyz: object  # 64 x 3 CARLA positions, in meters


def validated_trajectory(plan):
    """Validate a full forecast and return a fresh forward/left/up array."""
    import numpy as np

    points = plan.get("trajectory")
    if (not isinstance(points, list) or len(points) != 64
            or any(not isinstance(point, list) or len(point) != 3
                   or any(type(x) not in (float, int) or not -500 <= x <= 500 for x in point)
                   for point in points)):
        raise RuntimeError("Alpamayo 2 Edge requires 64 finite, bounded XYZ waypoints")
    xyz = np.asarray(points, dtype=float)
    if np.any(np.linalg.norm(np.diff(xyz, axis=0, prepend=np.zeros((1, 3))), axis=1) > 8.):
        raise RuntimeError("Alpamayo 2 Edge predicted a jump over 8 m in 0.1 s")
    return xyz


def world_positions(xyz, pose):
    """Map a forward/left/up forecast into CARLA at its original query pose."""
    return (xyz * [1., -1., 1.]) @ pose[:3, :3].T + pose[:3, 3]


def _check_rotations(values):
    import numpy as np

    raw = np.asarray(values, dtype=object)
    if (raw.shape != (64, 3, 3) or
            any(type(x) not in (float, int) or not -1.01 <= x <= 1.01 for x in raw.flat)):
        raise RuntimeError("Alpamayo 2 Edge requires 64 finite 3x3 rotation matrices")
    r = raw.astype(float)
    # Allow rounding when the model emits BF16 sine and cosine values.
    if (not np.allclose(r.swapaxes(-1, -2) @ r, np.eye(3), atol=.01, rtol=0.)
            or not np.allclose(np.linalg.det(r), 1., atol=.01, rtol=0.)):
        raise RuntimeError("Alpamayo 2 Edge returned invalid body rotations")


def _lateral_scores(plans, pose, time_us, previous):
    import numpy as np

    elapsed_us = time_us - previous.time_us
    if elapsed_us <= 0:
        raise RuntimeError("Alpamayo planning time must advance")
    # Both plans begin at +0.1 s. Compare only the common future, excluding
    # the expired prefix of the old plan and unobserved tail of the new one.
    offsets = np.arange(1, 65) * 100_000
    times = offsets[elapsed_us + offsets <= offsets[-1]] + elapsed_us
    if len(times) < 4:
        raise RuntimeError("Alpamayo trajectory selection needs at least four overlapping waypoints")

    # CARLA pose columns are forward, right, up. Project the old world XYZ
    # onto the *current* left axis, including pitch/roll and elevation changes.
    # This affine projection commutes with linear interpolation of positions.
    prior_left = (previous.world_xyz - pose[:3, 3]) @ -pose[:3, 1]
    reference = np.interp(times, offsets, prior_left)
    return np.abs(plans[:, :len(times), 1] - reference).mean(axis=1)


def select_trajectory(response, pose, time_s, previous=None, *, num_trajectory_samples=1):
    """Return the chosen response and the state to pass on the next call.

    pose maps the current CARLA rear axle to world coordinates. time_s is the
    simulation time of that pose. A new trial starts with previous=None.
    Single-sample mode accepts legacy servers that omit body rotations.
    """
    import numpy as np

    count = num_trajectory_samples
    if type(count) is not int or count not in (1, 6):
        raise ValueError("num_trajectory_samples must be the integer 1 or 6")
    if not isinstance(response, dict):
        raise RuntimeError("Alpamayo 2 Edge expected a response object")
    candidates = [response] if count == 1 else response.get("candidates")
    if (not isinstance(candidates, list) or len(candidates) != count
            or any(not isinstance(plan, dict) for plan in candidates)):
        raise RuntimeError(f"Alpamayo 2 Edge expected {count} trajectory candidates")
    plans = np.stack([validated_trajectory(plan) for plan in candidates])
    for plan in candidates:
        if count > 1 or "rotations" in plan:
            _check_rotations(plan.get("rotations"))

    pose = np.asarray(pose, dtype=float)
    if pose.shape != (4, 4) or not np.isfinite(pose).all() or not math.isfinite(time_s):
        raise RuntimeError("Alpamayo 2 Edge requires a finite 4x4 pose and planning time")
    time_us = round(time_s * 1_000_000)
    scores = None
    index = 0
    if count > 1 and previous is not None:
        scores = _lateral_scores(plans, pose, time_us, previous)
        index = int(scores.argmin())
    chosen = candidates[index]
    selected = dict(trajectory=chosen["trajectory"], rotations=chosen.get("rotations"),
                    reasoning=chosen.get("reasoning"), sample_seed=response.get("sample_seed"),
                    selected_index=index, lateral_scores_m=None if scores is None else scores.tolist())
    world_xyz = world_positions(plans[index], pose)
    return selected, _PreviousPlan(time_us, world_xyz)
