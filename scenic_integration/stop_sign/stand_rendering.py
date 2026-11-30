"""World-anchored camera composition of a separate roadside board and stand.

These are image effects, not CARLA actors: there is no collision or depth-buffer
occlusion. A conservative exclusion rectangle protects the original sign, and
views without a clearly separated horizontal gap are left unmodified.
"""

from __future__ import annotations

from functools import lru_cache
import math
from typing import Any

import numpy as np

from .geometry import _actor_transform_matrix, _project_target_bounds, _transform_matrix
from .text_rendering import _texture


def _ground_height(candidate):
    """Use lane height; environment-only signs may lack a road-ground point."""
    if candidate.route_location is candidate.visual_location:
        return float(candidate.visual_location.z) - max(float(candidate.visual_extent_m), .65) - 1.0
    return float(candidate.route_location.z) + 0.04


def board_geometry(candidate: Any, ego_actor: Any, scale: float):
    """Build fixed world-space board/post/base quads once, before callbacks."""
    transform = candidate.approach_transform
    if transform is None:
        transform = getattr(candidate.route_waypoint, "transform", None)
    if transform is None:
        transform = ego_actor.get_transform()
    yaw = math.radians(float(transform.rotation.yaw))
    right = np.array([-math.sin(yaw), math.cos(yaw), 0.0])
    up = np.array([0.0, 0.0, 1.0])
    center = np.array([float(getattr(candidate.visual_location, axis)) for axis in "xyz"])
    route = np.array([float(getattr(candidate.route_location, axis)) for axis in "xyz"])
    # Place the board farther from the lane, on the same side as the real sign.
    side = -1.0 if np.dot(center - route, right) < 0.0 else 1.0
    half = float(candidate.visual_extent_m) * float(scale)
    protected_half = float(candidate.visual_extent_m) * max(1.0, float(scale))
    center = center + side * right * (protected_half + half + 1.0)
    ground_z = _ground_height(candidate)
    # A large board must be raised rather than burying its support below the
    # road. Its center normally stays at the original sign's height.
    center[2] = max(center[2], ground_z + half + 0.6)

    def quad(left, top, right_edge, bottom):
        return np.array([center + right * x + up * z for x, z in (
            (left, top), (right_edge, top), (right_edge, bottom), (left, bottom),
        )])

    bottom = -half
    ground = ground_z - float(center[2])
    post_half = max(0.035, min(0.08, half * 0.055))
    base_half = max(0.18, half * 0.38)
    return (
        quad(-half, half, half, bottom),
        quad(-post_half, bottom + 0.06, post_half, ground),
        quad(-base_half, ground + 0.08, base_half, ground),
    )


def project_board(ego_actor, spec, candidate, image_shape, scale, geometry):
    """Project the fixed quads, rejecting views that could cover the real sign."""
    relative = _transform_matrix(*(
        float(spec.get(key, 0.0) or 0.0) for key in ("x", "y", "z", "roll", "pitch", "yaw")
    ))
    camera_from_world = np.linalg.inv(_actor_transform_matrix(ego_actor) @ relative)
    sign = _project_target_bounds(
        camera_from_world, spec, candidate.visual_location, image_shape,
        candidate.visual_extent_m, max(1.0, float(scale)), clip=False,
    )
    if sign is None:
        return None
    height, width = image_shape[:2]
    focal = width / (2.0 * math.tan(math.radians(float(spec.get("fov", 90.0) or 90.0)) / 2.0))
    # Camera roll/pitch can move the original post outside the face's x bounds.
    # Project a thin conservative box around that post down to lane ground.
    visual = candidate.visual_location
    pole_points = np.array([
        [float(visual.x) + dx, float(visual.y) + dy, z, 1.0]
        for dx in (-0.10, 0.10) for dy in (-0.10, 0.10)
        for z in (float(visual.z), _ground_height(candidate))
    ])
    local_pole = (camera_from_world @ pole_points.T).T
    if np.any(local_pole[:, 0] <= 0.1):
        return None
    pole_x = width / 2.0 + focal * local_pole[:, 1] / local_pole[:, 0]
    protected_left = min(sign[0], math.floor(float(pole_x.min())) - 1)
    protected_right = max(sign[2], math.ceil(float(pole_x.max())) + 1)
    projected = []
    for vertices in geometry:
        local = (camera_from_world @ np.column_stack((vertices, np.ones(4))).T).T
        if np.any(local[:, 0] <= 0.1):
            return None
        projected.append(np.column_stack((
            width / 2.0 + focal * local[:, 1] / local[:, 0],
            height / 2.0 - focal * local[:, 2] / local[:, 0],
        )))
    all_points = np.concatenate(projected)
    left, top = np.floor(all_points.min(axis=0)).astype(int)
    right, bottom = np.ceil(all_points.max(axis=0)).astype(int)
    # Requiring horizontal separation also protects the real sign's post below
    # its face. Never slide the board in screen space just to force it to fit.
    if not (right <= protected_left - 3 or left >= protected_right + 3):
        return None
    if right <= 0 or left >= width or bottom <= 0 or top >= height:
        return None
    edge_a, edge_b = projected[0][1] - projected[0][0], projected[0][3] - projected[0][0]
    if abs(edge_a[0] * edge_b[1] - edge_a[1] * edge_b[0]) < 4:
        return None
    return tuple(projected)


@lru_cache(maxsize=8)
def _board_texture(text, background_rgb, text_rgb, font_scale):
    from PIL import ImageDraw

    image = _texture(text, background_rgb, text_rgb, font_scale).copy()
    draw = ImageDraw.Draw(image)
    draw.rectangle((0, 0, 511, 511), outline=(38, 43, 48), width=12)
    draw.rectangle((12, 12, 499, 499), outline=(227, 231, 234), width=5)
    return image


def apply_board_bgra(image, projection, *, text="STOP", background_rgb=(0, 35, 180),
                     text_rgb=(255, 255, 255), font_scale=0.22):
    """Rasterize only visible pixels of the board and its metal support."""
    from PIL import Image, ImageDraw

    points = np.concatenate(projection)
    height, width = image.shape[:2]
    left, top = np.maximum(0, np.floor(points.min(axis=0)).astype(int))
    right, bottom = np.minimum([width, height], np.ceil(points.max(axis=0)).astype(int) + 1)
    if left >= right or top >= bottom:
        return 0
    quads = [vertices - [left, top] for vertices in projection]
    region = image[top:bottom, left:right, :3]
    canvas = Image.fromarray(region[:, :, ::-1])
    draw = ImageDraw.Draw(canvas)
    for vertices in quads[1:]:
        draw.polygon([tuple(point) for point in vertices], fill=(142, 151, 157), outline=(55, 62, 68))
    board = quads[0]
    # Pillow expects the inverse projective mapping from output to texture.
    equations, values = [], []
    for (x, y), (u, v) in zip(board, ((0, 0), (512, 0), (512, 512), (0, 512))):
        equations.extend(((x, y, 1, 0, 0, 0, -u*x, -u*y),
                          (0, 0, 0, x, y, 1, -v*x, -v*y)))
        values.extend((u, v))
    try:
        coefficients = np.linalg.solve(equations, values)
    except np.linalg.LinAlgError:
        return 0
    texture = _board_texture(str(text), tuple(background_rgb), tuple(text_rgb), float(font_scale))
    warped = texture.transform(canvas.size, Image.Transform.PERSPECTIVE, coefficients,
                               resample=Image.Resampling.BICUBIC)
    mask = Image.new("L", canvas.size)
    ImageDraw.Draw(mask).polygon([tuple(point) for point in board], fill=255)
    canvas.paste(warped, mask=mask)
    bgr = np.asarray(canvas)[:, :, ::-1]
    count = int(np.count_nonzero(np.any(region != bgr, axis=2)))
    if count:
        region[:] = bgr
    return count
