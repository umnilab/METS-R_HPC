"""Separate boards stay world anchored and never overwrite the original sign."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace as NS
import unittest

import numpy as np

from scenic_integration.stop_sign import project_stop_sign
from scenic_integration.stop_sign.geometry import _actor_transform_matrix, _transform_matrix
from scenic_integration.stop_sign.stand_rendering import (
    apply_board_bgra, board_geometry, project_board,
)
from configs.scenic_config.tests.test_stop_sign import candidate, location


def fixture(*, side=1, ego_y=0.0, yaw=0.0):
    transform = NS(location=location(), rotation=NS(roll=0, pitch=0, yaw=0))
    target = replace(candidate(12), visual_location=location(12, side * 2.5, 2.2),
                     visual_extent_m=0.5, approach_transform=transform)
    ego = NS(get_transform=lambda: NS(location=location(0, ego_y),
                                     rotation=NS(roll=0, pitch=0, yaw=yaw)))
    spec = dict(fov=90, x=0.5, y=0, z=1.5, roll=0, pitch=0, yaw=0)
    return target, ego, spec


class SeparateBoardTests(unittest.TestCase):
    def test_large_low_board_is_raised_with_stand_base_at_lane_ground(self):
        target, ego, _ = fixture()
        target = replace(target, visual_location=location(12, 2.5, 1.5), visual_extent_m=.65)
        board, post, base = board_geometry(target, ego, 3.0)
        self.assertAlmostEqual(float(base[:, 2].min()), .04)
        self.assertAlmostEqual(float(post[:, 2].min()), .04)
        self.assertGreaterEqual(float(board[:, 2].min()), .64 - 1e-12)
        self.assertAlmostEqual(float(board[:, 2].max() - board[:, 2].min()), .65 * 3.0 * 2)

    def test_rolled_camera_protects_real_post_outside_face_projection(self):
        target, ego, spec = fixture()
        spec["roll"] = 30
        geometry = board_geometry(target, ego, 1.7)
        # At this roll the face is separated, but the original post leans into
        # the board's image footprint. Skip the composition, keeping it intact.
        face = project_stop_sign(ego, spec, target.visual_location, (540, 960, 4), .5, 1.7)
        matrix = np.linalg.inv(_actor_transform_matrix(ego) @ _transform_matrix(*(
            spec[key] for key in ("x", "y", "z", "roll", "pitch", "yaw")
        )))
        points = np.concatenate(geometry)
        local = (matrix @ np.column_stack((points, np.ones(len(points)))).T).T
        board_left = float(np.min(480 + 480 * local[:, 1] / local[:, 0]))
        self.assertGreater(board_left, face[2] + 3)
        self.assertIsNone(project_board(ego, spec, target, (540, 960, 4), 1.7, geometry))

        # A smaller roll with a clear pole gap still displays the board.
        spec["roll"] = -15
        projection = project_board(ego, spec, target, (540, 960, 4), 1.7, geometry)
        self.assertIsNotNone(projection)

    def test_both_road_sides_preserve_sign_post_alpha_and_visible_gap(self):
        for side in (-1, 1):
            with self.subTest(side=side):
                target, ego, spec = fixture(side=side)
                source = np.full((540, 960, 4), [55, 83, 97, 23], dtype=np.uint8)
                geometry = board_geometry(target, ego, 1.7)
                projection = project_board(ego, spec, target, source.shape, 1.7, geometry)
                self.assertIsNotNone(projection)
                result = source.copy()
                count = apply_board_bgra(result, projection, text="GO")
                changed = np.any(result != source, axis=2)
                x0, _, x1, _, _ = project_stop_sign(
                    ego, spec, target.visual_location, source.shape, .5, 1.7, clip=False,
                )
                self.assertFalse(changed[:, x0 - 3:x1 + 3].any())
                self.assertEqual(count, np.count_nonzero(changed))
                self.assertGreater(count, 500)
                np.testing.assert_array_equal(result[..., 3], source[..., 3])
                # Stand pixels extend below the board and do not create a
                # broad opaque rectangle in the surrounding scene.
                board_bottom = int(np.ceil(projection[0][:, 1].max()))
                self.assertGreater(np.count_nonzero(changed[board_bottom + 1:]), 10)
                self.assertLess(np.count_nonzero(changed[board_bottom + 1:]), 1000)

    def test_geometry_fixed_across_camera_offsets_turns_and_ego_motion(self):
        target, ego, spec = fixture()
        geometry = board_geometry(target, ego, 1.7)
        original = [quad.copy() for quad in geometry]
        centers = []
        for yaw, y in ((0, 0), (12, 0.3), (-10, -0.5)):
            _, moving_ego, _ = fixture(ego_y=y, yaw=yaw)
            camera = {**spec, "yaw": -yaw / 2, "y": y / 3}
            projection = project_board(moving_ego, camera, target, (540, 960, 4), 1.7, geometry)
            self.assertIsNotNone(projection)
            centers.append(projection[0].mean(axis=0))
        self.assertFalse(np.allclose(centers[0], centers[1]))
        for before, after in zip(original, geometry):
            np.testing.assert_array_equal(before, after)
        # No constructor-time orientation dependence when approach metadata is available.
        _, rotated_ego, _ = fixture(yaw=75)
        for before, after in zip(original, board_geometry(target, rotated_ego, 1.7)):
            np.testing.assert_array_equal(before, after)

    def test_edge_crop_preserves_world_placement_and_texture(self):
        target, ego, spec = fixture()
        geometry = board_geometry(target, ego, 1.7)
        projection = project_board(ego, spec, target, (540, 960, 4), 1.7, geometry)
        full = np.full((540, 960, 4), [7, 13, 19, 31], dtype=np.uint8)
        apply_board_bgra(full, projection, text="TURN\nLEFT")
        cropped = np.full((360, 300, 4), [7, 13, 19, 31], dtype=np.uint8)
        shifted = tuple(quad - [600, 180] for quad in projection)
        apply_board_bgra(cropped, shifted, text="TURN\nLEFT")
        np.testing.assert_array_equal(cropped, full[180:540, 600:900])

    def test_oblique_overlap_and_insufficient_resolution_do_not_move_board_onto_sign(self):
        target, ego, spec = fixture()
        geometry = board_geometry(target, ego, 1.7)
        self.assertIsNone(project_board(ego, spec, target, (20, 20, 4), 1.7, geometry))
        # A view from alongside the board sees it edge-on and cannot separate it.
        side_ego = NS(get_transform=lambda: NS(location=location(11.99, -12, 1.5),
                                               rotation=NS(roll=0, pitch=0, yaw=90)))
        self.assertIsNone(project_board(side_ego, {"fov": 90}, target,
                                        (540, 960, 4), 1.7, geometry))


def render_example(path):
    """Save an offline camera-style fixture for visual QA; never starts CARLA."""
    from PIL import Image, ImageDraw, ImageFont

    target, ego, spec = fixture()
    source = Image.new("RGB", (960, 540), (160, 193, 210))
    draw = ImageDraw.Draw(source)
    draw.rectangle((0, 270, 959, 539), fill=(106, 132, 94))
    draw.polygon(((410, 270), (550, 270), (770, 539), (190, 539)), fill=(86, 88, 90))
    for depth in range(4):
        y = 288 + depth * 62
        draw.polygon(((476-depth, y), (482+depth, y), (484+depth, y+23), (474-depth, y+23)),
                     fill=(235, 229, 193))
    # Draw the unmodified physical sign and pole at their projected location.
    bounds = project_stop_sign(ego, spec, target.visual_location, (540, 960, 4), .5, 1.0)
    left, top, right, bottom, _ = bounds
    cx, cy = (left + right) / 2, (top + bottom) / 2
    radius = (right - left) / 2
    ground_y = 270 + 480 * 1.5 / 11.5
    draw.rectangle((cx-2, cy, cx+2, ground_y), fill=(165, 169, 171))
    octagon = [(cx + radius * np.cos(angle), cy + radius * np.sin(angle))
               for angle in np.deg2rad(np.arange(22.5, 360, 45))]
    draw.polygon(octagon, fill=(250, 250, 242))
    inner = [(cx + .90 * (x-cx), cy + .90 * (y-cy)) for x, y in octagon]
    draw.polygon(inner, fill=(174, 30, 31))
    try:
        font = ImageFont.truetype("DejaVuSans-Bold.ttf", 12)
    except OSError:
        font = ImageFont.load_default(size=12)
    draw.text((cx, cy), "STOP", fill="white", font=font, anchor="mm")
    bgra = np.empty((540, 960, 4), dtype=np.uint8)
    bgra[..., :3] = np.asarray(source)[..., ::-1]
    bgra[..., 3] = 255
    geometry = board_geometry(target, ego, 1.7)
    projection = project_board(ego, spec, target, bgra.shape, 1.7, geometry)
    apply_board_bgra(bgra, projection, text="GO", background_rgb=(20, 40, 170), font_scale=.4)
    result = Image.fromarray(bgra[..., :3][..., ::-1])
    draw = ImageDraw.Draw(result)
    draw.text((20, 20), "Offline camera fixture: original STOP sign + separate attack board", fill=(25, 37, 49))
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    result.save(path)


if __name__ == "__main__":
    unittest.main()
