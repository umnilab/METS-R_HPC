"""Overhead marker optimization preserves the existing pixels and source frame."""

import math
from types import SimpleNamespace
import unittest

import numpy as np

from scenic_integration.stop_sign.geometry import annotate_overhead_target


def legacy_marker(rgb, center_x, center_y):
    """Full-frame reference used before limiting ring work to a small ROI."""
    marked = np.array(rgb, copy=True)
    height, width = marked.shape[:2]
    radius = 14
    yy, xx = np.ogrid[:height, :width]
    distance_sq = (xx - center_x) ** 2 + (yy - center_y) ** 2
    ring = (distance_sq >= (radius - 2) ** 2) & (distance_sq <= (radius + 2) ** 2)
    marked[ring, :3] = (0, 255, 255)
    x0, x1 = max(0, center_x - radius - 6), min(width, center_x + radius + 7)
    y0, y1 = max(0, center_y - radius - 6), min(height, center_y + radius + 7)
    marked[max(0, center_y - 1):min(height, center_y + 2), x0:x1, :3] = (0, 255, 255)
    marked[y0:y1, max(0, center_x - 1):min(width, center_x + 2), :3] = (0, 255, 255)
    return marked


class OverheadAnnotationTests(unittest.TestCase):
    def setUp(self):
        self.camera = SimpleNamespace(get_transform=lambda: SimpleNamespace(
            location=SimpleNamespace(x=0, y=0, z=0),
            rotation=SimpleNamespace(roll=0, pitch=0, yaw=0),
        ))

    def target(self, width, height, center_x, center_y, *, depth=20, fov=80):
        focal = width / (2 * math.tan(math.radians(fov) / 2))
        return SimpleNamespace(x=depth, y=(center_x - width / 2) * depth / focal,
                               z=(height / 2 - center_y) * depth / focal)

    def test_exact_pixels_at_center_edges_corners_and_ring_clipping_boundaries(self):
        random = np.random.default_rng(33)
        for height, width in ((540, 960), (45, 61), (7, 9), (1, 1)):
            image = random.integers(0, 256, (height, width, 3), dtype=np.uint8)
            original = image.copy()
            xs = {0, width - 1, width // 2, min(15, width - 1), min(16, width - 1)}
            ys = {0, height - 1, height // 2, min(15, height - 1), min(16, height - 1)}
            for x in xs:
                for y in ys:
                    with self.subTest(size=(width, height), center=(x, y)):
                        actual = annotate_overhead_target(image, self.camera, self.target(width, height, x, y))
                        np.testing.assert_array_equal(actual, legacy_marker(image, x, y))
                        np.testing.assert_array_equal(image, original)
                        self.assertFalse(np.shares_memory(actual, image))

    def test_strided_rgba_input_retains_alpha_and_exact_rgb_pixels(self):
        image = np.random.default_rng(34).integers(0, 256, (80, 120, 4), dtype=np.uint8)[::2, ::-2]
        height, width = image.shape[:2]
        actual = annotate_overhead_target(image, self.camera, self.target(width, height, 2, height - 2))
        np.testing.assert_array_equal(actual, legacy_marker(image, 2, height - 2))
        np.testing.assert_array_equal(actual[:, :, 3], image[:, :, 3])

    def test_hidden_or_unavailable_target_returns_unchanged_independent_frame(self):
        image = np.arange(30 * 40 * 3, dtype=np.uint8).reshape(30, 40, 3)
        cases = (
            (None, self.target(40, 30, 20, 15)),
            (self.camera, self.target(40, 30, 20, 15, depth=-20)),
            (self.camera, self.target(40, 30, -1, 15)),
            (self.camera, self.target(40, 30, 40, 15)),
        )
        for camera, target in cases:
            actual = annotate_overhead_target(image, camera, target)
            np.testing.assert_array_equal(actual, image)
            self.assertFalse(np.shares_memory(actual, image))


if __name__ == "__main__":
    unittest.main()
