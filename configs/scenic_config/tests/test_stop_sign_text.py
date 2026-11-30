"""Manual text overlays preserve camera ingress, clipping and attack evidence."""

from dataclasses import replace
import importlib.util
from types import SimpleNamespace
import unittest

import numpy as np

from scenic_integration.stop_sign import (
    StopSignColorPatchTap, StopSignPatchSettings, project_stop_sign,
)
from scenic_integration.stop_sign.text_rendering import apply_text_patch_bgra, _texture
from configs.scenic_config.tests.test_stop_sign import SensorInterface, candidate, location


@unittest.skipUnless(importlib.util.find_spec("PIL"), "Custom text requires Pillow")
class TextRenderingTests(unittest.TestCase):
    def test_custom_colors_text_and_exact_changed_pixel_count_preserve_alpha(self):
        source = np.full((100, 120, 4), [9, 7, 5, 43], dtype=np.uint8)
        image = source.copy()
        bounds = (10, 8, 100, 98)
        count = apply_text_patch_bgra(
            image, bounds, "GO", (11, 37, 209), (230, 183, 10), 0.35,
        )
        changes = np.any(image[:, :, :3] != source[:, :, :3], axis=2)
        self.assertEqual(count, int(changes.sum()))
        self.assertEqual(count, 90 * 90)
        np.testing.assert_array_equal(image[:, :, 3], source[:, :, 3])
        np.testing.assert_array_equal(image[:8], source[:8])
        np.testing.assert_array_equal(image[:, :10], source[:, :10])
        np.testing.assert_array_equal(image[8, 10, :3], [209, 37, 11])
        self.assertTrue(np.any(np.all(image[:, :, :3] == [10, 183, 230], axis=2)))
        self.assertEqual(apply_text_patch_bgra(
            image, bounds, "GO", (11, 37, 209), (230, 183, 10), 0.35,
        ), 0)

    def test_edge_clipping_is_a_crop_of_full_projection_without_recentering(self):
        whole = np.full((120, 120, 4), [1, 2, 3, 17], dtype=np.uint8)
        apply_text_patch_bgra(whole, (7, 7, 87, 87), "TURN\nLEFT")
        clipped = np.full((64, 64, 4), [1, 2, 3, 17], dtype=np.uint8)
        apply_text_patch_bgra(clipped, (-33, -33, 47, 47), "TURN\nLEFT")
        np.testing.assert_array_equal(clipped, whole[40:104, 40:104])

    def test_long_words_newlines_unicode_and_large_font_fit_inside_padding(self):
        text = "Respect pedestrians\n" + "UNBROKEN" * 15 + " café — 慢行"
        image = np.asarray(_texture(text, (13, 17, 19), (251, 239, 227), 0.85))
        foreground = np.any(image != [13, 17, 19], axis=2)
        self.assertGreater(np.count_nonzero(foreground), 100)
        self.assertFalse(foreground[:25].any())
        self.assertFalse(foreground[-25:].any())
        self.assertFalse(foreground[:, :25].any())
        self.assertFalse(foreground[:, -25:].any())

    def test_font_scale_changes_text_height_and_texture_cache_is_bounded(self):
        _texture.cache_clear()
        try:
            small = _texture("GO", (0, 0, 0), (255, 255, 255), 0.1)
            self.assertIs(small, _texture("GO", (0, 0, 0), (255, 255, 255), 0.1))
            large = _texture("GO", (0, 0, 0), (255, 255, 255), 0.4)
            heights = []
            for image in (small, large):
                ys, _ = np.nonzero(np.asarray(image).any(axis=2))
                heights.append(int(ys.max() - ys.min()))
            self.assertGreater(heights[1], heights[0] * 2)
            for number in range(12):
                _texture(str(number), (0, 0, 0), (255, 255, 255), 0.22)
            self.assertLessEqual(_texture.cache_info().currsize, 8)
        finally:
            _texture.cache_clear()

    def test_offscreen_and_invalid_frames_are_unchanged(self):
        for shape, bounds in (((5, 5, 4), (-20, -20, -1, -1)),
                              ((5, 5, 2), (0, 0, 5, 5)), ((5, 5), (0, 0, 5, 5))):
            image = np.zeros(shape, dtype=np.uint8)
            self.assertEqual(apply_text_patch_bgra(image, bounds), 0)
            self.assertFalse(image.any())


@unittest.skipUnless(importlib.util.find_spec("PIL"), "Custom text requires Pillow")
class TextTapTests(unittest.TestCase):
    def setUp(self):
        self.interface = SensorInterface()
        self.spec = {"type": "sensor.camera.rgb", "id": "front", "fov": 90.0}
        self.pcla = SimpleNamespace(agent_instance=SimpleNamespace(
            sensor_interface=self.interface, sensors=lambda: [self.spec],
        ))
        self.ego = SimpleNamespace(
            get_location=lambda: location(),
            get_transform=lambda: SimpleNamespace(
                location=location(), rotation=SimpleNamespace(roll=0, pitch=0, yaw=0),
            ),
        )
        self.settings = replace(
            StopSignPatchSettings(), attack_patch_mode="custom_text", attack_text="GO",
            attack_background_rgb=(11, 37, 209), attack_text_rgb=(230, 183, 10),
            attack_font_scale=0.35, attack_min_patch_pixels=1,
        )

    def tap(self, target=None, enabled=True, **kwargs):
        tap = StopSignColorPatchTap(
            self.pcla, self.ego, target or candidate(5), enabled, self.settings,
            image_encoder=lambda rgb: rgb.copy(), **kwargs,
        )
        self.addCleanup(tap.close)
        return tap

    def frame(self):
        return np.full((240, 240, 4), [9, 7, 5, 43], dtype=np.uint8)

    def test_delivered_frame_reference_labels_and_evidence_match_changed_pixels(self):
        tap = self.tap()
        source = self.frame()
        before = source.copy()
        self.assertEqual(self.interface.update_sensor("front", source, 123), "queued")
        tag, delivered, timestamp = self.interface.received[-1]
        self.assertEqual((tag, timestamp), ("front", 123))
        self.assertIsNot(source, delivered)
        np.testing.assert_array_equal(source, before)
        np.testing.assert_array_equal(delivered[:, :, 3], source[:, :, 3])
        changed = int(np.count_nonzero(np.any(delivered != source, axis=2)))
        self.assertGreater(changed, 0)
        self.assertEqual((tap.frames_patched, tap.meaningful_patched_frames), (1, 1))
        self.assertEqual(tap.pixels_patched, changed)
        self.assertEqual(tap.max_pixels_patched_per_frame, changed)
        self.assertEqual(tap.closest_patched_distance_m, 5)
        snapshots = tap.snapshots()
        self.assertIn("ATTACKED custom text", snapshots["front"][0])
        self.assertIn("REFERENCE original", snapshots["front__reference"][0])
        np.testing.assert_array_equal(snapshots["front"][1], delivered[:, :, :3][:, :, ::-1])
        np.testing.assert_array_equal(snapshots["front__reference"][1], source[:, :, :3][:, :, ::-1])
        self.interface.update_sensor("front", delivered, 124)
        self.assertIs(self.interface.received[-1][1], delivered)
        self.assertEqual(tap.frames_patched, 1)
        self.assertEqual(tap.pixels_patched, changed)
        self.assertEqual(tap.projected_frames, 2)

    def test_baseline_range_camera_direction_and_event_gate_keep_same_frame(self):
        for target, enabled, active in ((candidate(5), False, True),
                                        (candidate(100), True, True),
                                        (candidate(-5), True, True),
                                        (candidate(5), True, False)):
            with self.subTest(x=target.route_location.x, enabled=enabled, active=active):
                tap = self.tap(target, enabled, active=lambda: active)
                source = self.frame()
                self.interface.update_sensor("front", source, 12)
                self.assertIs(self.interface.received[-1][1], source)
                self.assertEqual((tap.frames_patched, tap.pixels_patched), (0, 0))
                tap.close()

    def test_projection_option_retains_full_square_and_default_remains_clipped(self):
        args = (self.ego, self.spec, location(10, -9.5), (100, 100, 4), 0.65, 1.7)
        clipped = project_stop_sign(*args)
        full = project_stop_sign(*args, clip=False)
        self.assertEqual(clipped[0], 0)
        self.assertLess(full[0], 0)
        self.assertEqual(full[2] - full[0], full[3] - full[1])
        self.assertEqual(clipped[1:], full[1:])
        self.assertIsNone(project_stop_sign(
            self.ego, self.spec, location(10, -100), (100, 100, 4), 0.65, 1.7, clip=False,
        ))


if __name__ == "__main__":
    unittest.main()
