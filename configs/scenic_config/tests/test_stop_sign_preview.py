"""Preview encoders cannot contaminate the tap's lossless snapshot cache."""
import threading
import unittest
from unittest.mock import Mock

import numpy as np

from scenic_integration.stop_sign.patch import StopSignColorPatchTap


class StopSignPreviewTests(unittest.TestCase):
    def tap(self):
        tap = object.__new__(StopSignColorPatchTap)
        tap._lock = threading.Lock()
        tap._latest = {"front": (42, np.full((4, 6, 3), 10, dtype=np.uint8))}
        tap._labels = {"front": "ATTACKED front", "front__reference": "REFERENCE front"}
        tap._image_encoder = Mock(return_value=b"lossless-png")
        tap._png_cache = {}
        tap._preview_encoder = None
        tap._preview_cache = {}
        return tap

    def test_preview_and_recording_caches_are_independent(self):
        tap = self.tap()
        jpeg = Mock(return_value=b"jpeg")
        source = tap._latest["front"][1]
        expected = source.copy()
        self.assertEqual(tap.preview_snapshots(jpeg), {"front": ("ATTACKED front", b"jpeg", 42)})
        self.assertEqual(tap.snapshots(), {"front": ("ATTACKED front", b"lossless-png", 42)})
        self.assertEqual(tap.preview_snapshots(jpeg), {"front": ("ATTACKED front", b"jpeg", 42)})
        self.assertEqual(tap.snapshots(), {"front": ("ATTACKED front", b"lossless-png", 42)})
        jpeg.assert_called_once_with(source)
        tap._image_encoder.assert_called_once_with(source)
        np.testing.assert_array_equal(source, expected)

    def test_new_pixels_same_frame_reencode_and_encoder_change_clears_cache(self):
        tap = self.tap()
        jpeg = Mock(side_effect=[b"first", b"second"])
        tap.preview_snapshots(jpeg)
        tap._latest["front"] = (42, np.full((4, 6, 3), 20, dtype=np.uint8))
        self.assertEqual(tap.preview_snapshots(jpeg)["front"][1], b"second")
        alternate = Mock(return_value=b"other-codec")
        self.assertEqual(tap.preview_snapshots(alternate)["front"][1], b"other-codec")
        self.assertEqual(jpeg.call_count, 2)
        alternate.assert_called_once()
        tap._latest.clear()
        self.assertEqual(tap.preview_snapshots(alternate), {})
        self.assertEqual(tap._preview_cache, {})

    def test_callback_during_encoding_cannot_mix_source_frame_and_pixels(self):
        tap = self.tap()
        original_pixels = tap._latest["front"][1]

        def encode(pixels):
            self.assertIs(pixels, original_pixels)
            tap._latest["front"] = (43, np.full((2, 3, 3), 99, dtype=np.uint8))
            return bytes([pixels[0, 0, 0]])

        self.assertEqual(tap.preview_snapshots(encode)["front"], ("ATTACKED front", b"\x0a", 42))
        self.assertEqual(tap._latest["front"][0], 43)

    def test_reference_labels_preserved_and_failed_encoding_is_not_cached(self):
        tap = self.tap()
        tap._latest["front__reference"] = (42, np.zeros((4, 6, 3), dtype=np.uint8))
        bad = Mock(side_effect=RuntimeError("encoding failed"))
        with self.assertRaisesRegex(RuntimeError, "encoding failed"):
            tap.preview_snapshots(bad)
        self.assertEqual(tap._preview_cache, {})
        good = Mock(return_value=b"jpeg")
        self.assertEqual(tap.preview_snapshots(good)["front__reference"],
                         ("REFERENCE front", b"jpeg", 42))
        self.assertEqual(good.call_count, 2)


if __name__ == "__main__":
    unittest.main()
