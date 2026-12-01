"""Live JPEG encoding must preserve source pixels, dimensions, and failures."""
import io
import unittest
from unittest.mock import patch

import numpy as np
from PIL import Image

from utils.dashboard.preview import encode_preview


class PreviewEncodingTests(unittest.TestCase):
    def test_jpeg_preserves_dimensions_and_does_not_modify_read_only_source(self):
        pixels = np.arange(23 * 41 * 3, dtype=np.uint8).reshape(23, 41, 3)
        # Sensor RGB channels may be a reversed-channel view of a BGRA buffer.
        pixels = pixels[:, :, ::-1]
        expected = pixels.copy()
        pixels.setflags(write=False)
        encoded = encode_preview(pixels)
        self.assertTrue(encoded.startswith(b"\xff\xd8"))
        with Image.open(io.BytesIO(encoded)) as decoded:
            self.assertEqual(decoded.format, "JPEG")
            self.assertEqual(decoded.size, (41, 23))
            self.assertEqual(decoded.mode, "RGB")
        np.testing.assert_array_equal(pixels, expected)
        self.assertFalse(pixels.flags.writeable)

    def test_invalid_shape_and_encoder_errors_remain_visible(self):
        for pixels in (np.zeros((10, 10), dtype=np.uint8), np.zeros((10, 10, 4), dtype=np.uint8)):
            with self.subTest(shape=pixels.shape), self.assertRaisesRegex(ValueError, "RGB"):
                encode_preview(pixels)
        with patch.object(Image.Image, "save", side_effect=OSError("encoder unavailable")):
            with self.assertRaisesRegex(OSError, "encoder unavailable"):
                encode_preview(np.zeros((10, 10, 3), dtype=np.uint8))


if __name__ == "__main__":
    unittest.main()
