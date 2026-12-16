"""Regression coverage for the released checkpoint's legacy processor names.

Set IMPROMPTU_TEST_MODEL_PATH to a local 3B_AD_finetune directory to also run
the real processor on CPU. The optional check loads no model weights.
"""

import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard import serve_impromptu as serving


class ProcessorCompatibilityTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.model_path = Path(self.directory.name)
        self.legacy_calls = []
        self.tokenizer = object()
        self.video_processor = object()

        def processor_result():
            return SimpleNamespace(
                image_processor=SimpleNamespace(
                    min_pixels=3136, max_pixels=12845056,
                    size={"shortest_edge": 3136, "longest_edge": 12845056},
                    image_mean=[0.48145466, 0.4578275, 0.40821073],
                    image_std=[0.26862954, 0.26130258, 0.27577711],
                    patch_size=14, temporal_patch_size=2, merge_size=2,
                ),
                tokenizer=self.tokenizer,
                chat_template="checkpoint-owned chat template",
                video_processor=self.video_processor,
            )

        calls = self.legacy_calls

        class FakeQwenProcessor:
            image_processor_class = "AutoImageProcessor"
            video_processor_class = "AutoVideoProcessor"
            attributes = ["image_processor", "tokenizer", "video_processor"]

            @classmethod
            def from_pretrained(cls, path, **kwargs):
                calls.append((cls, path, kwargs))
                return processor_result()

        self.qwen_class = FakeQwenProcessor
        self.auto_class = SimpleNamespace(from_pretrained=Mock(side_effect=lambda *a, **k: processor_result()))
        self.transformers = SimpleNamespace(AutoProcessor=self.auto_class,
                                            Qwen2_5_VLProcessor=self.qwen_class)

    def checkpoint(self, image_type="Qwen2_5_VLImageProcessor", model_type="qwen2_5_vl"):
        preprocessor = {
            "image_processor_type": image_type,
            "processor_class": "Qwen2_5_VLProcessor",
            "min_pixels": 3136, "max_pixels": 12845056,
            "size": {"shortest_edge": 3136, "longest_edge": 12845056},
        }
        (self.model_path / "preprocessor_config.json").write_text(json.dumps(preprocessor))
        (self.model_path / "config.json").write_text(json.dumps({"model_type": model_type}))
        (self.model_path / "chat_template.json").write_text(json.dumps({"chat_template": "unchanged"}))
        return {file.name: file.read_bytes() for file in self.model_path.iterdir()}

    def load(self, max_pixels=65536):
        with patch.dict("sys.modules", {"transformers": self.transformers}):
            return serving.load_processor(self.model_path, max_image_pixels=max_pixels)

    def assert_bounded(self, processor, max_pixels):
        image = processor.image_processor
        self.assertEqual(image.min_pixels, 784)
        self.assertEqual(image.max_pixels, max_pixels)
        self.assertEqual(image.size, {"shortest_edge": 784, "longest_edge": max_pixels})
        self.assertEqual(image.image_mean, [0.48145466, 0.4578275, 0.40821073])
        self.assertEqual((image.patch_size, image.temporal_patch_size, image.merge_size), (14, 2, 2))
        self.assertIs(processor.tokenizer, self.tokenizer)
        self.assertIs(processor.video_processor, self.video_processor)
        self.assertEqual(processor.chat_template, "checkpoint-owned chat template")

    def test_legacy_checkpoint_uses_scoped_class_and_preserves_checkpoint(self):
        original = self.checkpoint()
        processor = self.load()
        self.auto_class.from_pretrained.assert_not_called()
        self.assertEqual(len(self.legacy_calls), 1)
        loader, path, kwargs = self.legacy_calls[0]
        self.assertTrue(issubclass(loader, self.qwen_class))
        self.assertIsNot(loader, self.qwen_class)
        self.assertEqual(loader.image_processor_class, "Qwen2VLImageProcessor")
        self.assertEqual(loader.video_processor_class, "AutoVideoProcessor")
        self.assertEqual(self.qwen_class.image_processor_class, "AutoImageProcessor")
        self.assertEqual(Path(path), self.model_path)
        self.assertTrue(kwargs["local_files_only"])
        self.assertFalse(kwargs["trust_remote_code"])
        self.assertFalse(kwargs["use_fast"])
        self.assertEqual((kwargs["min_pixels"], kwargs["max_pixels"]), (784, 65536))
        self.assert_bounded(processor, 65536)
        self.assertEqual({file.name: file.read_bytes() for file in self.model_path.iterdir()}, original)

    def test_canonical_and_other_processors_keep_auto_dispatch_with_consistent_limits(self):
        for image_type, model_type in (("Qwen2VLImageProcessor", "qwen2_5_vl"),
                                       ("ViTImageProcessor", "vit")):
            with self.subTest(image_type=image_type):
                self.checkpoint(image_type, model_type)
                self.auto_class.from_pretrained.reset_mock()
                processor = self.load(max_pixels=131072)
                self.auto_class.from_pretrained.assert_called_once()
                kwargs = self.auto_class.from_pretrained.call_args.kwargs
                self.assertTrue(kwargs["local_files_only"])
                self.assertFalse(kwargs["trust_remote_code"])
                self.assertEqual(self.legacy_calls, [])
                self.assert_bounded(processor, 131072)

    def test_legacy_name_does_not_override_an_unrelated_model_architecture(self):
        original = self.checkpoint(model_type="qwen2_vl")
        with self.assertRaises(ValueError):
            self.load()
        self.auto_class.from_pretrained.assert_not_called()
        self.assertEqual(self.legacy_calls, [])
        self.assertEqual({file.name: file.read_bytes() for file in self.model_path.iterdir()}, original)


@unittest.skipUnless(os.environ.get("IMPROMPTU_TEST_MODEL_PATH"),
                     "Set IMPROMPTU_TEST_MODEL_PATH for the optional real CPU processor check.")
class RealProcessorCompatibilityTests(unittest.TestCase):
    def test_local_checkpoint_three_images_template_tokenizer_and_pixel_bounds(self):
        import numpy as np
        from PIL import Image

        model_path = Path(os.environ["IMPROMPTU_TEST_MODEL_PATH"]).expanduser().resolve()
        metadata = model_path / "preprocessor_config.json"
        original = metadata.read_bytes()
        template = json.loads((model_path / "chat_template.json").read_text())["chat_template"]
        processor = serving.load_processor(model_path, max_image_pixels=65536)
        self.assertEqual(type(processor.image_processor).__name__, "Qwen2VLImageProcessor")
        self.assertEqual(processor.chat_template, template)
        self.assertIn(type(processor.tokenizer).__name__, {"Qwen2Tokenizer", "Qwen2TokenizerFast"})
        self.assertEqual(processor.image_processor.size, {"shortest_edge": 784, "longest_edge": 65536})
        self.assertEqual(processor.tokenizer.convert_tokens_to_ids("<|image_pad|>"), 151655)
        images = [Image.new("RGB", size, color) for size, color in
                  (((640, 480), "red"), ((1440, 960), "green"), ((1280, 1024), "blue"))]
        messages = [{"role": "user", "content": [
            {"type": "text", "text": "Predict six future vehicle positions from front, left and right."},
            *[{"type": "image", "image": image} for image in images],
        ]}]
        text = processor.apply_chat_template(messages, tokenize=False, add_generation_prompt=True)
        self.assertEqual(text.count("<|image_pad|>"), 3)
        self.assertTrue(text.endswith("<|im_start|>assistant\n"))
        inputs = processor(text=[text], images=images, padding=True, return_tensors="pt")
        self.assertEqual(inputs["pixel_values"].device.type, "cpu")
        grids = inputs["image_grid_thw"].numpy()
        self.assertEqual(grids.shape, (3, 3))
        grid_lengths = grids.prod(axis=1)
        self.assertTrue(np.all(grids[:, 0] == 1))
        self.assertTrue(np.all(grids[:, 1] * grids[:, 2] * 14**2 <= 65536))
        self.assertEqual(int((inputs["input_ids"] == 151655).sum()), int((grid_lengths // 4).sum()))
        self.assertEqual(inputs["pixel_values"].shape[0], int(grid_lengths.sum()))

        # Each view's first patch retains the correct RGB ordering through the
        # real checkpoint normalization and the packed Qwen visual tensor layout.
        offsets = np.cumsum(np.r_[0, grid_lengths[:-1]])
        mean = np.asarray(processor.image_processor.image_mean)
        std = np.asarray(processor.image_processor.image_std)
        for offset, image in zip(offsets, images):
            patch = inputs["pixel_values"][int(offset)].numpy().reshape(3, 2, 14, 14).mean(axis=(1, 2, 3))
            expected = (np.asarray(image.getpixel((0, 0))) / 255 - mean) / std
            np.testing.assert_allclose(patch, expected, rtol=1e-5, atol=1e-5)
        self.assertEqual(metadata.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
