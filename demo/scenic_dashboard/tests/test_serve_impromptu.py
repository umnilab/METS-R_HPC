import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
import http.client
import importlib.util
import inspect
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import types
import unittest
from unittest.mock import Mock, patch

import numpy as np
from PIL import Image

from demo.scenic_dashboard import serve_impromptu as serving


def png_uri(color, size=(8, 6)):
    buffer = io.BytesIO()
    Image.new("RGB", size, color).save(buffer, format="PNG")
    return "data:image/png;base64," + base64.b64encode(buffer.getvalue()).decode("ascii")


def payload():
    return {
        "model": serving.DEFAULT_MODEL_NAME,
        "messages": [{"role": "user", "content": [
            {"type": "text", "text": "Front, left, right. Predict six future positions."},
            *[{"type": "image_url", "image_url": {"url": png_uri(color)}}
              for color in ("red", "green", "blue")],
        ]}],
        "max_tokens": 128, "temperature": 0,
    }


class RecordingBackend:
    def __init__(self):
        self.requests = []
        self.entered = threading.Event()
        self.active = 0
        self.maximum_active = 0
        self.delay = 0
        self.fail = False

    def generate(self, request):
        self.requests.append(request)
        self.active += 1
        self.maximum_active = max(self.maximum_active, self.active)
        self.entered.set()
        try:
            if self.delay:
                time.sleep(self.delay)
            if self.fail:
                raise RuntimeError("Test GPU error")
            return serving.Generation("<PLANNING>[1,0],[2,0],[3,0],[4,0],[5,0],[6,0]</PLANNING>", 7, 20)
        finally:
            self.active -= 1


class ServingProtocolTests(unittest.TestCase):
    def setUp(self):
        self.backend = RecordingBackend()
        self.server = serving.ImpromptuServer(("127.0.0.1", 0), self.backend)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01})
        self.thread.start()
        self.addCleanup(self.stop_server)

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def request(self, method="POST", path="/v1/chat/completions", data=None, raw=None, headers=None):
        connection = http.client.HTTPConnection(*self.server.server_address, timeout=5)
        try:
            body = raw if raw is not None else json.dumps(payload() if data is None else data).encode()
            connection.request(method, path, body=None if method == "GET" else body,
                               headers=headers or {"Content-Type": "application/json"})
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    def test_unread_input_is_read_before_closing(self):
        # Otherwise Windows resets the connection and can drop the answer.
        connection = Mock(**{"recv.side_effect": [b"unread", b""]})
        self.server.close_request(connection)
        self.assertEqual([call[0] for call in connection.method_calls], ["settimeout", "recv", "recv", "close"])

    def test_discovery_and_three_distinct_images_round_trip(self):
        status, models = self.request("GET", "/v1/models")
        self.assertEqual(status, 200)
        self.assertEqual(models["data"][0]["id"], serving.DEFAULT_MODEL_NAME)
        status, response = self.request()
        self.assertEqual(status, 200)
        self.assertEqual(response["object"], "chat.completion")
        self.assertIn("<PLANNING>", response["choices"][0]["message"]["content"])
        self.assertEqual(response["usage"]["total_tokens"], 27)
        request = self.backend.requests[0]
        self.assertEqual([image.getpixel((0, 0)) for image in request.images],
                         [(255, 0, 0), (0, 128, 0), (0, 0, 255)])
        self.assertEqual([block["type"] for block in request.messages[0]["content"]],
                         ["text", "image", "image", "image"])

    def test_invalid_requests_never_invoke_model(self):
        cases = []
        wrong_model = payload()
        wrong_model["model"] = "unknown"
        cases.append((wrong_model, 404))
        for key, value in (("max_tokens", 2049), ("max_tokens", True),
                           ("temperature", 0.5), ("stream", True)):
            item = payload()
            item[key] = value
            cases.append((item, 400))
        for url in ("http://127.0.0.1/private", "file:///tmp/image.png",
                    "data:image/png;base64,bad!", "data:image/jpeg;base64,AAAA"):
            item = payload()
            item["messages"][0]["content"][1]["image_url"]["url"] = url
            cases.append((item, 400))
        two_images = payload()
        two_images["messages"][0]["content"].pop()
        cases.append((two_images, 400))
        for profile, count in (("released_front_positions", 3), ("bridge_three", 1),
                               ("unknown", 3)):
            item = payload()
            item["input_profile"] = profile
            item["messages"][0]["content"] = item["messages"][0]["content"][:count + 1]
            cases.append((item, 400))
        for item, expected in cases:
            with self.subTest(item=item):
                status, response = self.request(data=item)
                self.assertEqual(status, expected)
                self.assertTrue(response["error"]["message"])
        self.assertEqual(self.backend.requests, [])

    def test_malformed_json_and_request_size_limit(self):
        status, _ = self.request(raw=b"{")
        self.assertEqual(status, 400)
        self.server.max_request_bytes = 32
        status, _ = self.request(raw=b" " * 33)
        self.assertEqual(status, 413)
        self.assertEqual(self.backend.requests, [])

    def test_serializes_generation_but_discovery_remains_available(self):
        self.backend.delay = 0.1
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.request)
            self.assertTrue(self.backend.entered.wait(timeout=2))
            second = pool.submit(self.request)
            self.assertEqual(self.request("GET", "/v1/models")[0], 200)
            self.assertEqual(first.result()[0], 200)
            self.assertEqual(second.result()[0], 200)
        self.assertEqual(self.backend.maximum_active, 1)

    def test_backend_error_is_not_returned_as_a_driving_completion(self):
        self.backend.fail = True
        with patch("sys.stderr", new=io.StringIO()):
            status, response = self.request()
        self.assertEqual(status, 500)
        self.assertIn("error", response)
        self.assertNotIn("choices", response)

    def test_nonfinite_error_is_bounded_and_preserves_diagnostics_only_in_server_log(self):
        def invalid_generation(request):
            try:
                raise ValueError("private diagnostic detail")
            except ValueError as exc:
                raise serving.GenerationError("invalid model scores at token 2") from exc

        with patch.object(self.backend, "generate", side_effect=invalid_generation), \
                patch("sys.stderr", new=io.StringIO()) as log:
            status, response = self.request()
        self.assertEqual(status, 500)
        self.assertEqual(response, {"error": {
            "type": "generation_error", "code": "nonfinite_logits",
            "message": serving.GenerationError.public_message,
        }})
        self.assertLess(len(response["error"]["message"]), 300)
        self.assertNotIn("private", json.dumps(response))
        self.assertNotIn("choices", response)
        self.assertIn("private diagnostic detail", log.getvalue())
        self.assertIn("invalid model scores at token 2", log.getvalue())

    def test_model_discovery_reports_resolved_inference_precision(self):
        self.backend.metadata = {"dtype": "bfloat16", "quantization": "nf4"}
        status, response = self.request("GET", "/v1/models")
        self.assertEqual(status, 200)
        self.assertEqual(response["data"][0]["metadata"], self.backend.metadata)
        self.assertEqual(self.backend.requests, [])


class ServingModelTests(unittest.TestCase):
    def test_resizes_before_gpu_and_rejects_decompression_size(self):
        item = payload()
        item["messages"][0]["content"][1]["image_url"]["url"] = png_uri("red", (800, 400))
        parsed = serving.parse_request(item, serving.DEFAULT_MODEL_NAME, 10000)
        image = parsed.images[0]
        self.assertLessEqual(image.width * image.height, 10000)
        self.assertAlmostEqual(image.width / image.height, 2, delta=0.03)
        with patch.object(serving, "MAX_SOURCE_IMAGE_PIXELS", 100):
            with self.assertRaises(serving.RequestError) as caught:
                serving.parse_request(item, serving.DEFAULT_MODEL_NAME, 10000)
        self.assertEqual(caught.exception.status, 413)

    def test_download_pins_revision_and_excludes_training_artifacts(self):
        download = Mock()
        hub = types.SimpleNamespace(snapshot_download=download)
        with tempfile.TemporaryDirectory() as directory, patch.dict("sys.modules", {"huggingface_hub": hub}):
            path = serving.download_model(Path(directory))
            self.assertEqual(path, Path(directory).resolve() / "3B_AD_finetune")
        args = download.call_args.kwargs
        self.assertEqual(args["repo_id"], "aaaaaap/ImpromptuVLAModel")
        self.assertEqual(args["revision"], "33aa6f34af6eb2ed81d8148c7dfc32c81471caa4")
        self.assertTrue(all(name.startswith("3B_AD_finetune/") for name in args["allow_patterns"]))
        self.assertFalse(any("*" in name or name.endswith((".pt", ".pth", ".bin"))
                             or "global_step" in name for name in args["allow_patterns"]))
        self.assertIn("3B_AD_finetune/model-00002-of-00002.safetensors", args["allow_patterns"])

    def test_float16_local_safetensors_loader_and_prompt_trimming(self):
        class Inputs(dict):
            def to(self, device):
                self.device = device
                return self

        inputs = Inputs(input_ids=np.array([[1, 2, 3]]))
        processor = Mock()
        processor.apply_chat_template.return_value = "formatted chat"
        processor.return_value = inputs
        processor.decode.return_value = "[1, 0]"
        model = Mock(device="cuda:0")
        model.generation_config = types.SimpleNamespace(
            do_sample=True, num_beams=1, temperature=0.1, top_p=0.001, top_k=1,
            repetition_penalty=1.05, eos_token_id=[151645, 151643], pad_token_id=151643,
        )
        model.generate.return_value = np.array([[1, 2, 3, 11, 12]])
        model_class = Mock()
        model_class.from_pretrained.return_value = model
        processor_class = Mock()
        processor_class.from_pretrained.return_value = processor
        torch = types.SimpleNamespace(float16="float16", cuda=Mock(), inference_mode=nullcontext)
        torch.cuda.is_available.return_value = True
        transformers = types.SimpleNamespace(AutoProcessor=processor_class,
                                              Qwen2_5_VLForConditionalGeneration=model_class)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "config.json").write_text("{}")
            (path / "model.safetensors.index.json").write_text("{}")
            with patch.dict("sys.modules", {"torch": torch, "transformers": transformers}):
                backend = serving.TransformersBackend(path, max_image_pixels=262144, dtype="float16")
                request = serving.parse_request(payload(), serving.DEFAULT_MODEL_NAME, 262144)
                result = backend.generate(request)
        kwargs = model_class.from_pretrained.call_args.kwargs
        self.assertEqual(kwargs["torch_dtype"], "float16")
        self.assertTrue(kwargs["local_files_only"])
        self.assertTrue(kwargs["use_safetensors"])
        self.assertFalse(kwargs["trust_remote_code"])
        self.assertFalse(processor_class.from_pretrained.call_args.kwargs["use_fast"])
        self.assertEqual(processor.call_args.kwargs["images"], request.images)
        np.testing.assert_array_equal(processor.decode.call_args.args[0], [11, 12])
        self.assertEqual((result.prompt_tokens, result.completion_tokens), (3, 2))
        self.assertFalse(model.generate.call_args.kwargs["do_sample"])
        generate_kwargs = model.generate.call_args.kwargs
        config = generate_kwargs["generation_config"]
        self.assertIs(config, backend.generation_config)
        self.assertIsNot(config, model.generation_config)
        self.assertFalse(generate_kwargs["use_model_defaults"])
        self.assertEqual((config.temperature, config.top_p, config.top_k), (1.0, 1.0, 50))
        self.assertEqual(config.repetition_penalty, 1.05)
        self.assertEqual(config.eos_token_id, [151645, 151643])
        self.assertEqual(config.pad_token_id, 151643)
        self.assertEqual((model.generation_config.do_sample, model.generation_config.temperature,
                          model.generation_config.top_p, model.generation_config.top_k),
                         (True, 0.1, 0.001, 1))
        self.assertIsNot(config.eos_token_id, model.generation_config.eos_token_id)
        self.assertFalse(config.remove_invalid_values)
        self.assertEqual(generate_kwargs["stop_strings"], ["</PLANNING>"])
        self.assertIs(generate_kwargs["tokenizer"], processor.tokenizer)
        self.assertEqual(generate_kwargs["logits_processor"], [backend.logits_guard])
        self.assertIsInstance(backend.logits_guard, serving.FiniteLogitsGuard)
        self.assertEqual(backend.metadata, {"dtype": "float16", "quantization": "none"})

    def test_natural_stops_at_the_token_cap_are_not_mislabeled_truncated(self):
        cases = [
            ([11, 151645], "completed answer", 2, [151645, 151643], "stop"),
            ([11, 151643], "completed answer", 2, 151643, "stop"),
            ([11, 12], "<PLANNING>[1,0]</PLANNING>", 2, [151645], "stop"),
            ([11, 12], "<PLANNING>[1,0]", 2, [151645], "length"),
            ([11], "short answer", 2, None, "stop"),
        ]
        for tokens, text, limit, eos, expected in cases:
            with self.subTest(tokens=tokens, text=text):
                self.assertEqual(serving.generation_finish_reason(np.array(tokens), text, limit, eos), expected)

    def test_native_dtype_selection_and_explicit_unsupported_bfloat16(self):
        torch = types.SimpleNamespace(float16="fp16", bfloat16="bf16", cuda=Mock())
        torch.cuda.device.side_effect = lambda device: nullcontext()
        for supported, expected in ((True, ("bf16", "bfloat16")), (False, ("fp16", "float16"))):
            with self.subTest(native_support=supported):
                torch.cuda.is_bf16_supported.return_value = supported
                self.assertEqual(serving.select_inference_dtype(torch, "auto"), expected)
                torch.cuda.is_bf16_supported.assert_called_with(including_emulation=False)
                torch.cuda.device.assert_called_with(0)
        with self.assertRaisesRegex(RuntimeError, "native BF16 support.*--dtype auto.*--dtype float16"):
            serving.select_inference_dtype(torch, "bfloat16")
        torch.cuda.is_bf16_supported.reset_mock()
        self.assertEqual(serving.select_inference_dtype(torch, "float16"), ("fp16", "float16"))
        torch.cuda.is_bf16_supported.assert_not_called()

    def test_old_torch_dtype_check_never_mistakes_emulation_for_native_support(self):
        torch = types.SimpleNamespace(float16="fp16", bfloat16="bf16", cuda=Mock(),
                                      version=types.SimpleNamespace(cuda="12.6"))
        torch.cuda.device.side_effect = lambda device: nullcontext()
        torch.cuda.is_bf16_supported.side_effect = TypeError("no including_emulation parameter")
        for capability, expected in (((7, 5), "float16"), ((8, 6), "bfloat16")):
            torch.cuda.get_device_capability.return_value = capability
            self.assertEqual(serving.select_inference_dtype(torch, "auto")[1], expected)

    def test_auto_bfloat16_is_used_for_weights_and_nf4_compute(self):
        torch = types.SimpleNamespace(float16="fp16", bfloat16="bf16", cuda=Mock())
        torch.cuda.is_available.return_value = True
        torch.cuda.is_bf16_supported.return_value = True
        torch.cuda.device.side_effect = lambda device: nullcontext()
        model_class = Mock()
        model_class.from_pretrained.return_value.generation_config = types.SimpleNamespace()
        quantization = Mock()
        transformers = types.SimpleNamespace(Qwen2_5_VLForConditionalGeneration=model_class,
                                              BitsAndBytesConfig=quantization)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "config.json").write_text("{}")
            (path / "model.safetensors.index.json").write_text("{}")
            with patch.dict("sys.modules", {"torch": torch, "transformers": transformers}), \
                    patch.object(serving, "load_processor", return_value=Mock()):
                backend = serving.TransformersBackend(path, max_image_pixels=262144, load_in_4bit=True)
        self.assertEqual(model_class.from_pretrained.call_args.kwargs["torch_dtype"], "bf16")
        self.assertEqual(quantization.call_args.kwargs["bnb_4bit_compute_dtype"], "bf16")
        self.assertEqual(backend.metadata, {"dtype": "bfloat16", "quantization": "nf4"})

    @unittest.skipUnless(importlib.util.find_spec("torch"), "Requires PyTorch in the inference environment")
    def test_nonfinite_logits_fail_before_argmax_without_repairing_scores(self):
        import torch

        guard = serving.FiniteLogitsGuard(torch)
        ids = torch.tensor([[1, 2]])
        for values in ([float("nan"), 1.0], [float("inf"), 1.0],
                       [float("-inf"), float("-inf")], [float("nan"), float("nan")]):
            with self.subTest(values=values):
                scores = torch.tensor([values])
                original = scores.clone()
                with self.assertRaises(serving.GenerationError):
                    guard(ids, scores)
                torch.testing.assert_close(scores, original, equal_nan=True)
        # Token masking is legitimate, and no copy/normalization alters winners.
        scores = torch.tensor([[float("-inf"), 2.0, 1.0]])
        self.assertIs(guard(ids, scores), scores)
        self.assertEqual(scores.argmax(dim=-1).tolist(), [1])
        # A valid row cannot conceal another row with no candidates.
        with self.assertRaises(serving.GenerationError):
            guard(ids.repeat(2, 1), torch.tensor([[0.0, 1.0], [float("-inf"), float("-inf")]]))

    def test_real_transformers_stopping_retains_checkpoint_planning_marker(self):
        model_path = os.environ.get("IMPROMPTU_TEST_MODEL_PATH")
        if not model_path:
            self.skipTest("Set IMPROMPTU_TEST_MODEL_PATH for the CPU-only local-tokenizer stopping check.")
        import torch
        from transformers import AutoTokenizer
        from transformers.generation.logits_process import LogitsProcessorList
        from transformers.generation.stopping_criteria import EosTokenCriteria, MaxLengthCriteria, StopStringCriteria

        tokenizer = AutoTokenizer.from_pretrained(model_path, local_files_only=True, trust_remote_code=False)
        stop = StopStringCriteria(tokenizer, [serving.PLANNING_END])
        plan = "<PLANNING>[1,0],[2,0],[3,0],[4,0],[5,0],[6,0]</PLANNING>"
        ids = tokenizer.encode(plan + " Trailing narration", add_special_tokens=False)
        first_stop = next(index for index in range(1, len(ids) + 1)
                          if stop(torch.tensor([ids[:index]]), None).item())
        decoded = tokenizer.decode(ids[:first_stop], skip_special_tokens=True)
        self.assertEqual(decoded, plan)
        self.assertFalse(stop(torch.tensor([ids[:first_stop - 1]]), None).item())
        final = torch.tensor([[123, 151645]])
        self.assertTrue(EosTokenCriteria([151645, 151643])(final, None).item())
        self.assertTrue(MaxLengthCriteria(2)(final, None).item())
        processors = LogitsProcessorList([serving.FiniteLogitsGuard(torch)])
        with self.assertRaises(serving.GenerationError):
            processors(final, torch.tensor([[float("nan"), 1.0]]))

    def test_cli_passes_explicit_and_default_dtype(self):
        for arguments, expected in (([], "auto"), (["--dtype", "float16"], "float16")):
            with self.subTest(arguments=arguments), \
                    patch.object(serving, "TransformersBackend") as backend, \
                    patch.object(serving, "ImpromptuServer"), patch("builtins.print"):
                self.assertEqual(serving.main(["--model-path", "/local/checkpoint", *arguments]), 0)
                self.assertEqual(backend.call_args.kwargs["dtype"], expected)
                self.assertEqual(backend.call_args.args[0], Path("/local/checkpoint"))

    def test_default_download_and_serving_locations_match(self):
        weights = Path(__file__).resolve().parents[3] / "pretrained_weight"
        with patch.object(serving, "download_model") as download, \
                patch.object(serving, "TransformersBackend") as backend, \
                patch.object(serving, "ImpromptuServer"), patch("builtins.print"):
            self.assertEqual(serving.main(["--download-model"]), 0)
            backend.assert_not_called()
            self.assertEqual(serving.main([]), 0)
        download.assert_called_once_with(weights)
        self.assertEqual(backend.call_args.args[0], weights / "3B_AD_finetune")

    def test_real_transformers_greedy_config_validates_without_sampling_warnings(self):
        try:
            from transformers import GenerationConfig
            from transformers.generation.utils import GenerationMixin
        except ImportError:
            self.skipTest("Optional Transformers config check needs the separate inference environment.")
        if "strict" not in inspect.signature(GenerationConfig.validate).parameters:
            self.skipTest("Strict generation validation needs the Impromptu environment's Transformers API.")
        # Match the released checkpoint's settings, using a recent version to
        # exercise Transformers' automatic model-default fallback as well.
        checkpoint = GenerationConfig(
            do_sample=True, temperature=0.1, top_p=0.001, top_k=1,
            repetition_penalty=1.05, eos_token_id=[151645, 151643],
            pad_token_id=151643, bos_token_id=151643, transformers_version="4.52.3",
        )
        original = checkpoint.to_dict()
        old_greedy = serving.greedy_generation_config(checkpoint)
        old_greedy.temperature, old_greedy.top_p, old_greedy.top_k = 0.1, 0.001, 1
        with self.assertRaisesRegex(ValueError, "temperature"):
            old_greedy.validate(strict=True)
        configured = serving.greedy_generation_config(checkpoint)
        with self.assertNoLogs("transformers.generation", level="WARNING"):
            prepared, remaining = GenerationMixin._prepare_generation_config(
                types.SimpleNamespace(generation_config=checkpoint), configured,
                use_model_defaults=False, do_sample=False, num_beams=1,
                use_cache=True, max_new_tokens=32,
            )
            prepared.validate(strict=True)
        self.assertEqual(remaining, {})
        self.assertEqual(prepared.get_generation_mode(), old_greedy.get_generation_mode())
        self.assertEqual(str(prepared.get_generation_mode().value), "greedy_search")
        self.assertEqual(prepared.repetition_penalty, checkpoint.repetition_penalty)
        self.assertEqual(prepared.eos_token_id, checkpoint.eos_token_id)
        self.assertEqual(prepared.pad_token_id, checkpoint.pad_token_id)
        self.assertEqual(checkpoint.to_dict(), original)
        self.assertEqual(configured.max_new_tokens, checkpoint.max_new_tokens)

    def test_processor_failure_does_not_load_weights_or_report_a_vram_error(self):
        torch = types.SimpleNamespace(float16="float16", cuda=Mock())
        torch.cuda.is_available.return_value = True
        model_class = Mock()
        transformers = types.SimpleNamespace(Qwen2_5_VLForConditionalGeneration=model_class)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "config.json").write_text("{}")
            (path / "model.safetensors.index.json").write_text("{}")
            with patch.dict("sys.modules", {"torch": torch, "transformers": transformers}), \
                    patch.object(serving, "load_processor", side_effect=ValueError("Invalid processor metadata")):
                with self.assertRaisesRegex(RuntimeError, "processor/tokenizer metadata") as caught:
                    serving.TransformersBackend(path, max_image_pixels=262144, dtype="float16")
        model_class.from_pretrained.assert_not_called()
        self.assertIn("weights have not been loaded", str(caught.exception))
        self.assertNotIn("VRAM", str(caught.exception))

    def test_missing_checkpoint_fails_without_loading_torch(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(RuntimeError, "--download-model"):
                serving.TransformersBackend(Path(directory), max_image_pixels=262144)


if __name__ == "__main__":
    unittest.main()
