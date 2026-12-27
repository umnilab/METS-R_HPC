"""Serve the released Impromptu VLA 3B checkpoint in a separate environment.

Only local, safetensors-format model files are loaded. The HTTP interface is the
small OpenAI-compatible subset used by Scenic dashboard; it never downloads image URLs or
deserializes tensors from requests. No model is downloaded merely by importing
this module or starting the server.

Sources:
https://github.com/ahydchh/Impromptu-VLA
https://huggingface.co/aaaaaap/ImpromptuVLAModel/tree/main/3B_AD_finetune
https://huggingface.co/Qwen/Qwen2.5-VL-3B-Instruct#quickstart
"""

from __future__ import annotations

import argparse
import base64
import binascii
from copy import deepcopy
from dataclasses import dataclass
import io
import json
import math
from pathlib import Path
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import uuid
import warnings


MODEL_REPOSITORY = "aaaaaap/ImpromptuVLAModel"
MODEL_REVISION = "33aa6f34af6eb2ed81d8148c7dfc32c81471caa4"
MODEL_SUBFOLDER = "3B_AD_finetune"
WEIGHTS_DIR = Path(__file__).resolve().parents[2] / "pretrained_weight"
DEFAULT_MODEL_NAME = "impromptu-vla-3b"
DEFAULT_MAX_IMAGE_PIXELS = 262144
MAX_REQUEST_BYTES = 16 * 1024 * 1024
MAX_SOURCE_IMAGE_PIXELS = 8 * 1024 * 1024
MAX_IMAGE_BYTES = 6 * 1024 * 1024
MAX_TEXT_CHARACTERS = 65536
MAX_OUTPUT_TOKENS = 2048
PLANNING_END = "</PLANNING>"
INFERENCE_FILES = (
    "config.json", "generation_config.json", "preprocessor_config.json",
    "tokenizer_config.json", "tokenizer.json", "chat_template.json",
    "special_tokens_map.json", "added_tokens.json", "vocab.json", "merges.txt",
    "model.safetensors.index.json", "model-00001-of-00002.safetensors",
    "model-00002-of-00002.safetensors",
)


class RequestError(ValueError):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


class GenerationError(RuntimeError):
    """Detailed server diagnostic with a fixed, bounded public error contract."""

    code = "nonfinite_logits"
    public_message = (
        "Impromptu model produced non-finite generation scores; generation stopped. "
        "Check inference precision and model-server logs."
    )


class FiniteLogitsGuard:
    """Abort invalid greedy decisions instead of repairing their probabilities."""

    def __init__(self, torch_module):
        self.torch = torch_module

    def __call__(self, input_ids, scores):
        torch = self.torch
        # Negative infinity is a normal token mask, provided each row still has
        # a finite candidate. NaNs/+inf must never reach argmax (NaN can pick 0).
        invalid = (torch.isnan(scores).any() | torch.isposinf(scores).any()
                   | (~torch.isfinite(scores).any(dim=-1)).any())
        if bool(invalid):
            raise GenerationError(
                f"Invalid generation logits before token selection: shape={tuple(scores.shape)}, "
                f"dtype={scores.dtype}, input_tokens={input_ids.shape[-1]}; "
                "NaN, positive infinity, or a row without finite candidates."
            )
        return scores


@dataclass(frozen=True)
class InferenceRequest:
    messages: list[dict]
    images: list
    max_tokens: int


@dataclass(frozen=True)
class Generation:
    text: str
    prompt_tokens: int = 0
    completion_tokens: int = 0
    finish_reason: str = "stop"


def _positive_int(value, name: str, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
        raise RequestError(f"{name} must be an integer between 1 and {maximum}.")
    return value


def _png_image(url: str, max_image_pixels: int):
    from PIL import Image, UnidentifiedImageError

    prefix = "data:image/png;base64,"
    if not isinstance(url, str) or not url.startswith(prefix):
        raise RequestError("Images must be PNG data URIs; file paths and remote image URLs are unsupported.")
    encoded = url[len(prefix):]
    if len(encoded) > 4 * math.ceil(MAX_IMAGE_BYTES / 3):
        raise RequestError("An encoded image exceeds the 6 MiB image limit.", 413)
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise RequestError("An image contains invalid base64.") from exc
    if len(raw) > MAX_IMAGE_BYTES:
        raise RequestError("An image exceeds the 6 MiB image limit.", 413)
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            with Image.open(io.BytesIO(raw)) as source:
                if source.format != "PNG":
                    raise RequestError("Image content must be PNG, matching its data URI.")
                if source.width * source.height > MAX_SOURCE_IMAGE_PIXELS:
                    raise RequestError("An image exceeds the 8 megapixel source limit.", 413)
                if getattr(source, "n_frames", 1) != 1:
                    raise RequestError("Animated PNG images are unsupported.")
                image = source.convert("RGB")
    except RequestError:
        raise
    except (UnidentifiedImageError, OSError, ValueError,
            Image.DecompressionBombError, Image.DecompressionBombWarning) as exc:
        raise RequestError("An image is not a valid, bounded PNG.") from exc
    # Bound input before allocating GPU tensors; the processor also receives this limit.
    if image.width * image.height > max_image_pixels:
        scale = math.sqrt(max_image_pixels / (image.width * image.height))
        size = (max(1, int(image.width * scale)), max(1, int(image.height * scale)))
        image = image.resize(size, Image.Resampling.LANCZOS)
    return image


def parse_request(payload, model_name: str, max_image_pixels: int) -> InferenceRequest:
    """Validate the supported chat subset and preserve image order exactly."""
    if not isinstance(payload, dict):
        raise RequestError("The request must be a JSON object.")
    if payload.get("model") != model_name:
        raise RequestError(f"Unknown model; use {model_name!r}.", 404)
    if payload.get("stream", False) is not False:
        raise RequestError("Streaming is unsupported; set stream to false.")
    temperature = payload.get("temperature", 0)
    if isinstance(temperature, bool) or not isinstance(temperature, (int, float)) or temperature != 0:
        raise RequestError("This reproducible driving server requires temperature=0.")
    if payload.get("n", 1) != 1:
        raise RequestError("Only one completion per request is supported.")
    max_tokens = _positive_int(payload.get("max_tokens", 768), "max_tokens", MAX_OUTPUT_TOKENS)
    input_profile = payload.get("input_profile", "bridge_three")
    if input_profile not in ("bridge_three", "released_front_positions"):
        raise RequestError("input_profile must be bridge_three or released_front_positions.")
    required_images = 1 if input_profile == "released_front_positions" else 3
    messages = payload.get("messages")
    if not isinstance(messages, list) or not 1 <= len(messages) <= 16:
        raise RequestError("messages must contain between 1 and 16 chat messages.")
    cleaned, images = [], []
    text_length = 0
    has_user = False
    for message in messages:
        if not isinstance(message, dict) or message.get("role") not in {"system", "user", "assistant"}:
            raise RequestError("Each message needs a system, user, or assistant role.")
        role = message["role"]
        has_user = has_user or role == "user"
        content = message.get("content")
        if isinstance(content, str):
            content = [{"type": "text", "text": content}]
        if not isinstance(content, list) or not 1 <= len(content) <= 32:
            raise RequestError("Message content must be text or a nonempty list of text/image blocks.")
        blocks = []
        for block in content:
            if not isinstance(block, dict):
                raise RequestError("Each content block must be an object.")
            if block.get("type") == "text":
                value = block.get("text")
                if not isinstance(value, str):
                    raise RequestError("Text blocks require a text string.")
                text_length += len(value)
                if text_length > MAX_TEXT_CHARACTERS:
                    raise RequestError("The request text exceeds 65536 characters.", 413)
                blocks.append({"type": "text", "text": value})
            elif block.get("type") == "image_url":
                if role != "user":
                    raise RequestError("Images must appear in a user message.")
                if len(images) >= required_images:
                    raise RequestError(f"{input_profile} requires exactly {required_images} user images.")
                image_url = block.get("image_url")
                if not isinstance(image_url, dict):
                    raise RequestError("image_url must contain a PNG data URI in its url field.")
                image = _png_image(image_url.get("url"), max_image_pixels)
                images.append(image)
                blocks.append({"type": "image", "image": image})
            else:
                raise RequestError("Only text and image_url content blocks are supported.")
        cleaned.append({"role": role, "content": blocks})
    if not has_user or len(images) != required_images:
        raise RequestError(f"{input_profile} requires exactly {required_images} user images.")
    return InferenceRequest(cleaned, images, max_tokens)


def load_processor(model_path: Path, *, max_image_pixels: int):
    """Load local metadata, including the published checkpoint's legacy alias.

    Impromptu was saved with a development Transformers release using the name
    Qwen2_5_VLImageProcessor. Transformers 4.52.3 calls that image processor
    Qwen2VLImageProcessor. AutoProcessor cannot resolve the old name even though
    the model_type is correct. Override only this component's class locally;
    keep the standard tokenizer, multimodal chat template and video loading.
    """
    from transformers import AutoProcessor

    model_path = Path(model_path)
    preprocessor_path = model_path / "preprocessor_config.json"
    metadata = json.loads(preprocessor_path.read_text(encoding="utf-8")) if preprocessor_path.is_file() else {}
    if not isinstance(metadata, dict):
        raise ValueError("preprocessor_config.json must contain a JSON object")
    processor_class = AutoProcessor
    if metadata.get("image_processor_type") == "Qwen2_5_VLImageProcessor":
        config = json.loads((model_path / "config.json").read_text(encoding="utf-8"))
        if not isinstance(config, dict) or config.get("model_type") != "qwen2_5_vl":
            raise ValueError("The legacy Impromptu image processor requires model_type='qwen2_5_vl'")
        from transformers import Qwen2_5_VLProcessor

        class ImpromptuProcessor(Qwen2_5_VLProcessor):
            image_processor_class = "Qwen2VLImageProcessor"

        processor_class = ImpromptuProcessor
    processor = processor_class.from_pretrained(
        str(model_path), local_files_only=True, trust_remote_code=False, use_fast=False,
        min_pixels=28 * 28, max_pixels=max_image_pixels,
    )
    # from_pretrained can update scalar bounds while retaining the serialized
    # size dictionary. Keep both representations consistent with the GPU budget.
    processor.image_processor.min_pixels = 28 * 28
    processor.image_processor.max_pixels = max_image_pixels
    processor.image_processor.size = {"shortest_edge": 28 * 28, "longest_edge": max_image_pixels}
    return processor


def greedy_generation_config(checkpoint_config):
    """Keep checkpoint stopping/penalty settings without inactive sampling flags.

    Transformers validates sampling parameters even when greedy decoding ignores
    them. Normalize only those inherited by the released checkpoint, on a copy;
    changing the checkpoint or enabling sampling would alter experiment settings.
    """
    config = deepcopy(checkpoint_config)
    config.do_sample = False
    config.num_beams = 1
    config.temperature = 1.0
    config.top_p = 1.0
    config.top_k = 50
    # Invalid scores must be diagnosed, not silently replaced with zero/max.
    config.remove_invalid_values = False
    return config


def select_inference_dtype(torch_module, requested: str):
    """Choose native BF16 on GPU 0, or FP16 without BF16 emulation."""
    if requested not in ("auto", "float16", "bfloat16"):
        raise ValueError("dtype must be auto, float16, or bfloat16")
    if requested == "float16":
        return torch_module.float16, "float16"
    # Keep the capability check aligned with the model's explicit device map.
    with torch_module.cuda.device(0):
        try:
            native_bf16 = bool(torch_module.cuda.is_bf16_supported(including_emulation=False))
        except (AttributeError, TypeError):
            # Compatibility for older Torch, avoiding an emulated BF16 success.
            native_bf16 = bool(torch_module.version.cuda
                               and torch_module.cuda.get_device_capability(0)[0] >= 8)
    if requested == "bfloat16" and not native_bf16:
        raise RuntimeError(
            "--dtype bfloat16 requires native BF16 support on CUDA GPU 0. "
            "Use --dtype auto or --dtype float16 on this GPU, or select a supported GPU."
        )
    name = "bfloat16" if native_bf16 else "float16"
    return getattr(torch_module, name), name


def generation_finish_reason(suffix, text: str, max_tokens: int, eos_token_id) -> str:
    """EOS/closing marker on the final allowed token is still a natural stop."""
    count = int(suffix.shape[-1])
    eos_ids = [] if eos_token_id is None else (
        [eos_token_id] if isinstance(eos_token_id, int) else eos_token_id)
    if (count and int(suffix[-1]) in eos_ids) or PLANNING_END in text:
        return "stop"
    return "length" if count >= max_tokens else "stop"


class TransformersBackend:
    """Lazy imports keep serving dependencies out of the dashboard environment."""

    def __init__(self, model_path: Path, *, max_image_pixels: int, load_in_4bit: bool = False,
                 dtype: str = "auto"):
        model_path = Path(model_path).expanduser().resolve()
        if not (model_path / "config.json").is_file() or not (
            (model_path / "model.safetensors.index.json").is_file()
            or (model_path / "model.safetensors").is_file()
        ):
            raise RuntimeError(
                f"No local safetensors checkpoint in {model_path}. First run this utility with "
                "--download-model DIRECTORY, then use DIRECTORY/3B_AD_finetune as --model-path."
            )
        try:
            import torch
            from transformers import Qwen2_5_VLForConditionalGeneration
        except (ImportError, OSError) as exc:
            raise RuntimeError(
                "Install requirements-impromptu.txt in a separate environment with CUDA-enabled PyTorch. "
                f"The inference dependency could not load: {exc}"
            ) from exc
        if not torch.cuda.is_available():
            raise RuntimeError(
                "A CUDA GPU is required by this local server. Check the CUDA-enabled PyTorch install "
                "and GPU visibility, or configure Scenic dashboard to use an external inference endpoint."
            )
        selected_dtype, dtype_name = select_inference_dtype(torch, dtype)
        self.metadata = {"dtype": dtype_name, "quantization": "nf4" if load_in_4bit else "none"}
        print(f"Impromptu loading: dtype={dtype_name}, quantization={self.metadata['quantization']}", flush=True)
        kwargs = dict(torch_dtype=selected_dtype, device_map={"": 0},
                      attn_implementation="sdpa", local_files_only=True,
                      trust_remote_code=False, use_safetensors=True)
        if load_in_4bit:
            try:
                from transformers import BitsAndBytesConfig
                kwargs["quantization_config"] = BitsAndBytesConfig(
                    load_in_4bit=True, bnb_4bit_quant_type="nf4",
                    bnb_4bit_compute_dtype=selected_dtype, bnb_4bit_use_double_quant=True,
                )
            except (ImportError, OSError, ValueError) as exc:
                raise RuntimeError(
                    "Experimental --load-in-4bit requires a compatible bitsandbytes installation "
                    "in the serving environment (pip install bitsandbytes)."
                ) from exc
        try:
            self.processor = load_processor(model_path, max_image_pixels=max_image_pixels)
        except Exception as exc:
            raise RuntimeError(
                "Could not load Impromptu processor/tokenizer metadata; model weights have not been loaded. "
                "Use requirements-impromptu.txt in the serving environment and verify the checkpoint's "
                "processor, tokenizer and chat-template files. "
                f"Original error: {exc}"
            ) from exc
        try:
            self.model = Qwen2_5_VLForConditionalGeneration.from_pretrained(str(model_path), **kwargs)
            self.model.eval()
            self.generation_config = greedy_generation_config(self.model.generation_config)
        except Exception as exc:
            raise RuntimeError(
                f"Could not load the Impromptu checkpoint with {dtype_name}. Verify complete model files, "
                "CUDA/driver compatibility and free VRAM. The 3B weights alone use about 7 GiB; "
                "CARLA needs additional memory. Use a separate GPU/remote endpoint if needed. "
                f"Original error: {exc}"
            ) from exc
        self.torch = torch
        self.logits_guard = FiniteLogitsGuard(torch)

    def generate(self, request: InferenceRequest) -> Generation:
        text = self.processor.apply_chat_template(
            request.messages, tokenize=False, add_generation_prompt=True,
        )
        inputs = self.processor(text=[text], images=request.images, padding=True, return_tensors="pt")
        prompt_tokens = inputs["input_ids"].shape[-1]
        if prompt_tokens > 8192:
            raise RequestError("The processed prompt exceeds the 8192-token context limit.", 413)
        inputs = inputs.to(self.model.device)
        with self.torch.inference_mode():
            generated = self.model.generate(
                **inputs, max_new_tokens=request.max_tokens, do_sample=False,
                num_beams=1, use_cache=True, generation_config=self.generation_config,
                # Otherwise recent Transformers versions can put the checkpoint's
                # sampling values back into fields normalized to global defaults.
                use_model_defaults=False,
                logits_processor=[self.logits_guard],
                # Stop only after the model emits its own closing marker. The
                # generated marker stays in the text for strict client parsing.
                stop_strings=[PLANNING_END], tokenizer=self.processor.tokenizer,
            )
        suffix = generated[0, prompt_tokens:]
        text = self.processor.decode(suffix, skip_special_tokens=True, clean_up_tokenization_spaces=False)
        count = int(suffix.shape[-1])
        return Generation(text, int(prompt_tokens), count, generation_finish_reason(
            suffix, text, request.max_tokens, self.generation_config.eos_token_id))


class ImpromptuServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, backend, *, model_name=DEFAULT_MODEL_NAME,
                 max_image_pixels=DEFAULT_MAX_IMAGE_PIXELS, max_request_bytes=MAX_REQUEST_BYTES):
        self.backend = backend
        self.model_name = model_name
        self.max_image_pixels = max_image_pixels
        self.max_request_bytes = max_request_bytes
        self.generation_lock = threading.Lock()
        super().__init__(address, ImpromptuHandler)

    def close_request(self, request):
        # Closing with unread input resets the connection, which can drop the
        # answer to a request rejected early. Let the client close first.
        try:
            request.settimeout(1)
            for _ in range(512):
                if not request.recv(65536):
                    break
        except OSError:
            pass
        super().close_request(request)


class ImpromptuHandler(BaseHTTPRequestHandler):
    server: ImpromptuServer

    def setup(self):
        super().setup()
        self.connection.settimeout(30)

    def _json(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _error(self, status, message):
        self._json(status, {"error": {"message": message, "type": "invalid_request_error" if status < 500
                                     else "server_error", "code": status}})

    def do_GET(self):
        if self.path.rstrip("/") != "/v1/models":
            self._error(404, "Use GET /v1/models or POST /v1/chat/completions.")
            return
        model = {"id": self.server.model_name, "object": "model", "owned_by": "local-impromptu"}
        metadata = getattr(self.server.backend, "metadata", None)
        if isinstance(metadata, dict):
            model["metadata"] = metadata
        self._json(200, {"object": "list", "data": [model]})

    def do_POST(self):
        if self.path.rstrip("/") != "/v1/chat/completions":
            self._error(404, "Use POST /v1/chat/completions.")
            return
        try:
            if self.headers.get("Transfer-Encoding"):
                raise RequestError("Chunked requests are unsupported; supply Content-Length.", 411)
            content_length = self.headers.get("Content-Length")
            if content_length is None:
                raise RequestError("Content-Length is required.", 411)
            try:
                length = int(content_length)
            except ValueError as exc:
                raise RequestError("Invalid Content-Length.") from exc
            if not 0 < length <= self.server.max_request_bytes:
                raise RequestError("Request body is empty or exceeds the server size limit.", 413)
            if self.headers.get_content_type() != "application/json":
                raise RequestError("Content-Type must be application/json.", 415)
            body = self.rfile.read(length)
            if len(body) != length:
                raise RequestError("Incomplete request body.")
            try:
                payload = json.loads(body)
            except (ValueError, UnicodeDecodeError) as exc:
                raise RequestError("Request body is not valid JSON.") from exc
            request = parse_request(payload, self.server.model_name, self.server.max_image_pixels)
            with self.server.generation_lock:
                result = self.server.backend.generate(request)
            self._json(200, {
                "id": "chatcmpl-" + uuid.uuid4().hex,
                "object": "chat.completion", "created": int(time.time()),
                "model": self.server.model_name,
                "choices": [{"index": 0, "message": {"role": "assistant", "content": result.text},
                             "finish_reason": result.finish_reason}],
                "usage": {"prompt_tokens": result.prompt_tokens, "completion_tokens": result.completion_tokens,
                          "total_tokens": result.prompt_tokens + result.completion_tokens},
            })
        except RequestError as exc:
            self._error(exc.status, str(exc))
        except GenerationError as exc:
            traceback.print_exc(file=sys.stderr)
            self._json(500, {"error": {"message": exc.public_message,
                                      "type": "generation_error", "code": exc.code}})
        except TimeoutError:
            self._error(408, "Request body timed out.")
        except Exception as exc:
            print(f"Impromptu inference failed: {exc}", file=sys.stderr, flush=True)
            self._error(500, "Model inference failed. Check the serving terminal for GPU memory, model, "
                        "or dependency errors. No substitute driving command was generated.")


def download_model(directory: Path) -> Path:
    """Explicit opt-in download of pinned inference files, never training state."""
    try:
        from huggingface_hub import snapshot_download
    except ImportError as exc:
        raise RuntimeError("Install huggingface-hub to download the checkpoint (pip install huggingface-hub).") from exc
    root = Path(directory).expanduser().resolve()
    snapshot_download(
        repo_id=MODEL_REPOSITORY, revision=MODEL_REVISION, local_dir=str(root),
        allow_patterns=[f"{MODEL_SUBFOLDER}/{name}" for name in INFERENCE_FILES],
    )
    return root / MODEL_SUBFOLDER


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-path", type=Path,
                        help=f"Local checkpoint directory (default: {WEIGHTS_DIR / MODEL_SUBFOLDER}).")
    parser.add_argument("--download-model", type=Path, nargs="?", const=WEIGHTS_DIR,
                        help=f"Download pinned 3B inference files and exit (default directory: {WEIGHTS_DIR}).")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8010)
    parser.add_argument("--model-name", default=DEFAULT_MODEL_NAME)
    parser.add_argument("--max-image-pixels", type=int, default=DEFAULT_MAX_IMAGE_PIXELS)
    parser.add_argument("--dtype", choices=("auto", "float16", "bfloat16"), default="auto",
                        help="Compute precision: auto uses native BF16 when supported, otherwise FP16.")
    parser.add_argument("--load-in-4bit", action="store_true",
                        help="Experimental bitsandbytes NF4 loading; driving quality/12 GB fit are unvalidated.")
    args = parser.parse_args(argv)
    if args.download_model is not None and args.model_path is not None:
        parser.error("Use --download-model separately from --model-path.")
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535.")
    if not 28 * 28 <= args.max_image_pixels <= 1024 * 1024:
        parser.error("--max-image-pixels must be between 784 and 1048576.")
    if not args.model_name.strip():
        parser.error("--model-name must not be empty.")
    try:
        if args.download_model is not None:
            path = download_model(args.download_model)
            print(f"Checkpoint ready: {path}\nPinned revision: {MODEL_REVISION}")
            return 0
        if args.load_in_4bit:
            print("Experimental NF4 mode: model quality and GPU memory use require local validation.", flush=True)
        model_path = args.model_path or WEIGHTS_DIR / MODEL_SUBFOLDER
        backend = TransformersBackend(model_path, max_image_pixels=args.max_image_pixels,
                                      load_in_4bit=args.load_in_4bit, dtype=args.dtype)
        with ImpromptuServer((args.host, args.port), backend, model_name=args.model_name,
                             max_image_pixels=args.max_image_pixels) as server:
            print(f"Impromptu ready at http://{args.host}:{args.port}/v1; model={args.model_name}", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
        return 0
    except Exception as exc:
        print(f"Impromptu setup failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
