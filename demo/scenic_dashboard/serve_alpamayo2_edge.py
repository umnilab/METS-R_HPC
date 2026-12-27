"""Serve one or six NVIDIA Alpamayo 2 Edge trajectories per dashboard request.

Run in the Python 3.12 environment from https://github.com/NVlabs/alpamayo2-edge
(02f55a7aeabc1a2b9f7a80445c08e40bddc89f5e). The model loads once at startup.
This server is unauthenticated and intended for a trusted local network.
"""
from __future__ import annotations

import argparse
import base64
import errno
import io
import json
import logging
import sys
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import numpy as np
from PIL import Image

logger = logging.getLogger(__name__)
MODEL_ID = "nvidia/Alpamayo2-Edge"
MODEL_REVISION = "f8951d095de3589b3face1dec3f4394c8ecedb38"
DEFAULT_MODEL_PATH = Path(__file__).resolve().parents[2] / "pretrained_weight" / "Alpamayo2-Edge"
MAX_REQUEST_BYTES = 32 * 1024 * 1024
TRAJECTORY_SAMPLE_COUNTS = (1, 6)
# Simulated capture times in microseconds, relative to the first front frame.
# The upstream processor computes time labels relative to the last frame.
FRAME_TIMES_US = {
    str(camera): (0, 1_000_000, 1_500_000, 1_900_000, 2_000_000)
    if camera in (1, 6) else (1_000_000, 1_900_000, 2_000_000)
    for camera in (0, 1, 2, 3, 5, 6)
}


def _history(payload, key, shape):
    values = np.asarray(payload.get(key), dtype=object)
    if values.shape != shape or any(type(x) not in (float, int) for x in values.flat):
        raise ValueError(f"{key} must be numeric with shape {shape}")
    try:
        with np.errstate(over="raise"):
            values = values.astype(np.float32)
    except (OverflowError, FloatingPointError) as exc:
        raise ValueError(f"{key} contains out-of-range poses") from exc
    if not np.isfinite(values).all():
        raise ValueError(f"{key} contains nonfinite poses")
    return values[None]


def _decode_frame(encoded):
    if not isinstance(encoded, str):
        raise TypeError("Expected a base64 JPEG")
    try:
        raw = base64.b64decode(encoded, validate=True)
        with Image.open(io.BytesIO(raw), formats=["JPEG"]) as image:
            if image.width > 1920 or image.height > 1080:
                raise ValueError("Image exceeds 1920 x 1080")
            return np.asarray(image.convert("RGB")).transpose(2, 0, 1)
    except (OSError, ValueError, Image.DecompressionBombError) as exc:
        raise ValueError("Expected a base64 JPEG up to 1920 x 1080") from exc


def parse_request(payload):
    """Reproduce the upstream driving sample layout without the dataset SDK."""
    if not isinstance(payload, dict):
        raise TypeError("Expected a JSON object")
    navigation = payload.get("navigation")
    if (not isinstance(navigation, str) or not navigation.strip()
            or len(navigation) > 512 or not navigation.isprintable()):
        raise ValueError("Expected a navigation instruction of 1 to 512 characters")
    xyz = _history(payload, "ego_history_xyz", (20, 3))
    rot = _history(payload, "ego_history_rot", (20, 3, 3))
    # NVIDIA expresses all poses relative to the last ground-projected rear
    # axle. Reject malformed frames before inference, without re-basing them.
    identity = np.eye(3)
    if (not np.allclose(xyz[0, -1], 0., atol=1e-5, rtol=0.)
            or not np.allclose(rot[0, -1], identity, atol=1e-5, rtol=0.)):
        raise ValueError("The current history pose must be at the origin with identity rotation")
    if (np.max(np.abs(rot)) > 1.0001
            or not np.allclose(rot.swapaxes(-1, -2) @ rot, identity, atol=1e-4, rtol=0.)
            or not np.allclose(np.linalg.det(rot), 1., atol=1e-4, rtol=0.)):
        raise ValueError("History rotations must be orthonormal with determinant +1")
    images = payload.get("images")
    if not isinstance(images, dict) or images.keys() != FRAME_TIMES_US.keys():
        raise ValueError("Expected camera IDs 0, 1, 2, 3, 5, 6")
    cameras, timestamps = [], []
    frames = None
    for camera, times in FRAME_TIMES_US.items():
        group = images[camera]
        if not isinstance(group, list) or len(group) != len(times):
            raise ValueError(f"Camera {camera} needs {len(times)} images")
        for encoded, timestamp in zip(group, times):
            frame = _decode_frame(encoded)
            if frames is None:
                frames = np.empty((22, 1, *frame.shape), dtype=np.uint8)
            if frame.shape != frames.shape[2:]:
                raise ValueError("All camera frames must have equal dimensions")
            frames[len(cameras), 0] = frame
            cameras.append(int(camera))
            timestamps.append(timestamp)
    return {
        "image_frames": frames,
        "camera_indices": np.asarray(cameras, dtype=np.int64),
        "absolute_timestamps": np.asarray(timestamps, dtype=np.int64),
        "ego_history_xyz": xyz,
        "ego_history_rot": rot,
        "nav_text": [navigation],
    }


def default_checkpoint() -> Path:
    """Use the local checkpoint offline and resume an incomplete first download."""
    from alpamayo2_edge.checkpoint import validate_checkpoint

    try:
        validate_checkpoint(DEFAULT_MODEL_PATH)
    except FileNotFoundError:
        from huggingface_hub import snapshot_download

        snapshot_download(
            repo_id=MODEL_ID, revision=MODEL_REVISION, local_dir=str(DEFAULT_MODEL_PATH),
            allow_patterns=["*.json", "*.jinja", "*.safetensors", "*.txt", "*.model"],
        )
    return DEFAULT_MODEL_PATH


def check_runtime():
    """Initialize CPU BLAS before checkpoint loading and verify native BF16 support."""
    print("Importing PyTorch for the CPU and CUDA checks...", flush=True)
    import torch

    # A successful import alone does not exercise oneMKL's lazy initialization.
    # Use a deterministic CPU operation so this doesn't consume a sampling seed.
    print(f"Checking PyTorch CPU math ({torch.__file__})", flush=True)
    identity = torch.eye(64, dtype=torch.float32, device="cpu")
    if not torch.equal(identity @ identity, identity):
        raise RuntimeError("PyTorch CPU matrix multiplication failed its startup check")
    if not torch.cuda.is_available() or not torch.cuda.is_bf16_supported(including_emulation=False):
        raise RuntimeError("Alpamayo 2 Edge requires a CUDA GPU with native BF16 support")
    print("PyTorch CPU math and CUDA BF16 checks passed.", flush=True)


def _sample_count(value):
    if type(value) is not int or value not in TRAJECTORY_SAMPLE_COUNTS:
        raise ValueError("num_trajectory_samples must be the integer 1 or 6")
    return value


class EdgeBackend:
    def __init__(self, model_path: Path | None = None, seed: int = 43, seed_schedule: str = "fixed"):
        check_runtime()
        from alpamayo2_edge.checkpoint import load_model

        revision = MODEL_REVISION if model_path is None else None
        source = default_checkpoint() if model_path is None else model_path.expanduser().resolve()
        self.model, _ = load_model(
            str(source), device="cuda", dtype="bfloat16",
            attn_implementation="sdpa", local_files_only=True,
        )
        self.metadata = {"revision": revision, "dtype": "bfloat16", "attention": "sdpa",
                         "seed": seed, "seed_schedule": seed_schedule,
                         "trajectory_sample_counts": list(TRAJECTORY_SAMPLE_COUNTS)}

    def predict(self, sample, *, prediction_index=0, num_trajectory_samples=None):
        import torch
        from alpamayo2_edge.helper import prepare_model_inputs, to_device
        from alpamayo2_edge.inference import predict, validate_predictions

        # Clients predating sample selection pass no count and expect the original
        # flat XYZ-only payload. Explicit counts also request predicted body poses.
        count = 1 if num_trajectory_samples is None else _sample_count(num_trajectory_samples)
        data = {k: torch.from_numpy(v) if isinstance(v, np.ndarray) else v for k, v in sample.items()}
        # NVIDIA's helper supplies the per-camera pixel budgets, timestamp labels,
        # checkpoint normalization, and driving chat template with thinking disabled.
        prepared = prepare_model_inputs(data, self.model.config, self.model.tokenizer)
        # The trial supplies the index. Retries and other clients cannot advance it.
        seed = self.metadata["seed"]
        if self.metadata["seed_schedule"] == "increment":
            seed = (seed + prediction_index) % (2**64)
        settings = {
            "seed": seed, "top_p": 0.98, "top_k": None, "temperature": 0.6,
            "num_traj_sets": 1, "num_traj_samples": count, "max_generation_length": 256,
            "diffusion_kwargs": {"inference_step": 10},
        }
        # The SDK shares the vision prefill across samples. Separate predict()
        # calls would reset the seed and could produce six identical candidates.
        xyz, rot, extra = predict(self.model, to_device(prepared, device="cuda"), settings, "cuda")
        validate_predictions(xyz, rot, 1, count)
        positions = xyz[0, 0].float().cpu().tolist()
        candidates = [{"trajectory": points, "reasoning": str(extra["cot"][0, 0, i])}
                      for i, points in enumerate(positions)]
        if num_trajectory_samples is not None:
            for plan, matrices in zip(candidates, rot[0, 0].float().cpu().tolist(), strict=True):
                plan["rotations"] = matrices
        if count == 1:
            return {**candidates[0], "sample_seed": seed}
        # Selection requires trial-specific pose and timing data held by the client.
        return {"candidates": candidates, "sample_seed": seed}


class AlpamayoServer(HTTPServer):
    """Serialize requests to bound decoded image memory and GPU usage."""

    # Windows SO_REUSEADDR can allow a second live listener on the same port.
    allow_reuse_address = sys.platform != "win32"

    def __init__(self, address, backend):
        self.backend = backend
        super().__init__(address, AlpamayoHandler)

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


class AlpamayoHandler(BaseHTTPRequestHandler):
    server: AlpamayoServer
    timeout = 30

    def _json(self, status, data):
        body = json.dumps(data, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.rstrip("/") != "/v1/health":
            return self._json(404, {"error": "Use GET /v1/health"})
        self._json(200, {"model": MODEL_ID, "ready": True, **getattr(self.server.backend, "metadata", {})})

    def do_POST(self):
        if self.path.rstrip("/") != "/v1/trajectory":
            return self._json(404, {"error": "Use POST /v1/trajectory"})
        if self.headers.get("Transfer-Encoding") or not self.headers.get("Content-Length"):
            return self._json(411, {"error": "Content-Length required"})
        if self.headers.get_content_type() != "application/json":
            return self._json(415, {"error": "Expected application/json"})
        try:
            size = int(self.headers["Content-Length"])
            if not 0 < size <= MAX_REQUEST_BYTES:
                return self._json(413, {"error": "Expected a nonempty request up to 32 MiB"})
            body = self.rfile.read(size)
            if len(body) != size:
                raise ValueError("Incomplete request")
            payload = json.loads(body)
        except TimeoutError:
            return self._json(408, {"error": "Request timed out"})
        except (ValueError, RecursionError):
            return self._json(400, {"error": "Invalid request length or JSON"})
        try:
            # Check the schedule before decoding 22 JPEGs from an incompatible client.
            if not isinstance(payload, dict):
                raise TypeError("Expected a JSON object")
            index = payload.get("prediction_index", 0)
            if type(index) is not int or not 0 <= index < 2**64:
                raise ValueError("prediction_index must be an unsigned 64-bit integer")
            if ("prediction_index" not in payload
                    and getattr(self.server.backend, "metadata", {}).get("seed_schedule") == "increment"):
                raise ValueError("Incrementing seeds require a trial prediction_index")
            options = {"prediction_index": index}
            if "num_trajectory_samples" in payload:
                options["num_trajectory_samples"] = _sample_count(payload["num_trajectory_samples"])
            sample = parse_request(payload)
        except (ValueError, TypeError) as exc:
            return self._json(400, {"error": str(exc)})
        try:
            result = self.server.backend.predict(sample, **options)
        except Exception:
            logger.exception("Alpamayo 2 Edge inference failed")
            return self._json(500, {"error": "Alpamayo inference failed. Check the model server log."})
        self._json(200, result)


def _matching_listener(args):
    """Only reuse a verified loopback server running the requested pinned model."""
    if args.host not in ("127.0.0.1", "localhost") or args.model_path is not None:
        return False
    connection = HTTPConnection("127.0.0.1", args.port, timeout=3)
    try:
        connection.request("GET", "/v1/health")
        response = connection.getresponse()
        if response.status != 200:
            return False
        info = json.loads(response.read(8192))
    except (OSError, HTTPException, ValueError):
        return False
    finally:
        connection.close()
    return (isinstance(info, dict) and info.get("ready") is True
            and info.get("model") == MODEL_ID and info.get("revision") == MODEL_REVISION
            and info.get("dtype") == "bfloat16" and info.get("attention") == "sdpa"
            and info.get("seed") == args.seed and info.get("seed_schedule") == args.seed_schedule
            and info.get("trajectory_sample_counts") == list(TRAJECTORY_SAMPLE_COUNTS))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-runtime", action="store_true",
                        help="Check PyTorch CPU math and CUDA BF16, then exit without loading weights.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=8011, type=int)
    parser.add_argument("--seed", default=43, type=int, help="Base sampling seed.")
    parser.add_argument("--seed-schedule", choices=("fixed", "increment"), default="fixed",
                        help="Reuse the seed or add the zero-based prediction index within each trial.")
    parser.add_argument("--model-path", type=Path,
                        help=f"Use an existing local checkpoint. Default: {DEFAULT_MODEL_PATH} "
                             "(downloads the pinned release if missing).")
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    if not 0 <= args.seed < 2**64:
        parser.error("--seed must be an unsigned 64-bit integer")
    try:
        if args.check_runtime:
            check_runtime()
            return 0
        # Reserve the address before importing torch or allocating GPU memory.
        # No handler runs until the backend has finished loading.
        try:
            server = AlpamayoServer((args.host, args.port), None)
        except OSError as exc:
            if exc.errno != errno.EADDRINUSE:
                raise
            if _matching_listener(args):
                print(f"{MODEL_ID} already ready at http://{args.host}:{args.port}/v1. "
                      "Keep the existing server running.", flush=True)
                return 0
            logger.error("Port %d is in use. Could not verify a matching Alpamayo server with "
                         "one and six trajectory support. Restart the existing server or choose another --port.",
                         args.port)
            return 1
        with server:
            print(f"Loading {MODEL_ID} on CUDA. Wait for the ready message before starting a trial.", flush=True)
            server.backend = EdgeBackend(args.model_path, args.seed, args.seed_schedule)
            print(f"{MODEL_ID} ready at http://{args.host}:{args.port}/v1", flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    except Exception:
        logger.exception("Alpamayo 2 Edge server failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
