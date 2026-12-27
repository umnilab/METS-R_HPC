"""Offline server checks, plus an opt-in test of NVIDIA's local checkpoint."""

import base64
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from http.client import HTTPConnection
from pathlib import Path
from unittest.mock import Mock, patch

import numpy as np
from PIL import Image

from demo.scenic_dashboard import serve_alpamayo2_edge as serving


def jpeg(color=(255, 0, 0), size=(64, 36)):
    buffer = io.BytesIO()
    Image.new("RGB", size, color).save(buffer, format="JPEG")
    return base64.b64encode(buffer.getvalue()).decode("ascii")


def observation(size=(64, 36)):
    image = jpeg(size=size)
    return {
        "images": {str(k): [image] * n for k, n in [(6, 5), (5, 3), (3, 3), (2, 3), (1, 5), (0, 3)]},
        "navigation": "Turn right in 30m",
        "ego_history_xyz": [[i * 0.5, 0.0, 0.0] for i in range(-19, 1)],
        "ego_history_rot": [np.eye(3).tolist()] * 20,
    }


class ServerTests(unittest.TestCase):
    def setUp(self):
        self.backend = Mock(metadata={"seed": 43})
        self.backend.predict.return_value = {"trajectory": [[i / 2, 0, 0] for i in range(1, 65)],
                                             "reasoning": "The lane ahead is clear."}
        self.server = serving.AlpamayoServer(("127.0.0.1", 0), self.backend)
        worker = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        self.addCleanup(worker.join, 2)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def request(self, data=None, path="/v1/trajectory", headers=None):
        connection = HTTPConnection(*self.server.server_address, timeout=5)
        try:
            body = None if data is None else json.dumps(data)
            connection.request("GET" if data is None else "POST", path, body=body,
                               headers=headers or {"Content-Type": "application/json"})
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    def test_health_and_camera_major_sample(self):
        status, health = self.request(path="/v1/health")
        self.assertEqual(status, 200)
        self.assertEqual(health, {"model": "nvidia/Alpamayo2-Edge", "ready": True, "seed": 43})
        data = observation()
        data["images"]["1"][0] = jpeg((0, 0, 255))
        status, result = self.request(data)
        self.assertEqual(status, 200)
        self.assertEqual(result, self.backend.predict.return_value)
        sample, = self.backend.predict.call_args.args
        frames = sample["image_frames"]
        self.assertEqual(frames.shape, (22, 1, 3, 36, 64))
        self.assertEqual(frames.dtype, np.uint8)
        self.assertTrue(frames.flags.c_contiguous)
        self.assertGreater(frames[3, 0, 2, 0, 0], 250)
        self.assertGreater(frames[4, 0, 0, 0, 0], 250)
        self.assertEqual(sample["camera_indices"].tolist(),
                         [0] * 3 + [1] * 5 + [2] * 3 + [3] * 3 + [5] * 3 + [6] * 5)
        times = sample["absolute_timestamps"]
        self.assertEqual(times.dtype, np.int64)
        side = [-1_000_000, -100_000, 0]
        front = [-2_000_000, -1_000_000, -500_000, -100_000, 0]
        self.assertEqual((times - times[-1]).tolist(), side + front + side * 3 + front)
        for key in ("ego_history_xyz", "ego_history_rot"):
            self.assertEqual(sample[key].dtype, np.float32)
            np.testing.assert_array_equal(sample[key], [data[key]])
        self.assertEqual(sample["nav_text"], [data["navigation"]])

    def test_launcher_reuses_only_matching_ready_server_before_torch_import(self):
        self.backend.metadata = {"seed": 43, "seed_schedule": "fixed", "revision": serving.MODEL_REVISION,
                                 "dtype": "bfloat16", "attention": "sdpa", "trajectory_sample_counts": [1, 6]}
        argv = ["--port", str(self.server.server_port)]
        with patch.object(serving, "EdgeBackend", side_effect=AssertionError("duplicate load")) as backend, \
                patch("builtins.print") as message:
            self.assertEqual(serving.main(argv), 0)
            self.assertIn("already ready", message.call_args.args[0])
            for extra in (["--seed", "42"], ["--seed-schedule", "increment"],
                          ["--model-path", "local-copy"]):
                with self.subTest(extra=extra), self.assertLogs(serving.__name__, level="ERROR"):
                    self.assertEqual(serving.main(argv + extra), 1)
            del self.backend.metadata["trajectory_sample_counts"]
            with self.assertLogs(serving.__name__, level="ERROR"):
                self.assertEqual(serving.main(argv), 1)
            self.backend.metadata.update(revision="different", trajectory_sample_counts=[1, 6])
            with self.assertLogs(serving.__name__, level="ERROR"):
                self.assertEqual(serving.main(argv), 1)
            backend.assert_not_called()
        self.assertEqual(self.request(path="/v1/health")[0], 200)

    def test_increment_requires_explicit_index_and_keeps_it_out_of_model_inputs(self):
        self.backend.metadata["seed_schedule"] = "increment"
        data = observation()
        self.assertEqual(self.request(data)[0], 400)
        for bad in (True, None, -1, 1.5, "2", 2**64):
            self.assertEqual(self.request(dict(data, prediction_index=bad))[0], 400)
        self.backend.predict.assert_not_called()
        self.assertEqual(self.request(dict(data, prediction_index=3))[0], 200)
        self.assertEqual(self.backend.predict.call_args.kwargs, {"prediction_index": 3})
        self.assertNotIn("prediction_index", self.backend.predict.call_args.args[0])

    def test_unread_input_is_read_before_closing(self):
        # Otherwise Windows resets the connection and can drop the answer.
        connection = Mock(**{"recv.side_effect": [b"unread", b""]})
        self.server.close_request(connection)
        self.assertEqual([call[0] for call in connection.method_calls], ["settimeout", "recv", "recv", "close"])

    def test_invalid_requests_do_not_reach_the_model(self):
        for key, value in (("images", {}), ("navigation", " "), ("ego_history_rot", [[1]] * 20),
                           ("ego_history_xyz", [[0, 0, True]] * 20),
                           ("ego_history_xyz", [[0, 0, 10**400]] * 20),
                           ("ego_history_xyz", [[0, 0, float("inf")]] * 20)):
            with self.subTest(field=key):
                self.assertEqual(self.request({**observation(), key: value})[0], 400)
        for value in ("!not-b64!", "file:///tmp/frame.jpg", "AAAA", jpeg(size=(32, 18)), jpeg(size=(1921, 1))):
            data = observation()
            data["images"]["0"][1] = value
            self.assertEqual(self.request(data)[0], 400)
        data = observation()
        data["images"]["6"].pop()
        self.assertEqual(self.request(data)[0], 400)
        self.assertEqual(self.request({}, "/v1/other")[0], 404)
        self.assertEqual(self.request({}, headers={"Content-Type": "text/plain"})[0], 415)
        with patch.object(serving, "MAX_REQUEST_BYTES", 1):
            self.assertEqual(self.request({})[0], 413)
        self.backend.predict.assert_not_called()

    def test_invalid_history_frames_are_rejected_without_repair(self):
        for key, index, value in (
                ("ego_history_xyz", -1, [1., 0., 0.]),
                ("ego_history_rot", -1, np.diag([-1., -1., 1.]).tolist()),
                ("ego_history_rot", 0, np.diag([1., -1., 1.]).tolist()),
                ("ego_history_rot", 8, np.diag([2., .5, 1.]).tolist())):
            with self.subTest(key=key, index=index):
                data = observation()
                data[key][index] = value
                self.assertEqual(self.request(data)[0], 400)
        self.backend.predict.assert_not_called()

    def test_model_failure_returns_no_trajectory(self):
        self.backend.predict.side_effect = RuntimeError("private server detail")
        with self.assertLogs(serving.__name__, level="ERROR"):
            status, result = self.request(observation())
        self.assertEqual(status, 500)
        self.assertNotIn("trajectory", result)
        self.assertNotIn("private server detail", result["error"])


@unittest.skipUnless(sys.platform == "linux" and shutil.which("bash"), "Linux Bash launcher")
class LauncherTests(unittest.TestCase):
    def test_launcher_forwards_arguments_and_isolates_only_its_child(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "checkout with spaces"
            dashboard = root / "demo/scenic_dashboard"
            dashboard.mkdir(parents=True)
            launcher = dashboard / "start_alpamayo2_edge.sh"
            shutil.copyfile(Path(serving.__file__).with_name(launcher.name), launcher)
            python = root / ".local/alpamayo2-edge/upstream/.venv/bin/python"
            python.parent.mkdir(parents=True)
            python.write_text(
                '#!/usr/bin/env bash\n'
                'printf "%s\\n" "$@" "${LD_LIBRARY_PATH-}" "${TORCH_USE_RTLD_GLOBAL-unset}"\n'
                'exit 17\n'
            )
            python.chmod(0o700)
            env = dict(os.environ, LD_LIBRARY_PATH="/other/env/lib", TORCH_USE_RTLD_GLOBAL="0")
            args = ["--model-path", "model with spaces", "--check-runtime"]
            result = subprocess.run(["bash", str(launcher), *args], cwd=temporary, env=env,
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 17, result.stderr)
            lines = result.stdout.splitlines()
            self.assertEqual(lines[:-2], ["-I", "-u", str(dashboard / "serve_alpamayo2_edge.py"), *args])
            if ("microsoft" in os.uname().release.lower()
                    and os.access("/usr/lib/wsl/lib/libcuda.so.1", os.R_OK)):
                self.assertEqual(lines[-2:], ["/usr/lib/wsl/lib", "unset"])
            else:
                self.assertEqual(lines[-2:], ["/other/env/lib", "0"])


class BackendTests(unittest.TestCase):
    def test_model_load_error_releases_reserved_port(self):
        # Use an ephemeral loopback port and the real HTTP server lifecycle.
        with serving.AlpamayoServer(("127.0.0.1", 0), None) as temporary:
            port = temporary.server_port
        with patch.object(serving, "EdgeBackend", side_effect=RuntimeError("test load failure")), \
                self.assertLogs(serving.__name__, level="ERROR"):
            self.assertEqual(serving.main(["--port", str(port)]), 1)
        with serving.AlpamayoServer(("127.0.0.1", port), None) as retry:
            self.assertEqual(retry.server_port, port)

    def test_check_runtime_exits_without_loading_checkpoint_or_opening_port(self):
        with patch.object(serving, "check_runtime") as check, patch.object(
                serving, "EdgeBackend") as backend, patch.object(serving, "AlpamayoServer") as server:
            self.assertEqual(serving.main(["--check-runtime"]), 0)
            check.assert_called_once_with()
            check.side_effect = RuntimeError("CUDA unavailable")
            with self.assertLogs(serving.__name__, level="ERROR"):
                self.assertEqual(serving.main(["--check-runtime"]), 1)
        backend.assert_not_called()
        server.assert_not_called()

    @unittest.skipUnless(importlib.util.find_spec("torch"), "Requires PyTorch for CPU math")
    def test_runtime_check_exercises_cpu_without_consuming_a_sampling_seed(self):
        import torch
        state = torch.random.get_rng_state()
        with patch.object(torch.cuda, "is_available", return_value=True), patch.object(
                torch.cuda, "is_bf16_supported", return_value=True) as bf16:
            serving.check_runtime()
            bf16.assert_called_once_with(including_emulation=False)
            self.assertTrue(torch.equal(state, torch.random.get_rng_state()))
            with patch.object(torch, "equal", return_value=False):
                with self.assertRaisesRegex(RuntimeError, "CPU matrix multiplication"):
                    serving.check_runtime()

    def test_default_checkpoint_downloads_only_if_incomplete(self):
        target = Path(__file__).resolve().parents[3] / "pretrained_weight" / "Alpamayo2-Edge"
        checkpoint, hub = Mock(), Mock()
        with patch.dict(sys.modules, {"alpamayo2_edge.checkpoint": checkpoint, "huggingface_hub": hub}):
            self.assertEqual(serving.default_checkpoint(), target)
            checkpoint.validate_checkpoint.assert_called_once_with(target)
            hub.snapshot_download.assert_not_called()
            checkpoint.validate_checkpoint.side_effect = FileNotFoundError
            self.assertEqual(serving.default_checkpoint(), target)
        args = hub.snapshot_download.call_args.kwargs
        self.assertEqual(args["repo_id"], serving.MODEL_ID)
        self.assertEqual(args["revision"], serving.MODEL_REVISION)
        self.assertEqual(args["local_dir"], str(target))
        self.assertIn("*.safetensors", args["allow_patterns"])

    @unittest.skipUnless(importlib.util.find_spec("torch"), "Requires PyTorch for tensor conversion")
    def test_tensor_conversion_and_single_candidate_with_mocked_nvidia_api(self):
        import torch
        checkpoint, helper, inference = Mock(), Mock(), Mock()
        checkpoint.load_model.return_value = (Mock(), {})
        xyz = torch.arange(64 * 3).reshape(1, 1, 1, 64, 3).float()
        rot = torch.eye(3).expand(1, 1, 1, 64, 3, 3)
        inference.predict.return_value = (xyz, rot, {"cot": np.array([[["Clear."]]])})
        with patch.dict(sys.modules, {
            "alpamayo2_edge.checkpoint": checkpoint, "alpamayo2_edge.helper": helper,
            "alpamayo2_edge.inference": inference,
        }), patch.object(torch.cuda, "is_available", return_value=True), patch.object(
                torch.cuda, "is_bf16_supported", return_value=True):
            backend = serving.EdgeBackend(seed=11)
            result = backend.predict(serving.parse_request(observation()), prediction_index=4)
            self.assertEqual(checkpoint.load_model.call_args.args, (str(serving.DEFAULT_MODEL_PATH),))
            self.assertTrue(checkpoint.load_model.call_args.kwargs["local_files_only"])
            self.assertEqual(backend.metadata["revision"], serving.MODEL_REVISION)
            custom = Path("custom-checkpoint")
            serving.EdgeBackend(custom)
            self.assertEqual(checkpoint.load_model.call_args.args, (str(custom.resolve()),))
            self.assertTrue(checkpoint.load_model.call_args.kwargs["local_files_only"])
            checkpoint.validate_checkpoint.assert_called_once_with(serving.DEFAULT_MODEL_PATH)
        tensors = helper.prepare_model_inputs.call_args.args[0]
        self.assertEqual(tensors["image_frames"].dtype, torch.uint8)
        self.assertEqual(tensors["ego_history_xyz"].shape, (1, 20, 3))
        self.assertEqual(tensors["ego_history_rot"].shape, (1, 20, 3, 3))
        self.assertEqual(tensors["nav_text"], ["Turn right in 30m"])
        settings = inference.predict.call_args.args[2]
        self.assertEqual(settings["seed"], 11)
        self.assertEqual(settings["num_traj_sets"] * settings["num_traj_samples"], 1)
        inference.validate_predictions.assert_called_once_with(xyz, rot, 1, 1)
        self.assertEqual(result, {"trajectory": xyz[0, 0, 0].tolist(), "reasoning": "Clear.", "sample_seed": 11})

    @unittest.skipUnless(importlib.util.find_spec("torch"), "Requires PyTorch for tensor conversion")
    def test_increment_seed_is_per_trial_repeatable_and_wraps(self):
        import torch
        checkpoint, helper, inference = Mock(), Mock(), Mock()
        checkpoint.load_model.return_value = (Mock(), {})
        inference.predict.return_value = (torch.zeros(1, 1, 1, 64, 3), Mock(), {"cot": np.array([[[""]]])})
        with patch.dict(sys.modules, {
            "alpamayo2_edge.checkpoint": checkpoint, "alpamayo2_edge.helper": helper,
            "alpamayo2_edge.inference": inference,
        }), patch.object(torch.cuda, "is_available", return_value=True), patch.object(
                torch.cuda, "is_bf16_supported", return_value=True):
            backend = serving.EdgeBackend(Path("test"), seed=43, seed_schedule="increment")
            sample = serving.parse_request(observation())
            for index, expected in ((0, 43), (1, 44), (4, 47), (1, 44), (0, 43), (2**64 - 43, 0)):
                result = backend.predict(sample, prediction_index=index)
                self.assertEqual(inference.predict.call_args.args[2]["seed"], expected)
                self.assertEqual(result["sample_seed"], expected)
                self.assertEqual(backend.metadata["seed"], 43)

    @unittest.skipUnless(os.environ.get("ALPAMAYO2_EDGE_CHECKPOINT"), "Requires local weights and CUDA")
    def test_local_checkpoint_on_synthetic_images(self):
        backend = serving.EdgeBackend(Path(os.environ["ALPAMAYO2_EDGE_CHECKPOINT"]))
        result = backend.predict(serving.parse_request(observation((640, 360))))
        self.assertEqual(np.shape(result["trajectory"]), (64, 3))
        self.assertTrue(np.isfinite(result["trajectory"]).all())
        self.assertIsInstance(result["reasoning"], str)


if __name__ == "__main__":
    unittest.main()
