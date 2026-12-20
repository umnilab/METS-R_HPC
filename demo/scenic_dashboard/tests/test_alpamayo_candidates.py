"""Exercise the Alpamayo candidate protocol without opening a socket or a GPU."""
import importlib.util
import io
import json
import sys
import unittest
from email.message import Message
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np

from demo.scenic_dashboard import serve_alpamayo2_edge as serving
from scenic_integration.alpamayo_selection import select_trajectory


class SampleRequestTests(unittest.TestCase):
    def request(self, **fields):
        data = json.dumps(dict(prediction_index=2, **fields)).encode()
        backend = Mock(metadata={"seed": 43})
        headers = Message()
        headers["Content-Type"] = "application/json"
        headers["Content-Length"] = str(len(data))
        handler = SimpleNamespace(headers=headers, path="/v1/trajectory", rfile=io.BytesIO(data),
                                  _json=Mock(), server=SimpleNamespace(backend=backend))
        with patch.object(serving, "parse_request") as parse:
            serving.AlpamayoHandler.do_POST(handler)
        return handler._json.call_args.args[0], parse, backend.predict

    def test_count_stays_out_of_model_inputs_and_legacy_protocol_is_unchanged(self):
        for options in ({}, {"num_trajectory_samples": 1}, {"num_trajectory_samples": 6}):
            status, parse, predict = self.request(**options)
            self.assertEqual(status, 200)
            predict.assert_called_once_with(parse.return_value, prediction_index=2, **options)

    def test_reject_bad_counts_before_decoding_frames(self):
        for count in (None, True, 1.0, 0, -1, 2, 7, "6", [6], {}):
            with self.subTest(count=count):
                status, parse, predict = self.request(num_trajectory_samples=count)
                self.assertEqual(status, 400)
                parse.assert_not_called()
                predict.assert_not_called()

    @unittest.skipUnless(importlib.util.find_spec("torch"), "Requires CPU PyTorch")
    def test_one_sdk_call_retains_candidate_order_rotation_text_and_seed(self):
        import torch

        checkpoint, helper, inference = Mock(), Mock(), Mock()
        checkpoint.load_model.return_value = Mock(), {}
        with patch.dict(sys.modules, {
                "alpamayo2_edge.checkpoint": checkpoint, "alpamayo2_edge.helper": helper,
                "alpamayo2_edge.inference": inference}), patch.object(serving, "check_runtime"):
            backend = serving.EdgeBackend(seed=43, seed_schedule="increment")
            self.assertEqual(backend.metadata["trajectory_sample_counts"], [1, 6])
            for count in (1, 6):
                with self.subTest(count=count):
                    xyz = torch.zeros((1, 1, count, 64, 3))
                    rot = torch.eye(3).expand(1, 1, count, 64, 3, 3).clone()
                    for i in range(count):
                        xyz[0, 0, i, :, 1] = i / 4.
                    rot[0, 0, -1, :, :2, :2] = torch.tensor([[0., -1.], [1., 0.]])
                    cot = np.array([[[f"sample {i}" for i in range(count)]]])
                    inference.reset_mock()
                    inference.predict.return_value = xyz, rot, {"cot": cot}
                    response = backend.predict({}, prediction_index=8, num_trajectory_samples=count)
                    inference.predict.assert_called_once()
                    settings = inference.predict.call_args.args[2]
                    self.assertEqual(settings["num_traj_sets"], 1)
                    self.assertEqual(settings["num_traj_samples"], count)
                    self.assertEqual(settings["max_generation_length"], 256)
                    self.assertEqual(settings["diffusion_kwargs"], {"inference_step": 10})
                    self.assertEqual(settings["seed"], 51)
                    self.assertEqual(response["sample_seed"], 51)
                    inference.validate_predictions.assert_called_once_with(xyz, rot, 1, count)
                    plans = response["candidates"] if count > 1 else [response]
                    self.assertEqual(len(plans), count)
                    for i, p in enumerate(plans):
                        self.assertEqual(p["reasoning"], f"sample {i}")
                        self.assertEqual(p["trajectory"], xyz[0, 0, i].tolist())
                        self.assertEqual(p["rotations"], rot[0, 0, i].tolist())
                    selected, _ = select_trajectory(json.loads(json.dumps(response)),
                                                    np.eye(4), 0., num_trajectory_samples=count)
                    self.assertEqual(selected["reasoning"], "sample 0")
                    self.assertEqual(selected["sample_seed"], 51)


if __name__ == "__main__":
    unittest.main()
