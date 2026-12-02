"""Faster previews must remain separate from agent input and recording pixels."""
import base64
import io
import os
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import numpy as np
from PIL import Image

from utils.dashboard import preview as scenic_preview
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from demo.scenic_dashboard.tests import test_scenic_camera_recording as camera_fixtures

callback = camera_fixtures.callback
cosim_support = camera_fixtures.cosim_support
image = camera_fixtures.image

_directory = os.getcwd()
try:
    from demo.scenic_dashboard.support.pcla_dashboard import PCLADashboard
finally:
    os.chdir(_directory)


class PreviewIntegrationTests(unittest.TestCase):
    def runtime(self, recorder=None):
        runtime, cosim_runtime = camera_fixtures.CameraRecordingTests.runtime(None, recorder)
        runtime.args.camera_hz = 10
        runtime.panel._on_camera(callback(64, 48, (10, 20, 30), 101))
        runtime.panel._on_vehicle_camera(callback(64, 48, (40, 50, 60), 201))
        return runtime, cosim_runtime

    def test_preview_encodes_raw_jpeg_once_per_snapshot_without_png(self):
        runtime, cosim_runtime = self.runtime()
        overhead = runtime.panel.latest_camera_snapshot
        front = runtime.panel.latest_vehicle_camera_snapshot
        with patch.object(scenic_preview, "encode_preview", wraps=scenic_preview.encode_preview) as encode, \
                patch.object(cosim_support, "image_array_to_png", side_effect=AssertionError("PNG preview")), \
                patch.object(cosim_runtime, "image_array_to_png", side_effect=AssertionError("PNG preview")):
            runtime._update_camera(SimpleNamespace(id=10))
            first_overhead = runtime.overhead_png
            first_front = runtime.camera_views["ego_front"]
            runtime._update_camera(SimpleNamespace(id=10))
            self.assertEqual(encode.call_count, 2)
            self.assertIs(encode.call_args_list[0].args[0], overhead.pixels)
            self.assertIs(encode.call_args_list[1].args[0], front.pixels)
            self.assertIs(runtime.overhead_png, first_overhead)
            self.assertIs(runtime.camera_views["ego_front"][1], first_front[1])
        self.assertEqual(runtime._birdseye_recording_snapshot[1], 101)
        self.assertEqual(runtime.camera_views["ego_front"][2], 201)
        for encoded in (first_overhead, first_front[1]):
            with Image.open(io.BytesIO(encoded)) as decoded:
                self.assertEqual((decoded.format, decoded.size), ("JPEG", (64, 48)))
        self.assertFalse(overhead.pixels.flags.writeable)
        np.testing.assert_array_equal(overhead.pixels[0, 0], (10, 20, 30))
        np.testing.assert_array_equal(front.pixels[0, 0], (40, 50, 60))

    def test_preview_callback_during_encode_preserves_pixel_frame_pair(self):
        runtime, _ = self.runtime()
        original = scenic_preview.encode_preview
        calls = 0

        def encode(pixels):
            nonlocal calls
            calls += 1
            if calls == 1:
                runtime.panel._on_camera(callback(96, 54, (70, 80, 90), 102))
            else:
                runtime.panel._on_vehicle_camera(callback(96, 54, (100, 110, 120), 202))
            return original(pixels)

        with patch.object(scenic_preview, "encode_preview", side_effect=encode):
            runtime._update_camera(SimpleNamespace(id=10))
        self.assertEqual(runtime._birdseye_recording_snapshot[1], 101)
        self.assertEqual(runtime.camera_views["ego_front"][2], 201)
        for encoded in (runtime.overhead_png, runtime.camera_views["ego_front"][1]):
            with Image.open(io.BytesIO(encoded)) as decoded:
                self.assertEqual(decoded.size, (64, 48))
        self.assertEqual(runtime.panel.latest_camera_snapshot.frame, 102)
        self.assertEqual(runtime.panel.latest_vehicle_camera_snapshot.frame, 202)

    def test_recording_after_preview_uses_original_png_and_frames(self):
        runtime, _ = self.runtime()
        actor = SimpleNamespace(id=10)
        runtime._update_camera(actor)
        runtime.recorder = Mock()
        runtime.recorder.due.return_value = True
        with patch.object(scenic_preview, "encode_preview", side_effect=AssertionError("lossy recording")):
            runtime._record_video(actor)
        views = runtime.recorder.capture.call_args.args[1]
        for view, frame, color in (("birdseye", 101, (10, 20, 30)),
                                   ("ego_front", 201, (40, 50, 60))):
            self.assertEqual(views[view][2], frame)
            with Image.open(io.BytesIO(views[view][1])) as decoded:
                self.assertEqual((decoded.format, decoded.size), ("PNG", (64, 48)))
                self.assertEqual(decoded.getpixel((0, 0)), color)

    def test_input_tap_preview_preserves_batch_and_caches_rgb_references(self):
        runtime, _ = self.runtime()
        bgra = np.zeros((4, 6, 4), dtype=np.uint8)
        bgra[:, :, :3] = (30, 20, 10)
        batch = {"front": (42, bgra)}
        interface = SimpleNamespace(get_data=Mock(return_value=batch))
        pcla = SimpleNamespace(agent_instance=SimpleNamespace(
            sensors=lambda: [dict(id="front", type="sensor.camera.rgb")], sensor_interface=interface))
        runtime.initial_actor_pose = {}
        runtime.ego_vehicle_id = 10
        runtime._ego = lambda: (SimpleNamespace(pcla=pcla), SimpleNamespace(get_control=lambda: None))
        runtime._ensure_controller()
        self.addCleanup(runtime.tap.close)
        returned = interface.get_data()
        self.assertIs(returned, batch)
        self.assertIs(returned["front"][1], bgra)
        encoder = Mock(return_value=b"preview")
        self.assertEqual(runtime.tap.preview_snapshots(encoder), {"front": ("front", b"preview", 42)})
        self.assertEqual(runtime.tap.preview_snapshots(encoder), {"front": ("front", b"preview", 42)})
        encoder.assert_called_once()
        rgb = encoder.call_args.args[0]
        self.assertIs(rgb, runtime.tap._latest["front"][1])
        np.testing.assert_array_equal(rgb[0, 0], (10, 20, 30))
        self.assertFalse(np.shares_memory(rgb, bgra))
        # Same timestamp, new delivered pixels: the preview must not be stale.
        replacement = bgra.copy()
        replacement[:, :, 0] = 99
        batch["front"] = (42, replacement)
        interface.get_data()
        runtime.tap.preview_snapshots(encoder)
        self.assertEqual(encoder.call_count, 2)
        np.testing.assert_array_equal(encoder.call_args.args[0][0, 0], (10, 20, 99))
        alternate = Mock(return_value=b"alternate")
        self.assertEqual(runtime.tap.preview_snapshots(alternate)["front"], ("front", b"alternate", 42))
        alternate.assert_called_once()
        with Image.open(io.BytesIO(runtime.tap.snapshots()["front"][1])) as decoded:
            self.assertEqual(decoded.format, "PNG")
            self.assertEqual(decoded.getpixel((0, 0)), (10, 20, 99))


class FramePublishingTests(unittest.TestCase):
    def dashboard(self):
        Dashboard, _ = scenic_runner._runtime_types(SimpleNamespace(
            ScenicDashboard=PCLADashboard, RunRuntime=object))
        dashboard = object.__new__(Dashboard)
        dashboard._pcla_lock = threading.RLock()
        dashboard._status_text = "Running trial 3"
        dashboard._telemetry = {"applied_throttle": .25, "state": "running"}
        dashboard._camera_views = []
        dashboard._overhead_png = b"previous"
        dashboard.ego_vehicle_id = "10"
        dashboard._refresh_external_state = Mock()
        dashboard._metsr_vis_frame_url = Mock(side_effect=AssertionError("map update during preview"))
        dashboard.panels = SimpleNamespace(enabled=lambda key: True)
        return dashboard

    def test_wire_mime_matches_png_and_jpeg_payloads(self):
        dashboard = self.dashboard()
        png = image(6, 4, (10, 20, 30))
        jpeg = scenic_preview.encode_preview(np.full((4, 6, 3), 30, dtype=np.uint8))
        for encoded, mime in ((png, "image/png"), (jpeg, "image/jpeg")):
            uri = dashboard._png_uri(encoded)
            prefix, payload = uri.split(",", 1)
            self.assertEqual(prefix, f"data:{mime};base64")
            self.assertEqual(base64.b64decode(payload), encoded)

    def test_camera_only_publish_preserves_status_telemetry_and_map(self):
        dashboard = self.dashboard()
        # Frame publication has no simulator dependency: no querying or ticking
        # is possible on this dashboard fixture.
        expected = dict(dashboard._telemetry)
        dashboard.publish_frames(overhead_png=b"overhead", camera_views={"front": ("Front", b"image", 52)})
        self.assertEqual(dashboard._status_text, "Running trial 3")
        self.assertEqual(dashboard._telemetry, expected)
        self.assertEqual(dashboard.ego_vehicle_id, "10")
        self.assertEqual(dashboard._overhead_png, b"overhead")
        self.assertEqual(dashboard._camera_views, [dict(id="front", label="Front", png=b"image", frame=52)])
        dashboard._refresh_external_state.assert_called_once_with(force=False)
        dashboard._metsr_vis_frame_url.assert_not_called()
        dashboard.panels = SimpleNamespace(enabled=lambda key: False)
        dashboard.publish_frames(overhead_png=b"hidden", camera_views={})
        self.assertEqual(dashboard._overhead_png, b"overhead")
        self.assertEqual(dashboard._refresh_external_state.call_count, 1)


if __name__ == "__main__":
    unittest.main()
