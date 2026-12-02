"""Real image/frame snapshots must survive asynchronous camera callbacks."""
import io
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import numpy as np
from PIL import Image

from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from utils.dashboard.recording import RunVideoRecorder

_directory = os.getcwd()
try:
    from utils import cosim_support
    from utils.cosim_support import CarlaSensorPanel, image_array_to_png
finally:
    os.chdir(_directory)


def image(width, height, color):
    pixels = np.empty((height, width, 3), dtype=np.uint8)
    pixels[:] = color
    return image_array_to_png(pixels)


def callback(width, height, color, frame):
    pixels = np.empty((height, width, 4), dtype=np.uint8)
    pixels[:, :, :3] = color[::-1]
    pixels[:, :, 3] = 255
    return SimpleNamespace(raw_data=pixels.tobytes(), width=width, height=height,
                           frame=frame, timestamp=frame / 20)


class ImageCodec:
    """Decode real PNGs and enforce the writer's fixed native frame dimensions."""
    IMREAD_COLOR = 1

    def __init__(self):
        self.streams = []
        self.imdecode = Mock(side_effect=self.decode)

    @staticmethod
    def decode(data, mode):
        with Image.open(io.BytesIO(data.tobytes())) as source:
            return np.asarray(source.convert("RGB"))[:, :, ::-1].copy()

    @staticmethod
    def VideoWriter_fourcc(*args):
        return 0

    def VideoWriter(self, path, fourcc, fps, size):
        stream = SimpleNamespace(path=path, size=size, images=[], isOpened=lambda: True,
                                 release=Mock())
        def write(pixels):
            assert (pixels.shape[1], pixels.shape[0]) == size
            stream.images.append(pixels.copy())
        stream.write = write
        self.streams.append(stream)
        return stream


class CameraRecordingTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def recorder(self, name="run"):
        codec = ImageCodec()
        recorder = RunVideoRecorder(Path(self.directory.name) / name, 10, cv2_module=codec)
        self.addCleanup(recorder.close)
        return recorder, codec

    def runtime(self, recorder, *, candidate=None, tap=None):
        cosim_runtime = SimpleNamespace(ScenicDashboard=object, RunRuntime=object,
            image_array_to_png=image_array_to_png,
            annotate_overhead_target=lambda pixels, camera, target: pixels.copy(),
            scenic_runtime=SimpleNamespace(_CarlaSensorState=lambda actors: actors))
        Observer = scenic_runner._runtime_types(cosim_runtime)[1]
        runtime = object.__new__(Observer)
        runtime.args = SimpleNamespace(timestep=.05)
        runtime.stats = SimpleNamespace(steps=1)
        runtime.spec = SimpleNamespace(candidate=candidate)
        runtime.panels = SimpleNamespace(enabled=lambda key: True)
        runtime.recorder, runtime.tap, runtime.dashboard = recorder, tap, Mock()
        runtime.panel = CarlaSensorPanel(Mock(), Mock(), Mock(), lidar_enabled=False)
        runtime.panel.ensure_sensors = Mock()
        runtime.panel.camera_actor = object()
        runtime.camera_views = {}
        return runtime, cosim_runtime

    def test_first_callback_during_placeholder_encoding_never_records_placeholder(self):
        for selected in (False, True):
            with self.subTest(selected_stop=selected):
                recorder, codec = self.recorder(str(selected))
                candidate = SimpleNamespace(visual_location=object()) if selected else None
                tap = SimpleNamespace(camera_specs=[dict(id="front")], snapshots=lambda: {})
                runtime, _ = self.runtime(recorder, candidate=candidate, tap=tap)
                placeholder = image(704, 396, (30, 30, 30))
                def placeholder_while_callback_arrives():
                    runtime.panel._on_camera(callback(960, 540, (1, 2, 3), 100))
                    return placeholder
                runtime.panel.camera_png = placeholder_while_callback_arrives
                runtime._record_video(SimpleNamespace(id=10))
                self.assertEqual(runtime.overhead_png, placeholder)
                self.assertEqual(recorder.summary()["videos"], [])
                self.assertEqual(codec.streams, [])
                runtime.stats.steps = 2
                runtime._record_video(SimpleNamespace(id=10))
                recorder.close()
                videos = recorder.summary()["videos"]
                self.assertEqual([(v["width"], v["height"], v["frames"]) for v in videos], [(960, 540, 1)])
                rows = [json.loads(line) for line in recorder._timing_path.read_text().splitlines()]
                self.assertEqual([(r["source_frame"], r["simulation_time_s"]) for r in rows], [(100, .1)])

    def test_callbacks_during_encoding_cannot_change_pixels_source_id_pair(self):
        runtime, cosim_runtime = self.runtime(Mock())
        runtime.recorder.due.return_value = True
        runtime.panel._on_camera(callback(64, 48, (10, 20, 30), 101))
        runtime.panel._on_vehicle_camera(callback(64, 48, (40, 50, 60), 201))
        original = cosim_support.image_array_to_png
        count = 0
        def encode(pixels):
            nonlocal count
            count += 1
            if count == 1:
                runtime.panel._on_camera(callback(96, 54, (70, 80, 90), 102))
            else:
                runtime.panel._on_vehicle_camera(callback(96, 54, (100, 110, 120), 202))
            return original(pixels)
        with patch.object(cosim_support, "image_array_to_png", side_effect=encode):
            runtime._record_video(SimpleNamespace(id=10))
        views = runtime.recorder.capture.call_args.args[1]
        for key, frame, color in (("birdseye", 101, (10, 20, 30)), ("ego_front", 201, (40, 50, 60))):
            self.assertEqual(views[key][2], frame)
            with Image.open(io.BytesIO(views[key][1])) as saved:
                self.assertEqual(saved.size, (64, 48))
                self.assertEqual(saved.getpixel((0, 0)), color)
        self.assertEqual(runtime.panel.latest_camera_snapshot.frame, 102)
        self.assertEqual(runtime.panel.latest_vehicle_camera_snapshot.frame, 202)

    def test_snapshot_pixels_are_immutable_and_previous_callback_remains_intact(self):
        panel = CarlaSensorPanel(Mock(), Mock(), Mock())
        for callback_method, attribute in ((panel._on_camera, "latest_camera_snapshot"),
                                           (panel._on_vehicle_camera, "latest_vehicle_camera_snapshot")):
            callback_method(callback(64, 48, (1, 2, 3), 100))
            first = getattr(panel, attribute)
            with self.assertRaises(ValueError):
                first.pixels[0, 0, 0] = 255
            callback_method(callback(32, 64, (4, 5, 6), 101))
            self.assertEqual(first.frame, 100)
            self.assertEqual(tuple(first.pixels[0, 0]), (1, 2, 3))
            self.assertEqual(getattr(panel, attribute).frame, 101)
            self.assertEqual(first.timestamp, 5.)

    def test_dashboard_and_recording_share_encoding_for_the_same_callbacks(self):
        runtime, _ = self.runtime(Mock())
        runtime.recorder.due.return_value = True
        runtime.panel._on_camera(callback(64, 48, (10, 20, 30), 101))
        runtime.panel._on_vehicle_camera(callback(64, 48, (40, 50, 60), 201))
        actor = SimpleNamespace(id=10)
        with patch.object(cosim_support, "image_array_to_png",
                          wraps=cosim_support.image_array_to_png) as encode:
            runtime._update_camera(actor)
            dashboard_overhead = runtime.overhead_png
            dashboard_front = runtime.camera_views["ego_front"][1]
            runtime._record_video(actor)
            self.assertEqual(encode.call_count, 2)
        views = runtime.recorder.capture.call_args.args[1]
        self.assertIs(views["birdseye"][1], dashboard_overhead)
        self.assertIs(views["ego_front"][1], dashboard_front)
        self.assertEqual(views["birdseye"][2], 101)
        self.assertEqual(views["ego_front"][2], 201)

    def test_native_resolution_segments_preserve_holds_and_same_frame_attack_payload(self):
        recorder, codec = self.recorder()
        recorder.capture(.1, {"front": ("Attacked ego", image(64, 48, (10, 20, 30)), 5)})
        recorder.capture(.4, {"front": ("Attacked ego", image(32, 64, (40, 50, 60)), 6)})
        recorder.capture(.5, {"front": ("Attacked ego", image(32, 64, (70, 80, 90)), 6)})
        recorder.capture(.7, {"front": ("Attacked ego", image(64, 48, (100, 110, 120)), 9)})
        recorder.close()
        videos = recorder.summary()["videos"]
        self.assertEqual([(v["width"], v["height"], v["frames"]) for v in videos],
                         [(64, 48, 3), (32, 64, 3), (64, 48, 1)])
        self.assertEqual([v["start_time_s"] for v in videos], [.1, .4, .7])
        self.assertEqual([v["first_view_frame"] for v in videos], [0, 3, 6])
        self.assertEqual([v["label"] for v in videos], [f"Attacked ego (part {n})" for n in (1, 2, 3)])
        self.assertEqual(len({v["path"] for v in videos}), 3)
        for stream in codec.streams:
            stream.release.assert_called_once()
        self.assertEqual(tuple(codec.streams[1].images[0][0, 0]), (60, 50, 40))
        self.assertEqual(tuple(codec.streams[1].images[1][0, 0]), (90, 80, 70))
        self.assertEqual(tuple(codec.streams[1].images[2][0, 0]), (90, 80, 70))
        rows = [json.loads(line) for line in recorder._timing_path.read_text().splitlines()]
        self.assertEqual([row["source_frame"] for row in rows], [5, 5, 5, 6, 6, 6, 9])
        self.assertEqual([row["repeated"] for row in rows], [False, True, True, False, False, True, False])
        self.assertEqual([row["segment"] for row in rows], [0, 0, 0, 1, 1, 1, 2])
        self.assertEqual([row["video_frame"] for row in rows], [0, 1, 2, 0, 1, 2, 0])
        self.assertEqual([row["view_frame"] for row in rows], list(range(7)))
        self.assertEqual([row["simulation_time_s"] for row in rows], [n / 10 for n in range(1, 8)])
        self.assertEqual([row["source_width"] for row in rows], [64, 64, 64, 32, 32, 32, 64])

    def test_changed_attack_bytes_with_same_frame_and_size_stay_in_one_segment(self):
        recorder, codec = self.recorder()
        recorder.capture(.1, {"front": ("Attack", image(64, 48, (1, 2, 3)), 10)})
        recorder.capture(.2, {"front": ("Attack", image(64, 48, (4, 5, 6)), 10)})
        recorder.close()
        self.assertEqual(len(recorder.summary()["videos"]), 1)
        self.assertEqual(codec.imdecode.call_count, 2)
        self.assertFalse(np.array_equal(codec.streams[0].images[0], codec.streams[0].images[1]))

    def test_real_mjpeg_files_decode_at_each_original_resolution_when_codec_available(self):
        try:
            import cv2
        except ImportError:
            self.skipTest("OpenCV is installed in the simulation worker environment")
        recorder = RunVideoRecorder(Path(self.directory.name) / "native", 10, cv2_module=cv2)
        self.addCleanup(recorder.close)
        recorder.capture(.1, {"birdseye": ("Bird's-eye", image(704, 396, (20, 40, 60)), 1)})
        recorder.capture(.3, {"birdseye": ("Bird's-eye", image(960, 540, (80, 100, 120)), 2)})
        recorder.capture(.4, {"birdseye": ("Bird's-eye", image(960, 540, (140, 160, 180)), 2)})
        recorder.close()
        videos = recorder.summary()["videos"]
        self.assertEqual(len(videos), 2)
        for video in videos:
            capture = cv2.VideoCapture(video["path"])
            try:
                self.assertTrue(capture.isOpened())
                frames = []
                while True:
                    success, pixels = capture.read()
                    if not success:
                        break
                    self.assertEqual(pixels.shape[:2], (video["height"], video["width"]))
                    frames.append(pixels)
                self.assertEqual(len(frames), video["frames"])
                self.assertEqual(len(frames), 2)
                if video["segment"] == 1:
                    # MJPEG is lossy, but the same-ID changed attack image
                    # must produce a materially distinct decoded frame.
                    self.assertGreater(float(frames[1].mean() - frames[0].mean()), 50)
            finally:
                capture.release()


if __name__ == "__main__":
    unittest.main()
