"""Overhead camera placement follows the ego across elevated CARLA maps."""

import io
import os
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import numpy as np
from PIL import Image

_original_cwd = os.getcwd()
try:
    from utils import cosim_support
    from utils.cosim_support import CarlaSensorPanel
finally:
    os.chdir(_original_cwd)


class OverheadCameraTests(unittest.TestCase):
    def setUp(self):
        self.world = Mock()
        self.world.get_snapshot.return_value = SimpleNamespace(frame=10)
        self.sensor = Mock(id=100, is_alive=True)
        self.world.spawn_actor.return_value = self.sensor
        carla = SimpleNamespace(
            Location=lambda **values: SimpleNamespace(**values),
            Rotation=lambda **values: SimpleNamespace(**values),
            Transform=lambda location, rotation=None: SimpleNamespace(
                location=location, rotation=rotation,
            ),
        )
        self.panel = CarlaSensorPanel(
            self.world, carla, Mock(),
            vehicle_camera_enabled=False, lidar_enabled=False,
        )
        self.ego = Mock(id=7, is_alive=True)
        self.location = SimpleNamespace(x=-1173.0, y=3666.0, z=352.7)
        self.ego.get_transform.return_value = SimpleNamespace(location=self.location)
        self.state = SimpleNamespace(active_vehicles={"7": self.ego}, display_vehicles={})

    def test_initial_spawn_is_above_high_altitude_ego_in_loaded_map_tile(self):
        self.panel.spawn_overhead_camera(z=85.0, target_actor=self.ego)
        transform = self.world.spawn_actor.call_args.args[1]
        self.assertEqual(transform.location.x, self.location.x)
        self.assertEqual(transform.location.y, self.location.y)
        self.assertAlmostEqual(transform.location.z, 437.7)
        self.assertEqual(transform.rotation.pitch, -90.0)
        self.sensor.listen.assert_called_once()

    def test_tracking_preserves_height_orientation_and_follows_elevation(self):
        self.panel.spawn_overhead_camera(
            z=85.0, yaw=32.0, pitch=-80.0, target_actor=self.ego,
        )
        for x, y, z in ((-1170.0, 3668.0, 354.0), (-1165.0, 3672.0, 362.0)):
            self.location.x, self.location.y, self.location.z = x, y, z
            self.panel.ensure_sensors(self.state, preferred_vehicle_ids=["7"])
            transform = self.sensor.set_transform.call_args.args[0]
            self.assertEqual(vars(transform.location), dict(x=x, y=y, z=z + 85.0))
            self.assertEqual(vars(transform.rotation), dict(pitch=-80.0, yaw=32.0, roll=0.0))
            self.world.get_spectator.return_value.set_transform.assert_called_with(transform)
        self.assertEqual(self.panel.overhead_camera_z, 85.0)
        self.assertEqual(self.panel.overhead_camera_yaw, 32.0)
        self.assertEqual(self.panel.overhead_camera_pitch, -80.0)
        self.world.spawn_actor.assert_called_once()

    def test_automatic_spawn_selects_preferred_ego_before_creating_camera(self):
        other = Mock(id=8, is_alive=True)
        other.get_transform.side_effect = AssertionError("Wrong tracking target")
        self.state.active_vehicles = {"8": other, "7": self.ego}
        self.panel.ensure_sensors(self.state, preferred_vehicle_ids=["7"])
        transform = self.world.spawn_actor.call_args.args[1]
        self.assertEqual(transform.location.x, self.location.x)
        self.assertEqual(transform.location.y, self.location.y)
        self.assertAlmostEqual(transform.location.z, self.location.z + 205.8)
        self.assertEqual(self.panel.target_actor_id, self.ego.id)

    def test_rgb_tracking_can_leave_the_spectator_streaming_source_untouched(self):
        self.panel.spawn_overhead_camera(z=85, target_actor=self.ego)
        self.location.x += 100
        self.panel.track_target_actor(self.ego, move_spectator=False)
        transform = self.sensor.set_transform.call_args.args[0]
        self.assertEqual(transform.location.x, self.location.x)
        self.assertAlmostEqual(transform.location.z, self.location.z + 85)
        self.world.get_spectator.assert_not_called()

    def test_world_pose_without_target_and_sensor_reuse_keep_configuration(self):
        self.panel.spawn_overhead_camera(x=12, y=13, z=85, yaw=20, pitch=-75)
        transform = self.world.spawn_actor.call_args.args[1]
        self.assertEqual(vars(transform.location), dict(x=12.0, y=13.0, z=85.0))
        self.assertIs(self.panel.spawn_overhead_camera(), self.sensor)
        self.assertEqual(self.panel.overhead_camera_z, 85.0)
        self.assertEqual(self.panel.overhead_camera_yaw, 20.0)
        self.assertEqual(self.panel.overhead_camera_pitch, -75.0)
        self.world.spawn_actor.assert_called_once()


class CameraCadenceTests(unittest.TestCase):
    def spawn_both_cameras(self, **options):
        world = Mock()
        world.get_snapshot.return_value = SimpleNamespace(frame=10)
        blueprints = [Mock(), Mock()]
        world.get_blueprint_library.return_value.find.side_effect = blueprints
        world.spawn_actor.side_effect = [Mock(id=100, is_alive=True), Mock(id=101, is_alive=True)]
        carla = SimpleNamespace(
            Location=lambda **values: SimpleNamespace(**values),
            Rotation=lambda **values: SimpleNamespace(**values),
            Transform=lambda location, rotation: SimpleNamespace(location=location, rotation=rotation),
        )
        ego = Mock(id=7)
        ego.get_transform.return_value = SimpleNamespace(
            location=SimpleNamespace(x=1., y=2., z=3.),
            rotation=SimpleNamespace(yaw=0.),
        )
        panel = CarlaSensorPanel(world, carla, Mock(), lidar_enabled=False, **options)
        panel.spawn_overhead_camera(target_actor=ego)
        panel.attach_vehicle_camera(ego)
        return panel, world, blueprints

    def test_requested_interval_reaches_both_rgb_blueprints(self):
        for interval in (.1, .5):
            with self.subTest(interval=interval):
                panel, world, blueprints = self.spawn_both_cameras(camera_sensor_tick=interval)
                for blueprint, spawn in zip(blueprints, world.spawn_actor.call_args_list):
                    self.assertIs(spawn.args[0], blueprint)
                    blueprint.set_attribute.assert_any_call("sensor_tick", str(interval))
                self.assertEqual(panel.camera_sensor_tick, interval)
                self.assertEqual(world.spawn_actor.call_count, 2)

    def test_unspecified_interval_preserves_every_tick_capture_for_other_demos(self):
        panel, _, blueprints = self.spawn_both_cameras()
        self.assertEqual(panel.camera_sensor_tick, 0.0)
        for blueprint in blueprints:
            blueprint.set_attribute.assert_any_call("sensor_tick", "0.0")

    def test_negative_and_nonfinite_intervals_fail_before_any_carla_call(self):
        for interval in (-.1, float("nan"), float("inf"), float("-inf")):
            with self.subTest(interval=interval):
                world = Mock()
                with self.assertRaisesRegex(ValueError, "finite and nonnegative"):
                    CarlaSensorPanel(world, Mock(), Mock(), camera_sensor_tick=interval)
                self.assertEqual(world.mock_calls, [])


class CameraEncodingTests(unittest.TestCase):
    def setUp(self):
        self.panel = CarlaSensorPanel(Mock(), Mock(), Mock())

    @staticmethod
    def callback(color, frame=10, width=16, height=12):
        pixels = np.empty((height, width, 4), dtype=np.uint8)
        pixels[:, :, :3] = color[::-1]
        pixels[:, :, 3] = 255
        return SimpleNamespace(raw_data=pixels.tobytes(), width=width, height=height,
                               frame=frame, timestamp=frame / 20)

    def assert_image(self, png, color, size=(16, 12)):
        with Image.open(io.BytesIO(png)) as image:
            self.assertEqual(image.size, size)
            self.assertEqual(image.getpixel((0, 0)), color)

    def test_each_camera_encodes_an_unchanged_callback_only_once(self):
        self.panel._on_camera(self.callback((1, 2, 3)))
        self.panel._on_vehicle_camera(self.callback((4, 5, 6)))
        with patch.object(cosim_support, "image_array_to_png",
                          wraps=cosim_support.image_array_to_png) as encode:
            overhead = self.panel.camera_png()
            front = self.panel.vehicle_camera_png()
            for _ in range(10):
                self.assertIs(self.panel.camera_png(), overhead)
                self.assertIs(self.panel.vehicle_camera_png(), front)
            self.assertEqual(encode.call_count, 2)
        self.assert_image(overhead, (1, 2, 3))
        self.assert_image(front, (4, 5, 6))

    def test_new_callbacks_with_reused_frame_ids_replace_cached_pixels(self):
        for callback, encode in (
            (self.panel._on_camera, self.panel.camera_png),
            (self.panel._on_vehicle_camera, self.panel.vehicle_camera_png),
        ):
            callback(self.callback((1, 2, 3), frame=10))
            first = encode()
            callback(self.callback((4, 5, 6), frame=10, width=8, height=20))
            second = encode()
            self.assert_image(first, (1, 2, 3))
            self.assert_image(second, (4, 5, 6), (8, 20))
            self.assertIs(encode(), second)

    def test_callback_during_encoding_keeps_the_requested_snapshot(self):
        for callback, attribute, encode_snapshot, encode_latest in (
            (self.panel._on_camera, "latest_camera_snapshot",
             self.panel.camera_snapshot_png, self.panel.camera_png),
            (self.panel._on_vehicle_camera, "latest_vehicle_camera_snapshot",
             self.panel.vehicle_camera_snapshot_png, self.panel.vehicle_camera_png),
        ):
            callback(self.callback((1, 2, 3), frame=10))
            first = getattr(self.panel, attribute)
            original = cosim_support.image_array_to_png

            def arriving_during_encoding(pixels):
                callback(self.callback((4, 5, 6), frame=11))
                return original(pixels)

            with patch.object(cosim_support, "image_array_to_png",
                              side_effect=arriving_during_encoding) as encode:
                old_png = encode_snapshot(first)
                self.assertIs(encode_snapshot(first), old_png)
                encode.assert_called_once()
            self.assertEqual(first.frame, 10)
            self.assertEqual(getattr(self.panel, attribute).frame, 11)
            self.assert_image(old_png, (1, 2, 3))
            self.assert_image(encode_latest(), (4, 5, 6))

    def test_close_releases_cached_frames_and_returns_waiting_images(self):
        self.panel._on_camera(self.callback((1, 2, 3)))
        self.panel._on_vehicle_camera(self.callback((4, 5, 6)))
        self.panel.camera_png()
        self.panel.vehicle_camera_png()
        self.panel.close()
        self.assertIsNone(self.panel._camera_png_cache)
        self.assertIsNone(self.panel._vehicle_camera_png_cache)
        with patch.object(cosim_support, "blank_png", return_value=b"waiting"):
            self.assertEqual(self.panel.camera_png(), b"waiting")
            self.assertEqual(self.panel.vehicle_camera_png(), b"waiting")

    def test_waiting_images_reuse_rendering_and_keep_text_and_size_distinct(self):
        import matplotlib.pyplot as plt

        cosim_support.blank_png.cache_clear()
        self.addCleanup(cosim_support.blank_png.cache_clear)
        with patch.object(plt, "subplots", wraps=plt.subplots) as draw:
            first = cosim_support.blank_png("Waiting", width=2, height=1)
            self.assertIs(cosim_support.blank_png("Waiting", width=2, height=1), first)
            other_text = cosim_support.blank_png("Disconnected", width=2, height=1)
            other_size = cosim_support.blank_png("Waiting", width=3, height=1)
            self.assertEqual(draw.call_count, 3)
        self.assertNotEqual(first, other_text)
        with Image.open(io.BytesIO(first)) as image:
            self.assertEqual(image.size, (220, 110))
        with Image.open(io.BytesIO(other_size)) as image:
            self.assertEqual(image.size, (330, 110))


class SurroundCameraTests(unittest.TestCase):
    def setUp(self):
        self.world = Mock()
        self.sensors = [Mock(id=i) for i in range(6)]
        self.world.spawn_actor.side_effect = self.sensors
        self.carla = SimpleNamespace(
            Location=lambda **values: SimpleNamespace(**values),
            Rotation=lambda **values: SimpleNamespace(**values),
            Transform=lambda location, rotation: SimpleNamespace(location=location, rotation=rotation),
            AttachmentType=SimpleNamespace(Rigid="rigid"),
        )
        self.bus = Mock()
        self.bus.bounding_box = SimpleNamespace(
            location=SimpleNamespace(x=0.3, y=0., z=1.5),
            extent=SimpleNamespace(x=5., y=1.3, z=1.5),
        )
        self.destroy = Mock()
        self.rig = cosim_support.CarlaSurroundCameras(
            self.world, self.carla, self.destroy, camera_sensor_tick=0.1,
        )
        self.addCleanup(self.rig.close)

    def test_six_mounts_cover_the_bus_and_reuse_rigid_attachments(self):
        self.rig.set_vehicle(self.bus, 7)
        self.rig.set_vehicle(self.bus, 7)
        calls = self.world.spawn_actor.call_args_list
        self.assertEqual(len(calls), 6)
        self.assertEqual([call.args[1].rotation.yaw for call in calls], [-60, 0, 60, -120, 180, 120])
        for call in calls:
            self.assertEqual(call.kwargs, {"attach_to": self.bus, "attachment_type": "rigid"})
            location = call.args[1].location
            self.assertGreater(abs(location.x - 0.3), 5)
            self.assertGreater(location.z, 3)
        blueprint = self.world.get_blueprint_library.return_value.find.return_value
        blueprint.set_attribute.assert_any_call("sensor_tick", "0.1")
        blueprint.set_attribute.assert_any_call("image_size_x", "480")
        self.world.tick.assert_not_called()
        self.world.get_spectator.assert_not_called()

    def test_buffers_are_immutable_rgb_and_retired_callbacks_are_ignored(self):
        self.rig.set_vehicle(self.bus, 7)
        callback = self.sensors[0].listen.call_args.args[0]
        data = bytearray([1, 2, 3, 255])
        callback(SimpleNamespace(raw_data=data, height=1, width=1, frame=42, timestamp=4.2))
        _, vehicle, frames, error = self.rig.snapshot()
        self.assertEqual(vehicle, 7)
        self.assertIsNone(error)
        frame = frames["front_left"]
        data[0] = 100
        self.assertEqual(frame.pixels.tolist(), [[[3, 2, 1]]])
        self.assertFalse(frame.pixels.flags.writeable)
        self.rig.set_vehicle(None)
        callback(SimpleNamespace(raw_data=data, height=1, width=1, frame=43))
        self.assertEqual(self.rig.snapshot()[1:3], (None, {}))
        self.rig.close()
        self.assertEqual(self.destroy.call_count, 6)

    def test_failed_spawn_releases_partial_rig_without_repeated_retries(self):
        self.world.spawn_actor.side_effect = [self.sensors[0], RuntimeError("GPU unavailable")]
        self.rig.set_vehicle(self.bus, 7)
        self.destroy.assert_called_once_with(self.sensors[0])
        self.assertFalse(self.rig.sensors)
        self.assertEqual(self.rig.snapshot()[3], "GPU unavailable")
        self.rig.set_vehicle(self.bus, 7)
        self.assertEqual(self.world.spawn_actor.call_count, 2)
        self.rig.set_vehicle(None)
        self.world.spawn_actor.side_effect = self.sensors
        self.rig.set_vehicle(self.bus, 7)
        self.assertEqual(len(self.rig.sensors), 6)
        self.assertIsNone(self.rig.snapshot()[3])


if __name__ == "__main__":
    unittest.main()
