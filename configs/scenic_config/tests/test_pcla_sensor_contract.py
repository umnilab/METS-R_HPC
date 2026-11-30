"""Exercise the installed PCLA callback code without CARLA/GPU initialization.

These optional integration tests compile only the callback/interface classes
from PCLA_HOME (or the local checkout), leaving all model imports untouched.
"""
import ast
import copy
import logging
import math
import os
from pathlib import Path
from queue import Empty, Queue
import time
from types import SimpleNamespace as NS
import unittest


class InstalledSensorContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            import numpy as np
        except ImportError:
            raise unittest.SkipTest("numpy is required")
        supplied = os.environ.get("PCLA_HOME")
        roots = [Path(supplied)] if supplied else [Path("D:/git/PCLA"), Path("/mnt/d/git/PCLA")]
        source = next((p / "leaderboard_codes/sensor_interface.py" for p in roots
                       if (p / "leaderboard_codes/sensor_interface.py").is_file()), None)
        if source is None:
            raise unittest.SkipTest("Installed PCLA source unavailable; set PCLA_HOME")
        tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
        keep = {"CallBack", "SensorInterface", "SensorConfigurationInvalid",
                "SensorReceivedNoData", "GnssProjectionFix"}
        tree.body = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name in keep]
        # A matching projection isolates payload shape/channel/frame contracts.
        # PCLA's GNSS tests exercise conversion and map changes separately.
        world_map = NS(transform_to_geolocation=lambda point: NS(latitude=point.x, longitude=point.y))
        world = NS(get_map=lambda: world_map)
        namespace = dict(np=np, copy=copy, Queue=Queue, Empty=Empty, time=time,
                         logging=logging, math=math,
                         carla=NS(Location=lambda **kwargs: NS(**kwargs)),
                         CarlaDataProvider=NS(get_world=lambda: world),
                         _get_latlon_ref=lambda world: (0., 0.),
                         _location_to_gps=lambda lat, lon, point: {"lat": point.x, "lon": point.y},
                         GameTime=NS(get_frame=lambda: 42))
        exec(compile(tree, str(source), "exec"), namespace)
        cls.np, cls.callback_cls, cls.interface_cls = np, namespace["CallBack"], namespace["SensorInterface"]

    def test_native_callback_shapes_units_channels_and_frame_envelope(self):
        np = self.np
        interface = self.interface_cls()
        callbacks = {name: self.callback_cls(name, kind, object(), interface) for name, kind in (
            ("rgb", "sensor.camera.rgb"), ("lidar", "sensor.lidar.ray_cast"),
            ("radar", "sensor.other.radar"), ("gps", "sensor.other.gnss"),
            ("imu", "sensor.other.imu"), ("speed", "sensor.speedometer"))}
        bgra = np.array([[[10, 20, 30, 255], [40, 50, 60, 255]],
                         [[70, 80, 90, 255], [100, 110, 120, 255]]], dtype=np.uint8)
        callbacks["rgb"]._parse_image_cb(NS(raw_data=bgra.tobytes(), height=2, width=2, frame=42), "rgb")
        lidar = np.array([[1, -2, 3, .4], [-4, 5, -6, .7]], dtype=np.float32)
        callbacks["lidar"]._parse_lidar_cb(NS(raw_data=lidar.tobytes(), frame=42), "lidar")
        # CARLA raw radar: velocity, azimuth, altitude, depth; TFv6 consumes
        # the native callback's reversed depth, altitude, azimuth, velocity.
        radar = np.array([[3, .2, .1, 12]], dtype=np.float32)
        callbacks["radar"]._parse_radar_cb(NS(raw_data=radar.tobytes(), frame=42), "radar")
        callbacks["gps"]._parse_gnss_cb(NS(latitude=41.2, longitude=-87.3, altitude=25., frame=42), "gps")
        callbacks["imu"]._parse_imu_cb(NS(accelerometer=NS(x=1., y=-2., z=3.),
                                              gyroscope=NS(x=.1, y=.2, z=.3), compass=1.2, frame=42), "imu")
        callbacks["speed"]._parse_pseudosensor(NS(data={"speed": 4.25}, frame=42), "speed")
        batch = interface.get_data()
        self.assertEqual(set(batch), set(callbacks))
        self.assertTrue(all(value[0] == 42 for value in batch.values()))
        self.assertEqual(batch["rgb"][1].dtype, np.uint8)
        np.testing.assert_array_equal(batch["rgb"][1], bgra)
        np.testing.assert_array_equal(batch["lidar"][1], lidar)
        np.testing.assert_allclose(batch["radar"][1], [[12., .1, .2, 3.]])
        np.testing.assert_array_equal(batch["gps"][1], [41.2, -87.3, 25.])
        np.testing.assert_array_equal(batch["imu"][1], [1., -2., 3., .1, .2, .3, 1.2])
        self.assertEqual(batch["speed"][1], {"speed": 4.25})


if __name__ == "__main__":
    unittest.main()
