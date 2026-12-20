"""Offline camera geometry, optical projection and model ingress tests."""
import base64
from importlib.util import find_spec
from io import BytesIO
from itertools import product
import json
import math
import sys
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

import numpy as np

from scenic_integration import alpamayo2_edge as edge
from scenic_integration.alpamayo_camera import (
    RDSHQCameraRig, _CAMERAS, _projection, neutral_camera_optics,
)
from scenic_integration.stop_sign.geometry import _transform_matrix
from scenic_integration.stop_sign.stand_rendering import apply_board_bgra, board_geometry, project_board


def vehicle(x=0., y=0., yaw=0., tile_x=0.):
    pose = _transform_matrix(x, y, 0., 0., 0., yaw)
    transform = NS(location=NS(x=x, y=y, z=0.), rotation=NS(roll=0., pitch=0., yaw=yaw),
                   get_matrix=lambda: pose.tolist(), get_forward_vector=lambda: NS(x=1., y=0., z=0.))
    wheels = []
    for u, v in product((-1.64, 1.37), (-.9, .9)):
        px, py, pz, _ = pose @ [u, v, .32, 1.]
        wheels.append(NS(position=NS(x=(px - tile_x)*100, y=py*100, z=pz*100),
                         radius=32., max_steer_angle=70.))
    corners = [NS(x=a, y=b, z=c) for a, b, c in product((-2.4, 2.4), (-1.04, 1.1), (.06, 1.52))]
    return NS(get_transform=lambda: transform, get_physics_control=lambda: NS(wheels=wheels),
              bounding_box=NS(get_local_vertices=lambda: corners))


class CameraTests(unittest.TestCase):
    def test_measured_origin_full_pose_and_body_clearance(self):
        # A translated, rotated vehicle with Town12 world-origin rebasing.
        rig = RDSHQCameraRig(vehicle(-1630., 52., 112., -2000.))
        specs = rig.sensors()
        self.assertEqual([s["id"] for s in specs], [tag for _, tag, *_ in edge._CAMERAS])
        wide, tele, left, right, rear_l, rear_r = specs
        self.assertAlmostEqual(wide["x"], 1.696904 - 1.64)
        self.assertAlmostEqual(wide["y"], .010188)
        self.assertAlmostEqual(tele["y"], -.073855)
        for spec in (wide, tele):
            self.assertAlmostEqual(spec["z"], 1.60)
        self.assertAlmostEqual(left["y"], -1.12)
        self.assertAlmostEqual(right["y"], 1.18)
        self.assertEqual((rear_l["yaw"], rear_l["pitch"], rear_l["roll"]),
                         (-151.680637, -3.134268, .666026))
        self.assertEqual((rear_r["yaw"], rear_r["pitch"], rear_r["roll"]),
                         (162.200838, -1.211118, .535919))
        json.dumps(rig.calibration, allow_nan=False)
        wide["x"] = 999.
        self.assertNotEqual(rig.sensors()[0]["x"], 999.)

    def test_clear_mounts_are_not_moved(self):
        actor = vehicle()
        actor.bounding_box.get_local_vertices = lambda: [
            NS(x=x, y=y, z=z) for x, y, z in product((-1.9, 1.9), (-.8, .8), (.1, 1.2))]
        rig = RDSHQCameraRig(actor)
        for lens in rig.calibration["lenses"].values():
            self.assertEqual(lens["clearance_shift_yz_m"], [0., 0.])

    def test_stale_or_invalid_attachment_fails_before_using_wrong_geometry(self):
        actor = vehicle()
        rig = RDSHQCameraRig(actor)
        rig.validate_offset([-1.641, .0003, -.06])
        with self.assertRaisesRegex(ValueError, "rear axle"):
            rig.validate_offset([-1.4, 0., -.06])
        actor.get_physics_control().wheels.clear()
        with self.assertRaisesRegex(ValueError, "four-wheel"):
            RDSHQCameraRig(actor)
        actor = vehicle()
        actor.bounding_box.get_local_vertices = lambda: []
        with self.assertRaisesRegex(ValueError, "bounding box"):
            RDSHQCameraRig(actor)

    def test_scoped_lens_settings_do_not_leak(self):
        def original(bp, spec):
            bp.set_attribute("lens_circle_multiplier", "3")
            return bp

        spec = RDSHQCameraRig(vehicle()).sensors()[0]
        module = sys.modules[__name__]
        with patch.object(module, "setup_sensor_attributes", original, create=True):
            with self.assertRaisesRegex(RuntimeError, "test failure"):
                with neutral_camera_optics(CameraTests):
                    attrs = {}
                    bp = NS(set_attribute=attrs.__setitem__)
                    module.setup_sensor_attributes(bp, {"type": "sensor.camera.rgb"})
                    self.assertEqual(attrs, {"lens_circle_multiplier": "3"})
                    module.setup_sensor_attributes(bp, spec)
                    self.assertEqual(attrs["lens_circle_multiplier"], "0.0")
                    self.assertEqual(attrs["chromatic_aberration_intensity"], "0.0")
                    self.assertEqual(attrs["lens_k"], "0.0")
                    attrs.clear()
                    module.setup_sensor_attributes(bp, {"type": "sensor.camera.depth",
                                                        "_alpamayo_no_circle": True})
                    self.assertEqual(attrs, {"lens_circle_multiplier": "3"})
                    raise RuntimeError("test failure")
            self.assertIs(module.setup_sensor_attributes, original)

    def test_opt_in_constructs_the_rig_before_pcla_attaches_its_sensors(self):
        module = sys.modules[__name__]

        class Host:
            def __init__(self, selector, actor, route, client):
                self.world = NS(get_settings=lambda: NS(synchronous_mode=True, fixed_delta_seconds=.05))
                self.setup_agent(selector)
                self.effects = {}
                self.configured = []
                for spec in self.agent_instance.sensors():
                    self.effects = {}
                    module.setup_sensor_attributes(NS(set_attribute=self.effects.__setitem__), spec)
                    self.configured.append(self.effects)

        def original(bp, _):
            bp.set_attribute("lens_circle_multiplier", "3.0")
            bp.set_attribute("lens_circle_falloff", "3.0")
            bp.set_attribute("chromatic_aberration_intensity", "0.5")
            bp.set_attribute("lens_k", "-1.0")
            return bp

        stubs = {"carla": NS(), "leaderboard_codes.sensor_interface": NS(SensorInterface=NS),
                 "leaderboard_codes.timer": NS(GameTime=NS(restart=lambda: None))}
        with patch.dict(sys.modules, stubs), patch.object(module, "setup_sensor_attributes", original, create=True):
            restore = edge.install_settings({"camera_rig": "rdshq"})
            try:
                host = edge.create_alpamayo_pcla(Host, vehicle(), "route.xml", None)
            finally:
                restore()
            self.assertIs(module.setup_sensor_attributes, original)
            self.assertEqual(host.effects["lens_circle_multiplier"], "0.0")
            info = host.agent_instance.input_calibration
            self.assertEqual(info["camera_rig"]["projection"], "perspective_to_kannala_brandt")
            self.assertEqual(info["cameras"]["1"]["width"], 1920)
            restore = edge.install_settings({})
            try:
                standard = edge.create_alpamayo_pcla(Host, object(), "route.xml", None)
            finally:
                restore()
            self.assertEqual(standard.effects["lens_circle_multiplier"], "3.0")
            self.assertEqual(standard.agent_instance.sensors()[0]["width"], 960)

            restore = edge.install_settings({"camera_rig": "standard_no_circle"})
            try:
                no_circle = edge.create_alpamayo_pcla(Host, object(), "route.xml", None)
            finally:
                restore()
            self.assertIs(module.setup_sensor_attributes, original)
            self.assertEqual(len(no_circle.configured), 6)
            for actual, before in zip(no_circle.configured, standard.configured):
                self.assertEqual(actual, {**before, "lens_circle_multiplier": "0.0"})
            sensors = no_circle.agent_instance.sensors()
            for spec in sensors:
                self.assertTrue(spec.pop("_alpamayo_no_circle"))
            self.assertEqual(sensors, standard.agent_instance.sensors())
            info = no_circle.agent_instance.input_calibration
            self.assertEqual(info["camera_profile"], "standard_no_circle")
            self.assertEqual(info["camera_overrides"], {"lens_circle_multiplier": 0.})
            self.assertNotIn("camera_overrides", standard.agent_instance.input_calibration)

    def test_all_six_inverse_maps_round_trip_through_forward_lens(self):
        for key, lens in _CAMERAS.items():
            with self.subTest(key=key):
                mapped = _projection(lens)
                self.assertEqual(mapped.shape, (540, 960, 2))
                w, h = lens.source_width, lens.source_width * 9 // 16
                self.assertTrue((mapped >= 0.).all() and (mapped < [w-1, h-1]).all())
                # Independently forward-project source rays at the center, all
                # four corners, and an off-axis mid-field location.
                f = .5 * w / math.tan(math.radians(lens.source_fov / 2))
                for x, y in ((480, 270), (0, 0), (959, 0), (0, 539), (959, 539), (78, 231)):
                    ray = (mapped[y, x] - np.array([w/2, h/2])) / f
                    r = np.linalg.norm(ray)
                    angle = math.atan(r)
                    distorted = angle + sum(k * angle**(3 + 2*i) for i, k in enumerate(lens.kb))
                    px = np.asarray(lens.principal) + ray * (lens.focal * distorted / r)
                    np.testing.assert_allclose(px / 2, [x, y], atol=.001, rtol=0.)

    def test_invalid_input_shape_or_dtype_is_rejected(self):
        rig = RDSHQCameraRig(vehicle())
        for image in (np.zeros((540, 960), np.uint8), np.zeros((540, 960, 3), np.float32),
                      np.zeros((10, 10, 4), np.uint8)):
            with self.assertRaisesRegex(ValueError, "camera frame"):
                rig.project("6", image)

    @unittest.skipUnless(find_spec("cv2") and find_spec("PIL"), "Requires OpenCV and Pillow")
    def test_post_attack_projection_reaches_model_jpeg_without_changing_ingress(self):
        from PIL import Image

        actor = vehicle()
        rig = RDSHQCameraRig(actor)
        batch = {}
        for key, spec in zip(_CAMERAS, rig.sensors()):
            image = np.full((spec["height"], spec["width"], 4), [20, 40, 80, 255], np.uint8)
            batch[spec["id"]] = (37, image)
            self.assertTrue(np.all(rig.project(key, image) == [20, 40, 80]))
        raw = batch["CAM_FRONT"][1]
        sign = NS(visual_location=NS(x=14., y=3., z=1.7), route_location=NS(x=14., y=0., z=0.),
                  visual_extent_m=.45, approach_transform=actor.get_transform())
        projection = project_board(actor, rig.sensors()[0], sign, raw.shape, 1.4,
                                   board_geometry(sign, actor, 1.4))
        self.assertIsNotNone(projection)
        self.assertGreater(apply_board_bgra(raw, projection, background_rgb=(0, 0, 255)), 0)
        original = raw.copy()
        agent = edge.AlpamayoAgent({"camera_rig": "rdshq"}, NS(get_data=lambda: batch),
                                   NS(VehicleControl=NS), NS(get_frame=lambda: 37), .05,
                                   camera_rig=rig)
        self.addCleanup(agent.destroy)
        with patch.object(agent, "_navigation", return_value="Continue straight"):
            self.assertEqual(agent._step(actor).brake, 1.)
        jpeg = base64.b64decode(agent._history[-1][1]["1"])
        rgb = np.asarray(Image.open(BytesIO(jpeg)))
        self.assertEqual(rgb.shape, (540, 960, 3))
        blue_y, blue_x = np.where((rgb[:, :, 2] > 160) & (rgb[:, :, 0] < 80))
        self.assertGreater(len(blue_y), 100)
        self.assertGreater(blue_x.mean(), 480)
        np.testing.assert_array_equal(raw, original)


if __name__ == "__main__":
    unittest.main()
