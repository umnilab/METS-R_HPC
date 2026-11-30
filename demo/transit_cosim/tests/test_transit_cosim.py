"""Display ownership, queue counts, cleanup, and synchronized clock contracts."""
import copy
import importlib.util
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy  # Keep the C extension imported outside patch.dict(sys.modules).

from utils.transit_cosim import TransitMirror, ScenicTransitDriver


class Vector:
    def __init__(self, x=0, y=0, z=0):
        self.x, self.y, self.z = x, y, z


class Rotation:
    def __init__(self, yaw=0, pitch=0, roll=0):
        self.yaw, self.pitch, self.roll = yaw, pitch, roll


class Transform:
    def __init__(self, location=None, rotation=None):
        self.location = location or Vector()
        self.rotation = rotation or Rotation()


CARLA = types.SimpleNamespace(Location=Vector, Vector3D=Vector, Transform=Transform,
                              Rotation=Rotation, LaneType=types.SimpleNamespace(Sidewalk=1),
                              AttachmentType=types.SimpleNamespace(Rigid=0))


class Actor:
    def __init__(self, transform=None):
        self.transform = transform or Transform()
        self.autopilot = None
        self.physics = True
        self.destroyed = 0
        self.transforms = []
        self.bounding_box = types.SimpleNamespace(location=Vector(0, 0, 1.5), extent=Vector(5, 1.3, 1.5))

    def set_transform(self, transform): self.transform = transform; self.transforms.append(transform)
    def get_transform(self): return self.transform
    def set_autopilot(self, enabled): self.autopilot = enabled
    def set_simulate_physics(self, enabled): self.physics = enabled
    def set_target_velocity(self, velocity): self.velocity = velocity
    def destroy(self): self.destroyed += 1; return True


class Blueprint:
    def __init__(self, name): self.id = name
    def has_attribute(self, key): return False
    def set_attribute(self, *args): pass


class Sensor(Actor):
    id = 100
    is_alive = True
    def listen(self, callback): self.callback = callback


class World:
    def __init__(self):
        self.settings = types.SimpleNamespace(synchronous_mode=False, fixed_delta_seconds=None,
                                              no_rendering_mode=True)
        self.spawned, self.cameras, self.ticks = [], [], 0
        self.sidewalk = True
        self.spectator = Actor()

    def get_settings(self): return copy.copy(self.settings)
    def get_spectator(self): return self.spectator
    def apply_settings(self, settings): self.settings = copy.copy(settings)
    def get_blueprint_library(self): return self
    def find(self, name): return Blueprint(name)
    def get_snapshot(self): return types.SimpleNamespace(frame=self.ticks)
    def spawn_actor(self, blueprint, transform, **kwargs):
        actor = Sensor(transform)
        actor.id = 100 + len(self.spawned)
        actor.parent = kwargs.get("attach_to")
        self.spawned.append(actor)
        return actor
    def filter(self, pattern):
        return [Blueprint("vehicle.mitsubishi.fusorosa" if pattern == "vehicle.*" else "walker.pedestrian.001")]
    def get_map(self): return self
    def get_waypoint(self, location, **kwargs):
        return types.SimpleNamespace(transform=Transform(location)) if self.sidewalk else None
    def try_spawn_actor(self, blueprint, transform):
        actor = Actor(transform); self.spawned.append(actor); return actor
    def tick(self, timeout): self.ticks += 1


class Client:
    def __init__(self):
        self.current_tick = 0
        self.ids = [7, 9]
        self.poses = [{"vehicleId": i, "x": i * 10, "y": 20, "onRoad": True} for i in self.ids]
        self.queries = []
        self.tick_batches = []

    def query_bus(self): return {"busIds": self.ids}
    def query_vehicle(self, **kwargs): self.queries.append(kwargs); return {"data": self.poses}
    def tick(self, n, **kwargs):
        self.tick_batches.append(n)
        self.current_tick += n


class Helpers:
    @staticmethod
    def spawn_carla_vehicle(world, tm, identifier, private, pose, **kwargs):
        if kwargs["autopilot"] or kwargs["ignore_lights_percentage"] is not None:
            raise AssertionError("Display actor attempted to use traffic manager")
        actor = Actor(Transform(Vector(pose["x"], -pose["y"], 0)))
        world.spawned.append(actor)
        return actor

    @staticmethod
    def update_carla_vehicle_from_metsr(world, actor, pose):
        actor.set_transform(Transform(Vector(pose["x"], -pose["y"], 0)))

    @staticmethod
    def destroy_carla_actor(actor, **kwargs):
        return actor.destroy() if actor else False

    @staticmethod
    def metsr_to_carla_location(world, x, y, **kwargs): return Vector(x, -y)

    @staticmethod
    def set_custom_camera(world, **kwargs):
        world.cameras.append(kwargs)
        transform = Transform(Vector(kwargs["x"], kwargs["y"], kwargs["z"]),
                              Rotation(kwargs["yaw"], kwargs["pitch"]))
        world.get_spectator().set_transform(transform)
        return transform


class TransitMirrorTests(unittest.TestCase):
    def setUp(self):
        self.client, self.world = Client(), World()
        self.mirror = TransitMirror(self.client, self.world, carla_module=CARLA,
                                    helpers=Helpers, waiting_passengers=True,
                                    max_passengers_per_stop=3, max_passengers=4)
        self.addCleanup(self.mirror.close)

    def test_metsr_is_only_authority_and_stale_buses_retire(self):
        self.mirror.advance_one()
        self.assertEqual((self.client.current_tick, self.world.ticks), (1, 1))
        self.assertTrue(self.client.queries[0]["transform_coords"])
        self.assertFalse(self.client.queries[0]["private_veh"])
        self.assertTrue(all(not a.physics and a.autopilot is False for a in self.mirror.actors.values()))
        actor = self.mirror.actors[7]
        self.client.poses[0]["onRoad"] = False
        self.mirror.advance_one()
        self.assertNotIn(7, self.mirror.actors)
        self.assertEqual(actor.destroyed, 1)

    def test_selection_without_rgb_camera_keeps_spectator_anchored_and_rejects_unknown_bus(self):
        self.mirror.refresh_buses()
        self.mirror.select_vehicle(7)
        previous = self.world.cameras[-1]
        self.mirror.select_vehicle(9)
        self.assertEqual(previous, self.world.cameras[-1])
        self.assertEqual(len(self.world.spectator.transforms), 1)
        self.assertEqual(self.mirror.selected_vehicle, 9)
        with self.assertRaises(ValueError): self.mirror.select_vehicle(100)
        self.assertEqual(self.client.current_tick, 0)
        self.mirror.select_vehicle(None)
        self.assertIsNone(self.mirror.selected_vehicle)

    def test_passenger_count_caps_relocation_and_retirement(self):
        stops = [{"id": "a", "x": 5, "y": 6, "waiting": 8},
                 {"id": "b", "x": 10, "y": 12, "waiting": 3}]
        self.mirror.on_snapshot({"stops": stops})
        self.assertEqual(len(self.mirror.passengers), 4)
        self.assertTrue(all(not a.physics for a in self.mirror.passengers.values()))
        original = list(self.mirror.passengers.values())
        stops[0]["waiting"] = 1
        stops[1]["waiting"] = 0
        stops[0]["x"] = 15
        self.mirror.on_snapshot({"stops": stops})
        self.assertEqual(len(self.mirror.passengers), 1)
        self.assertEqual(self.mirror.passengers[("a", 0)].get_transform().location.x, 15)
        self.assertEqual(sum(a.destroyed for a in original), 3)

    def test_no_sidewalk_skips_visual_people(self):
        self.world.sidewalk = False
        self.mirror.on_snapshot({"stops": [{"id": "a", "x": 5, "y": 6, "waiting": 1}]})
        self.assertFalse(self.mirror.passengers)
        self.assertIn("no CARLA sidewalk", self.mirror.state()["warnings"][0])

    def test_crowd_uses_bus_passengers_not_taxi_queue(self):
        self.mirror.on_snapshot({"stops": [{"id": "a", "x": 5, "y": 6,
                                             "waiting": 15, "bus_waiting": 2}]})
        self.assertEqual(len(self.mirror.passengers), 2)

    def test_failed_pose_query_does_not_remove_a_valid_fleet(self):
        self.mirror.refresh_buses()
        self.client.query_vehicle = lambda **kwargs: {"status": "error", "message": "unavailable"}
        with self.assertRaises(RuntimeError): self.mirror.refresh_buses()
        self.assertEqual(sorted(self.mirror.actors), [7, 9])

    def test_close_restores_world_and_only_destroys_owned_actors(self):
        self.mirror.refresh_buses()
        actors = list(self.mirror.actors.values())
        self.mirror.close(); self.mirror.close()
        self.assertFalse(self.world.settings.synchronous_mode)
        self.assertIsNone(self.world.settings.fixed_delta_seconds)
        self.assertTrue(all(a.destroyed == 1 for a in actors))

    def test_disconnected_carla_does_not_block_other_cleanup(self):
        self.mirror.refresh_buses()
        self.world.apply_settings = lambda settings: (_ for _ in ()).throw(RuntimeError("disconnected"))
        self.mirror.close()
        self.assertFalse(self.mirror.actors)
        self.assertIn("could not be restored", self.mirror.warnings[-1])


def fake_scenic_modules():
    """Exercise the actual worker/permit protocol with a minimal Scenic lifecycle."""
    scenic = types.ModuleType("scenic")
    simulator_module = types.ModuleType("scenic.core.simulators")
    scene = types.SimpleNamespace(params={"town": "Town12", "queue_spacing": 0.9})
    scenic.scenarioFromFile = lambda path: types.SimpleNamespace(generate=lambda **kw: (scene, 1))
    scenic.setDebuggingOptions = lambda **kw: None

    class Simulation:
        def __init__(self, scene, **kwargs):
            try:
                self.setup()
                while True: self.step()
            finally: self.destroy()
        def setup(self): pass
        def destroy(self): pass

    class Simulator:
        def simulate(self, scene, **kwargs): return self.createSimulation(scene, **kwargs)
        def destroy(self): pass

    simulator_module.Simulator, simulator_module.Simulation = Simulator, Simulation
    return {"scenic": scenic, "scenic.core.simulators": simulator_module}


class ScenicDriverTests(unittest.TestCase):
    def test_steps_only_on_request_and_closes_worker(self):
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers)
        with patch.dict("sys.modules", fake_scenic_modules()):
            driver = ScenicTransitDriver(mirror, "unused.scenic")
            try:
                self.assertEqual(client.current_tick, 0)
                driver.advance_ticks(3)
                self.assertEqual((client.current_tick, world.ticks), (3, 1))
                self.assertEqual(driver.state()["scenic_ticks"], 3)
            finally: driver.close()
        self.assertFalse(driver._thread.is_alive())
        self.assertFalse(world.settings.synchronous_mode)

    def test_five_second_batches_render_once_and_keep_partial_steps_exact(self):
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers)
        with patch.dict("sys.modules", fake_scenic_modules()):
            driver = ScenicTransitDriver(mirror, "unused.scenic")
            try:
                driver.advance_ticks(100)
                self.assertEqual(client.tick_batches, [50, 50])
                self.assertEqual((client.current_tick, world.ticks, len(client.queries)), (100, 2, 2))
                driver.advance_ticks(23)
                driver.advance_ticks(1)
                self.assertEqual(client.tick_batches, [50, 50, 23, 1])
                self.assertEqual((client.current_tick, world.ticks), (124, 4))
                self.assertEqual(driver.state()["scenic_ticks"], 124)
                self.assertEqual(driver.state()["refresh_interval_seconds"], 5)
                self.assertEqual(world.settings.fixed_delta_seconds, 0.1)
            finally:
                driver.close()

    def test_worker_error_propagates_without_an_extra_tick(self):
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers)
        client.tick = lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("server stopped"))
        with patch.dict("sys.modules", fake_scenic_modules()):
            driver = ScenicTransitDriver(mirror, "unused.scenic")
            try:
                with self.assertRaisesRegex(RuntimeError, "server stopped"): driver.advance_ticks(50)
            finally: driver.close()
        self.assertEqual(world.ticks, 0)


@unittest.skipUnless(importlib.util.find_spec("scenic"), "optional Scenic package is not installed")
class ScenicRuntimeTests(unittest.TestCase):
    def test_real_scenic_compiler_and_clock_with_fake_simulators(self):
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers)
        scenario = Path(__file__).resolve().parents[1] / "town12.scenic"
        driver = ScenicTransitDriver(mirror, scenario)
        try:
            driver.advance_ticks(4)
            self.assertEqual((client.current_tick, world.ticks), (4, 1))
            self.assertEqual(driver.state()["scenic_ticks"], 4)
            driver.advance_ticks(100)
            self.assertEqual(client.tick_batches, [4, 50, 50])
            self.assertEqual((client.current_tick, world.ticks), (104, 3))
            self.assertEqual(driver.state()["scenic_ticks"], 104)
        finally:
            driver.close()
        self.assertFalse(driver._thread.is_alive())
        self.assertFalse(world.settings.synchronous_mode)


class LaunchPathTests(unittest.TestCase):
    def test_container_network_path_is_relative_to_input_mount(self):
        from demo.transit_cosim.__main__ import ROOT, mounted_network_path
        config = types.SimpleNamespace(thin_run_data_source=ROOT / "data")
        self.assertEqual(mounted_network_path(ROOT / "data/CARLA/Town12/facility/road/Town12.net.xml", config),
                         "data/CARLA/Town12/facility/road/Town12.net.xml")
        with self.assertRaisesRegex(ValueError, "inside the configured"):
            mounted_network_path(ROOT / "outside.net.xml", config)


class CameraPreviewTests(unittest.TestCase):
    def test_shared_camera_frames_are_cached_and_reads_never_tick(self):
        from utils.cosim_support import CarlaSensorPanel
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers)
        self.addCleanup(mirror.close)
        mirror.enable_camera()
        self.assertIsInstance(mirror.sensor_panel, CarlaSensorPanel)
        panel = mirror.sensor_panel
        self.assertFalse(panel.vehicle_camera_enabled)
        self.assertFalse(panel.lidar_enabled)
        camera = panel.spawn_overhead_camera(x=100, y=4500, z=300)
        self.assertTrue(mirror.camera_preview()["available"])
        self.assertNotIn("image", mirror.camera_preview())
        frame = types.SimpleNamespace(raw_data=bytes([1, 2, 3, 255] * 4),
                                      width=2, height=2, frame=12, timestamp=1.2)
        camera.callback(frame)
        with patch("utils.dashboard.preview.encode_preview", return_value=b"jpeg") as encode:
            first = mirror.camera_preview()
            self.assertEqual(first["frame"], 12)
            self.assertEqual(first["image"], "data:image/jpeg;base64,anBlZw==")
            self.assertEqual(mirror.camera_preview()["image"], first["image"])
            self.assertNotIn("image", mirror.camera_preview("12"))
            encode.assert_called_once()
        self.assertEqual((client.current_tick, world.ticks), (0, 0))
        mirror.close()
        mirror.close()
        self.assertEqual(camera.destroyed, 1)
        self.assertFalse(mirror.camera_preview()["available"])
        self.assertNotIn("image", mirror.camera_preview())

    def test_camera_tracks_selected_bus_and_returns_to_route_overview(self):
        client, world = Client(), World()
        helpers = types.SimpleNamespace(**{name: getattr(Helpers, name) for name in
            ("spawn_carla_vehicle", "update_carla_vehicle_from_metsr", "destroy_carla_actor")})
        def set_camera(world, **pose):
            return Helpers.set_custom_camera(world, **pose)
        helpers.set_custom_camera = set_camera
        helpers.metsr_to_carla_location = lambda world, x, y: Vector(x, -y, 3)
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=helpers)
        self.addCleanup(mirror.close)
        mirror.enable_camera()
        mirror.on_snapshot({"stops": [{"x": 0, "y": -4500}, {"x": 800, "y": -4900}]})
        camera = mirror.sensor_panel.camera_actor
        self.assertEqual((camera.transform.location.x, camera.transform.location.y), (400, 4700))
        mirror.refresh_buses()
        mirror.select_vehicle(7)
        self.assertEqual(camera.transform.location.x, mirror.actors[7].transform.location.x)
        mirror.select_vehicle(None)
        self.assertEqual(camera.transform.location.x, 400)
        self.assertEqual(len([actor for actor in world.spawned
                              if isinstance(actor, Sensor) and not actor.destroyed]), 1)
        self.assertEqual((client.current_tick, world.ticks), (0, 0))

    def test_following_batched_bus_poses_and_switching_views_never_moves_streaming_spectator(self):
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers)
        self.addCleanup(mirror.close)
        mirror.enable_camera()
        snapshot = {"stops": [{"x": 0, "y": 0}, {"x": 200, "y": 0}]}
        mirror.on_snapshot(snapshot)
        anchor = world.spectator.get_transform()
        mirror.refresh_buses()
        mirror.select_vehicle(7)
        camera = mirror.sensor_panel.camera_actor
        for x in (120, 180):
            client.poses[0]["x"] = x
            mirror.advance_ticks(50)
            mirror.on_snapshot(snapshot)
            self.assertEqual(camera.get_transform().location.x, x)
        mirror.select_vehicle(9)
        self.assertEqual(camera.get_transform().location.x, 90)
        mirror.select_vehicle(None)
        self.assertEqual(camera.get_transform().location.x, 100)
        self.assertIs(world.spectator.get_transform(), anchor)
        self.assertEqual(len(world.spectator.transforms), 1)
        self.assertEqual((client.current_tick, world.ticks), (100, 2))
        self.assertEqual(len([a for a in world.spawned if isinstance(a, Sensor) and not a.destroyed]), 1)

    def test_six_bus_views_are_cached_and_late_callbacks_change_the_cursor(self):
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers, camera_mode="fixed")
        self.addCleanup(mirror.close)
        mirror.enable_camera()
        mirror.refresh_buses()
        mirror.select_vehicle(7)
        rig = mirror.bus_cameras
        sensors = list(rig.sensors.values())
        self.assertEqual(len(sensors), 6)
        self.assertTrue(all(sensor.parent is mirror.actors[7] for sensor in sensors))
        image = types.SimpleNamespace(raw_data=bytes([1, 2, 3, 255] * 4),
                                      width=2, height=2, frame=12, timestamp=1.2)
        with patch("utils.dashboard.preview.encode_preview", return_value=b"jpeg") as encode:
            sensors[0].callback(image)
            first = mirror.camera_preview()
            self.assertEqual(first["bus_cameras"]["vehicle_id"], 7)
            self.assertEqual(len(first["bus_cameras"]["views"]), 6)
            self.assertIn("image", first["bus_cameras"]["views"][0])
            cached = mirror.camera_preview(first["cursor"])
            self.assertTrue(all("image" not in view for view in cached["bus_cameras"]["views"]))
            for sensor in sensors[1:]:
                sensor.callback(image)
            complete = mirror.camera_preview(first["cursor"])
            self.assertNotEqual(complete["cursor"], first["cursor"])
            self.assertTrue(all("image" in view for view in complete["bus_cameras"]["views"]))
            mirror.camera_preview()
            self.assertEqual(encode.call_count, 6)
        # Selection, preview reads, and callbacks do not advance either clock.
        self.assertEqual((client.current_tick, world.ticks), (0, 0))
        mirror.select_vehicle(9)
        self.assertTrue(all(sensor.destroyed == 1 for sensor in sensors))
        sensors[0].callback(image)  # Delayed frame from the retired bus.
        preview = mirror.camera_preview()
        self.assertEqual(preview["bus_cameras"]["vehicle_id"], 9)
        self.assertTrue(all("image" not in view for view in preview["bus_cameras"]["views"]))
        mirror.select_vehicle(None)
        self.assertEqual(mirror.camera_preview()["bus_cameras"]["views"], [])
        self.assertFalse(rig.sensors)

    def test_bus_cameras_retire_before_their_parent_and_respawn_on_return(self):
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers)
        self.addCleanup(mirror.close)
        mirror.enable_camera()
        mirror.refresh_buses()
        mirror.select_vehicle(7)
        sensors = list(mirror.bus_cameras.sensors.values())
        actor = mirror.actors[7]
        destroy = actor.destroy
        def destroy_parent():
            self.assertTrue(all(sensor.destroyed == 1 for sensor in sensors))
            return destroy()
        actor.destroy = destroy_parent
        client.poses[0]["onRoad"] = False
        mirror.advance_ticks(50)
        self.assertFalse(mirror.bus_cameras.sensors)
        self.assertEqual(mirror.camera_preview()["bus_cameras"]["views"], [])
        client.poses[0]["onRoad"] = True
        mirror.advance_ticks(50)
        new_sensors = list(mirror.bus_cameras.sensors.values())
        self.assertEqual(len(new_sensors), 6)
        mirror.close()
        self.assertTrue(all(sensor.destroyed == 1 for sensor in new_sensors))
        self.assertEqual((client.current_tick, world.ticks), (100, 2))

    def test_fixed_camera_ignores_selection_and_bus_movement_until_plan_changes(self):
        client, world = Client(), World()
        mirror = TransitMirror(client, world, carla_module=CARLA, helpers=Helpers, camera_mode="fixed")
        self.addCleanup(mirror.close)
        mirror.enable_camera()
        snapshot = {"stops": [{"x": 0, "y": 0}, {"x": 200, "y": 0}]}
        mirror.on_snapshot(snapshot)
        camera = mirror.sensor_panel.camera_actor
        original = camera.get_transform()
        mirror.refresh_buses()
        mirror.select_vehicle(7)
        client.poses[0]["x"] = 180
        mirror.advance_ticks(50)
        mirror.on_snapshot(snapshot)
        mirror.select_vehicle(None)
        self.assertIs(camera.get_transform(), original)
        self.assertEqual(len(camera.transforms), 1)
        self.assertEqual(len(world.spectator.transforms), 1)
        self.assertEqual(mirror.state()["camera_mode"], "fixed")
        self.assertEqual((client.current_tick, world.ticks), (50, 1))
        mirror.on_snapshot({"stops": [{"x": 400, "y": 0}]})
        self.assertEqual(camera.get_transform().location.x, 400)
        self.assertEqual(world.spectator.get_transform().location.x, 400)

    def test_invalid_camera_mode_is_rejected_before_changing_world_settings(self):
        world = World()
        with self.assertRaisesRegex(ValueError, "Camera mode"):
            TransitMirror(Client(), world, carla_module=CARLA, helpers=Helpers, camera_mode="unknown")
        self.assertFalse(world.settings.synchronous_mode)


if __name__ == "__main__":
    unittest.main()
