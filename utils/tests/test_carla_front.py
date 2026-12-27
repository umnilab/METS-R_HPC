"""Offline integration tests using CARLA geometry, without a simulator server."""
import unittest
from unittest.mock import Mock

from models.control_APIs.control_cosim import ControlCosimMixin

try:
    import carla
except ImportError:
    carla = None
else:
    from utils import carla_util as bridge


class WireTests(unittest.TestCase):
    def test_mixed_segment_resolutions_and_legacy_record(self):
        client = ControlCosimMixin()
        client.send_receive_msg = Mock(return_value={"messageType": "teleportCoSimVeh", "status": "ok"})
        client.teleport_cosim_vehicle([1, 2, 3], 1, 2, 90, segment_id=[None, "B", None],
                                     pos_ref=["frontBumper", "frontBumper", None],
                                     segment_resolution=["routeProjection", "explicit", None])
        a, b, c = client.send_receive_msg.call_args.args[0]["data"]
        self.assertEqual(a["segmentResolution"], "routeProjection")
        self.assertEqual(a["pos_ref"], "frontBumper")
        self.assertNotIn("segmentId", a)
        self.assertEqual(b["segmentId"], "B")
        self.assertNotIn("segmentResolution", c)
        self.assertNotIn("pos_ref", c)
        for fields in (dict(segment_id="C"), dict(pose_only=True), dict(pos_ref="unknown")):
            with self.assertRaises(ValueError):
                client.teleport_cosim_vehicle(1, 1, 2, 90, segment_resolution="routeProjection", **fields)
        client.send_receive_msg.assert_called_once()

    def test_initialization(self):
        client = ControlCosimMixin()
        client.send_receive_msg = Mock(return_value={"messageType": "initializeCoSimVeh", "status": "ok"})
        client.initialize_cosim_vehicle(1, 1, 2, 90, "B", length=4.2, segment_id="A",
                                        connector_path_id=1, pos_ref="frontBumper")
        row = client.send_receive_msg.call_args.args[0]["data"][0]
        self.assertEqual(row["connectorPathId"], 1)
        self.assertEqual(row["pos_ref"], "frontBumper")
        self.assertEqual(row["vehicleLength"], 4.2)


@unittest.skipUnless(carla, "CARLA Python API is optional")
class FrontTests(unittest.TestCase):
    def setUp(self):
        self.actor = Mock()
        self.actor.bounding_box = carla.BoundingBox(
            carla.Location(.25, .125, .9), carla.Vector3D(2, 1, .75))
        self.actor.get_velocity.return_value = carla.Vector3D(3, 4, 0)
        self.actor.get_transform.return_value = carla.Transform(carla.Location(10, 20, 1))
        self.world = Mock()
        self.world.get_map.return_value.get_waypoint.return_value.transform.location.z = .5
        self.client = Mock()

    def test_actor_pose_initialization_and_projection_use_same_front(self):
        bridge.initialize_metsr_vehicle_from_carla(self.client, 42, self.actor, "B")
        bridge.teleport_metsr_vehicle_from_carla(self.client, 42, True, self.actor)
        initial = self.client.initialize_cosim_vehicle.call_args.kwargs
        request = self.client.teleport_cosim_vehicle.call_args.kwargs
        for key in ("x", "y", "z", "bearing", "speed", "pos_ref"):
            self.assertEqual(initial[key], request[key])
        self.assertEqual(initial["length"], 4)
        self.assertEqual((request["x"], request["y"], request["z"]), (12.25, -20.125, 1))
        self.assertEqual((request["speed"], request["bearing"]), (5, 90))
        self.assertEqual(request["segment_resolution"], "routeProjection")
        self.assertNotIn("segment_id", request)

    def test_full_rotation_round_trip(self):
        self.actor.bounding_box.rotation = carla.Rotation(yaw=12)
        geom = bridge.VehicleGeometry.from_actor(self.actor)
        for yaw in (0, 90, 180, 270, 315):
            front = carla.Location(5, 10, 7)
            rotation = carla.Rotation(pitch=8, yaw=yaw, roll=3)
            transform = bridge.carla_transform_from_front(front, rotation, geom)
            observed = bridge.carla_front_location(self.actor, transform)
            self.assertLess(observed.distance(front), 1e-5)

    def test_spawn_and_passive_mirror(self):
        self.world.try_spawn_actor.return_value = self.actor
        pose = dict(x=12.25, y=-20.125, bearing=90, vehicleLength=5)
        bridge.spawn_carla_vehicle(self.world, None, 42, True, pose, private_blueprint="test")
        self.addCleanup(bridge._BLUEPRINT_GEOMETRY.pop, "test")
        for _ in range(2):
            transform = self.actor.set_transform.call_args.args[0]
            self.assertLess(transform.location.distance(carla.Location(10, 20, 1)), 1e-5)
            bridge.update_carla_vehicle_from_metsr(self.world, self.actor, pose)

    def test_demo_guides_turns_once_per_route(self):
        tm = Mock()
        state = bridge.CarlaCosimState(active_vehicles={42: self.actor},
                                       routes={42: ["A", ":turn", "B"]})
        self.client.query_centerline.return_value = {"data": [
            dict(segmentId="B", centerline=[[1, 2, 0], [3, 2, 0]])]}
        for _ in range(2):
            bridge.guide_carla_autopilot(self.client, tm, state, {"A", "B"})
            state.routes[42] = [":turn", "B"]
        tm.set_path.assert_called_once()
        self.assertEqual(tm.set_path.call_args.args[1][0], carla.Location(2, -2, 0))
        self.client.query_centerline.assert_called_once()

    def test_native_release_retains_passive_actor_across_short_segments(self):
        state = bridge.CarlaCosimState(active_vehicles={42: self.actor}, id_spaces={42: True})
        self.client.teleport_cosim_vehicle.return_value = {"data": [
            dict(status="ok", controlMode="native", releasedFromCoSim=True)]}
        result = bridge._sync_active_carla_vehicle(
            self.client, self.world, None, state, 42, True, {"vehicleLength": 5}, [], [])
        self.assertEqual(result["STATUS"], "RELEASED_TO_METS_R")
        self.assertFalse(state.active_vehicles)
        self.assertFalse(state.id_spaces)
        self.actor.set_simulate_physics.assert_called_with(False)
        self.client.query_boundary_vehicle.return_value = {"data": []}
        for x in (13, 15, 18):
            self.client.query_vehicle.return_value = {"data": [
                dict(x=x, y=-20.125, bearing=90, onRoad=True, controlMode="native")]}
            bridge.sync_carla_boundary_vehicles(self.client, self.world, None, state)
            self.assertEqual(bool(state.boundary_vehicles), x < 18)
        self.actor.destroy.assert_called_once()
        self.client.teleport_cosim_vehicle.assert_called_once()

    def test_miss_preserves_ownership_without_guessing_from_carla(self):
        state = bridge.CarlaCosimState(active_vehicles={42: self.actor})
        self.client.teleport_cosim_vehicle.return_value = {"data": [
            dict(status="ok", segmentResolution="routeProjection", segmentRetained=True)]}
        result = bridge._sync_active_carla_vehicle(self.client, self.world, None, state, 42, True, {}, [], [])
        self.assertEqual(result["STATUS"], "UNMATCHED")
        self.world.get_map.assert_not_called()
        self.client.reach_dest.assert_not_called()
        self.assertIn(42, state.active_vehicles)

if __name__ == "__main__":
    unittest.main()
