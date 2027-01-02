"""CARLA co-simulation bookkeeping, without the CARLA package or a simulator."""
import importlib
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch


class CarlaCosimTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # The demo's client needs websockets, which these tests do not use.
        missing = {"carla": ModuleType("carla"), "clients.METSRClient": Mock()}
        with patch.dict(sys.modules, missing):
            cls.cosim = importlib.import_module("utils.carla_util")
            cls.demo = importlib.import_module("demo.cosim_example")

    def setUp(self):
        output = patch("builtins.print")
        self.print = output.start()
        self.addCleanup(output.stop)

    def printed(self):
        return "\n".join(str(call.args[0]) for call in self.print.call_args_list)

    def test_private_and_public_vehicles_with_one_id_keep_their_own_actors(self):
        vehicles = [{"vehicleId": 5, "isPrivate": True}, {"vehicleId": 5, "isPrivate": False}]
        client = Mock()
        client.query_cosim_vehicle.return_value = {"data": vehicles}
        client.query_vehicle.return_value = {"data": [{"state": 1}, {"state": 1}]}
        client.query_vehicle_route.return_value = {"data": [
            dict(vehicles[0], segmentIds=["a"]), dict(vehicles[1], segmentIds=["b"])]}
        spawned = {}

        def spawn(world, traffic_manager, veh_id, private_veh, vehicle_state, actor_store=None, **options):
            actor = spawned[private_veh] = Mock()
            if actor_store is not None:
                actor_store[veh_id] = actor
            return actor

        state = self.cosim.CarlaCosimState()

        def step():
            self.cosim.step_carla_metsr_cosim(
                client, Mock(), Mock(), state, release_ready_queue=False)

        retained = {"status": "ok", "segmentResolution": "routeProjection", "segmentRetained": True}
        with patch.object(self.cosim, "sync_carla_boundary_vehicles", return_value={}), \
                patch.object(self.cosim, "spawn_carla_vehicle", side_effect=spawn), \
                patch.object(self.cosim, "carla_front_location"), \
                patch.object(self.cosim, "teleport_metsr_vehicle_from_carla",
                             return_value={"data": [retained]}) as teleport:
            step()
            self.assertEqual(set(spawned), {True, False})
            keys = {actor: key for key, actor in state.active_vehicles.items()}
            private_key, public_key = keys[spawned[True]], keys[spawned[False]]
            self.assertEqual((state.routes[private_key], state.routes[public_key]), (["a"], ["b"]))
            step()  # Each vehicle now mirrors the pose of its own actor.
        self.assertEqual([call.args[1:] for call in teleport.call_args_list],
                         [(5, True, spawned[True]), (5, False, spawned[False])])
        self.cosim.destroy_tracked_carla_vehicle(state, private_key)
        self.assertEqual(list(state.active_vehicles.values()), [spawned[False]])

    def test_roads_refused_by_metsr_are_reported(self):
        client = Mock()
        client.set_cosim_road.side_effect = lambda road: {"data": [
            {"roadId": road, "status": "ok"} if road == "a" else
            {"roadId": road, "status": "error", "message": "road has vehicles"}]}
        refused = self.cosim.configure_metsr_cosim_roads(client, ["a", "b"])
        self.assertEqual([record["roadId"] for record in refused], ["b"])
        self.assertIn("road has vehicles", self.printed())

    def test_only_successful_claims_trigger_a_vehicle_check_once(self):
        from metsr.models.control_APIs.control_cosim import ControlCosimMixin

        client = ControlCosimMixin()
        reply = {"messageType": "setCoSimRoad", "status": "partial",
                 "data": [{"roadId": "A", "status": "error"}, {"roadId": "B", "status": "error"}]}
        client.send_receive_msg = Mock(return_value=reply)
        client.query_cosim_vehicle = Mock(return_value={"data": [
            dict(vehicleId=5, isPrivate=True), dict(vehicleId=5, isPrivate=False, segmentId="cont/B/C")]})
        state = self.cosim.CarlaCosimState(active_vehicles={5: Mock()}, id_spaces={5: True})
        self.assertEqual(self.cosim._road_takeovers(client, state), set())
        client.set_cosim_road(["A", "B"])
        self.assertEqual(self.cosim._road_takeovers(client, state), set())
        client.query_cosim_vehicle.assert_not_called()
        reply["data"][1]["status"] = "ok"
        client.set_cosim_road(["A", "B"])
        self.assertEqual(self.cosim._road_takeovers(client, state), {(5, False)})
        self.assertEqual(self.cosim._road_takeovers(client, state), set())
        client.query_cosim_vehicle.assert_called_once()

    def test_only_retryable_queue_entries_are_sent_again(self):
        client = Mock()
        client.query_cosim_entering_vehicle_queue.return_value = {"tick": 20, "data": [
            {"segmentId": "a", "queue": [
                {"vehicleId": 1, "isPrivate": True, "departureTick": 10},
                {"vehicleId": 2, "isPrivate": True, "departureTick": 10},
                {"vehicleId": 3, "isPrivate": True, "departureTick": 10}]}]}
        outcome = {
            1: {"status": "ok"},
            2: {"status": "error", "errorCode": "ENTRY_BLOCKED", "retryable": True},
            3: {"status": "error", "errorCode": "NO_DEPARTURE_LANE", "retryable": False},
        }
        sent = []

        def enter(requests):
            sent.append([request["vehicleId"] for request in requests])
            return {"data": [outcome[request["vehicleId"]] for request in requests]}

        client.enter_road_from_queue.side_effect = enter
        refused = set()
        for _ in range(2):
            self.cosim.release_ready_cosim_vehicles_from_queue(client, verbose=True, refused=refused)
        self.assertEqual(sent, [[1, 2, 3], [1, 2]])
        self.assertIn("Released 1 of 3 ready", self.printed())

    def test_carla_is_released_from_synchronous_mode(self):
        client, traffic_manager = Mock(), Mock()
        world = client.get_world.return_value
        self.cosim.release_carla(client, traffic_manager)
        traffic_manager.set_synchronous_mode.assert_called_once_with(False)
        settings = world.apply_settings.call_args.args[0]
        self.assertIs(settings.synchronous_mode, False)
        self.assertIsNone(settings.fixed_delta_seconds)

    def test_failed_setup_still_releases_carla_and_metsr(self):
        carla_client, traffic_manager = Mock(), Mock()
        metsr = Mock(viz_server=None, timeout=30)
        metsr.start_offline_viz.side_effect = OSError("port in use")
        with patch.object(self.demo, "open_metsr_client", return_value=metsr), \
                patch.object(self.demo, "release_carla") as release, \
                self.assertRaisesRegex(OSError, "port in use"):
            self.demo.run_cosimulation(SimpleNamespace(), carla_client, traffic_manager)
        release.assert_called_once_with(carla_client, traffic_manager)
        metsr.terminate.assert_called_once_with()

    def test_trajectory_server_leaves_port_8000_to_the_traffic_manager(self):
        run_config = Path(__file__).resolve().parents[2] / "configs/metsr_config/run_cosim_CARLAT5.json"
        self.assertEqual(self.demo.get_arguments(["-r", str(run_config)]).viz_port, 8001)

    def test_replacement_route_leaves_out_connectors(self):
        client = Mock()
        client.query_route_between_roads.return_value = {"data": [
            {"status": "ok", "segmentIds": ["a", ":a_b", "b", ":b_c", "c"]}]}
        client.update_vehicle_route.return_value = {"status": "ok", "data": [{"status": "ok"}]}
        graph = {"a": ["b"], "b": ["c"], "c": []}
        with patch.object(self.demo, "choose_destination_road", return_value="c"):
            self.assertTrue(self.demo.reroute_vehicle(
                client, 1, True, "a", list(graph), graph, {}, {}, min_hops=1))
        self.assertEqual(client.update_vehicle_route.call_args.kwargs["route"], ["a", "b", "c"])


if __name__ == "__main__":
    unittest.main()
