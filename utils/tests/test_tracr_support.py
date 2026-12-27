"""TRACR dashboard state shared with METS-R and the radio bridge, without either."""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from utils import cosim_support


class DashboardRenderingTests(unittest.TestCase):
    def test_ego_edges_and_peer_counts(self):
        records = [{"vid": 1, "receiver_id": 2}, {"vid": "2", "receiver_id": 1},
                   {"vid": 3, "receiver_id": 5, "_tracr_ego_heard": True},
                   {"vid": 4, "receiver_id": 4}]
        hub, nodes, edges, count = cosim_support._bsm_graph(records, 1)
        self.assertEqual(count, 3)
        self.assertEqual([(node["key"], node["count"]) for node in nodes],
                         [("4", 2), ("3", 1), ("2", 2)])
        self.assertEqual([(e["source"], e["target"], e["role"]) for e in edges],
                         [(hub, "2", "outbound"), ("2", hub, "inbound"), ("3", hub, "inbound")])

    def test_only_edges_between_visible_peers_are_drawn(self):
        records = [{"vid": i, "receiver_id": i + 1} for i in range(20)]
        _, nodes, edges, count = cosim_support._bsm_graph(records, None)
        self.assertEqual((len(nodes), len(edges), count), (12, 11, 21))
        self.assertEqual({node["key"] for node in nodes}, {str(i) for i in range(9, 21)})

    def test_external_page_embeds_styles_from_the_dashboard_directory(self):
        css = cosim_support.TRACRDashboard._external_css()
        self.assertIn(".tracr-wrap", css)
        self.assertIn("@media (max-width: 900px)", css)


class RoadGraphTests(unittest.TestCase):
    def test_failed_road_query_is_reported_and_tried_again(self):
        metsr = Mock()
        metsr.query_road.side_effect = TimeoutError()  # An error without a message.
        runtime = SimpleNamespace(metsr=metsr)
        self.assertEqual(cosim_support._query_tracr_road_graph(runtime)["error"], "TimeoutError")
        metsr.query_road.side_effect = lambda id=None: (
            {"roadIds": ["a", "b"]} if id is None else
            {"data": [{"segmentId": "a", "downstreamIds": ["b"]}, {"segmentId": "b"}]})
        graph = cosim_support._query_tracr_road_graph(runtime)
        self.assertEqual((graph["error"], graph["downstream"]["a"]), ("", ["b"]))
        metsr.query_road.reset_mock()
        self.assertIs(cosim_support._query_tracr_road_graph(runtime), graph)
        metsr.query_road.assert_not_called()


class SharedVehicleIdTests(unittest.TestCase):
    """METS-R numbers private and public vehicles separately."""

    records = [(5, True, {"onRoad": True, "state": 8, "speed": 1.0}),
               (5, False, {"onRoad": True, "state": 1, "speed": 2.0})]

    def test_each_vehicle_has_its_own_projection_actor(self):
        spawned = []

        def spawn(world, traffic_manager, veh_id, private_veh, vehicle_state, actor_store=None, **options):
            actor = Mock(is_alive=True)
            spawned.append(actor)
            if actor_store is not None:
                actor_store[veh_id] = actor
            return actor

        state = SimpleNamespace(active_vehicles={}, display_vehicles={})
        runtime = SimpleNamespace(world=Mock(), carla_state=state, traffic_manager=Mock())
        deps = {"spawn_carla_vehicle": spawn, "destroy_carla_actor": Mock(),
                "destroy_tracked_carla_vehicle": Mock()}
        moved = []
        with patch.multiple(
                cosim_support,
                _query_tracr_focus_vehicle=Mock(return_value=(5, {"segmentId": "a"}, "")),
                _expand_tracr_road_context=Mock(return_value=(["a"], "")),
                _query_tracr_road_vehicle_ids=Mock(return_value=([5], [5], "")),
                _query_tracr_vehicle_records=Mock(
                    side_effect=lambda runtime, ids, private: ([self.records[not private]], "")),
                _stabilize_projection_vehicle=Mock(
                    side_effect=lambda runtime, deps, key, actor, record:
                    moved.append((actor, record["speed"])) or True)):
            for _ in range(2):
                info = cosim_support._sync_tracr_road_context_vehicles(runtime, deps)
        self.assertEqual(len(spawned), 2)
        self.assertEqual(len(state.display_vehicles), 2)
        self.assertEqual((info["updated"], info["destroyed"]), (2, 0))
        self.assertEqual(moved, [(spawned[0], 1.0), (spawned[1], 2.0)] * 2)

    def test_radio_bridge_keeps_the_private_vehicle(self):
        client = Mock()
        client.sync_tick.return_value = {}
        build_mobility = Mock(return_value=[])
        stream = cosim_support.TRACRSimu5GBSMStream(
            client, build_mobility, lambda records, **options: [{} for _ in records])
        other = (6, True, {"onRoad": True, "state": 8, "speed": 3.0})
        stream.process_bsm(SimpleNamespace(
            _tracr_last_vehicle_records=[*self.records, other], v2x_vehicle_ids=[5, 6],
            metsr=Mock(current_tick=1)))
        client.sync_tick.assert_called_once()
        vehicles, = build_mobility.call_args.args
        self.assertEqual([record["speed"] for record in vehicles], [1.0, 3.0])
        self.assertEqual(build_mobility.call_args.kwargs["private_veh"], [True, True])


if __name__ == "__main__":
    unittest.main()
