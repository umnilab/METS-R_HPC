"""Same-step map rendering must preserve namespaces, coordinates and errors."""
from copy import deepcopy
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from utils.dashboard.render import render_with_records
from utils.visualization.client import VisualizationMixin
from utils.visualization.protocol import _viz_chunk, _viz_group_vehicle_records


class Client(VisualizationMixin):
    def __init__(self):
        self.viz_stream_lock = threading.Lock()
        self._attack_vehicle_keys = {(True, "1"), (False, "1"), (False, "gone"), (True, "pending")}
        self.records = [
            dict(vehicleId=1, isPrivate=True, vehicleClass=3, x=-87., y=40., speed=3.),
            dict(vehicleId=1, isPrivate=False, vehicleClass=1, x=-86., y=41., speed=5.),
            dict(vehicleId=2, isPrivate=False, vehicleClass=2, x=-85., y=42., speed=7.),
            dict(vehicleId=3, isPrivate=False, vehicleClass=0, x=-84., y=43., speed=9.),
            dict(vehicleId=4, isPrivate=True, x=None, y=44., speed=11.),
        ]
        self.queries = 0
        self.query_options = dict(transform_coords=False, road_ids=[10, 20])
        self.render_calls = 0
        self.render_error = None
        self.on_render = None

    def query_on_road_vehicles(self, roadID=None):
        self.queries += 1
        return dict(privateVehicleIds=[1, 4], publicVehicleIds=[1, 2, 3])

    def query_cosim_vehicle(self):
        self.queries += 1
        return dict(data=[])

    def query_vehicle(self, id, private_veh, transform_coords):
        self.queries += 1
        private = private_veh[0]
        return dict(data=[dict(record) for record in self.records
                          if record["vehicleId"] in id and record["isPrivate"] is private])

    def render(self, client_wait_timeout=5):
        self.render_calls += 1
        self.timeout = client_wait_timeout
        records = getattr(self, self.query_name)(**self.query_options)
        if self.on_render:
            self.on_render()
        if self.render_error:
            raise self.render_error
        return records

    query_name = "query_visualization_vehicles"


class ScenicClient(Client):
    _query_viz_stream_vehicle_records = VisualizationMixin.query_visualization_vehicles
    query_name = "_query_viz_stream_vehicle_records"


class SharedRenderTests(unittest.TestCase):
    def test_shared_observation_matches_native_wire_and_attack_markers(self):
        for kind in (Client, ScenicClient):
            with self.subTest(kind=kind):
                direct, shared = kind(), kind()
                expected = direct.render()
                source = deepcopy(shared.records)
                actual = render_with_records(shared, network_records=source, transform_coords=False)
                self.assertEqual(shared.queries, 0)
                self.assertEqual(shared.timeout, 0.)
                self.assertEqual(shared._attack_vehicle_keys, direct._attack_vehicle_keys)
                self.assertEqual(source, shared.records)  # Shared metrics data was not mutated.
                self.assertEqual(_viz_chunk(actual, 10, 100000, 0, 0, 2, 1),
                                 _viz_chunk(expected, 10, 100000, 0, 0, 2, 1))
                groups = _viz_group_vehicle_records(actual)
                self.assertEqual([row['vehicleId'] for row in groups['ev_private']], [1])
                self.assertEqual([row['vehicleId'] for row in groups['ev_attack']], [1])
                self.assertEqual([row['vehicleId'] for row in groups['bus']], [2])
                self.assertEqual([row['vehicleId'] for row in groups['vehicle']], [3])
                self.assertNotIn(shared.query_name, vars(shared))
                # A later render must query again rather than retaining a stale fleet.
                shared.render()
                self.assertGreater(shared.queries, 0)

    def test_empty_is_authoritative_and_none_uses_native_query(self):
        client = Client()
        self.assertEqual(render_with_records(client, network_records=[]), [])
        self.assertEqual(client.queries, 0)
        self.assertEqual(client._attack_vehicle_keys, {(True, '1'), (True, 'pending')})
        self.assertTrue(render_with_records(client, network_records=None))
        self.assertGreater(client.queries, 0)

    def test_coordinate_and_selection_mismatches_retain_native_query(self):
        for options in (dict(transform_coords=True), dict(include_private=False),
                        dict(include_public=False), dict(vehicle_ids=[1], private_veh=True),
                        dict(private_vehicle_ids=[1]), dict(public_vehicle_ids=[1])):
            with self.subTest(options=options):
                client = Client()
                client.query_options.update(options)
                render_with_records(client, network_records=client.records, transform_coords=False)
                self.assertGreater(client.queries, 0)

    def test_unsupported_query_api_retains_native_implementation(self):
        client = Client()
        original = Mock(return_value=['native'])
        client.query_visualization_vehicles = original  # Unknown *args/**kwargs contract.
        self.assertEqual(render_with_records(client, network_records=[]), ['native'])
        original.assert_called_once()
        self.assertIs(client.query_visualization_vehicles, original)

    def test_restore_after_error_and_no_retry_for_internal_type_error(self):
        for error in (RuntimeError('delivery failed'), TypeError('encoder failure')):
            with self.subTest(error=error):
                client = Client()
                original = client.query_visualization_vehicles
                client.query_visualization_vehicles = original  # Preserve an existing override.
                client.render_error = error
                with self.assertRaises(type(error)):
                    render_with_records(client, network_records=client.records)
                self.assertEqual(client.render_calls, 1)
                self.assertIs(client.query_visualization_vehicles, original)

    def test_subsequent_hook_owner_is_not_overwritten(self):
        client = Client()
        later = Mock()
        client.on_render = lambda: setattr(client, 'query_visualization_vehicles', later)
        render_with_records(client, network_records=[])
        self.assertIs(client.query_visualization_vehicles, later)

    def test_other_thread_uses_native_queries_during_render(self):
        client = Client()
        def other_thread():
            worker = threading.Thread(target=client.query_visualization_vehicles)
            worker.start()
            worker.join()
        client.on_render = other_thread
        self.assertEqual(render_with_records(client, network_records=[]), [])
        self.assertGreater(client.queries, 0)

    def test_invalid_shared_records_fail_without_query_or_partial_frame(self):
        valid = dict(vehicleId=1, isPrivate=True, x=1., y=1.)
        for records in ([dict(vehicleId=1)], [valid, valid], [dict(status='error')], {}):
            with self.subTest(records=records):
                client = Client()
                with self.assertRaises(ValueError):
                    render_with_records(client, network_records=records)
                self.assertEqual(client.queries, 0)
                self.assertNotIn(client.query_name, vars(client))

    def test_legacy_render_without_timeout_and_client_without_hooks(self):
        client = SimpleNamespace(render=lambda: 'legacy')
        self.assertEqual(render_with_records(client, network_records=[]), 'legacy')


if __name__ == '__main__':
    unittest.main()
