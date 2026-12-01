"""Full-fleet batching retains coverage and ambiguous ownership protection."""
from copy import deepcopy
from types import SimpleNamespace
import unittest

from models.query_APIs.query_vehicles import QueryVehiclesMixin
from utils.dashboard.fleet import query_network_records
from utils.dashboard.trial_metrics import snapshot_from_records


class Client(QueryVehiclesMixin):
    """Exercise the native per-ID flag encoder rather than a fake query method."""

    def __init__(self, private=(10, 30), public=(20,)):
        self.private, self.public = list(private), list(public)
        self.calls = []
        self.corrupt = None
        self.reverse = False

    def query_on_road_vehicles(self):
        return dict(privateVehicleIds=self.private, publicVehicleIds=self.public)

    def query_cosim_vehicle(self):
        return dict(data=[])

    def send_receive_msg(self, message, **kwargs):
        self.calls.append(deepcopy(message))
        records = [dict(vehicleId=row["vehicleId"], speed=3 if row["isPrivate"] else 7,
                        x=1 if row["transformCoordinates"] else -93., y=45.)
                   for row in message["data"]]
        if self.reverse:
            records.reverse()
        if self.corrupt:
            records = self.corrupt(records)
        return dict(messageType="vehicle", data=records)


class FleetBatchingTests(unittest.TestCase):
    def test_known_native_client_packs_namespaces_and_preserves_projection(self):
        client = Client()
        client.reverse = True
        records = query_network_records(client, transform_coords=True)
        self.assertEqual(len(client.calls), 1)
        self.assertEqual(client.calls[0]["data"], [
            dict(vehicleId=10, isPrivate=True, transformCoordinates=True),
            dict(vehicleId=30, isPrivate=True, transformCoordinates=True),
            dict(vehicleId=20, isPrivate=False, transformCoordinates=True),
        ])
        self.assertEqual([(row["isPrivate"], row["vehicleId"]) for row in records],
                         [(True, 10), (True, 30), (False, 20)])
        self.assertEqual(snapshot_from_records(records)["vehicles"],
                         {(True, "10"): 3, (True, "30"): 3, (False, "20"): 7})

    def test_same_numeric_id_in_two_namespaces_never_shares_request(self):
        client = Client(private=(10, 30), public=(10, 20))
        records = query_network_records(client, transform_coords=False)
        self.assertEqual(len(client.calls), 2)
        for message in client.calls:
            ids = [str(row["vehicleId"]) for row in message["data"]]
            self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(snapshot_from_records(records)["vehicles"],
                         {(True, "10"): 3, (True, "30"): 3, (False, "10"): 7, (False, "20"): 7})

    def test_large_batches_respect_limit_across_namespace_boundary(self):
        client = Client(private=range(600), public=range(600, 1201))
        records = query_network_records(client, transform_coords=False)
        self.assertEqual([len(message["data"]) for message in client.calls], [1000, 201])
        self.assertEqual(len(records), 1201)
        client = Client(private=(), public=())
        self.assertEqual(query_network_records(client, transform_coords=False), [])
        self.assertEqual(client.calls, [])

    def test_unknown_scalar_adapter_and_explicit_native_opt_out_keep_old_batches(self):
        for adapter in (False, True):
            native = Client()
            if adapter:
                def scalar_query(**kwargs):
                    self.assertIs(type(kwargs["private_veh"]), bool)
                    return native.query_vehicle(**kwargs)
                client = SimpleNamespace(query_vehicle=scalar_query,
                    query_on_road_vehicles=native.query_on_road_vehicles,
                    query_cosim_vehicle=native.query_cosim_vehicle)
            else:
                client = native
                client.supports_mixed_vehicle_queries = False
            self.assertEqual(len(query_network_records(client, transform_coords=False)), 3)
            self.assertEqual(len(native.calls), 2)

    def test_invalid_mixed_response_is_rejected_without_retry_or_partial_results(self):
        for corrupt in (
            lambda rows: rows[:-1],
            lambda rows: rows + rows[:1],
            lambda rows: [dict(rows[0], vehicleId=999)] + rows[1:],
            lambda rows: [dict(rows[0], isPrivate=False)] + rows[1:],
            lambda rows: [dict(rows[0], isPrivate=1)] + rows[1:],
        ):
            client = Client()
            client.corrupt = corrupt
            with self.subTest(corrupt=corrupt), self.assertRaises(ValueError):
                query_network_records(client, transform_coords=False)
            self.assertEqual(len(client.calls), 1)


if __name__ == "__main__":
    unittest.main()
