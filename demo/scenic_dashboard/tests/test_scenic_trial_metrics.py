"""Strict full-network trial outcomes, coverage and population moments."""
import math
import unittest
from unittest.mock import Mock

from utils.dashboard.trial_metrics import TrialMetrics, query_network_snapshot


class Client:
    def __init__(self):
        self.arrivals = {1: [2, 3], 2: [4, 5]}
        self.fleet = dict(privateVehicleIds=[10], publicVehicleIds=[20])
        self.cosim = [dict(vehicleId=10, isPrivate=True), dict(vehicleId=30, isPrivate=True)]
        self.speeds = {(True, '10'): 0, (False, '20'): 10, (True, '30'): 20}
        self.calls = []
        self.corrupt_states = None
        self.corrupt_zones = None

    def query_zone(self, id=None):
        if id is None:
            return dict(zoneIds=list(self.arrivals))
        rows = [dict(zoneId=key, arrivedPrivateEV=self.arrivals[key][0],
                     arrivedPrivateGV=self.arrivals[key][1]) for key in id]
        return dict(data=self.corrupt_zones(rows) if self.corrupt_zones else rows)

    def query_on_road_vehicles(self):
        return self.fleet

    def query_cosim_vehicle(self):
        return dict(data=self.cosim)

    def query_vehicle(self, id, private_veh, transform_coords):
        self.calls.append((id, private_veh, transform_coords))
        rows = [dict(vehicleId=key, speed=self.speeds[(private_veh, str(key))]) for key in id]
        return dict(data=self.corrupt_states(rows) if self.corrupt_states else rows)


def snapshot(*speeds):
    return dict(vehicles={(True, str(index)): speed for index, speed in enumerate(speeds)},
                vehicle_count=len(speeds))


class SnapshotTests(unittest.TestCase):
    def test_onroad_cosim_union_deduplicates_and_preserves_ownership_namespaces(self):
        client = Client()
        client.fleet['privateVehicleIds'] = [10, 10]
        client.fleet['publicVehicleIds'] = [10, 20]
        client.speeds[(False, '10')] = 5
        sample = query_network_snapshot(client)
        self.assertEqual(sample['vehicles'], {(True, '10'): 0, (True, '30'): 20,
                                             (False, '10'): 5, (False, '20'): 10})
        self.assertEqual(sample['vehicle_count'], 4)
        self.assertEqual(len(client.calls), 2)
        self.assertEqual(client.calls[0], ([10, 30], True, False))

    def test_partial_duplicate_unexpected_invalid_or_wrong_owner_states_are_rejected(self):
        corruptions = [lambda rows: rows[:-1], lambda rows: rows + rows[:1],
            lambda rows: [dict(rows[0], vehicleId=999)] + rows[1:],
            lambda rows: [dict(rows[0], speed=float('nan'))] + rows[1:],
            lambda rows: [dict(rows[0], isPrivate=False)] + rows[1:]]
        for corrupt in corruptions:
            with self.subTest(corrupt=corrupt):
                client = Client()
                client.corrupt_states = corrupt
                with self.assertRaises(ValueError):
                    query_network_snapshot(client)

    def test_batches_full_fleet_and_empty_fleet_is_valid(self):
        client = Client()
        client.fleet = dict(privateVehicleIds=list(range(1001)), publicVehicleIds=[])
        client.cosim = []
        client.speeds = {(True, str(i)): 3 for i in range(1001)}
        self.assertEqual(query_network_snapshot(client)['vehicle_count'], 1001)
        self.assertEqual([len(call[0]) for call in client.calls], [1000, 1])
        client.fleet = dict(privateVehicleIds=[], publicVehicleIds=[])
        self.assertEqual(query_network_snapshot(client), dict(vehicles={}, vehicle_count=0))

    def test_failed_or_missing_fleet_index_does_not_become_an_empty_network(self):
        for response in ({}, {'status': 'error'}, {'privateVehicleIds': None},
                         {'privateVehicleIds': []}, {'publicVehicleIds': []}, {'data': [{}]},
                         {'data': [{'privateVehicleIds': []}]}):
            client = Client()
            client.fleet = response
            with self.subTest(response=response), self.assertRaises(ValueError):
                query_network_snapshot(client)

    def test_complete_wrapped_indexes_and_explicit_empty_data_are_supported(self):
        client = Client()
        client.fleet = {'messageType': 'onRoadVehicles', 'data': [dict(client.fleet)]}
        self.assertEqual(query_network_snapshot(client)['vehicle_count'], 3)
        client.fleet = {'messageType': 'onRoadVehicles', 'data': []}
        client.cosim = []
        self.assertEqual(query_network_snapshot(client), dict(vehicles={}, vehicle_count=0))


class TrialMetricsTests(unittest.TestCase):
    def start(self, fleet=None):
        client, metrics = Client(), TrialMetrics(10)
        metrics.begin(client, snapshot=snapshot() if fleet is None else fleet)
        return client, metrics

    def test_unobserved_fleet_is_unknown_not_zero_and_unstarted_counters_do_not_query(self):
        metrics, client = TrialMetrics(), Mock()
        self.assertIsNone(metrics.summary()['spawned_vehicles'])
        self.assertEqual(metrics.summary()['metrics_status'], 'unavailable')
        self.assertIsNone(metrics.finish_counters(client))
        client.query_zone.assert_not_called()
        metrics = TrialMetrics()
        metrics.begin(Client(), network_error='initial fleet missing')
        metrics.observe(1, 0, network_error='fleet still missing')
        self.assertIsNone(metrics.summary()['spawned_vehicles'])
        metrics.observe(2, 0, snapshot())
        self.assertEqual(metrics.summary()['spawned_vehicles'], 0)

    def test_weighted_population_statistics_and_integrals_have_known_values(self):
        client, metrics = self.start(snapshot(0, 10))
        metrics.observe(1, 2, snapshot(0, 10))
        metrics.observe(3, 8, snapshot(10))
        client.arrivals[2][1] += 4
        self.assertEqual(metrics.finish_counters(client), 4)
        row = metrics.summary()
        self.assertEqual(row['duration_s'], 3)
        self.assertEqual(row['total_vehicle_travel_time_s'], 4)
        self.assertEqual(row['congestion_score_s'], 1)
        self.assertEqual(row['network_delay_s'], 1)
        self.assertEqual(row['network_speed_mean_mps'], 7.5)
        self.assertEqual(row['network_speed_min_mps'], 0)
        self.assertEqual(row['network_speed_max_mps'], 10)
        self.assertAlmostEqual(row['network_speed_std_mps'], math.sqrt(18.75))
        self.assertEqual(row['ego_speed_mean_mps'], 6)
        self.assertAlmostEqual(row['ego_speed_std_mps'], math.sqrt(8))
        self.assertEqual(row['spawned_vehicles'], 2)
        self.assertEqual(row['initial_vehicle_count'], 2)
        self.assertEqual(row['metrics_status'], 'complete')
        self.assertEqual(row['metrics_version'], 'network_speed_loss_v1')

    def test_network_cadence_is_independent_and_final_tail_does_not_repeat_ego_sample(self):
        client, metrics = self.start(snapshot(0))
        metrics.observe(.05, 2)
        metrics.observe(.1, 4, snapshot(0))
        metrics.observe(.15, 6)
        self.assertIsNone(metrics.summary()['total_vehicle_travel_time_s'])
        metrics.observe(.15, None, snapshot(10, 10))
        metrics.finish_counters(client)
        row = metrics.summary()
        self.assertAlmostEqual(row['total_vehicle_travel_time_s'], .2)
        self.assertAlmostEqual(row['congestion_score_s'], .1)
        self.assertAlmostEqual(row['ego_speed_mean_mps'], 4)
        self.assertAlmostEqual(row['metrics_coverage']['ego_valid_duration_s'], .15)
        self.assertNotIn('ego_speed', row['metrics_errors'])

    def test_missing_interval_is_never_bridged_and_keeps_only_partial_integrals(self):
        client, metrics = self.start(snapshot(0))
        metrics.observe(1, 1, snapshot(0))
        metrics.observe(2, 2, network_error='incomplete fleet')
        metrics.observe(3, 3, snapshot(0))
        metrics.finish_counters(client)
        row = metrics.summary()
        self.assertIsNone(row['total_vehicle_travel_time_s'])
        self.assertIsNone(row['congestion_score_s'])
        self.assertEqual(row['partial_total_vehicle_travel_time_s'], 2)
        self.assertEqual(row['partial_congestion_score_s'], 2)
        self.assertEqual(row['metrics_coverage']['network_missing_duration_s'], 1)
        self.assertEqual(row['metrics_status'], 'partial')

    def test_zero_and_short_runs_and_empty_network(self):
        client, metrics = self.start()
        metrics.finish_counters(client)
        empty = metrics.summary()
        self.assertEqual(empty['total_vehicle_travel_time_s'], 0)
        self.assertIsNone(empty['network_speed_mean_mps'])
        self.assertIsNone(empty['ego_speed_mean_mps'])
        client, metrics = self.start()
        metrics.observe(.01, 0, snapshot())
        metrics.finish_counters(client)
        row = metrics.summary()
        self.assertEqual(row['congestion_score_s'], 0)
        self.assertEqual(row['total_vehicle_travel_time_s'], 0)
        self.assertEqual(row['ego_speed_mean_mps'], 0)
        self.assertIsNone(row['network_speed_std_mps'])
        self.assertEqual(row['metrics_status'], 'complete')

    def test_counter_reset_is_detected_per_zone_and_class_even_if_total_increases(self):
        client, metrics = self.start()
        client.arrivals[1][0] -= 1
        client.arrivals[2][1] += 100
        self.assertIsNone(metrics.finish_counters(client))
        self.assertIn('reset', metrics.summary()['metrics_errors']['arrivals'][0])

    def test_missing_initial_or_endpoint_counters_do_not_invent_arrivals(self):
        for initial in (True, False):
            client, metrics = Client(), TrialMetrics()
            if initial:
                client.corrupt_zones = lambda rows: rows[:-1]
            metrics.begin(client, snapshot=snapshot())
            client.corrupt_zones = None if initial else lambda rows: [dict(zoneId=row['zoneId']) for row in rows]
            metrics.finish_counters(client)
            self.assertIsNone(metrics.summary()['arrived_vehicles'])
            self.assertEqual(metrics.summary()['metrics_status'], 'partial')

    def test_observed_unique_includes_initial_fleet_and_reentry_only_once(self):
        client, metrics = self.start(snapshot(0, 0))
        metrics.observe(1, 0, snapshot())
        metrics.observe(2, 0, snapshot(0, 0, 0))
        metrics.finish_counters(client)
        self.assertEqual(metrics.summary()['spawned_vehicles'], 3)
        self.assertIn('not exact spawn events', metrics.summary()['spawned_scope'])
        self.assertEqual(metrics.summary()['initial_vehicle_count'], 2)

    def test_failed_initial_fleet_keeps_observed_count_but_marks_partial(self):
        client, metrics = Client(), TrialMetrics()
        metrics.begin(client, network_error='initial query unavailable')
        metrics.observe(1, 0, snapshot(0))
        metrics.finish_counters(client)
        row = metrics.summary()
        self.assertEqual(row['spawned_vehicles'], 1)
        self.assertIsNone(row['initial_vehicle_count'])
        self.assertEqual(row['metrics_status'], 'partial')
        self.assertFalse(row['metrics_coverage']['initial_fleet_observed'])

    def test_invalid_ego_speed_has_coverage_gap_and_invalid_time_is_rejected(self):
        client, metrics = self.start()
        metrics.observe(1, None, snapshot())
        self.assertEqual(metrics.summary()['metrics_coverage']['ego_missing_duration_s'], 1)
        with self.assertRaises(ValueError):
            metrics.observe(.5, 0, snapshot())
        with self.assertRaises(ValueError):
            TrialMetrics(0)


if __name__ == '__main__':
    unittest.main()
