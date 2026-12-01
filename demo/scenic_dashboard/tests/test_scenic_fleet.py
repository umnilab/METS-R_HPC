"""Same-step sharing must reduce RPCs without stale or partial fleet data."""
from copy import deepcopy
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from utils.dashboard.fleet import query_network_records
from utils.dashboard.trial_metrics import (
    TrialMetrics, query_network_snapshot, snapshot_from_records,
)
from demo.scenic_dashboard.tests import test_scenic_trial_results as result_fixtures
from demo.scenic_dashboard.tests.test_scenic_metrics import Client
from demo.scenic_dashboard.tests.test_scenic_v2x_live import Bridge
from utils.dashboard.v2x import V2XCollector


class SpatialClient(Client):
    def query_vehicle(self, id, private_veh, transform_coords):
        response = super().query_vehicle(id, private_veh, transform_coords)
        for record in response['data']:
            record.update(vehicleId=int(record['vehicleId']),
                          x=float(record['vehicleId']) if transform_coords else -93.,
                          y=20. if transform_coords else 45., bearing=90.)
        return response


class FleetConsumer:
    """Use the collector's optional observation contract with a real query path."""
    def __init__(self):
        self.samples = []

    def sample(self, client, time_s, ego_vehicle_id, *, network_records=None):
        records = (query_network_records(client, transform_coords=True)
                   if network_records is None else network_records)
        self.samples.append((time_s, deepcopy(records)))


class FleetSharingTests(unittest.TestCase):
    def runtime(self, *, visible=False, metrics_every=2, v2x_every=2):
        runtime = result_fixtures.TrialResultsTests.runtime(None, visible=visible)
        runtime.simulation.metsr_client = Mock(wraps=SpatialClient())
        runtime.simulation.objects = [SimpleNamespace()]
        runtime.trial_metrics = TrialMetrics(10)
        runtime.trial_metrics.begin(runtime.simulation.metsr_client)
        runtime.simulation.metsr_client.reset_mock()
        runtime.args.dashboard_every = metrics_every
        runtime.args.v2x = dict(every_n_steps=v2x_every)
        runtime._ensure_controller = Mock()
        runtime._record_video = Mock()
        runtime._ego = lambda: (None, SimpleNamespace(
            get_velocity=lambda: SimpleNamespace(x=2., y=0., z=0.)))
        runtime.v2x_collector = FleetConsumer()
        runtime._metrics_every = 10
        runtime._last_progress_time = 0.
        runtime.progress = Mock()
        return runtime

    def step(self, runtime, speed):
        source = runtime.simulation.metsr_client._mock_wraps
        source.speeds = dict.fromkeys(source.speeds, speed)
        runtime.after_step()

    def test_coincident_consumers_query_once_and_keep_current_speeds_with_panels_closed(self):
        for visible in (False, True):
            with self.subTest(visible=visible):
                runtime = self.runtime(visible=visible)
                for speed in (2, 4, 6, 8):
                    self.step(runtime, speed)
                client = runtime.simulation.metsr_client
                self.assertEqual(client.query_on_road_vehicles.call_count, 2)
                self.assertEqual(client.query_cosim_vehicle.call_count, 2)
                self.assertEqual(client.query_vehicle.call_count, 4)  # Two namespaces per observation.
                self.assertTrue(all(call.kwargs['transform_coords'] for call in client.query_vehicle.call_args_list))
                self.assertEqual([time for time, _ in runtime.v2x_collector.samples], [.2, .4])
                self.assertEqual([{row['speed'] for row in rows}
                                  for _, rows in runtime.v2x_collector.samples], [{4}, {8}])
                self.assertEqual(runtime.trial_metrics.summary()['network_speed_mean_mps'], 6)
                self.assertAlmostEqual(runtime.trial_metrics.summary()['total_vehicle_travel_time_s'], 1.2)

    def test_noncoincident_cadences_do_not_query_more_or_reuse_an_earlier_step(self):
        runtime = self.runtime(metrics_every=3, v2x_every=2)
        for speed in range(1, 7):
            self.step(runtime, speed)
        client = runtime.simulation.metsr_client
        self.assertEqual(client.query_on_road_vehicles.call_count, 4)  # Steps 2, 3, 4, 6.
        self.assertEqual([round(time, 6) for time, _ in runtime.v2x_collector.samples], [.2, .4, .6])
        self.assertEqual([{row['speed'] for row in rows}
                          for _, rows in runtime.v2x_collector.samples], [{2}, {4}, {6}])
        # Step 3 is metrics-only; all V2X responses remain projected metres.
        self.assertEqual([call.kwargs['transform_coords'] for call in client.query_vehicle.call_args_list],
                         [True, True, False, False, True, True, True, True])
        self.assertEqual(runtime.trial_metrics.summary()['network_speed_mean_mps'], 4.5)

    def test_actor_handoffs_and_new_ids_are_observed_again_on_next_step(self):
        runtime = self.runtime(metrics_every=1, v2x_every=1)
        self.step(runtime, 1)
        source = runtime.simulation.metsr_client._mock_wraps
        # The same private ID moves into co-simulation while public ID 10
        # enters independently; namespace and full-network coverage survive.
        source.fleet = dict(privateVehicleIds=[], publicVehicleIds=[10, 20])
        source.cosim = [dict(vehicleId=10, isPrivate=True)]
        source.speeds[(False, '10')] = 5
        self.step(runtime, 5)
        latest = snapshot_from_records(runtime.v2x_collector.samples[-1][1])
        self.assertEqual(latest['vehicles'], {(True, '10'): 5, (False, '10'): 5, (False, '20'): 5})
        self.assertEqual(runtime.trial_metrics.summary()['spawned_vehicles'], 4)

    def test_failed_shared_observation_never_falls_back_to_an_old_success(self):
        runtime = self.runtime(metrics_every=1, v2x_every=1)
        self.step(runtime, 1)
        runtime.simulation.metsr_client._mock_wraps.omit_vehicle = True
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            self.step(runtime, 2)
        self.assertIsNone(runtime._trial_network_records)
        self.assertIsNone(runtime._trial_network_snapshot)
        self.assertEqual(len(runtime.v2x_collector.samples), 1)
        self.assertIsNone(runtime.trial_metrics.summary()['congestion_score_s'])
        self.assertAlmostEqual(runtime.trial_metrics.summary()['metrics_coverage']['network_missing_duration_s'], .1)

    def test_metric_speed_validation_does_not_discard_complete_radio_positions(self):
        runtime = self.runtime(metrics_every=1, v2x_every=1)
        self.step(runtime, float('nan'))
        self.assertEqual(runtime.simulation.metsr_client.query_on_road_vehicles.call_count, 1)
        self.assertEqual(len(runtime.v2x_collector.samples[0][1]), 3)
        self.assertIsNotNone(runtime._trial_network_error)
        self.assertIsNone(runtime.trial_metrics.summary()['network_speed_mean_mps'])

    def test_final_partial_interval_refreshes_after_the_last_shared_step(self):
        runtime = self.runtime()
        for speed in (2, 4, 6):
            self.step(runtime, speed)
        runtime._finalize_trial_metrics()
        self.assertEqual(runtime.simulation.metsr_client.query_on_road_vehicles.call_count, 2)
        self.assertIsNone(runtime._trial_network_records)
        self.assertAlmostEqual(runtime.trial_metrics.summary()['network_speed_mean_mps'], 14 / 3)
        # Pre-actor finalization remains idempotent and cannot query a reset fleet.
        runtime.simulation.metsr_client.query_on_road_vehicles.side_effect = AssertionError('after teardown')
        runtime._finalize_trial_metrics()

    def test_projected_full_records_and_speed_only_snapshot_have_identical_coverage(self):
        client = SpatialClient()
        records = query_network_records(client, transform_coords=True)
        self.assertEqual(snapshot_from_records(records), query_network_snapshot(client))
        self.assertEqual({(row['isPrivate'], str(row['vehicleId'])) for row in records},
                         {(True, '10'), (True, '30'), (False, '20')})
        self.assertEqual([row['x'] for row in records], [10., 30., 20.])

    def test_empty_shared_fleet_is_a_valid_observation_without_second_query(self):
        runtime = self.runtime(metrics_every=1, v2x_every=1)
        source = runtime.simulation.metsr_client._mock_wraps
        source.fleet = dict(privateVehicleIds=[], publicVehicleIds=[])
        source.cosim = []
        self.step(runtime, 0)
        self.assertEqual(runtime.simulation.metsr_client.query_on_road_vehicles.call_count, 1)
        self.assertEqual(runtime.v2x_collector.samples, [(.1, [])])
        self.assertEqual(runtime.trial_metrics.summary()['total_vehicle_travel_time_s'], 0)

    def test_real_collector_shared_records_match_queried_payloads_and_empty_skips_query(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        collectors, bridges = [], []
        for number in range(2):
            bridge = Bridge('abstract')
            collector = V2XCollector(dict(backend='abstract', host='unused', port=1,
                connect_timeout_s=1, request_timeout_s=1, max_vehicles=80, max_messages=16,
                traffic_mode='ego_neighbors', neighbor_count=8, radius_m=300, continuous=True), client=bridge)
            self.addCleanup(collector.close)
            collector.start_run(Path(directory.name) / f'{number}.jsonl', SimpleNamespace(
                run_number=1, round_number=1, phase='scenario', seed=33))
            collectors.append(collector)
            bridges.append(bridge)
        client = SpatialClient()
        records = query_network_records(client, transform_coords=True)
        collectors[0].sample(client, .1, 10)
        with patch('utils.dashboard.v2x.query_network_vehicles',
                   side_effect=AssertionError('duplicate query')):
            collectors[1].sample(client, .1, 10, network_records=records)
            self.assertEqual(bridges[0].calls, bridges[1].calls)
            collectors[1].sample(client, .2, 10, network_records=[])
        self.assertEqual(bridges[1].calls[-1]['vehicles'], [])
        self.assertEqual(bridges[1].calls[-1]['bsm_messages'], [])
        for collector in collectors:
            collector.close()


if __name__ == '__main__':
    unittest.main()
