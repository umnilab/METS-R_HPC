"""Observer integration must share only current, coordinate-compatible fleets."""
from copy import deepcopy
import threading
from types import SimpleNamespace
import unittest

from utils.dashboard.trial_metrics import TrialMetrics
from demo.scenic_dashboard.tests.test_scenic_fleet import FleetConsumer, SpatialClient
from demo.scenic_dashboard.tests import test_scenic_trial_results as trial_fixtures
from utils.visualization.client import VisualizationMixin


class FleetMapClient(SpatialClient, VisualizationMixin):
    """Real visualization fleet-query path backed by deterministic RPC fixtures."""
    def __init__(self):
        super().__init__()
        self.viz_stream_lock = threading.Lock()
        self._attack_vehicle_keys = set()
        self.index_queries = self.cosim_queries = 0
        self.state_queries = []
        self.rendered = []

    def query_on_road_vehicles(self, roadID=None):
        self.index_queries += 1
        return super().query_on_road_vehicles()

    def query_cosim_vehicle(self):
        self.cosim_queries += 1
        return super().query_cosim_vehicle()

    def query_vehicle(self, id, private_veh, transform_coords):
        # Formal metrics use one boolean per batch, while the visualization
        # client broadcasts that same boolean to a list before making its RPC.
        private = private_veh[0] if isinstance(private_veh, list) else private_veh
        self.state_queries.append((bool(private), transform_coords))
        response = super().query_vehicle(id, private, transform_coords)
        for record in response['data']:
            record['vehicleClass'] = 3 if private else 0
        return response

    def render(self, client_wait_timeout=5):
        records = self.query_visualization_vehicles(transform_coords=False, road_ids=[1, 2])
        self.rendered.append(deepcopy(records))
        return records

    def reset_counts(self):
        self.index_queries = self.cosim_queries = 0
        self.state_queries.clear()
        self.rendered.clear()


class ObserverRenderSharingTests(unittest.TestCase):
    def runtime(self, *, render_every=2, v2x=False):
        runtime = trial_fixtures.TrialResultsTests.runtime(None, visible=True)
        runtime.args.trial_metrics_every = 2
        runtime.args.render_every = render_every
        runtime.args.dashboard_every = runtime.args.camera_every = 1000
        runtime.args.v2x = dict(every_n_steps=2)
        client = FleetMapClient()
        runtime.simulation.metsr_client = client
        runtime.trial_metrics = TrialMetrics(10)
        runtime.trial_metrics.begin(client)
        client.reset_counts()
        runtime.v2x_collector = FleetConsumer() if v2x else None
        return runtime, client

    @staticmethod
    def step(runtime, client, speed):
        client.speeds = dict.fromkeys(client.speeds, speed)
        actor = SimpleNamespace(get_velocity=lambda: SimpleNamespace(x=speed, y=0., z=0.))
        runtime._ordinary_step(actor)

    def test_coincident_render_reuses_metrics_full_fleet_without_duplicate_rpcs(self):
        runtime, client = self.runtime()
        self.step(runtime, client, 2.)
        self.step(runtime, client, 4.)
        self.assertEqual(client.index_queries, 1)
        self.assertEqual(client.cosim_queries, 1)
        self.assertEqual(client.state_queries, [(True, False), (False, False)])
        self.assertEqual(len(client.rendered), 1)
        self.assertEqual({record['speed'] for record in client.rendered[0]}, {4.})
        self.assertEqual({record['x'] for record in client.rendered[0]}, {-93.})
        self.assertEqual(runtime.trial_metrics.summary()['network_speed_mean_mps'], 4.)
        self.assertNotIn('query_visualization_vehicles', vars(client))

    def test_render_between_metric_ticks_queries_current_fleet_without_stale_reuse(self):
        runtime, client = self.runtime(render_every=1)
        for speed in (2., 4., 6.):
            self.step(runtime, client, speed)
        # Step 2 shares the formal snapshot; steps 1 and 3 need native queries.
        self.assertEqual(client.index_queries, 3)
        self.assertEqual(client.cosim_queries, 3)
        self.assertEqual(len(client.state_queries), 6)
        self.assertEqual([{record['speed'] for record in frame} for frame in client.rendered],
                         [{2.}, {4.}, {6.}])
        self.assertEqual(runtime.trial_metrics.summary()['network_speed_mean_mps'], 4.)

    def test_v2x_projection_is_not_reused_as_geographic_render_coordinates(self):
        runtime, client = self.runtime(v2x=True)
        self.step(runtime, client, 2.)
        self.step(runtime, client, 4.)
        # The metric/V2X observation is projected; the map independently queries
        # geographic coordinates in that same step instead of plotting metres.
        self.assertEqual(client.index_queries, 2)
        self.assertEqual(client.cosim_queries, 2)
        self.assertEqual(client.state_queries,
                         [(True, True), (False, True), (True, False), (False, False)])
        self.assertTrue(runtime._trial_network_projected)
        self.assertEqual({record['x'] for record in client.rendered[0]}, {-93.})
        runtime.v2x_collector.sample(client, .2, 10, network_records=runtime._trial_network_records)
        self.assertEqual(client.index_queries, 2)  # V2X consumes the original observation.
        self.assertEqual({record['x'] for record in runtime.v2x_collector.samples[0][1]},
                         {10., 20., 30.})
        self.assertEqual({record['speed'] for record in runtime.v2x_collector.samples[0][1]}, {4.})


if __name__ == '__main__':
    unittest.main()
