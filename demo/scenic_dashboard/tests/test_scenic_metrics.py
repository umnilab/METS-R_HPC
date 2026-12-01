"""Network chart measurements must never silently use a partial/local fleet."""
import csv
import math
from pathlib import Path
import tempfile
import unittest

from utils.dashboard.metrics import NetworkMetricsSampler


class Client:
    def __init__(self):
        self.arrivals = {1: [2, 3], 2: [1, 4]}
        self.fleet = {"privateVehicleIds": [10], "publicVehicleIds": [20]}
        self.cosim = [{"vehicleId": 10, "isPrivate": True},
                      {"vehicleId": 30, "isPrivate": True}]
        self.speeds = {(True, "10"): 0, (False, "20"): 10, (True, "30"): 20}
        self.omit_vehicle = False
        self.omit_counter = False
        self.omit_zone = False

    def query_zone(self, id=None):
        if id is None:
            return {"zoneIds": list(self.arrivals)}
        records = [{"zoneId": key, "arrivedPrivateEV": self.arrivals[key][0],
                    "arrivedPrivateGV": self.arrivals[key][1]} for key in id]
        if self.omit_counter:
            records[0].pop("arrivedPrivateEV")
        if self.omit_zone:
            records.pop()
        return {"data": records}

    def query_on_road_vehicles(self):
        return self.fleet

    def query_cosim_vehicle(self):
        return {"data": self.cosim}

    def query_vehicle(self, id, private_veh, transform_coords):
        records = [{"vehicleId": value, "speed": self.speeds[(private_veh, str(value))]}
                   for value in id]
        return {"data": records[:-1] if self.omit_vehicle else records}


class NetworkMetricsTest(unittest.TestCase):
    def test_all_zones_and_full_fleet_including_cosim_are_measured_once(self):
        client = Client()
        metrics = NetworkMetricsSampler()
        first = metrics.sample(client, 0)
        self.assertEqual(first["arrived_vehicles"], 0)
        self.assertEqual(first["departed_vehicles"], 0)
        self.assertEqual(first["vehicle_count"], 3)
        self.assertEqual(first["mean_speed_mps"], 10)
        client.arrivals[2][1] += 4
        client.speeds[(True, "30")] = 5
        second = metrics.sample(client, 1)
        self.assertEqual(second["arrived_vehicles"], 4)
        self.assertAlmostEqual(second["smoothed_speed_mps"], 10 + (1 - math.exp(-.2)) * (5 - 10))
        self.assertEqual(metrics.snapshot()["errors"], {})

    def test_missing_vehicle_causes_gap_without_partial_or_carla_fallback(self):
        client = Client()
        metrics = NetworkMetricsSampler()
        metrics.sample(client, 0)
        client.omit_vehicle = True
        sample = metrics.sample(client, 1)
        self.assertIsNone(sample["mean_speed_mps"])
        self.assertIsNone(sample["smoothed_speed_mps"])
        self.assertIsNone(sample["vehicle_count"])
        self.assertIsNone(sample["departed_vehicles"])
        self.assertIn("Incomplete", metrics.snapshot()["errors"]["speed"])
        self.assertEqual(sample["arrived_vehicles"], 0)

    def test_missing_counter_or_zone_does_not_fabricate_arrivals(self):
        for missing in ("omit_counter", "omit_zone"):
            with self.subTest(missing=missing):
                client = Client()
                metrics = NetworkMetricsSampler()
                metrics.sample(client, 0)
                setattr(client, missing, True)
                self.assertIsNone(metrics.sample(client, 1)["arrived_vehicles"])
                self.assertIn("arrivals", metrics.snapshot()["errors"])

    def test_server_counter_reset_is_reported_instead_of_negative_arrivals(self):
        client = Client()
        metrics = NetworkMetricsSampler()
        metrics.sample(client, 0)
        client.arrivals[1][0] = 0
        self.assertIsNone(metrics.sample(client, 1)["arrived_vehicles"])
        self.assertIn("reset", metrics.snapshot()["errors"]["arrivals"])
        client.arrivals[1][0] = 100
        self.assertIsNone(metrics.sample(client, 2)["arrived_vehicles"])

    def test_missing_trial_start_counter_cannot_be_replaced_by_a_late_baseline(self):
        client = Client()
        metrics = NetworkMetricsSampler()
        client.omit_counter = True
        self.assertIsNone(metrics.sample(client, 0)["arrived_vehicles"])
        client.omit_counter = False
        client.arrivals[1][0] += 3
        self.assertIsNone(metrics.sample(client, 1)["arrived_vehicles"])
        self.assertIn("Trial-start", metrics.snapshot()["errors"]["arrivals"])

    def test_successful_empty_network_has_undefined_speed(self):
        client = Client()
        client.fleet = {"privateVehicleIds": [], "publicVehicleIds": []}
        client.cosim = []
        metrics = NetworkMetricsSampler()
        sample = metrics.sample(client, 0)
        self.assertEqual(sample["vehicle_count"], 0)
        self.assertIsNone(sample["smoothed_speed_mps"])
        self.assertEqual(metrics.snapshot()["errors"], {})

    def test_observed_departures_exclude_baseline_public_ids_and_ownership_handoffs(self):
        client = Client()
        metrics = NetworkMetricsSampler()
        metrics.sample(client, 0)
        client.fleet["privateVehicleIds"] = []  # ID 10 remains in native co-sim.
        client.fleet["publicVehicleIds"].append(40)
        client.speeds[(False, "40")] = 5
        self.assertEqual(metrics.sample(client, 5)["departed_vehicles"], 0)
        # A short-lived new private vehicle is seen by an existing dashboard
        # sample between the slower chart updates; no additional RPC is needed.
        metrics.observe_departures({"vehicles": {(True, "10"): 0, (True, "30"): 20,
                                                  (True, "40"): 5}}, 5.1)
        metrics.observe_departures({"vehicles": {(True, "10"): 0}}, 5.2)
        self.assertEqual(metrics.sample(client, 10)["departed_vehicles"], 1)
        metrics.observe_departures({"vehicles": {(True, "40"): 5}}, 10.1)
        self.assertEqual(metrics.sample(client, 15)["departed_vehicles"], 1)
        self.assertIn("Lower bound", metrics.snapshot()["departure_scope"])
        self.assertEqual(metrics.snapshot()["departure_baseline_time_s"], 0)
        self.assertEqual(NetworkMetricsSampler().sample(client, 0)["departed_vehicles"], 0)

    def test_departure_errors_make_gaps_without_late_baselines_or_false_increments(self):
        client = Client()
        metrics = NetworkMetricsSampler()
        client.omit_vehicle = True
        self.assertIsNone(metrics.sample(client, 0)["departed_vehicles"])
        client.omit_vehicle = False
        self.assertIsNone(metrics.sample(client, 5)["departed_vehicles"])
        self.assertIn("Trial-start", metrics.snapshot()["errors"]["departures"])
        metrics = NetworkMetricsSampler()
        metrics.sample(client, 0)
        client.omit_vehicle = True
        self.assertIsNone(metrics.sample(client, 5)["departed_vehicles"])
        client.omit_vehicle = False
        self.assertEqual(metrics.sample(client, 10)["departed_vehicles"], 0)

    def test_paused_chart_gaps_and_late_monitoring_have_independent_ego_series(self):
        client = Client()
        metrics = NetworkMetricsSampler()
        metrics.pause(0)
        sample = metrics.sample(client, 12.5, ego_speed_mps=1.23456)
        self.assertEqual(sample["departed_vehicles"], 0)
        self.assertEqual(sample["ego_speed_mps"], 1.23456)
        self.assertEqual(metrics.snapshot()["departure_baseline_time_s"], 12.5)
        metrics.pause(15)
        client.omit_vehicle = True
        sample = metrics.sample(client, 20, ego_speed_mps=4.5)
        self.assertIsNone(sample["smoothed_speed_mps"])
        self.assertEqual(sample["ego_speed_mps"], 4.5)
        rows = metrics.snapshot()["samples"]
        self.assertTrue(all(row["ego_speed_mps"] is None for row in (rows[0], rows[1], rows[3], rows[4])))
        self.assertEqual(metrics.snapshot()["monitoring_gaps"][-1],
                         dict(start_time_s=15., end_time_s=20.))

    def test_ego_invalid_values_are_gaps_and_zero_is_a_valid_measurement(self):
        client = Client()
        metrics = NetworkMetricsSampler()
        self.assertEqual(metrics.sample(client, 0, ego_speed_mps=0)["ego_speed_mps"], 0)
        for time, speed in enumerate((float("nan"), float("inf"), -1, True), 1):
            with self.subTest(speed=speed):
                row = metrics.sample(client, time, ego_speed_mps=speed)
                self.assertIsNone(row["ego_speed_mps"])
                self.assertIsNotNone(row["smoothed_speed_mps"])
                self.assertIn("ego_speed", metrics.snapshot()["errors"])

    def test_failed_network_index_is_not_a_successful_empty_network(self):
        client = Client()
        client.fleet = {"status": "error"}
        metrics = NetworkMetricsSampler()
        self.assertIsNone(metrics.sample(client, 0)["vehicle_count"])
        self.assertIn("speed", metrics.snapshot()["errors"])

    def test_live_history_bounded_but_csv_keeps_every_sample(self):
        client = Client()
        metrics = NetworkMetricsSampler(max_live_samples=2)
        for tick in range(4):
            metrics.sample(client, tick, ego_speed_mps=1.23456)
        self.assertEqual(len(metrics.snapshot()["samples"]), 2)
        self.assertEqual(metrics.sample(client, 3)["time_s"], 3)
        with tempfile.TemporaryDirectory() as directory:
            path = metrics.write_csv(Path(directory) / "network.csv")
            with path.open(newline="", encoding="utf-8") as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual([row["time_s"] for row in rows], ["0.0", "1.0", "2.0", "3.0"])
            self.assertEqual([row["ego_speed_mps"] for row in rows], ["1.23456"] * 4)
            self.assertEqual([row["departed_vehicles"] for row in rows], ["0"] * 4)


if __name__ == "__main__":
    unittest.main()
