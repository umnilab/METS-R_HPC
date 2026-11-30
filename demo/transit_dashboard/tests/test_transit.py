import copy
import io
import json
import random
import socket
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo.transit_dashboard.server import make_server, serve
from demo.transit_dashboard import __main__ as dashboard_main
from demo.transit_dashboard.__main__ import ensure_launch_port_available
from utils import simulation_launch, simulation_setup
from utils.transit import TransitService, load_network, mounted_network_path


NETWORK = '''<net><location netOffset="10,20"/><edge id="a"><lane shape="10,20 110,20"/></edge>
<edge id="b"><lane shape="110,20 210,20"/></edge><edge id="c"><lane shape="210,20 310,20"/></edge>
<edge id="d"><lane shape="310,20 410,20"/></edge>
<edge id="entry"><lane shape="-90,20 10,20"/></edge>
<edge id="exit"><lane shape="410,20 510,20"/></edge>
<connection from="entry" to="a"/><connection from="a" to="b"/>
<connection from="b" to="c"/><connection from="c" to="d"/>
<connection from="d" to="exit"/></net>'''


class FakeClient:
    def __init__(self):
        self.current_tick = 0
        self.commands, self.pending, self.zones, self.dispatches = [], [], [], []
        self.fault = None

    def result(self, name, payload=None):
        if self.fault == name:
            return {"status": "partial", "data": [{"status": "error", "message": "injected failure"}]}
        return {"status": "ok", "data": payload or [{"status": "ok"}]}

    def add_zone(self, x, y, **kwargs):
        self.commands.append(("zone", x, y, kwargs))
        zones = []
        for _ in x:
            zone = {"zoneId": len(self.zones) + 1, "dropoffBusPassengers": 7,
                    "dropoffTaxiPassengers": 3, "leftBusPassengers": 0, "leftTaxiPassengers": 0}
            self.zones.append(zone)
            zones.append({"zoneId": zone["zoneId"], "status": "ok"})
        return self.result("zone", zones)

    def add_bus_route(self, *args, paths=None):
        self.commands.append(("route", *args, paths) if paths is not None else ("route", *args))
        return self.result("route")

    def query_bus_route(self):
        return {"routeNames": [], "routeIds": []}

    def add_bus(self, *args):
        self.commands.append(("bus", *args))
        return self.result("bus", [{"vehicleIds": [50], "status": "ok"}])

    def add_bus_run(self, *args):
        self.commands.append(("runs", *args))
        return self.result("runs")

    def add_taxi(self, *args):
        self.commands.append(("taxi", *args))
        return self.result("taxi")

    def query_zone(self, ids):
        return {"data": copy.deepcopy(self.zones)}

    def query_bus(self, ids=None):
        return {"busIds": [50]} if ids is None else {"data": [{"busId": 50, "routeName": "line-1"}]}

    def query_vehicle(self, ids, **kwargs):
        self.last_transform = kwargs
        return {"data": [{"vehicleId": 50, "x": 100, "y": 0}]}

    def query_ride_hailing_snapshot(self, **kwargs):
        return {"taxis": [], "availableTaxiSummary": {}}

    def query_pending_requests(self):
        return {"data": copy.deepcopy(self.pending)}

    def add_bus_requests(self, origin, destination, passengers, **kwargs):
        return self.request("bus", origin, destination, passengers, kwargs)

    def add_taxi_requests(self, origin, destination, passengers, **kwargs):
        return self.request("taxi", origin, destination, passengers, kwargs)

    def request(self, mode, origin, destination, passengers, kwargs):
        req = {"requestId": len(self.pending), "originZoneId": origin, "destinationZoneId": destination,
               "passengerCount": passengers, "busRoute": 1 if mode == "bus" else -1,
               "currentWaitingTime": 10, "status": "ok"}
        self.pending.append(req)
        self.commands.append(("request", mode, self.current_tick, kwargs))
        return self.result("request", [{"requestId": req["requestId"], "status": "ok"}])

    def query_available_taxis(self):
        return {"data": [{"taxiId": 99, "zoneId": 1}]}

    def dispatch_taxi(self, taxi, request, **kwargs):
        self.dispatches.append((taxi, request, kwargs))
        self.pending = [r for r in self.pending if r["requestId"] != request]
        return self.result("dispatch")

    def tick(self, count):
        self.current_tick += count


class TransitTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.network = Path(self.temp.name) / "test.net.xml"
        self.network.write_text(NETWORK)

    def tearDown(self):
        self.temp.cleanup()

    def service(self, client=None, **kwargs):
        return TransitService(client=client, network_file=self.network, **kwargs)

    def test_sumo_normalization_matches_sim_coordinates(self):
        roads = load_network(self.network)
        self.assertEqual(roads[0]["shape"], [[0, 0], [100, 0]])
        self.assertEqual(roads[0]["next"], ["b"])

    def test_stop_roads_require_incoming_and_outgoing_connections(self):
        roads = {r["id"]: r for r in load_network(self.network)}
        self.assertFalse(roads["entry"]["stop_eligible"])
        self.assertFalse(roads["exit"]["stop_eligible"])
        self.assertEqual({r["id"] for r in roads.values() if r["stop_eligible"]}, {"a", "b", "c", "d"})
        self.assertEqual({s["road_id"] for s in self.service().stops}, {"a", "b", "c", "d"})

    def test_plan_cannot_place_stops_on_boundary_roads(self):
        service = self.service()
        original = copy.deepcopy(service.stops)
        for road_id in ("entry", "exit"):
            with self.subTest(road_id=road_id):
                plan = {"stops": copy.deepcopy(original), "lines": copy.deepcopy(service.lines)}
                plan["stops"][0]["road_id"] = road_id
                with self.assertRaisesRegex(ValueError, "both incoming and outgoing"):
                    service.set_scenario(plan)
                self.assertEqual(service.stops, original)

    def test_self_loop_and_connections_to_missing_roads_do_not_allow_stops(self):
        self.network.write_text('''<net><edge id="a"><lane shape="0,0 100,0"/></edge>
<connection from="a" to="a"/><connection from="missing" to="a"/>
<connection from="a" to="missing"/></net>''')
        self.assertFalse(load_network(self.network)[0]["stop_eligible"])
        with self.assertRaisesRegex(ValueError, "No roads have both"):
            self.service()

    def test_uniform_demand_has_forward_bus_and_all_taxi_pairs(self):
        service = self.service()
        service.deploy()
        result = service.step(120)
        self.assertEqual(result["metrics"]["generated_passengers"], 36)
        self.assertEqual(result["metrics"]["pending_passengers"], 36)
        self.assertEqual(sum(s["bus_waiting"] for s in result["stops"]), 12)
        self.assertIsNone(result["metrics"]["service_percent"])
        self.assertEqual(result["tick"], 600)

    def test_eighteen_stop_demand_explains_9639_requests_after_1230_seconds(self):
        service = self.service()
        stops = [{**service.stops[0], "id": f"stop-{i}"} for i in range(18)]
        line = {**service.lines[0], "stops": [s["id"] for s in stops]}
        service.set_scenario({"stops": stops, "lines": [line]})
        service.deploy(0)
        result = service.step(1230)
        # Batches at 0, 60, ..., 1200 seconds: 153 forward bus + 306 taxi ODs.
        self.assertEqual(result["metrics"]["generated_requests"], 21 * (153 + 306))
        self.assertEqual(result["metrics"]["generated_passengers"], 9639)
        self.assertEqual(result["demand_batches"], 21)

    def test_fractional_demand_uses_uniform_probability_and_integer_parties(self):
        client = FakeClient()
        service = self.service(client)
        service.set_demand({"mode": "uniform", "bus_passengers_per_od": 0.25,
                            "taxi_passengers_per_od": 1.25, "seed": 0})
        service.deploy(0)
        # Both sides of the probability threshold, including exact equality.
        with patch.object(service._demand_rng, "random", side_effect=[0.249, 0.25] * 9) as draw:
            result = service.step(0.2, auto_dispatch=False)
        self.assertEqual(draw.call_count, 18)
        bus = [r for r in client.pending if r["busRoute"] >= 0]
        taxi = [r for r in client.pending if r["busRoute"] < 0]
        self.assertEqual([r["passengerCount"] for r in bus], [1] * 3)
        self.assertEqual([r["passengerCount"] for r in taxi], [2, 1] * 6)
        self.assertTrue(all(type(r["passengerCount"]) is int for r in client.pending))
        self.assertEqual(result["metrics"]["generated_requests"], 15)
        self.assertEqual(result["metrics"]["generated_passengers"], 21)
        self.assertEqual(result["demand_batches"], 1)

    def sampled_run(self, seed, chunks, live=False):
        service = self.service(FakeClient() if live else None, demand_seed=seed)
        service.set_demand({"mode": "uniform", "interval_seconds": 15,
                            "bus_passengers_per_od": 0.25, "taxi_passengers_per_od": 0.6})
        trace = []
        inject = service._inject

        def record(event):
            trace.append((service.tick, copy.deepcopy(event)))
            inject(event)

        service.deploy(0)
        with patch.object(service, "_inject", side_effect=record):
            for seconds in chunks:
                service.snapshot()  # Refreshing and inspecting never draw demand.
                service.export()
                service.step(seconds, auto_dispatch=False)
        return trace, service.export()

    def test_seed_reproduces_demand_across_step_sizes_and_preview_or_live(self):
        whole, exported = self.sampled_run(42, [120])
        split, split_export = self.sampled_run(42, [10] * 12)
        live, live_export = self.sampled_run(42, [30] * 4, live=True)
        other, _ = self.sampled_run(43, [120])
        self.assertGreater(len(whole), 0)
        self.assertEqual(whole, split)
        self.assertEqual(whole, live)
        self.assertNotEqual(whole, other)
        for result in (exported, split_export, live_export):
            self.assertEqual(result["state"]["demand"]["seed"], 42)
            self.assertEqual(result["state"]["demand_batches"], 8)
            self.assertEqual(result["state"]["metrics"]["generated_requests"], len(whole))

    def test_demand_does_not_read_or_change_global_random_state(self):
        global_state = random.getstate()
        with patch("random.random", side_effect=AssertionError("global RNG used")):
            self.sampled_run(17, [120])
        self.assertEqual(random.getstate(), global_state)

    def test_zero_demand_counts_batches_without_requests_or_rng_draws(self):
        service = self.service()
        service.set_demand({"mode": "uniform", "bus_passengers_per_od": 0,
                            "taxi_passengers_per_od": 0})
        service.deploy(0)
        with patch.object(service._demand_rng, "random", side_effect=AssertionError("zero rate drew randomness")):
            result = service.step(120)
        self.assertEqual(result["demand_batches"], 2)
        self.assertEqual(result["metrics"]["generated_requests"], 0)

    def test_integer_demand_preserves_party_sizes_without_sampling(self):
        client = FakeClient()
        service = self.service(client)
        service.set_demand({"mode": "uniform", "bus_passengers_per_od": 2,
                            "taxi_passengers_per_od": 3})
        service.deploy(0)
        with patch.object(service._demand_rng, "random", side_effect=AssertionError("integer rate drew randomness")):
            result = service.step(0.2, auto_dispatch=False)
        self.assertEqual(result["metrics"]["generated_requests"], 18)
        self.assertEqual(result["metrics"]["generated_passengers"], 48)

    def test_invalid_fractional_rates_and_seeds_preserve_previous_demand(self):
        service = self.service(demand_seed=17)
        original = copy.deepcopy(service.demand)
        for key, invalid in (("bus_passengers_per_od", [-0.1, 100.1, float("nan"), float("inf"), True]),
                             ("seed", [-1, 0.5, 4294967296, float("nan"), float("inf"), None, True])):
            for value in invalid:
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    service.set_demand({"mode": "uniform", key: value})
                self.assertEqual(service.demand, original)
        service.set_demand({"mode": "uniform", "seed": 4294967295})
        self.assertEqual(service.demand["seed"], 4294967295)

    def test_explicit_seed_overrides_default_and_cannot_change_after_start(self):
        service = self.service(demand_seed=17)
        service.set_demand({"mode": "uniform", "bus_passengers_per_od": 0.1, "seed": 0})
        self.assertEqual(service.export()["state"]["demand"]["seed"], 0)
        service.deploy(0)
        service.step(0.2)
        with self.assertRaisesRegex(ValueError, "Demand has already started"):
            service.set_demand({"mode": "uniform", "seed": 1})

    def test_explicit_event_passengers_still_require_whole_people(self):
        service = self.service()
        with self.assertRaises(ValueError):
            service.set_demand({"mode": "events", "events": [{"time_seconds": 0,
                "origin": "stop-1", "destination": "stop-2", "mode": "bus", "passengers": 0.25}]})

    def test_camera_preview_remains_available_during_simulation_step(self):
        visualizer = Mock()
        visualizer.camera_preview.return_value = {"available": True, "frame": 17}
        service = self.service(visualizer=visualizer)
        result = []
        # A step holds this lock; camera callbacks and HTTP previews must not.
        with service.lock:
            worker = threading.Thread(target=lambda: result.append(service.camera_preview("16")))
            worker.start()
            worker.join(timeout=1)
            finished = not worker.is_alive()
        worker.join(timeout=1)
        self.assertTrue(finished)
        self.assertEqual(result, [{"available": True, "frame": 17}])
        visualizer.camera_preview.assert_called_once_with("16")

    def test_event_timing_and_tick_conversion(self):
        client = FakeClient()
        service = self.service(client)
        service.set_demand({"mode": "events", "max_wait_seconds": 20, "events": [
            {"time_seconds": 5, "origin": "stop-1", "destination": "stop-3", "mode": "bus", "passengers": 4},
            {"time_seconds": 12, "origin": "stop-4", "destination": "stop-2", "mode": "taxi", "passengers": 1}]})
        service.deploy(0)
        service.step(15, auto_dispatch=False)
        calls = [c for c in client.commands if c[0] == "request"]
        self.assertEqual([c[2] for c in calls], [25, 60])
        self.assertEqual(calls[0][3]["max_waiting_time"], 100)
        self.assertEqual(service.generated_passengers, 5)

    def test_five_second_refresh_batches_preserve_demand_timing(self):
        client = FakeClient()
        service = self.service(client, step_size=0.1, refresh_interval_seconds=5)
        service.set_demand({"mode": "events", "events": [
            {"time_seconds": 2.3, "origin": "stop-1", "destination": "stop-3", "mode": "bus"},
            {"time_seconds": 7.1, "origin": "stop-4", "destination": "stop-2", "mode": "taxi"}]})
        service.deploy(0)
        with patch.object(client, "tick", wraps=client.tick) as tick:
            service.step(12, auto_dispatch=False)
        self.assertEqual([call.args[0] for call in tick.call_args_list], [23, 48, 49])
        self.assertEqual([c[2] for c in client.commands if c[0] == "request"], [23, 71])
        self.assertEqual([sample["tick"] for sample in service.history], [0, 23, 71, 120])
        self.assertEqual(service.state()["seconds"], 12)

    def test_default_advance_uses_configured_refresh_and_keeps_birmingham_at_thirty(self):
        for interval in (5, 30):
            with self.subTest(interval=interval):
                client = FakeClient()
                service = self.service(client, step_size=0.1, refresh_interval_seconds=interval)
                service.deploy(0)
                with patch.object(client, "tick", wraps=client.tick) as tick:
                    result = service.step(auto_dispatch=False)
                self.assertEqual(result["seconds"], interval)
                tick.assert_called_once_with(interval * 10)
        self.assertEqual(self.service().refresh_interval_seconds, 30)

    def test_reverse_bus_event_is_rejected_before_commands(self):
        client = FakeClient()
        service = self.service(client)
        with self.assertRaisesRegex(ValueError, "stop order"):
            service.set_demand({"mode": "events", "events": [{"time_seconds": 0, "origin": "stop-4", "destination": "stop-1", "mode": "bus"}]})
        self.assertEqual(client.commands, [])

    def test_editing_plan_revalidates_existing_event_demand_atomically(self):
        service = self.service()
        service.set_demand({"mode": "events", "events": [{"time_seconds": 0, "origin": "stop-1", "destination": "stop-4", "mode": "bus"}]})
        original = copy.deepcopy(service.stops)
        plan = {"stops": copy.deepcopy(service.stops), "lines": copy.deepcopy(service.lines)}
        plan["stops"].pop()
        plan["lines"][0]["stops"].pop()
        with self.assertRaisesRegex(ValueError, "existing"):
            service.set_scenario(plan)
        self.assertEqual(service.stops, original)
        self.assertEqual(service.lines[0]["stops"][-1], "stop-4")

    def test_absolute_host_network_path_maps_into_container_data(self):
        config = SimpleNamespace(thin_run_data_source=self.temp.name)
        self.assertEqual(mounted_network_path(self.network, config), "data/test.net.xml")
        with self.assertRaisesRegex(ValueError, "inside"):
            mounted_network_path(Path(self.temp.name).parent / "outside.net.xml", config)

    def test_deployment_uses_route_roads_and_future_tick_schedule(self):
        client = FakeClient()
        service = self.service(client)
        service.deploy(0)
        self.assertTrue(client.commands[0][3]["transform_coord"])
        self.assertEqual(len([c for c in client.commands if c[0] == "zone"]), 1)
        self.assertEqual(client.commands[0][1], [0, 100, 200, 300])
        route = next(c for c in client.commands if c[0] == "route")
        self.assertEqual(route[2], [1, 2, 3, 4])
        self.assertEqual(route[3], ["a", "b", "c", "d"])
        runs = next(c for c in client.commands if c[0] == "runs")
        self.assertEqual(runs[1], ["line-1"] * 12)
        self.assertEqual(runs[2][:2], [[1, 1, 1, 1], [3001, 3001, 3001, 3001]])
        self.assertEqual(client.last_transform, {"transform_coords": True})

    def test_large_default_taxi_fleet_is_distributed_across_stops(self):
        client = FakeClient()
        service = self.service(client, default_taxi_count=300)
        service.deploy()
        taxi_commands = [c for c in client.commands if c[0] == "taxi"]
        self.assertEqual(taxi_commands, [("taxi", zone, 75) for zone in range(1, 5)])
        self.assertEqual(service.state()["default_taxi_count"], 300)

    def test_explicit_zero_taxis_overrides_large_default(self):
        client = FakeClient()
        service = self.service(client, default_taxi_count=300)
        service.deploy(0)
        self.assertFalse(any(c[0] == "taxi" for c in client.commands))

    def test_hundreds_of_taxi_positions_are_batched_and_joined_by_id(self):
        client = FakeClient()
        service = self.service(client)
        service.deploy(0)
        taxi_ids = list(range(1000, 1300))
        client.query_ride_hailing_snapshot = Mock(return_value={
            "taxis": [{"taxiId": i, "state": 6} for i in taxi_ids],
            "availableTaxiSummary": {"1": 2},
        })
        positions = [{"vehicleId": i, "x": 500000 + i, "y": 3700000 + i}
                     for i in reversed([50] + taxi_ids)]
        client.query_vehicle = Mock(return_value={"data": positions})
        snapshot = service.snapshot()
        client.query_vehicle.assert_called_once_with([50] + taxi_ids, transform_coords=True)
        self.assertEqual(snapshot["buses"][0]["x"], 500050)
        self.assertEqual(len(snapshot["taxis"]["taxis"]), 300)
        for taxi in snapshot["taxis"]["taxis"]:
            self.assertEqual(taxi["x"], 500000 + taxi["taxiId"])
            self.assertEqual(taxi["y"], 3700000 + taxi["taxiId"])
            self.assertEqual(taxi["state"], 6)
        self.assertEqual(snapshot["taxis"]["availableTaxiSummary"], {"1": 2})

    def test_missing_taxi_position_is_not_replaced_with_a_stop_position(self):
        client = FakeClient()
        service = self.service(client)
        service.deploy(0)
        client.query_ride_hailing_snapshot = lambda **kwargs: {"taxis": [{"taxiId": 99, "state": 0}]}
        taxi = service.snapshot()["taxis"]["taxis"][0]
        self.assertNotIn("x", taxi)
        self.assertNotIn("y", taxi)

    def test_partial_deployment_cannot_duplicate_bus_spawns(self):
        client = FakeClient()
        client.fault = "bus"
        service = self.service(client)
        with self.assertRaises(RuntimeError):
            service.deploy()
        before = len(client.commands)
        with self.assertRaisesRegex(ValueError, "partially applied"):
            service.deploy()
        self.assertEqual(len(client.commands), before)

    def test_existing_route_is_rejected_before_creating_zones(self):
        client = FakeClient()
        client.query_bus_route = lambda: {"routeNames": ["line-1"], "routeIds": [7]}
        service = self.service(client)
        with self.assertRaisesRegex(ValueError, "already contains bus route.*line-1"):
            service.deploy()
        self.assertEqual(client.commands, [])
        self.assertFalse(service.deployment_started)
        self.assertTrue(all(s["zone_id"] is None for s in service.stops))

    def test_route_index_failure_does_not_start_deployment(self):
        for response in ({"status": "error"}, {"routeNames": None},
                         {"status": "partial", "routeNames": []}):
            with self.subTest(response=response):
                client = FakeClient()
                client.query_bus_route = lambda: response
                service = self.service(client)
                with self.assertRaisesRegex(RuntimeError, "bus route index"):
                    service.deploy()
                self.assertEqual(client.commands, [])
                self.assertFalse(service.deployment_started)

    def test_disconnected_route_can_be_corrected_before_deployment(self):
        client = FakeClient()
        service = self.service(client)
        plan = {"stops": copy.deepcopy(service.stops), "lines": copy.deepcopy(service.lines)}
        plan["lines"][0]["stops"] = ["stop-4", "stop-1"]
        service.set_scenario(plan)
        with self.assertRaisesRegex(ValueError, "no directed road path from Stop 4.*to Stop 1"):
            service.deploy()
        self.assertEqual(client.commands, [])
        self.assertFalse(service.deployment_started)
        # Correcting the direction permits a path through intermediate non-stop roads.
        plan["lines"][0]["stops"] = ["stop-1", "stop-4"]
        service.set_scenario(plan)
        self.assertTrue(service.deploy(0)["deployed"])

    def test_all_lines_are_validated_before_any_creation_command(self):
        client = FakeClient()
        service = self.service(client)
        invalid_line = {**service.lines[0], "id": "return-line", "stops": ["stop-4", "stop-1"]}
        service.set_scenario({"stops": service.stops, "lines": [*service.lines, invalid_line]})
        with self.assertRaisesRegex(ValueError, "return-line"):
            service.deploy()
        self.assertEqual(client.commands, [])
        self.assertFalse(service.deployment_started)

    def test_stops_on_the_same_road_do_not_require_a_return_path(self):
        service = self.service(FakeClient())
        service.stops[1]["road_id"] = service.stops[0]["road_id"]
        self.assertTrue(service.deploy(0)["deployed"])

    def test_schematic_preview_can_deploy_without_network_topology(self):
        service = TransitService()
        self.assertTrue(service.deploy(0)["deployed"])

    def test_scores_subtract_baseline_and_missing_counters_are_unknown(self):
        client = FakeClient()
        service = self.service(client)
        service.deploy(0)
        service.generated_passengers = 10
        client.zones[0]["dropoffBusPassengers"] += 4
        result = service.snapshot()
        self.assertEqual(result["metrics"]["completed_passengers"], 4)
        self.assertEqual(result["metrics"]["service_percent"], 40)
        del client.zones[0]["dropoffBusPassengers"]
        self.assertIsNone(service.snapshot()["metrics"]["completed_passengers"])

    def test_only_taxi_requests_are_dispatched(self):
        client = FakeClient()
        service = self.service(client)
        service.deploy(0)
        service._inject({"origin": "stop-1", "destination": "stop-3", "mode": "bus", "passengers": 4})
        service._inject({"origin": "stop-1", "destination": "stop-3", "mode": "taxi", "passengers": 1})
        service.dispatch()
        self.assertEqual(client.dispatches, [(99, 1, {"origin_zone_id": 1})])
        snapshot = service.snapshot()
        self.assertEqual(snapshot["stops"][0]["bus_waiting"], 4)

    def test_failed_pending_query_does_not_turn_existing_queue_into_zero(self):
        client = FakeClient()
        service = self.service(client)
        service.deploy(0)
        service._inject({"origin": "stop-1", "destination": "stop-3", "mode": "bus", "passengers": 4})
        service.snapshot()
        client.query_pending_requests = lambda: {"status": "error", "message": "query unavailable"}
        with self.assertRaisesRegex(RuntimeError, "query failed"):
            service.snapshot()
        self.assertEqual(service.state()["metrics"]["pending_passengers"], 4)
        self.assertEqual(service.state()["stops"][0]["waiting"], 4)

    def test_selection_and_step_visualizer_contract(self):
        class Viewer:
            def __init__(self):
                self.selection, self.snapshots = None, []
            def advance_ticks(self, count):
                client.tick(count)
            def on_snapshot(self, state):
                self.snapshots.append(state)
            def select_vehicle(self, vehicle):
                self.selection = vehicle
            def state(self):
                return {"status": "connected"}
        client, viewer = FakeClient(), Viewer()
        service = self.service(client, visualizer=viewer)
        service.deploy(0)
        service.select_vehicle(50)
        self.assertEqual(viewer.selection, 50)
        service.select_vehicle(None)
        self.assertIsNone(viewer.selection)
        with self.assertRaises(ValueError):
            service.select_vehicle(999)
        service.step(1, auto_dispatch=False)
        self.assertEqual(client.current_tick, 5)
        self.assertEqual(viewer.snapshots[-1]["tick"], 5)

    def test_vehicle_selection_is_available_during_a_simulation_step(self):
        service = self.service(FakeClient())
        service.deploy(0)
        locked, release = threading.Event(), threading.Event()
        def simulate_long_step():
            with service.lock:
                locked.set()
                release.wait(5)
        worker = threading.Thread(target=simulate_long_step)
        worker.start()
        self.assertTrue(locked.wait(1))
        selection_done = threading.Event()
        def select():
            service.select_vehicle(50)
            selection_done.set()
        selection = threading.Thread(target=select)
        selection.start()
        try:
            self.assertTrue(selection_done.wait(1), "Vehicle selection waited for the simulation step")
            self.assertEqual(service.selected_vehicle, 50)
        finally:
            release.set()
            selection.join()
            worker.join()

    def test_http_error_and_export_contract(self):
        service = self.service()
        server = make_server(service, port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f"http://127.0.0.1:{server.server_port}"
        try:
            with urlopen(url + "/api/state") as response:
                self.assertEqual(json.load(response)["city"], "Birmingham")
            with urlopen(url + "/api/network") as response:
                roads = {r["id"]: r for r in json.load(response)["roads"]}
                self.assertTrue(roads["a"]["stop_eligible"])
                self.assertFalse(roads["entry"]["stop_eligible"])
                self.assertFalse(roads["exit"]["stop_eligible"])
            request = Request(url + "/api/deploy", data=b"{}", headers={"Content-Type": "application/json", "Origin": "https://unrelated.invalid"})
            with self.assertRaises(HTTPError) as caught:
                urlopen(request)
            self.assertEqual(caught.exception.code, 403)
            self.assertFalse(service.deployment_started)
            with urlopen(url + "/api/export") as response:
                self.assertIn("attachment", response.headers["Content-Disposition"])
                self.assertIn("score_definition", json.load(response))
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_prebound_http_server_uses_the_initialized_service(self):
        service = self.service()
        server = make_server(None, port=0)
        reserved_port = server.server_port
        thread = threading.Thread(target=serve, args=(service,),
                                  kwargs={"server": server}, daemon=True)
        with patch("sys.stdout", new_callable=io.StringIO):
            thread.start()
            try:
                with urlopen(f"http://127.0.0.1:{reserved_port}/api/state", timeout=5) as response:
                    self.assertEqual(json.load(response)["city"], "Birmingham")
                self.assertIs(server.service, service)
            finally:
                server.shutdown()
                thread.join(5)
                server.server_close()


class LaunchPortTests(unittest.TestCase):
    def test_occupied_port_cannot_be_used_for_launch(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            with self.assertRaisesRegex(RuntimeError, "still accepting connections"):
                ensure_launch_port_available("127.0.0.1", listener.getsockname()[1])

    def test_unused_local_port_allows_launch(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        ensure_launch_port_available("127.0.0.1", port)

    def test_refused_connection_allows_launch(self):
        with patch("utils.simulation_launch.socket.create_connection",
                   side_effect=ConnectionRefusedError):
            ensure_launch_port_available("127.0.0.1", 4000)

    def test_unverifiable_port_fails_before_launch(self):
        with patch("utils.simulation_launch.socket.create_connection",
                   side_effect=TimeoutError("port check timed out")):
            with self.assertRaisesRegex(RuntimeError, "Cannot verify"):
                ensure_launch_port_available("127.0.0.1", 4000)

    def test_waits_for_port_release_after_cleanup(self):
        connection = Mock()
        with patch("utils.simulation_launch.socket.create_connection",
                   side_effect=[connection, ConnectionRefusedError]) as connect, \
             patch("utils.simulation_launch.time.sleep") as sleep:
            ensure_launch_port_available("127.0.0.1", 4000, wait_seconds=10)
        connection.close.assert_called_once()
        self.assertEqual(connect.call_count, 2)
        sleep.assert_called_once()


class StartupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.network = Path(self.temp.name) / "test.net.xml"
        self.network.write_text(NETWORK)

    def run_dashboard(self, *arguments, cleanup_result=None, port_error=None):
        # Exercise the CLI workflow while preventing actual Docker/client actions.
        self.events = []
        config = SimpleNamespace(network_file=str(self.network), sim_step_size=0.2,
                                 thin_run_data_source=self.temp.name, sim_dirs=[self.temp.name])
        client, service, handles = Mock(), Mock(), Mock()
        self.service = service
        self.http_server = Mock()
        def bind_http(*args, **kwargs):
            self.events.append("http")
            self.assertEqual(args, (None,))
            self.assertEqual(kwargs, {"port": 8090})
            return self.http_server
        def serve_http(*args, **kwargs):
            self.events.append("serve")
            self.assertEqual(args, (service,))
            self.assertEqual(kwargs, {"server": self.http_server})
        def clear(**kwargs):
            self.events.append("clear")
            self.assertEqual(kwargs, {"verbose": True})
            return cleanup_result if cleanup_result is not None else {"docker_containers": []}
        def check_port(*args, **kwargs):
            self.events.append("port")
            self.assertEqual(kwargs, {"wait_seconds": 10})
            if port_error:
                raise port_error
        def connect(*args, **kwargs):
            self.events.append("connect")
            return client
        def launch(*args):
            self.events.append("launch")
            return handles
        with patch.object(sys, "argv", ["transit_dashboard", *arguments]), \
             patch.dict(sys.modules, {"clients.METSRClient": SimpleNamespace(METSRClient=connect)}), \
             patch.object(dashboard_main, "make_server", side_effect=bind_http), \
             patch.object(dashboard_main, "read_run_config", return_value=config), \
             patch.object(dashboard_main, "ensure_launch_port_available", side_effect=check_port), \
             patch.object(dashboard_main, "TransitService", return_value=service) as service_factory, \
             patch.object(dashboard_main, "load_first_route", return_value={"stops": [], "lines": []}) as default_plan, \
             patch.object(dashboard_main, "serve", side_effect=serve_http), \
             patch.object(simulation_launch, "clear_all", side_effect=clear), \
             patch.object(simulation_setup, "prepare_sim_dirs", side_effect=lambda *a: self.events.append("prepare")), \
             patch.object(simulation_launch, "run_simulation_in_docker", side_effect=launch), \
             patch("sys.stdout", new_callable=io.StringIO), \
             patch("sys.stderr", new_callable=io.StringIO):
            dashboard_main.main()
        self.default_plan = default_plan
        self.service_factory = service_factory
        return handles

    def test_default_and_explicit_launch_clear_before_starting_simulator(self):
        for arguments in ((), ("--launch",)):
            with self.subTest(arguments=arguments):
                handles = self.run_dashboard(*arguments)
                self.assertEqual(self.events, ["http", "clear", "port", "prepare", "launch", "connect", "serve"])
                self.default_plan.assert_called_once_with(self.network, self.service.road_index)
                self.service.set_scenario.assert_called_once_with({"stops": [], "lines": []})
                handles.cleanup.assert_called_once()
                self.http_server.server_close.assert_called_once()

    def test_preview_and_attach_keep_their_existing_simulator_behavior(self):
        self.run_dashboard("--preview")
        self.assertEqual(self.events, ["http", "serve"])
        self.run_dashboard("--attach")
        self.assertEqual(self.events, ["http", "connect", "serve"])

    def test_cli_passes_demand_seed_to_shared_service(self):
        self.run_dashboard("--preview", "--demand-seed", "123")
        self.assertEqual(self.service_factory.call_args.kwargs["demand_seed"], 123)

    def test_failed_container_cleanup_prevents_launch(self):
        with self.assertRaises(SystemExit) as caught:
            self.run_dashboard(cleanup_result={"docker_containers": [{"id": "old-sim", "returncode": 1}]})
        self.assertEqual(caught.exception.code, 2)
        self.assertEqual(self.events, ["http", "clear"])
        self.http_server.server_close.assert_called_once()

    def test_occupied_http_port_fails_before_configuration_or_simulator_cleanup(self):
        server = make_server(None, port=0)
        self.addCleanup(server.server_close)
        with patch.object(sys, "argv", ["transit_dashboard", "--port", str(server.server_port)]), \
             patch.object(dashboard_main, "read_run_config") as read_config, \
             patch("utils.simulation_launch.clear_all") as clear, \
             patch("sys.stderr", new_callable=io.StringIO) as error:
            with self.assertRaises(SystemExit) as caught:
                dashboard_main.main()
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("Cannot bind dashboard", error.getvalue())
        self.assertIn("No simulator was changed", error.getvalue())
        self.assertIn("--port", error.getvalue())
        read_config.assert_not_called()
        clear.assert_not_called()

    def test_explicit_scenario_overrides_birmingham_default(self):
        scenario = {"stops": [{"id": "saved-stop"}], "lines": []}
        filename = Path(self.temp.name) / "plan.json"
        filename.write_text(json.dumps(scenario), encoding="utf-8")
        self.run_dashboard("--preview", "--scenario", str(filename))
        self.default_plan.assert_not_called()
        self.service.set_scenario.assert_called_once_with(scenario)

    def test_port_still_occupied_after_cleanup_prevents_launch(self):
        with self.assertRaises(SystemExit):
            self.run_dashboard(port_error=RuntimeError("port is still occupied"))
        self.assertEqual(self.events, ["http", "clear", "port"])
        self.http_server.server_close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
