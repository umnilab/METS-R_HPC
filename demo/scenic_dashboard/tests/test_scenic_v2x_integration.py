"""Live control/status contracts using the real collector and an offline bridge."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from utils.dashboard.v2x import V2XCollector


class Network:
    def __init__(self):
        self.identities = [1, 2, 3]

    def query_on_road_vehicles(self):
        return dict(status="ok", privateVehicleIds=self.identities, publicVehicleIds=[])

    def query_cosim_vehicle(self):
        return dict(status="ok", data=[])

    def query_vehicle(self, id, private_veh, transform_coords):
        return dict(status="ok", data=[dict(vehicleId=int(identity), isPrivate=True,
            x=(int(identity) - 1) * 10.0, y=0.0, speed=4.0, bearing=0.0)
            for identity in id])


class GroupedBridge:
    """Veins-style shared transmission IDs, with duplicate delivery reporting."""
    bridge_info = {"backend_implementation": "veins_80211p_phy_mac"}

    def __init__(self):
        self.time_s = 0.0
        self.requests = []
        self.drop_receiver = None

    def connect(self):
        pass

    def close(self):
        pass

    def sync_tick(self, **request):
        self.requests.append(deepcopy(request))
        start = self.time_s
        self.time_s += request["duration_s"]
        metrics, received = [], []
        for message in request["bsm_messages"]:
            delivered = message["receiver_id"] != self.drop_receiver
            metric = dict(message_id=message["message_id"],
                source_message_id=message["message_id"],
                transmission_id=f"veins:{request['tick']}:{message['sender_id']}",
                sender_id=message["sender_id"], receiver_id=message["receiver_id"],
                physical_transmission_count=1, delivered=delivered,
                drop_reason="" if delivered else "veins_phy_mac_no_receive",
                tx_time_s=start, rx_time_s=start + .007 if delivered else None,
                latency_ms=7.0 if delivered else None)
            metrics.append(metric)
            if delivered:
                metrics.append(dict(metric))
                payload = dict(message, **{key: metric[key] for key in (
                    "source_message_id", "transmission_id", "tx_time_s", "rx_time_s", "latency_ms")})
                received.extend([payload, dict(payload)])
        return dict(self.bridge_info, tick_start_time_s=start, tick_end_time_s=self.time_s,
                    link_metrics=metrics, received_bsms=received)


class LiveV2XIntegrationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.manager = scenic_dashboard.BatchManager(Path(temporary.name), {"v2x": {
            "enabled": True, "backend": "veins", "continuous": False}})
        self.session = self.manager.output_dir / "sessions" / "integration"
        self.session.mkdir(parents=True)
        self.manager._session = self.session
        self.manager._process = Mock(returncode=None)
        self.manager._process.poll.return_value = None
        self.network = Network()
        self.bridge = GroupedBridge()
        self.collector = V2XCollector(self.manager.config["v2x"], client=self.bridge,
            on_update=lambda snapshot: scenic_runner._atomic_json(self.session / "v2x_live.json", snapshot))
        self.addCleanup(self.collector.close)
        self.start_run(1)
        self.collector.sample(self.network, .1, ego_vehicle_id=1)

    def start_run(self, number):
        spec = scenic_runner.RunSpec(number, 1, 33, None, False, "scenario", "none", "none")
        self.collector.start_run(self.session / "v2x" / f"run_{number}.jsonl", spec)

    def live(self):
        return self.manager.status()["v2x"]

    def send(self, sender, receiver):
        return self.manager.v2x_command(dict(session=self.session.name, run=self.live()["run"],
            action="send_once", sender_id=sender, receiver_id=receiver))["command_id"]

    def test_manual_sends_work_while_continuous_off_and_grouped_rx_is_not_double_counted(self):
        initial = self.live()
        self.assertFalse(initial["continuous"])
        self.assertEqual(self.bridge.requests[-1]["bsm_messages"], [])
        ego = initial["ego_bridge_id"]
        neighbors = [vehicle["vehicle_id"] for vehicle in initial["vehicles"]
                     if vehicle["vehicle_id"] != ego]
        self.bridge.drop_receiver = neighbors[1]
        commands = [self.send(ego, receiver) for receiver in neighbors]
        scenic_runner._consume_v2x_commands(self.collector, self.session)
        self.collector.sample(self.network, .2, ego_vehicle_id=1)
        live = self.live()
        counts = live["counters"]
        self.assertEqual((counts["pair_requests"], counts["received"], counts["dropped"],
                          counts["pending"], counts["physical_transmissions"]), (2, 1, 1, 0, 1))
        self.assertEqual(counts["delivery_rate"], .5)
        self.assertEqual(counts["latency_p50_ms"], 7.0)
        self.assertEqual(len(live["events"]), 2)
        self.assertEqual({item["command_id"]: item["status"] for item in live["commands"]},
                         {commands[0]: "delivered", commands[1]: "dropped"})
        events = {event["command_id"]: event for event in live["events"]}
        self.assertIsNotNone(events[commands[0]]["received_payload"])
        self.assertIsNone(events[commands[1]]["received_payload"])
        self.assertEqual(len(self.bridge.requests[-1]["bsm_messages"]), 2)
        self.assertEqual(live["log_url"], "/sessions/integration/v2x/run_1.jsonl")
        rows = [json.loads(line) for line in (self.session / "v2x/run_1.jsonl").read_text().splitlines()]
        tick = [row for row in rows if row["type"] == "tick"][-1]
        self.assertEqual(len(tick["transmitted_bsms"]), 2)
        self.assertEqual(len(tick["result"]["received_bsms"]), 2)
        self.assertFalse(list((self.session / "v2x_commands").glob("*.json")))

    def test_observer_final_same_time_sample_rejects_unsent_commands(self):
        live = self.live()
        ego = live["ego_bridge_id"]
        neighbor = next(vehicle["vehicle_id"] for vehicle in live["vehicles"]
                        if vehicle["vehicle_id"] != ego)
        command = self.send(ego, neighbor)
        observer = scenic_runner._runtime_types(SimpleNamespace(ScenicDashboard=object, RunRuntime=object))[1]
        runtime = SimpleNamespace(closed=False, recorder=None, v2x_collector=self.collector,
            _v2x_failed=False, stats=SimpleNamespace(steps=2),
            args=SimpleNamespace(timestep=.05, session_dir=str(self.session)),
            simulation=SimpleNamespace(metsr_client=self.network), ego_vehicle_id=1,
            _owns_tap=False, panel=None, _release_teardown=Mock(),
            network_metrics=Mock(), _publish_network_metrics=Mock(), summary=None)
        runtime._sample_network_metrics = observer._sample_network_metrics.__get__(runtime, observer)
        observer.close(runtime)
        runtime.network_metrics.sample.assert_called_once_with(self.network, .1, ego_speed_mps=None)
        runtime._publish_network_metrics.assert_called_once()
        live = self.live()
        self.assertEqual(live["state"], "finished")
        self.assertEqual(next(item["status"] for item in live["commands"]
                              if item["command_id"] == command), "rejected")
        self.assertEqual(len(self.bridge.requests), 1)
        self.assertEqual(live["counters"]["pair_requests"], 0)
        self.assertFalse(list((self.session / "v2x_commands").glob("*.json")))

    def test_vehicle_leaving_selection_rejects_queued_send_without_fabricated_delivery(self):
        live = self.live()
        ego = live["ego_bridge_id"]
        neighbor = next(vehicle for vehicle in live["vehicles"] if not vehicle["is_ego"])
        command = self.send(ego, neighbor["vehicle_id"])
        self.network.identities.remove(int(neighbor["metsr_vehicle_id"]))
        scenic_runner._consume_v2x_commands(self.collector, self.session)
        self.collector.sample(self.network, .2, ego_vehicle_id=1)
        live = self.live()
        self.assertEqual(next(item["status"] for item in live["commands"]
                              if item["command_id"] == command), "rejected")
        self.assertEqual(self.bridge.requests[-1]["bsm_messages"], [])
        self.assertEqual(live["events"], [])
        self.assertEqual(live["counters"]["received"], 0)

    def test_old_trial_file_cannot_send_from_new_trial_vehicle_identities(self):
        live = self.live()
        old_ids = {vehicle["vehicle_id"] for vehicle in live["vehicles"]}
        command = self.send(live["ego_bridge_id"], next(
            identity for identity in old_ids if identity != live["ego_bridge_id"]))
        self.start_run(2)
        scenic_runner._consume_v2x_commands(self.collector, self.session)
        self.collector.sample(self.network, .1, ego_vehicle_id=1)
        live = self.live()
        self.assertEqual(live["run"], 2)
        self.assertTrue(old_ids.isdisjoint(vehicle["vehicle_id"] for vehicle in live["vehicles"]))
        self.assertEqual(next(item["status"] for item in live["commands"]
                              if item["command_id"] == command), "rejected")
        self.assertEqual(self.bridge.requests[-1]["bsm_messages"], [])
        self.assertEqual(live["counters"]["pair_requests"], 0)


if __name__ == "__main__":
    unittest.main()
