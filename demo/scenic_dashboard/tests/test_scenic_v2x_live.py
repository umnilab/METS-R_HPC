"""Live V2X selection, commands, real result provenance and bounded snapshots."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from utils.dashboard.v2x import V2XCollector, V2X_BACKENDS


def vehicle(identity, x, y=0, private=True):
    return dict(vehicleId=identity, x=x, y=y, isPrivate=private, private_veh=private,
                speed=8, bearing=90)


class Bridge:
    def __init__(self, selector):
        self.implementation = V2X_BACKENDS[selector]
        self.bridge_info = dict(backend_implementation=self.implementation)
        self.time = 0.0
        self.calls = []
        self.respond = None
        self.on_sync = None

    def connect(self):
        pass

    def close(self):
        pass

    def sync_tick(self, **request):
        self.calls.append(deepcopy(request))
        if self.on_sync:
            self.on_sync(request)
        if self.respond:
            result = self.respond(request)
        else:
            metrics, received = [], []
            for message in request["bsm_messages"]:
                row = dict(message_id=message["message_id"], source_message_id=message["message_id"],
                           transmission_id="tx:" + message["message_id"], sender_id=message["sender_id"],
                           receiver_id=message["receiver_id"], delivered=True,
                           tx_time_s=self.time, rx_time_s=self.time + .007, latency_ms=7.,
                           physical_transmission_count=1)
                metrics.append(row)
                received.append(dict(row, semantic_payload={"actual_receiver_marker": message["receiver_id"]}))
            result = dict(link_metrics=metrics, received_bsms=received)
        result.update(backend_implementation=self.implementation, tick_start_time_s=self.time,
                      tick_end_time_s=self.time + request["duration_s"])
        self.time += request["duration_s"]
        return result


class LiveV2XTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.records = [vehicle(10, 0), vehicle(2, 20), vehicle(3, 5), vehicle(4, 100)]
        self.query = patch("utils.dashboard.v2x.query_network_vehicles",
                           side_effect=lambda ignored: deepcopy(self.records))
        self.query.start()
        self.addCleanup(self.query.stop)

    def create(self, selector="sim5g_uu", **options):
        config = dict(backend=selector, host="localhost", port=9099, connect_timeout_s=1,
                      request_timeout_s=1, max_vehicles=80, max_messages=16,
                      traffic_mode="ego_neighbors", neighbor_count=8, radius_m=30., continuous=True)
        config.update(options)
        bridge = Bridge(selector)
        collector = V2XCollector(config, client=bridge)
        self.addCleanup(collector.close)
        updates = []
        collector.on_update = updates.append
        collector.start_run(self.directory / f"run-{len(list(self.directory.iterdir()))}.jsonl",
                            SimpleNamespace(run_number=1, round_number=1, phase="scenario", seed=33))
        return collector, bridge, updates

    def sample(self, collector, time_s):
        collector.sample(object(), time_s, ego_vehicle_id=10)
        return collector.snapshot()

    @staticmethod
    def command(identity="one", **values):
        return dict(command_id=identity, run=1, action="send_once", **values)

    def test_nearest_neighbors_radius_private_ego_and_stable_ids(self):
        collector, bridge, _ = self.create(neighbor_count=2)
        state = self.sample(collector, .1)
        self.assertEqual([row["metsr_vehicle_id"] for row in state["vehicles"]], [10, 3, 2])
        self.assertEqual(state["ego_bridge_id"], state["vehicles"][0]["vehicle_id"])
        previous = {row["metsr_vehicle_id"]: row["vehicle_id"] for row in state["vehicles"]}
        self.records.reverse()
        next(row for row in self.records if row["vehicleId"] == 2)["x"] = 1
        state = self.sample(collector, .2)
        self.assertEqual([row["metsr_vehicle_id"] for row in state["vehicles"]], [10, 2, 3])
        self.assertEqual({row["metsr_vehicle_id"]: row["vehicle_id"] for row in state["vehicles"]}, previous)
        self.records = [vehicle(10, 0, private=False), vehicle(2, 2)]
        state = self.sample(collector, .3)
        self.assertEqual(state["state"], "waiting")
        self.assertIn("ego", state["waiting_reason"])
        self.assertEqual(bridge.calls[-1]["bsm_messages"], [])

    def test_directed_neighbor_pairs_rotate_fairly_under_single_message_cap(self):
        collector, bridge, _ = self.create(max_messages=1)
        for step in range(1, 5):
            self.sample(collector, step * .1)
        pairs = [(call["bsm_messages"][0]["sender_id"], call["bsm_messages"][0]["receiver_id"])
                 for call in bridge.calls]
        self.assertEqual(set(pairs), {(1, 2), (2, 1), (1, 3), (3, 1)})
        self.assertTrue(all(len(call["vehicles"]) == 3 for call in bridge.calls))

    def test_all_pairs_fair_cap_and_large_selection_uses_index_arithmetic(self):
        self.records = self.records[:3]
        collector, bridge, _ = self.create(traffic_mode="all_pairs", max_messages=2)
        for step in range(1, 4):
            self.sample(collector, step * .1)
        pairs = {(message["sender_id"], message["receiver_id"])
                 for call in bridge.calls for message in call["bsm_messages"]}
        self.assertEqual(len(pairs), 6)
        nodes = [dict(vehicle_id=index + 1, is_ego=index == 0) for index in range(10000)]
        collector._pair_cursor = len(nodes) * (len(nodes) - 1) - 1
        selected = collector._pairs_and_commands(nodes)
        self.assertEqual([pair[:2] for pair in selected], [(10000, 9999), (1, 2)])

    def test_continuous_off_retains_mobility_and_one_shot_is_not_lost(self):
        collector, bridge, _ = self.create(continuous=False)
        state = self.sample(collector, .1)
        self.assertEqual(bridge.calls[-1]["bsm_messages"], [])
        self.assertEqual(len(bridge.calls[-1]["vehicles"]), 3)
        self.assertEqual(state["state"], "active")
        ack = collector.queue_command(self.command(sender_id=1, receiver_id=2))
        self.assertEqual(ack["status"], "queued")
        state = self.sample(collector, .2)
        self.assertEqual(len(bridge.calls[-1]["bsm_messages"]), 1)
        self.assertFalse(state["continuous"])
        self.assertEqual(state["commands"][-1]["status"], "delivered")
        self.assertEqual(state["events"][-1]["received_payload"]["semantic_payload"],
                         dict(actual_receiver_marker=2))
        collector.queue_command(dict(command_id="toggle", run=1, action="set_continuous", enabled=True))
        state = self.sample(collector, .3)
        self.assertTrue(state["continuous"])
        self.assertEqual(len(bridge.calls[-1]["bsm_messages"]), 4)
        self.assertEqual(state["commands"][-1]["status"], "applied")

    def test_one_snapshot_after_sync_reports_real_delivered_dropped_and_unknown(self):
        collector, bridge, updates = self.create(max_messages=3)
        bridge.on_sync = lambda request: self.assertTrue(all(
            row["status"] == "pending" for row in collector.snapshot()["events"]))

        def outcomes(request):
            metrics = []
            for index, message in enumerate(request["bsm_messages"]):
                metrics.append(dict(source_message_id=message["message_id"],
                    sender_id=message["sender_id"], receiver_id=message["receiver_id"],
                    delivered=index == 0, transmission_id=f"tx{index}", physical_transmission_count=1,
                    tx_time_s=0., rx_time_s=.01 if index == 0 else None, latency_ms=10. if index == 0 else None,
                    drop_reason=None if index == 0 else "out_of_range" if index == 1 else "pending_simu5g_delivery"))
            return dict(link_metrics=metrics, received_bsms=[])

        bridge.respond = outcomes
        updates_before = len(updates)
        state = self.sample(collector, .1)
        self.assertEqual([row["status"] for row in state["events"]], ["delivered", "dropped", "pending"])
        self.assertIsNone(state["events"][0]["received_payload"])
        self.assertEqual(state["counters"]["received"], 1)
        self.assertEqual(state["counters"]["dropped"], 1)
        self.assertEqual(state["counters"]["pending"], 1)
        self.assertEqual(state["counters"]["delivery_rate"], .5)
        self.assertIsNone(state["counters"]["physical_transmissions"])
        self.assertEqual(len(updates), updates_before + 1)
        self.assertEqual(updates[-1]["counters"]["pending"], 1)

    def test_grouped_pc5_receiver_ids_deduplicate_transmissions_and_rx_rows(self):
        collector, bridge, _ = self.create("sim5g_pc5", max_messages=3)

        def outcomes(request):
            first_by_sender, metrics, received = {}, [], []
            for message in request["bsm_messages"]:
                sender, receiver = message["sender_id"], message["receiver_id"]
                first = first_by_sender.setdefault(sender, message["message_id"])
                transmission = "pc5-group-" + str(sender)
                row = dict(message_id=transmission + ":rx:" + str(receiver), source_message_id=first,
                           transmission_id=transmission, sender_id=sender, receiver_id=receiver,
                           delivered=True, tx_time_s=0., rx_time_s=.012, latency_ms=12.,
                           physical_transmission_count=1)
                metrics.extend([row, dict(row)])
                received.extend([dict(row, rx_marker="actual payload"), dict(row, rx_marker="actual payload")])
            return dict(link_metrics=metrics, received_bsms=received)

        bridge.respond = outcomes
        state = self.sample(collector, .1)
        self.assertEqual(state["counters"]["pair_requests"], 3)
        self.assertEqual(state["counters"]["received"], 3)
        self.assertEqual(state["counters"]["physical_transmissions"], 2)
        self.assertEqual(state["counters"]["latency_p95_ms"], 12.)
        self.assertTrue(all(event["received_payload"]["rx_marker"] == "actual payload" for event in state["events"]))

    def test_abstract_receive_time_is_supported_without_claiming_physical_radio_tx(self):
        collector, bridge, _ = self.create("abstract", max_messages=1)

        def outcomes(request):
            message = request["bsm_messages"][0]
            row = dict(message_id=message["message_id"] + ":rx:" + str(message["receiver_id"]),
                       transmission_id=message["message_id"], sender_id=message["sender_id"],
                       receiver_id=message["receiver_id"], delivered=True, tx_time_s=0.,
                       receive_time_s=.02, physical_transmission_count=1)
            return dict(link_metrics=[row], received_bsms=[dict(row, received=True)])

        bridge.respond = outcomes
        state = self.sample(collector, .1)
        self.assertEqual(state["events"][0]["rx_time_s"], .02)
        self.assertEqual(state["events"][0]["latency_ms"], 20.)
        self.assertIsNone(state["counters"]["physical_transmissions"])
        self.assertEqual(state["counters"]["modeled_transmissions"], 1)
        self.assertEqual(state["transmission_counter_kind"], "analytical_logical")

    def test_malformed_stale_and_departed_commands_are_rejected_without_failing_run(self):
        collector, _, _ = self.create(continuous=False)
        self.sample(collector, .1)
        bad = [None, [], {}, dict(command_id="bad1", run=1, action=[]),
               dict(command_id="bad2", run=1.0, action="set_continuous", enabled=True),
               dict(command_id="bad3", run=2, action="set_continuous", enabled=True),
               self.command("bad4", sender_id=True, receiver_id=2),
               self.command("bad5", sender_id=1, receiver_id=1)]
        for command in bad:
            with self.subTest(command=command):
                self.assertEqual(collector.queue_command(command)["status"], "rejected")
        collector.queue_command(self.command("departed", sender_id=1, receiver_id=2))
        self.records = [vehicle(10, 0), vehicle(4, 10)]
        state = self.sample(collector, .2)
        self.assertEqual(state["commands"][-1]["status"], "rejected")
        self.assertIn("left", state["commands"][-1]["message"])
        self.assertEqual(state["state"], "active")

    def test_duplicate_pair_one_shots_are_deferred_not_merged_or_discarded(self):
        collector, bridge, _ = self.create(continuous=False, max_messages=1)
        self.sample(collector, .1)
        for identity in ("first", "second"):
            collector.queue_command(self.command(identity, sender_id=1, receiver_id=2))
        self.sample(collector, .2)
        self.assertEqual(len(bridge.calls[-1]["bsm_messages"]), 1)
        state = self.sample(collector, .3)
        self.assertEqual(len(bridge.calls[-1]["bsm_messages"]), 1)
        self.assertEqual([row["status"] for row in state["commands"]], ["delivered", "delivered"])
        self.assertEqual(state["counters"]["pair_requests"], 2)

    def test_finish_rejects_unsent_commands_and_new_run_has_isolated_ids_and_events(self):
        collector, _, updates = self.create(continuous=False)
        self.sample(collector, .1)
        collector.queue_command(self.command(sender_id=1, receiver_id=2))
        collector.sample(object(), .1, ego_vehicle_id=10)  # No new simulation interval.
        collector.finish_run()
        self.assertEqual(updates[-1]["state"], "finished")
        self.assertEqual(updates[-1]["commands"][-1]["status"], "rejected")
        self.assertEqual(collector.queue_command(self.command("closed", sender_id=1, receiver_id=2))["status"], "rejected")
        collector.start_run(self.directory / "second.jsonl",
                            SimpleNamespace(run_number=2, round_number=1, phase="attack", seed=33))
        state = self.sample(collector, .1)
        self.assertEqual(state["events"], [])
        self.assertEqual(state["commands"], [])
        self.assertGreater(state["ego_bridge_id"], 3)
        self.assertEqual(collector.queue_command(self.command("old", sender_id=1, receiver_id=2))["status"], "rejected")

    def test_network_failure_publishes_error_and_never_fabricates_drop_or_rx(self):
        collector, bridge, updates = self.create(continuous=False)
        self.sample(collector, .1)
        collector.queue_command(self.command(sender_id=1, receiver_id=2))

        def fail(request):
            raise RuntimeError("sidecar unavailable")

        bridge.respond = fail
        with self.assertRaisesRegex(RuntimeError, "sidecar unavailable"):
            self.sample(collector, .2)
        state = updates[-1]
        self.assertEqual(state["state"], "error")
        self.assertEqual(state["events"][-1]["status"], "pending")
        self.assertIsNone(state["events"][-1]["received_payload"])
        self.assertEqual(state["commands"][-1]["status"], "error")
        collector.finish_run()
        self.assertEqual(updates[-1]["state"], "error")

    def test_missing_sender_application_does_not_count_as_a_transmission(self):
        collector, bridge, _ = self.create("veins", max_messages=1)

        def outcomes(request):
            message = request["bsm_messages"][0]
            return dict(link_metrics=[dict(message_id=message["message_id"], sender_id=message["sender_id"],
                        receiver_id=message["receiver_id"], delivered=False, physical_transmission_count=1,
                        transmission_id="failed-injection", drop_reason="veins_sender_app_missing")],
                        received_bsms=[])

        bridge.respond = outcomes
        state = self.sample(collector, .1)
        self.assertEqual(state["counters"]["physical_transmissions"], 0)
        self.assertEqual(state["counters"]["dropped"], 1)

    def test_live_snapshot_is_bounded_and_json_safe_while_counters_keep_run_totals(self):
        collector, _, _ = self.create()
        for step in range(1, 32):
            self.sample(collector, step * .1)
        for index in range(30):
            collector.queue_command(dict(command_id=f"stale-{index}", run=42, action="set_continuous", enabled=False))
        state = collector.snapshot()
        self.assertEqual(len(state["events"]), 100)
        self.assertEqual(len(state["commands"]), 20)
        self.assertEqual(state["counters"]["pair_requests"], 124)
        self.assertEqual(state["counters"]["received"], 124)
        json.dumps(state, allow_nan=False)
        self.assertEqual(len({event["id"] for event in state["events"]}), 100)


if __name__ == "__main__":
    unittest.main()
