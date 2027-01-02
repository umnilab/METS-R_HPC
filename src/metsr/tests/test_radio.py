"""The V2X radio with scripted bridges and the built-in model, on a fake simulator."""

import json
import math
import os
import sys
import time
import unittest
from unittest import mock

import metsr
from metsr import v2x
from metsr.errors import CommandRejectedError, ConfigurationError, V2XError
from metsr.experiments import Experiment
from metsr.tests.fake_modules import fake_modules
from metsr.tests.test_simulation import FakeCase
from metsr.utils.dashboard import bridge_process

A, B, C = "private:1", "private:2", "private:3"


class ScriptedBridge:
    """Decides the fate of each link with ``script(message, receiver)``.

    A fate is ``{"delay": ms}``, ``{"drop": reason}``, ``{"copies": n, "delay": ms}``
    or None for a packet that stays unresolved. ``extra`` rows are reported in the
    next exchange. Its clock starts at 100 s, like a bridge that has run before.
    """

    def __init__(self, script=lambda message, receiver: {"delay": 10.0}, implementation="metsr_builtin_analytical"):
        self.script, self.implementation = script, implementation
        self.bridge_info, self.now = {"backend_implementation": implementation}, 100.0
        self.exchanges, self.extra, self.closed = [], [], 0

    def connect(self):
        pass

    def close(self):
        self.closed += 1

    def sync_tick(self, tick, vehicles, bsm_messages=(), attacks=None, duration_s=0.1):
        self.exchanges.append({"vehicles": vehicles, "messages": list(bsm_messages)})
        received, metrics = self.extra, []
        self.extra = []
        for message in bsm_messages:
            for receiver in message["expected_receiver_ids"]:
                fate = self.script(message, receiver)
                row = {"message_id": message["message_id"], "receiver_id": receiver, "tx_time_s": self.now}
                if fate is None:
                    metrics.append({**row, "delivered": False, "drop_reason": "pending_at_tick_end"})
                elif "drop" in fate:
                    metrics.append({**row, "delivered": False, "drop_reason": fate["drop"]})
                else:
                    arrival = {**message, **row, "rx_time_s": self.now + fate["delay"] / 1000, "latency_ms": fate["delay"]}
                    received += [arrival] * fate.get("copies", 1)
                    metrics.append({**row, "delivered": True, "latency_ms": fate["delay"]})
        start, self.now = self.now, self.now + duration_s
        return {"received_bsms": received, "link_metrics": metrics, "tick_start_time_s": start,
                "backend_implementation": self.implementation}


class RadioCase(FakeCase):
    def start(self, bridge=None, places={1: 0, 2: 100, 3: 200}, launch=None, **options):
        """Launch with vehicles at the given meters and a radio that sends only on request."""
        self.radio = metsr.V2X(**{"traffic": "none", "bridge": bridge, **options})
        self.server = self.simulators()
        self.session = self.launch(**(launch or {}))
        self.addCleanup(self.session.close)
        for vehicle, meters in places.items():
            self.server[0].place(meters, vehicle)
        self.session.attach_radio(self.radio)
        return self.radio


class DeliveryTest(RadioCase):
    def test_a_packet_arrives_when_the_clock_has_passed_its_reception(self):
        for delay, first in ((10.0, 1), (200.0, 1), (250.0, 2), (650.0, 4)):
            with self.subTest(delay=delay):
                radio = self.start(ScriptedBridge(lambda *_: {"delay": delay}))
                self.session.tick()  # Vehicles are known after the first exchange.
                radio.send_bsm((True, 1), (True, 2), {"text": "hello"})
                self.session.tick()  # Sent at tick 2, 0.4 s.
                for ticks in range(1, 6):
                    self.assertEqual(len(radio.inbox((True, 2))), int(ticks > first), f"{ticks - 1} ticks after sending")
                    self.session.tick()
                packet = radio.inbox((True, 2))[0]
                self.assertAlmostEqual(packet.received_s, 0.4 + delay / 1000)
                self.assertEqual((packet.sender, packet.status, packet.payload["application"]), (A, "received", {"text": "hello"}))
                self.assertEqual(radio.inbox((True, 1)), [])

    def test_the_delivery_rate_counts_resolved_links_only(self):
        fates = iter([{"delay": 5.0}, {"delay": 5.0}, {"drop": "collision"}, {"delay": 5.0}, None, None])
        radio = self.start(ScriptedBridge(lambda *_: next(fates)))
        self.session.tick()
        self.assertIsNone(radio.summary()["delivery_rate"])
        for _ in range(6):
            radio.send_bsm(A, B)
        self.session.tick(3)
        summary = radio.summary()
        self.assertEqual([summary[key] for key in ("requested_deliveries", "received", "dropped", "pending", "delivery_rate")],
                         [6, 3, 1, 2, 0.75])
        self.assertEqual(summary["drop_reasons"], {"collision": 1})
        self.session.close()
        trace = v2x.read_trace(self.session.run_dir / "radio" / "trace.jsonl")
        self.assertEqual([trace[key] for key in ("requested_deliveries", "received", "dropped", "pending", "delivery_rate")],
                         [6, 3, 1, 2, 0.75], "packets on their way at the end stay pending")

    def test_a_packet_counts_once_however_often_it_is_reported(self):
        bridge = ScriptedBridge(lambda *_: {"delay": 5.0, "copies": 3})
        radio = self.start(bridge)
        self.session.tick()
        radio.send_bsm(A, B)
        self.session.tick()
        message = bridge.exchanges[-1]["messages"][0]
        bridge.extra = [{**message, "receiver_id": 2, "rx_time_s": 100.5, "tx_time_s": 100.4}]
        self.session.tick(2)
        summary = radio.summary()
        self.assertEqual((summary["received"], summary["duplicates"], len(radio.inbox(B))), (1, 3, 1))

    def test_packets_are_ordered_by_arrival(self):
        delays = iter([180.0, 20.0])
        radio = self.start(ScriptedBridge(lambda *_: {"delay": next(delays)}))
        self.session.tick()
        first, second = radio.send_bsm(A, B, {"n": 1}), radio.send_bsm(A, B, {"n": 2})
        self.assertNotEqual(first["command_id"], second["command_id"])
        self.session.tick(3)
        self.assertEqual([packet.payload["application"]["n"] for packet in radio.inbox(B)], [2, 1])
        self.assertEqual([packet.payload["application"]["n"] for packet in radio.inbox(B, since_s=0.5)], [1])

    def test_unknown_and_old_packets_are_counted_apart(self):
        bridge = ScriptedBridge()
        radio = self.start(bridge)
        self.session.tick()
        radio.send_bsm(A, B)
        self.session.tick(2)
        old = bridge.exchanges[-2]["messages"][0]
        self.session.reset()
        self.server[0].place(0, 1), self.server[0].place(100, 2)
        bridge.extra = [{**old, "receiver_id": 2, "rx_time_s": 101.0}, {"message_id": "nonsense", "receiver_id": 2},
                        {"receiver_id": None}]
        self.session.tick(2)
        summary = radio.summary()
        self.assertEqual((summary["late"], summary["unmatched"], summary["received"], radio.inbox(B)), (1, 2, 0, []))

    def test_packet_backends_that_rename_transmissions(self):
        class Renaming(ScriptedBridge):
            def sync_tick(self, **request):
                reply = super().sync_tick(**request)
                for row in reply["received_bsms"] + reply["link_metrics"]:
                    row.update(source_message_id=row["message_id"], transmission_id="veins:7", physical_transmission_count=1)
                return reply
        radio = self.start(Renaming(implementation="veins_80211p_phy_mac"), backend="veins")
        self.session.tick()
        radio.broadcast(A)
        self.session.tick(2)
        summary = radio.summary()
        self.assertEqual((summary["received"], summary["physical_transmissions"], summary["unmatched"]), (2, 1, 0))
        self.assertFalse(summary["modeled"])


class RecipientTest(RadioCase):
    def test_broadcast_reaches_everybody_in_range(self):
        bridge = ScriptedBridge()
        radio = self.start(bridge, {1: 0, 2: 100, 3: 299, 4: 500}, radius_m=300)
        self.session.tick()
        radio.broadcast(A, {"warning": "ice"})
        self.session.tick(2)
        message = next(item["messages"][0] for item in bridge.exchanges if item["messages"])
        self.assertEqual((message["receiver_id"], len(message["expected_receiver_ids"])), (-1, 2))
        self.assertEqual([len(radio.inbox(f"private:{number}")) for number in (1, 2, 3, 4)], [0, 1, 1, 0])
        self.assertEqual(len({packet.transmission for packet in radio.outbox(A)}), 1)

    def test_a_sender_learns_what_became_of_a_message(self):
        radio = self.start(ScriptedBridge(), {1: 0, 2: 100, 3: 900}, radius_m=300)
        self.assertEqual(radio.vehicles, [])
        self.session.tick()
        self.assertEqual(radio.vehicles, ["private:1", "private:2", "private:3"])
        sent, lonely, unknown = radio.broadcast(A), radio.broadcast("private:3"), radio.send_bsm("private:77", A)
        self.assertEqual({item["status"] for item in (sent, lonely, unknown)}, {"queued"})
        self.session.tick(2)
        self.assertEqual([(item["status"], item["message"]) for item in (sent, lonely, unknown)],
                         [("sent", "Sent to 1 receiver"), ("rejected", "Nobody is within range"),
                          ("rejected", "The sender or receiver has left the radio's selection")])
        summary = radio.summary()
        self.assertEqual((summary["manual_messages"], summary["rejected_messages"]), (1, 2))

    def test_automatic_traffic(self):
        # Vehicles at 0, 100, 200 and 500 m. Within 150 m are the pairs 1-2 and 2-3.
        for traffic, links in (("broadcast", 4), ("all-pairs", 4), ("ego-neighbors", 4), ("none", 0)):
            with self.subTest(traffic=traffic):
                bridge = ScriptedBridge()
                self.start(bridge, {1: 0, 2: 100, 3: 200, 4: 500}, traffic=traffic, radius_m=150, ego=(True, 2))
                self.session.tick()
                messages = bridge.exchanges[-1]["messages"]
                self.assertEqual(sum(len(message["expected_receiver_ids"]) for message in messages), links)
                if traffic == "broadcast":
                    self.assertEqual(len(messages), 3)

    def test_an_ego_that_leaves_ends_its_traffic(self):
        bridge = ScriptedBridge()
        self.start(bridge, {1: 0, 2: 990}, traffic="ego-neighbors", ego=(True, 2), radius_m=2000)
        self.session.tick(10)
        self.assertEqual([len(item["messages"]) for item in bridge.exchanges], [2, 2, 2, 2, 2, 0, 0, 0, 0, 0, 0])

    def test_private_and_public_vehicles_with_one_number(self):
        radio = self.start(ScriptedBridge(), {3: 0})
        self.server[0].place(50, 3, private=False)
        self.session.tick()
        radio.send_bsm((True, 3), (False, 3))
        self.session.tick(2)
        self.assertEqual((len(radio.inbox("public:3")), len(radio.inbox("private:3"))), (1, 0))
        self.assertEqual(v2x.address({"private_veh": False, "vehicleId": 3}), "public:3")

    def test_a_station_receives(self):
        radio = self.start(ScriptedBridge(), {1: 100}, traffic="broadcast", stations={"north": (120, 0, 5)})
        self.session.tick(3)
        self.assertEqual([packet.sender for packet in radio.inbox("station:north")], [A] * 3)
        self.assertEqual(radio.outbox("station:north"), [], "a station only listens")

    def test_departed_vehicles_and_empty_roads(self):
        bridge = ScriptedBridge()
        radio = self.start(bridge, {1: 0, 2: 996})
        self.session.tick(4)
        radio.send_bsm(A, B)
        radio.broadcast(A)
        self.session.tick()
        self.assertEqual([item["status"] for item in radio.snapshot()["commands"]], ["rejected", "rejected"])
        self.server[0].vehicles.clear()
        self.session.tick(2)
        self.assertEqual((radio.state, bridge.exchanges[-1]), ("running", {"vehicles": [], "messages": []}))

    def test_limits(self):
        bridge = ScriptedBridge()
        radio = self.start(bridge, {number: number * 10 for number in range(1, 7)}, traffic="broadcast", max_vehicles=5,
                           max_pairs=9)
        self.session.tick(5)
        self.assertEqual({len(item["vehicles"]) for item in bridge.exchanges}, {5})
        senders = [tuple(message["sender_id"] for message in item["messages"]) for item in bridge.exchanges]
        self.assertEqual({len(item) for item in senders}, {2}, "a message to 4 others takes 4 of 9 links")
        self.assertEqual({sender for item in senders for sender in item}, {1, 2, 3, 4, 5}, "everybody gets a turn")
        for _ in range(64):
            radio.send_bsm(A, B)
        with self.assertRaisesRegex(V2XError, "queue is full"):
            radio.send_bsm(A, B)

    def test_a_cellular_radio_that_runs_out_of_devices(self):
        with self.assertRaisesRegex(V2XError, "2 user devices"):
            self.start(ScriptedBridge(implementation="simu5g_lte_d2d_pc5"), backend="sim5g_pc5", num_vehicles=2)
            self.session.tick()


class FailureTest(RadioCase):
    def test_the_wrong_backend_is_refused(self):
        with self.assertRaisesRegex(V2XError, "needs veins_80211p_phy_mac, but the bridge reported simu5g_cellular_uu in its handshake"):
            self.start(ScriptedBridge(implementation="simu5g_cellular_uu"), backend="veins")
        bridge = ScriptedBridge()
        self.start(bridge)
        bridge.implementation = "abstract_event_profile"  # Changes its mind after the handshake.
        with self.assertRaisesRegex(V2XError, "in its exchange"):
            self.session.tick()

    def test_a_failing_exchange_stops_the_run_or_is_reported(self):
        def broken(message, receiver):
            raise TimeoutError("no reply within 30 s")
        self.start(ScriptedBridge(broken), traffic="broadcast")
        with self.assertRaisesRegex(V2XError, "exchange at 0 s failed: no reply"):
            self.session.tick(3)
        radio = self.start(ScriptedBridge(broken), traffic="broadcast", on_failure="continue")
        self.session.tick(3)
        self.assertEqual((self.session.current_tick, radio.state, radio.summary()["error"]), (3, "failed", "no reply within 30 s"))
        with self.assertRaisesRegex(V2XError, "The radio is failed"):
            radio.send_bsm(A, B)
        self.session.close()
        kinds = [json.loads(line)["type"] for line in (self.session.run_dir / "radio" / "trace.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertIn("failure", kinds)

    def test_a_radio_that_cannot_start_stops_the_simulator(self):
        started = self.simulators()
        for options in ({"codec": "uper"}, {"backend": "veins", "bridge": ScriptedBridge()}):
            with self.subTest(options=options), self.assertRaises((V2XError, ConfigurationError)):
                self.launch(v2x=metsr.V2X(**options))
            self.assertEqual(started[-1].handles.stopped, 1)

    def test_a_bridge_that_ends_at_once_is_not_awaited(self):
        started, begin = self.simulators(), time.monotonic()
        program = "print('Loading'); print('<!> Error: Cannot load library metsr_veins_bridge'); print('End.'); raise SystemExit(3)"
        with self.assertRaisesRegex(V2XError, "ended with exit code 3. <!> Error: Cannot load library metsr_veins_bridge. Native log: .*native.log"):
            self.launch(v2x=metsr.V2X("abstract", command=[sys.executable, "-c", program]))
        self.assertLess(time.monotonic() - begin, 20)
        self.assertEqual(started[-1].handles.stopped, 1)

    def test_files_of_the_native_simulator_are_kept_on_request_only(self):
        program = ("from pathlib import Path; folder = Path('generated/results'); folder.mkdir(parents=True); "
                   "(folder / 'General.vec').write_text('version 3'); raise SystemExit('Error: enough')")

        def command(*_):
            return [sys.executable, "-c", program], dict(os.environ)
        self.simulators()
        for keep in (False, True):
            with self.subTest(keep=keep), mock.patch.object(v2x, "backend_problem", lambda *_: None), mock.patch.multiple(
                    bridge_process, launch_problem=lambda _: None, wsl_launch_command=command, builtin_launch_command=command):
                with self.assertRaisesRegex(V2XError, "Error: enough"):
                    self.launch(v2x=metsr.V2X("abstract", native_results=keep))
                self.assertEqual(len(list(self.folder.glob("*/radio/bridge_0/generated/results/*"))), int(keep))

    def test_a_build_without_the_sources_is_explained(self):
        built = self.folder / "built" / "out" / "gcc-release" / "libmetsr_veins_bridge.so"
        built.parent.mkdir(parents=True)
        built.touch()
        options = {"backend": "abstract", "bridge_dir": str(self.folder / "built")}
        with mock.patch.object(bridge_process, "__file__", str(self.folder / "site-packages/metsr/utils/dashboard/bridge_process.py")):
            with self.assertRaisesRegex(RuntimeError, "not the sources of the bridge. Set v2x.bridge_dir or METSR_BRIDGE_DIR to the whole omnetpp_bridge folder"):
                bridge_process._locate(options)

    def test_settings(self):
        cases = [({"backend": "wifi"}, "backend"), ({"traffic": "some"}, "traffic"), ({"traffic": "ego-neighbors"}, "ego="),
                 ({"interval_s": 0}, "interval_s"), ({"radius_m": -1}, "radius_m"), ({"max_pairs": True}, "max_pairs"),
                 ({"model": {"rang_m": 5}}, "rang_m"), ({"backend": "veins", "model": {"range_m": 5}}, "built-in radio only"),
                 ({"backend": "veins", "host": "localhost"}, "both host= and port="), ({"base_station": (0, 0, 25)}, "cellular"),
                 ({"native_results": True}, "OMNeT"), ({"on_failure": "retry"}, "on_failure")]
        for options, message in cases:
            with self.subTest(options=options), self.assertRaisesRegex(ConfigurationError, message):
                metsr.V2X(**options)
        with self.assertRaisesRegex(ConfigurationError, "whole number"):
            Experiment(v2x={"interval_s": 0.3}).resolve()

    def test_one_radio_per_session(self):
        radio = self.start(ScriptedBridge())
        with self.assertRaisesRegex(V2XError, "already belongs"):
            self.session.attach_radio(radio)


class StandInSchema:
    """Plays a compiled J2735 schema, which is licensed. Packs a value as JSON and refuses speeds beyond ``limit``."""

    types = {"BasicSafetyMessage": None}

    def __init__(self, limit=8191):
        self.limit = limit

    def encode(self, name, value, check_types, check_constraints):
        if value["coreData"]["speed"] > self.limit:
            raise ValueError(f"speed {value['coreData']['speed']} is out of range")
        return json.dumps(value, default=bytes.hex).encode()

    def decode(self, name, data):
        return json.loads(data)


class UperTest(RadioCase):
    def schema(self, compiled):
        """Install a stand-in for asn1tools and return a schema file."""
        from types import SimpleNamespace
        module = SimpleNamespace(compile_files=lambda files, codec, numeric_enums: compiled)
        patched = fake_modules(asn1tools=module)
        patched.__enter__()
        self.addCleanup(patched.__exit__, None, None, None)
        path = self.folder / "stand-in.asn"
        path.write_text("-- not the real schema", encoding="utf-8")
        return str(path)

    def test_encoded_messages_travel_and_come_back(self):
        files = self.schema(StandInSchema())
        radio = self.start(traffic="none", codec="uper", asn1_files=[files], seed=3)
        self.session.tick()
        radio.send_bsm(A, B)
        self.session.tick(3)
        packet, = radio.inbox(B)
        self.assertEqual((packet.received["message_standard"], packet.received["payload_encoding"], packet.received["j2735_decode_status"]), ("SAE J2735", "uper", "ok"))
        self.assertEqual(packet.received["j2735_decoded"]["coreData"]["speed"], 500, "10 m/s in steps of 0.02 m/s")
        size = packet.received["wire_payload"]["byte_length"]
        self.assertEqual(packet.received["payload_bytes"], size)
        self.assertNotEqual(size, 300, "the radio models the real size, not the nominal one")
        self.session.close()
        start = json.loads((self.session.run_dir / "radio" / "trace.jsonl").read_text(encoding="utf-8").splitlines()[0])
        self.assertEqual(start["options"]["codec"], "uper")

    def test_a_message_that_the_schema_cannot_express(self):
        files = self.schema(StandInSchema(limit=100))
        radio = self.start(codec="uper", asn1_files=[files])
        self.session.tick()
        radio.send_bsm(A, B)
        with self.assertRaisesRegex(V2XError, "Could not encode J2735 BasicSafetyMessage message .*speed 500 is out of range"):
            self.session.tick(2)

    def test_what_is_missing_is_named(self):
        for options, message in (({}, "requires user-supplied ASN.1 files"), ({"asn1_files": ["gone.asn"]}, "do not exist: gone.asn")):
            with self.subTest(message), self.assertRaisesRegex(V2XError, message):
                self.start(codec="uper", **options)


class CommandTest(RadioCase):
    def request(self, **changes):
        return {"action": "send", "run_id": self.session.run_id, "epoch": self.session.epoch, "command_id": "c1", "sender": A,
                "receiver": B, "payload": {"text": "hi"}, **changes}

    def test_messages_from_the_page(self):
        radio = self.start(ScriptedBridge())
        self.session.control.interactive = True
        self.session.tick()
        self.assertEqual(radio.command(self.request())["status"], "queued")
        self.assertEqual(radio.command(self.request())["status"], "queued")
        self.session.tick(2)
        self.assertEqual((radio.command(self.request())["status"], len(radio.inbox(B))), ("sent", 1))
        self.assertEqual(radio.command(self.request(command_id="c2", action="traffic", value="broadcast"))["status"], "applied")
        self.session.tick(2)
        self.assertGreater(radio.summary()["requested_deliveries"], 1)

    def test_messages_that_are_refused(self):
        radio = self.start(ScriptedBridge())
        self.session.control.interactive = True
        self.session.tick()
        for changes, message in (({"run_id": "old"}, "earlier run"), ({"epoch": 5}, "earlier run or episode"),
                                 ({"sender": "private:99"}, "not in the radio's selection"), ({"receiver": A}, "same"),
                                 ({"action": "jam"}, "Unknown radio command"), ({"action": "traffic", "value": "ego-neighbors"}, "Traffic")):
            with self.subTest(changes=changes), self.assertRaisesRegex(CommandRejectedError, message):
                radio.command(self.request(**changes))
        self.session.control.interactive = False
        with self.assertRaisesRegex(CommandRejectedError, "read-only"):
            radio.command(self.request())

    def test_episodes_do_not_share_messages(self):
        radio = self.start(ScriptedBridge())
        self.session.tick()
        radio.send_bsm(A, B)
        self.session.tick(2)
        self.session.reset()
        self.assertEqual((radio.inbox(B), radio.pending, radio.summary()["received"]), ([], 0, 0))
        self.server[0].place(0, 1), self.server[0].place(100, 2)
        self.session.tick()
        radio.send_bsm(A, B)
        self.session.tick(2)
        self.session.close()
        path = self.session.run_dir / "radio" / "trace.jsonl"
        self.assertEqual([v2x.read_trace(path, epoch)["packets"][0]["transmission"] for epoch in (0, 1)], ["0:1", "1:1"])


class BuiltinTest(RadioCase):
    def run_once(self, seed):
        radio = self.start(None, {number: number * 60 for number in range(1, 9)}, traffic="broadcast", seed=seed)
        self.session.tick(60)
        self.session.close()
        return radio, v2x.read_trace(self.session.run_dir / "radio" / "trace.jsonl")

    def test_a_seed_repeats_every_packet(self):
        (first, trace), (_, again), (other_radio, other) = self.run_once(5), self.run_once(5), self.run_once(6)
        self.assertEqual(trace, again)
        self.assertNotEqual([packet["latency_ms"] for packet in trace["packets"]], [packet["latency_ms"] for packet in other["packets"]])
        summary = first.summary()
        for key in ("requested_deliveries", "received", "dropped", "pending", "delivery_rate", "latency_p50_ms", "latency_p95_ms"):
            self.assertEqual(trace[key], summary[key], key)
        self.assertGreater(summary["received"], 1000)
        with self.subTest("run.json keeps the choices and the totals"):
            saved = metsr.load_run(self.session.run_dir).manifest["radio"]
            self.assertEqual(saved, json.loads(json.dumps({"options": {**other_radio.options(), "seed": 6}, **other_radio.summary()})))
            self.assertEqual((saved["options"]["backend"], saved["state"], saved["error"]), ("builtin", "stopped", None))

    def test_delays_stay_within_the_formula(self):
        radio = v2x.BuiltinRadio(seed=1)
        # One link of 100 m, 300 bytes, nobody else: 8 + 0.012 + 0.4 + 0.2 ms, light delay, and up to 15 slots and 0.25 ms.
        least = 8 + 300 * 0.04 / 1000 + 300 * 8 / 6000 + 100 / 299_792.458 + 100 * 2 / 1000
        delays = [radio.latency_ms(1, 0, 300, 100.0) for _ in range(5000)]
        self.assertGreaterEqual(min(delays), least)
        self.assertLessEqual(max(delays), least + 15 * 0.013 + 0.25)
        self.assertAlmostEqual(sum(delays) / len(delays), least + 15 * 0.013 / 2 + 0.125, delta=0.01)
        self.assertAlmostEqual(radio.latency_ms(1, 3, 300, 100.0) - least, 3 * 0.35, delta=15 * 0.013 + 0.25)

    def test_losses_follow_the_formula(self):
        radio = v2x.BuiltinRadio(seed=2)
        self.assertEqual((radio.error_rate(1, 0), radio.error_rate(1, 1000), radio.error_rate(1, 1000.1)), (0, 0.05, 1.0))
        self.assertAlmostEqual(radio.error_rate(11, 500), 10 * 0.0002 + 0.05 / 4)
        self.assertEqual(radio.error_rate(10_000, 0), 0.95)
        heavy = v2x.BuiltinRadio(seed=2, loss_at_range=0.5)
        vehicles = [{"vehicle_id": 1, "x": 0, "y": 0}, {"vehicle_id": 2, "x": 800, "y": 0}]
        lost = 0
        for tick in range(4000):
            message = {"message_id": f"0:{tick}", "sender_id": 1, "expected_receiver_ids": [2]}
            lost += sum(row["delivered"] is False for row in heavy.sync_tick(tick, vehicles, [message], duration_s=1.0)["link_metrics"])
        expected = 0.5 * 0.8 ** 2
        self.assertAlmostEqual(lost / 4000, expected, delta=4 * math.sqrt(expected * (1 - expected) / 4000))

    def test_quantiles(self):
        self.assertEqual(v2x.latency_summary([]), {"latency_p50_ms": None, "latency_p95_ms": None, "latency_count": 0})
        summary = v2x.latency_summary([10, 20, 30, 40, 50])
        self.assertEqual((summary["latency_p50_ms"], summary["latency_p95_ms"]), (30, 48))

    def test_an_interval_that_no_tick_fits(self):
        radio = self.start(None, launch={"sim_step_size": 0.3})
        self.assertAlmostEqual(radio.interval_s, 0.3)
        self.session.close()
        radio = self.start(None, launch={"sim_step_size": 0.05})
        self.assertAlmostEqual(radio.interval_s, 0.1)
        self.session.tick(20)
        self.assertEqual(radio.summary()["exchanges"], 11)


if __name__ == "__main__":
    unittest.main()
