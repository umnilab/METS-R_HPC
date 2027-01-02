"""The native radio backends on real simulators.

    METSR_LIVE_TESTS=1 METSR_BRIDGE_DIR=<built bridge> python -m unittest metsr.tests.test_live_radio

On Windows the bridge runs inside WSL and ``METSR_BRIDGE_DIR`` is a path there.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import unittest

import metsr
from metsr import v2x
from metsr.clients.VeinsClient import VeinsClient
from metsr.errors import V2XError
from metsr.tests.live import LiveCase
from metsr.utils.dashboard.bridge_process import ManagedBridgeProcess

COUNTS = ("requested_deliveries", "received", "dropped", "pending", "duplicates", "late", "delivery_rate", "latency_p50_ms",
          "latency_p95_ms")


@unittest.skipUnless(os.environ.get("METSR_BRIDGE_DIR"), "needs a built radio bridge in METSR_BRIDGE_DIR")
class BridgeCase(LiveCase):
    backend = None

    def trial(self, seconds=20, **options):
        """Six vehicles drive on the seeded grid and broadcast twice per simulated second and more."""
        radio = metsr.V2X(self.backend, **{"seed": 7, "max_vehicles": 6, "max_pairs": 30, **options})
        with metsr.launch("four-zone", seed=42, output_dir=self.folder, v2x=radio, traffic={"vehicles": 12}) as session:
            session.advance_seconds(seconds)
        summary, trace = radio.summary(), v2x.read_trace(session.run_dir / "radio" / "trace.jsonl")
        self.assertEqual({key: summary[key] for key in COUNTS}, {**{key: summary[key] for key in COUNTS}, **{
            key: trace[key] for key in COUNTS if key in trace}}, "the summary has to agree with the packets")
        self.assertEqual(summary["requested_deliveries"], summary["received"] + summary["dropped"] + summary["pending"])
        start = json.loads(open(session.run_dir / "radio" / "trace.jsonl", encoding="utf-8").readline())
        self.assertEqual((start["implementation"], start["bridge"]["backend_implementation"]), (v2x.BACKENDS[self.backend][0],) * 2)
        return summary, trace, session.run_dir

    def check_repeats(self):
        """Two trials with fresh processes give the same packets, times and losses. One keeps the files of OMNeT++."""
        with ThreadPoolExecutor(2) as pool:
            (first, one, folder), (_, two, other) = pool.map(lambda keep: self.trial(native_results=keep), (False, True))
        self.assertNotEqual(folder, other)
        self.assertEqual(one, two)
        self.assertEqual([bool(list(run.glob("radio/bridge_0/generated/results/*"))) for run in (folder, other)], [False, True])
        self.assertGreater(first["received"], 50)
        self.assertTrue(list((folder / "radio" / "bridge_0").glob("*.log")), "the bridge's log belongs to the run")
        print(self.backend, {key: first[key] for key in COUNTS}, first["drop_reasons"],
              {key: value for key, value in first.items() if key.endswith("transmissions")})
        return first, one


class AbstractTest(BridgeCase):
    backend = "abstract"

    def test_repeated_trials_follow_the_formula(self):
        summary, trace = self.check_repeats()
        self.assertTrue(summary["modeled"])
        self.assertIn("modeled_transmissions", summary)
        delays = [packet["latency_ms"] for packet in trace["packets"] if packet["latency_ms"] is not None]
        # Base 8 ms, 300 bytes at 6 Mbit/s and 0.04 us each. At most 5 messages wait for one receiver within 300 m.
        self.assertGreaterEqual(min(delays), 8 + 0.4 + 0.012)
        self.assertLessEqual(max(delays), 8 + 0.4 + 0.012 + 5 * 0.35 + 0.6 + 0.002 + (15 + 2.5) * 0.013 + 0.25)


class VeinsTest(BridgeCase):
    backend = "veins"

    def test_repeated_trials_report_receptions(self):
        summary, _ = self.check_repeats()
        self.assertFalse(summary["modeled"])
        self.assertLess(summary["physical_transmissions"], summary["requested_deliveries"], "one broadcast serves several receivers")


class DirectCellularTest(BridgeCase):
    backend = "sim5g_pc5"

    def test_repeated_trials(self):
        summary, _ = self.check_repeats()
        self.assertFalse(summary["modeled"])
        self.assertGreater(summary["latency_p50_ms"], 1.0)

    def test_devices_run_out(self):
        with self.assertRaisesRegex(V2XError, "3 user devices"):
            self.trial(num_vehicles=3)


class CellularTest(BridgeCase):
    backend = "sim5g_uu"

    def test_repeated_trials(self):
        summary, _ = self.check_repeats()
        self.assertFalse(summary["modeled"])
        self.assertGreater(summary["latency_p50_ms"], 5.0, "every message takes an uplink and a downlink")


class ExternalBridgeTest(BridgeCase):
    backend = "abstract"

    def test_two_runs_share_a_bridge_that_someone_else_owns(self):
        owner = ManagedBridgeProcess({"backend": self.backend, "connect_timeout_s": 60, "request_timeout_s": 30,
                                      "bridge_dir": None, "managed_command": None, "managed_num_vehicles": 64},
                                     client_factory=lambda host, port, **options: VeinsClient(host=host, port=port, **options))
        self.addCleanup(owner.stop)
        owner.start(Path(self.folder) / "bridge", seed=7).close()
        place = {"host": owner.metadata["host"], "port": owner.metadata["port"], "seed": None}
        runs = [self.trial(5, **place) for _ in range(2)]
        for summary, trace, folder in runs:
            self.assertEqual((summary["late"], summary["unmatched"]), (0, 0))
            for packet in trace["packets"]:
                if packet["received_s"] is not None:
                    # The bridge clock goes on, but packets carry the time of their own simulation.
                    self.assertTrue(packet["sent_s"] < packet["received_s"] <= 5.0, packet)
            self.assertEqual(json.loads(open(folder / "radio" / "trace.jsonl", encoding="utf-8").readline())["owner"], "external")
        names = [{packet["transmission"] for packet in trace["packets"]} for _, trace, _ in runs]
        self.assertFalse(names[0] & names[1], "packets of two runs need different names")
        third = VeinsClient(host=place["host"], port=place["port"], auto_launch=False, connect_timeout=5)
        third.connect()  # Disconnecting twice did not stop it.
        third.close()


if __name__ == "__main__":
    unittest.main()
