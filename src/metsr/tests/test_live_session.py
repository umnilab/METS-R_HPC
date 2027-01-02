"""Sessions on a real simulator. Set METSR_LIVE_TESTS=1 to run them.

METSR_UPDATE_REFERENCE=1 rewrites the stored reference run, for a new tested simulator image.
"""

import csv
import hashlib
import json
import os
from pathlib import Path
import unittest
import xml.etree.ElementTree as ET

import metsr
from metsr import resources
from metsr.simulation import TESTED_IMAGE
from metsr.state import RideHailingEvents
from metsr.tests.live import BACKEND, LiveCase, running

REFERENCE = Path(__file__).with_name("fixtures") / "reference.json"


class AttachTest(LiveCase):
    def test_attaching_twice_continues_one_clock_and_leaves_the_server(self):
        with metsr.launch("four-zone", seed=1, backend=BACKEND, output_dir=self.folder) as owner:
            owner.generate_trip_between_roads([7], ["E00_01"], ["E33_32"])
            owner.tick(30)
            port, container = owner.client.port, owner.handles[0].identifier
            owner.client.ws.close()  # The server takes one client at a time.
            for tick in (30, 40):
                with metsr.connect(port=port, config="four-zone") as attached:
                    self.assertEqual((attached.current_tick, attached.owns_server), (tick, False))
                    self.assertEqual(list(attached.snapshot().vehicles), [(True, 7)])
                    attached.advance_seconds(2)
            self.assertTrue(running(container), "closing an attached session must leave the simulator running")
            with metsr.connect(port=port, run_dir=owner.run_dir) as attached:
                self.assertEqual((attached.current_tick, attached.step_size), (50, 0.2))
        self.assertFalse(running(container))


class LifecycleTest(LiveCase):
    def test_dead_end_dropoff_and_pickup(self):
        # Split the two sides of the west arm so SIM cannot add a U-turn.
        network = ET.parse(resources.data_root() / "Synthetic/Intersection/facility/road/Intersection.net.xml")
        west = network.find("junction[@id='W']")
        terminal = ET.SubElement(network.getroot(), "junction", west.attrib)
        terminal.set("id", "terminal")
        west.set("incLanes", "")
        network.find("edge[@id='W_out']").set("to", "terminal")
        path = Path(self.folder) / "dead-end.net.xml"
        network.write(path, encoding="utf-8", xml_declaration=True)
        with self.launch("intersection", network_file=str(path), seed=9,
                         dispatching_controlled_by_control_apis=True, enable_aggregate_write=True) as session:
            session.tick()
            self.assertEqual(session.query_road("W_out")["data"][0]["downstreamIds"], [])
            reply = session.add_taxi_requests_between_roads(
                ["E_in", "W_out", "E_in"], ["W_out", "N_out", "N_out"], [1, 2, 3])
            dropoff, pickup, cancelled = reply["data"]
            self.assertEqual(dropoff["status"], "ok")
            self.assertEqual(cancelled["status"], "ok")
            self.assertEqual(session.query_capabilities()["taxiPickupLocation"], "roadEntry")
            self.assertEqual((reply["status"], pickup["status"], pickup["action"]),
                             ("partial", "error", "notServable"))
            session.cancel_requests(cancelled["requestId"], zoneID=0)
            events = session.advance(2, RideHailingEvents(session))
            self.assertCountEqual([(e["requestID"], e["type"]) for e in events],
                                  [(pickup["requestId"], "notServable"), (cancelled["requestId"], "cancellation")])
            pending = session.query_pending_requests()["data"]
            self.assertEqual([row["requestId"] for row in pending], [dropoff["requestId"]])
        log, = session.run_dir.rglob("RequestLog*.csv")
        with log.open(encoding="utf-8", newline="") as stream:
            self.assertCountEqual([(int(row["requestID"]), row["status"]) for row in csv.DictReader(stream)],
                                  [(dropoff["requestId"], "waiting"), (pickup["requestId"], "not servable"),
                                   (cancelled["requestId"], "left")])

    def test_new_requests_are_counted_before_the_next_zone_refresh(self):
        with self.launch("four-zone", seed=7, record=1, dispatching_controlled_by_control_apis=True) as session:
            origin, destination = session.zones["southwest"], session.zones["northeast"]
            session.tick()
            for passengers in (1, 2, 1, 2, 1):
                session.add_taxi_requests(origin, destination, passengers)
            pending = session.query_pending_requests(zoneID=origin)["data"]
            self.assertEqual(len(pending), 5)
            self.assertEqual(session.totals()["waiting_requests"], 5)
            session.tick(4)
            session.cancel_requests(pending[0]["requestId"], zoneID=origin)
            self.assertEqual(session.totals()["waiting_requests"], 4)
            session.tick(5)
        run = metsr.load_run(session.run_dir)
        self.assertEqual(run.series("waiting_requests"), [[0, 0], [1, 5], [2, 4]])

    def test_start_reset_and_stop_ten_times(self):
        traces, containers = [], []
        for _ in range(5):
            with metsr.launch("four-zone", seed=3, backend=BACKEND, output_dir=self.folder) as session:
                containers.append(session.handles[0].identifier)
                for _ in range(2):
                    session.generate_trip_between_roads([1, 2], ["E00_01", "E33_32"], ["E33_32", "E00_01"])
                    session.tick(100)
                    traces.append(json.dumps(session.snapshot().records, sort_keys=True))
                    session.reset()
        self.assertEqual(len(set(traces)), 1, "equal seeds have to give equal vehicles")
        self.assertEqual([running(item) for item in containers], [False] * 5)

    def test_town05(self):
        with metsr.launch("town05", seed=1, backend=BACKEND, output_dir=self.folder) as session:
            container = session.handles[0].identifier
            roads = session.query_road()["roadIds"]
            session.generate_trip_between_roads([1], [roads[0]], [roads[-1]])
            session.tick(20)
            self.assertEqual(session.current_tick, 20)
            self.assertTrue(session.snapshot().records or session.query_vehicle([1], private_veh=True)["data"])
        self.assertFalse(running(container))
        self.assertEqual(json.loads((session.run_dir / "run.json").read_text(encoding="utf-8"))["status"], "completed")


class ReferenceTest(LiveCase):
    """Traffic, ride requests and radio messages of one seed, compared with an earlier recording."""

    def describe(self, settings, seconds):
        with metsr.launch(backend=BACKEND, output_dir=self.folder, **settings) as session:
            session.advance_seconds(seconds)
            vehicle = session.snapshot().records[0]
        run = metsr.load_run(session.run_dir)
        recorded = run.trajectory()
        packets = [json.loads(line) for line in next((run.path / "radio").glob("*.jsonl")).read_text(encoding="utf-8").splitlines()]
        return {
            "ticks": session.current_tick,
            "last_sample": run.metrics[-1],
            "radio": {name: value for name, value in session.radio.summary().items() if name != "error"},
            "fields": {"metrics": list(run.metrics[0]), "vehicle": sorted(vehicle), "packets": sorted({name for line in packets for name in line})},
            "sha256": {
                "metrics": hashlib.sha256(json.dumps(run.metrics).encode()).hexdigest(),
                "packet order": hashlib.sha256(json.dumps([[line.get(name) for name in ("tick", "type", "packet", "sender", "receiver", "reason")] for line in packets]).encode()).hexdigest(),
                "positions": [hashlib.sha256((run.path / recorded["metsr"]["folder"] / chunk["file"]).read_bytes()).hexdigest() for chunk in recorded["chunks"]]}}

    def test_the_stored_run_is_repeated(self):
        stored = json.loads(REFERENCE.read_text(encoding="utf-8"))
        found = json.loads(json.dumps(self.describe(stored["settings"], stored["seconds"])))
        if os.environ.get("METSR_UPDATE_REFERENCE") == "1":
            stored.update(image=os.environ.get("METSR_DOCKER_IMAGE") or TESTED_IMAGE, expected=found)
            REFERENCE.write_text(json.dumps(stored, indent=1) + "\n", encoding="utf-8", newline="\n")
        self.maxDiff = None
        self.assertEqual(found, stored["expected"])


class FallbackTest(LiveCase):
    def test_polling_equals_the_journal(self):
        """Older simulators have no combined request. Following requests one by one has to give the same decisions."""
        episodes = {}
        for method in ("journal", "polling"):
            env = self.make("TaxiDispatch-v0", horizon_seconds=1200.0, requests_per_hour=240)  # More than six taxis can serve.
            policy = metsr.get_policy("nearest-taxi").bind(env)
            observation, _ = env.reset(seed=3)
            env.events.method = method
            steps, ended = [], False
            while not ended:
                action = policy.predict(observation)[0]
                observation, _, _, ended, info = env.step(action)
                terms = {name: value for name, value in info["reward_terms"].items() if name != "waiting_min"}
                steps.append((action.tolist(), terms, info["action"]))
            self.assertEqual(env.events.method, method)
            requests = {key: {name: item[name] for name in ("released", "taxi", "picked_up", "state")} for key, item in env.ledger.requests.items()}
            episodes[method] = steps, requests, info["metrics"]
        (steps, requests, journal), (same_steps, same_requests, polling) = episodes.values()
        self.assertEqual(same_steps, steps)
        self.assertEqual(same_requests, requests)
        self.assertGreater(min(journal["completed"], journal["abandoned"]), 0)
        self.assertGreaterEqual(polling["mean_wait_min"], journal["mean_wait_min"])
        self.assertLess(polling["mean_wait_min"] - journal["mean_wait_min"], journal["abandoned"] / journal["requests"] * 10 / 60, "an abandoned request is noticed up to 10 s late")


if __name__ == "__main__":
    unittest.main()
