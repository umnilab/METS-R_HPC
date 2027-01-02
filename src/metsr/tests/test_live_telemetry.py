"""Telemetry with a real broker and a real simulator. See :mod:`metsr.tests.live`."""

import json
from pathlib import Path
import subprocess
import time
import unittest
import warnings

from metsr.tests.live import LiveCase, running

try:
    import kafka  # noqa: F401
except ImportError:
    raise unittest.SkipTest('needs python -m pip install "metsr[kafka]"') from None

import metsr
from metsr.errors import TelemetryError
from metsr.telemetry import _Broker, read_records

METERS_PER_DEGREE = 111_319.5  # At the equator, where the synthetic networks lie.


def drive(session, ticks=300, sensor="cv2x"):
    """Vehicle 11 sends safety messages. Vehicle 13 and one taxi report their roads."""
    zones = list(session.zones.values())
    taxi = session.add_taxi([zones[0]], [1])["data"][0]["vehicleIds"][0]
    session.tick(1)
    session.generate_trip_between_roads([11, 13], ["E00_01", "E00_10"], ["E33_32"] * 2)
    session.update_vehicle_sensor_type([11], sensor, True)
    session.update_vehicle_sensor_type([13], "mobile_device", True)
    session.update_vehicle_sensor_type([taxi], "mobile_device", False)
    request = session.add_taxi_requests(zones[0], zones[3], 1)["data"][0]["requestId"]
    session.dispatch_taxi([taxi], [request], [zones[0]])
    session.tick(ticks)
    return taxi


class RecordsTest(LiveCase):
    def test_values_match_the_simulator(self):
        """Positions, speeds, travel times and energy agree with independent queries."""
        with self.launch("four-zone", seed=1, telemetry=metsr.Telemetry(service="docker")) as session:
            taxi = drive(session)
            telemetry = session.telemetry
            tick, state = session.current_tick, session.query_vehicle([11], private_veh=True)["data"][0]
            session.tick(1)
            self.assertTrue(telemetry.settle())
            message = telemetry.records("bsm", vehicle=11, limit=1)[0]
            # The message of a tick describes the vehicle as that tick begins.
            self.assertEqual((message["tick"], message["epoch"], message["kind"], message["sensor"]), (tick + 1, 0, "private", "cv2x"))
            self.assertAlmostEqual(message["true_longitude"], state["x"], delta=0.01 / METERS_PER_DEGREE)
            self.assertAlmostEqual(message["true_latitude"], state["y"], delta=0.01 / METERS_PER_DEGREE)
            self.assertAlmostEqual(message["speed_mps"], state["speed"], places=6)
            self.assertAlmostEqual(message["heading_deg"], state["bearing"] % 360, places=6)
            self.assertAlmostEqual(message["longitude"], message["true_longitude"], delta=30 / METERS_PER_DEGREE)  # GNSS noise.
            ticks = [item["tick"] for item in telemetry.records("bsm", vehicle=11)]
            self.assertEqual(ticks, list(range(ticks[0], tick + 2)))  # One message per tick, none missing.
            self.assertLessEqual(ticks[0], 5)

            roads = {road["segmentId"]: road for road in session.query_road(session.query_road()["roadIds"])["data"]}
            trips = [item for item in telemetry.records("link_tt") if item["road"] != "junction"]
            self.assertGreaterEqual(len(trips), 3)
            for item in trips:
                self.assertAlmostEqual(item["length_m"], roads[item["road"]]["length"], places=3)
                self.assertAlmostEqual(item["time_s"], item["tick"] * 0.2)
                self.assertLess(item["speed_mps"], roads[item["road"]]["speedLimit"] * 1.3)
                self.assertGreater(item["speed_mps"], 3)
            first = next(item for item in trips if item["kind"] == "private")
            self.assertEqual((first["road"], first["vehicle"]), ("E00_10", None))
            self.assertAlmostEqual(first["travel_time_s"], first["time_s"] - 0.2, delta=0.4)  # It left the start at tick 1.
            energy = telemetry.records("link_energy")
            self.assertEqual({(item["vehicle"], item["kind"]) for item in energy}, {(taxi, "taxi")})
            total = session.query_taxi([taxi])["data"][0]["energyConsumed"]
            self.assertGreater(sum(item["energy_kwh"] for item in energy), 0.5 * total)
            self.assertLessEqual(sum(item["energy_kwh"] for item in energy), total + 1e-9)  # kWh, without the current road.

            with self.subTest("a reset starts a new epoch"):
                session.reset()
                drive(session, 30, sensor="dsrc")
                self.assertTrue(telemetry.settle())
                self.assertEqual({(item["epoch"], item["sensor"]) for item in telemetry.records("bsm", limit=20)}, {(1, "dsrc")})
            with self.subTest("a relaunch keeps the broker and starts a new file"):
                previous, servers, simulators = session.run_dir, telemetry.servers, [session.handles[0].identifier]
                session.reset(seed=2)
                self.assertFalse(running(simulators[0]))
                self.assertEqual(telemetry.servers, servers)
                drive(session, 30)
                self.assertTrue(telemetry.settle())
            owned = session.handles[0].identifier, telemetry._broker.name
            self.assertTrue(all(running(item) for item in owned))
        self.assertFalse(any(running(item) for item in owned))
        stored = list(read_records(previous))
        self.assertEqual({item["epoch"] for item in stored}, {0, 1})
        self.assertEqual(len([item for item in stored if item["topic"] == "bsm" and item["epoch"] == 0]), len(ticks))
        self.assertEqual({item["epoch"] for item in read_records(session.run_dir)}, {2})
        for folder in (previous, session.run_dir):
            self.assertTrue(json.loads((folder / "run.json").read_text(encoding="utf-8"))["telemetry"]["complete"])


class EqualTraceTest(LiveCase):
    def test_telemetry_does_not_change_the_simulation(self):
        states = []
        for telemetry in (None, metsr.Telemetry(service="docker")):
            with self.launch("four-zone", seed=1, telemetry=telemetry) as session:
                taxi, trace = drive(session, 100), []
                for _ in range(20):
                    session.tick(10)
                    trace.append((session.current_tick, session.query_vehicle([11, 13], private_veh=True)["data"],
                                  session.query_taxi([taxi])["data"]))
                states.append(trace)
        self.assertEqual(states[0], states[1])


class SharedBrokerTest(LiveCase):
    """A broker that was running before and keeps running afterwards."""

    def setUp(self):
        self.broker = _Broker(metsr.telemetry.BROKER_IMAGE)
        self.addCleanup(self.broker.close)

    def test_two_runs_stay_separate_and_the_broker_survives(self):
        folders = []
        for sensor in ("cv2x", "dsrc"):
            with self.launch("four-zone", seed=1, telemetry=metsr.Telemetry(self.broker.address, timeout_s=60)) as session:
                drive(session, 40, sensor)
                if not folders:
                    with self.assertRaisesRegex(TelemetryError, "Another run on this computer"):
                        metsr.launch("four-zone", telemetry=metsr.Telemetry(self.broker.address), output_dir=self.folder)
                folders.append(session.run_dir)
        counts = []
        for folder, sensor in zip(folders, ("cv2x", "dsrc")):
            records = list(read_records(folder, "bsm"))
            self.assertEqual({item["sensor"] for item in records}, {sensor})
            counts.append(len(records))
        self.assertEqual(counts[0], counts[1])
        self.assertGreater(counts[0], 30)
        self.assertTrue(self.broker.running())

        with self.subTest('"v2x": true in an older configuration means telemetry'):
            path = self.path("old.json", {"network_file": str(metsr.resolve_config("four-zone").input_files()["network_file"]),
                                          "v2x": True, "kafka_bootstrap_servers": self.broker.address, "name": "old"})
            with self.launch(path, seed=1) as session:
                session.tick(1)
                session.generate_trip_between_roads([11], ["E00_01"], ["E33_32"])
                session.update_vehicle_sensor_type([11], "cv2x", True)
                session.tick(20)
                self.assertTrue(session.telemetry.settle())
                self.assertGreater(len(session.telemetry.records("bsm", vehicle=11)), 15)

    def path(self, name, settings):
        path = Path(self.folder) / name
        path.write_text(json.dumps(settings), encoding="utf-8")
        return str(path)

    def test_a_restarted_broker_leaves_a_gap_that_is_counted(self):
        """The simulator drops what it cannot deliver within 0.1 s. Every dropped record is counted."""
        with self.launch("four-zone", seed=1, telemetry=metsr.Telemetry(self.broker.address, timeout_s=60)) as session:
            drive(session, 40)
            self.assertTrue(session.telemetry.settle())
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", RuntimeWarning)
                subprocess.run(["docker", "restart", "-t", "2", self.broker.name], check=True, capture_output=True)
                session.tick(40)
                deadline = time.monotonic() + 90
                while not (session.telemetry.settle(5) and session.telemetry.records("bsm", vehicle=11, since_tick=session.current_tick)):
                    self.assertLess(time.monotonic(), deadline, "no records after the restart")
                    time.sleep(0.5)
                    session.tick(1)
                session.tick(10)
                self.assertTrue(session.telemetry.settle())
            telemetry, last = session.telemetry, session.current_tick
            ticks = [item["tick"] for item in telemetry.records("bsm", vehicle=11)]
            missing = sorted(set(range(ticks[0], last + 1)) - set(ticks))
            self.assertEqual(ticks, sorted(set(ticks)))
            self.assertEqual(ticks[-10:], list(range(last - 9, last + 1)))
            self.assertEqual(missing, list(range(missing[0], missing[-1] + 1)))
            summary = telemetry.summary()
            self.assertEqual(summary["topics"]["bsm"]["not_delivered"], len(missing))
            self.assertFalse(summary["complete"])
            self.assertLessEqual(summary["outages"][0]["first_tick"] - 5, missing[0])
            self.assertGreaterEqual(summary["outages"][0]["last_tick"], missing[-1])


class OutageTest(LiveCase):
    def lose(self, on_failure):
        """Launch, lose the broker after 41 ticks and wait until the reader has noticed."""
        session = self.launch("four-zone", seed=1, telemetry=metsr.Telemetry(service="docker", on_failure=on_failure))
        drive(session, 40)
        self.assertTrue(session.telemetry.settle())
        subprocess.run(["docker", "kill", session.telemetry._broker.name], check=True, capture_output=True)
        deadline = time.monotonic() + 20
        while not session.telemetry._lost and time.monotonic() < deadline:
            time.sleep(0.1)
        self.assertTrue(session.telemetry._lost)
        return session

    def test_continue_reports_the_gap_and_keeps_exact_time(self):
        session = self.lose("continue")
        with self.assertWarnsRegex(RuntimeWarning, "gap from tick 45: the (broker does not answer|simulator could not)"):
            session.tick(50)
        self.assertEqual(session.current_tick, 91)
        started = time.monotonic()
        session.close()
        self.assertLess(time.monotonic() - started, 60)
        record = json.loads((session.run_dir / "run.json").read_text(encoding="utf-8"))
        self.assertEqual(record["status"], "completed")
        self.assertFalse(record["telemetry"]["complete"])
        self.assertEqual(record["telemetry"]["outages"][0]["first_tick"], 45)
        self.assertEqual(len(list(read_records(session.run_dir, "bsm"))), record["telemetry"]["topics"]["bsm"]["received"])

    def test_stop_ends_the_run(self):
        session = self.lose("stop")
        with self.assertRaisesRegex(TelemetryError, "failed at tick 45"):
            session.tick(50)
        session.close("failed", "telemetry")

    def test_no_broker_fails_before_anything_starts(self):
        before, started = sorted(Path(self.folder).iterdir()), time.monotonic()
        with self.assertRaisesRegex(TelemetryError, "No Kafka broker answered at 127.0.0.1:9 .*service='docker'"):
            metsr.launch("four-zone", telemetry=metsr.Telemetry("127.0.0.1:9", timeout_s=2), output_dir=self.folder)
        self.assertLess(time.monotonic() - started, 15)
        self.assertEqual(before, sorted(Path(self.folder).iterdir()))  # Not even a run directory.


if __name__ == "__main__":
    unittest.main()
