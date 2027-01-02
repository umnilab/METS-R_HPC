"""Kafka telemetry against an in-memory broker and a fake simulator."""

import json
import os
import pickle
import re
import time
from unittest import mock
import warnings

import metsr
from metsr import telemetry as module
from metsr.errors import ConfigurationError, TelemetryError
from metsr.experiments import Experiment
from metsr.tests.fake_kafka import fake_kafka
from metsr.tests.fake_server import FakeSimulator
from metsr.tests.test_simulation import FakeCase

SERVERS = f"broker{os.getpid()}.test:9092"  # Runs lock their broker, and test classes may run in parallel.


def bsm(tick, vehicle=7, **changes):
    return {"utc_time": tick, "vid": vehicle, "vehicle_class": 3, "type": 1, "velocity": 10.0, "heading": -90.0,
            "longitude": 0.001, "latitude": 0.002, "true_x": 0.0011, "true_y": 0.0021, **changes}


def link(tick, **changes):
    return {"utc_time": tick, "vid": 41, "veh_type": 1, "road_id": 1, "travel_time": 100, "length": 300.0, **changes}


class TelemetryCase(FakeCase):
    def setUp(self):
        super().setUp()
        context = fake_kafka()
        self.broker = context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        self.started = self.simulators()

    def start(self, config="four-zone", launch=None, **options):
        session = self.launch(config, telemetry=metsr.Telemetry(SERVERS, **options), **(launch or {}))
        self.addCleanup(session.close)
        return session


class RecordTest(TelemetryCase):
    def test_values_have_names_and_plain_units(self):
        session = self.start()
        roads = list(metsr.maps.read_network(session.config.input_files()["network_file"]).edges)
        for topic, record in (("bsm", bsm(5)), ("bsm", bsm(5, vehicle_class=1, type=0)), ("link_tt", link(105)),
                              ("link_tt", link(106, veh_type=3, road_id=len(roads), travel_time=0)),
                              ("link_energy", {"utc_time": 107, "vid": 41, "veh_type": 2, "road_id": -3, "link_energy": 0.25})):
            self.broker.publish(topic, record)
        self.assertTrue(session.telemetry.settle())
        first, second = session.telemetry.records("bsm")
        self.assertEqual((first["tick"], first["time_s"], first["vehicle"], first["kind"], first["sensor"], first["heading_deg"]),
                         (5, 1.0, 7, "private", "cv2x", 270.0))
        self.assertEqual((first["longitude"], first["true_latitude"]), (0.001, 0.0021))
        self.assertEqual((second["kind"], second["sensor"]), ("taxi", "dsrc"))
        taxi, private = session.telemetry.records("link_tt")
        # 100 ticks of 0.2 s on 300 m. The simulator calls the 100 seconds.
        self.assertEqual((taxi["travel_time_s"], taxi["speed_mps"], taxi["vehicle"], taxi["road"]), (20.0, 15.0, 41, roads[0]))
        self.assertEqual((private["vehicle"], private["simulator_id"], private["speed_mps"], private["road"]),
                         (None, 41, None, roads[-1]))
        energy = session.telemetry.records("link_energy")[0]
        self.assertEqual((energy["energy_kwh"], energy["kind"], energy["road"]), (0.25, "bus", "junction"))

    def test_records_of_an_earlier_run_are_not_read(self):
        self.broker.topics = {topic: [] for topic in module.TOPICS}
        self.broker.publish("bsm", bsm(1, vehicle=99))
        session = self.start()
        self.broker.publish("bsm", bsm(1))
        self.assertTrue(session.telemetry.settle())
        self.assertEqual([record["vehicle"] for record in session.telemetry.records()], [7])

    def test_duplicates_and_unreadable_records_are_counted(self):
        session = self.start()
        self.broker.repeat = 1
        for record in (bsm(1), b"{not json", {"utc_time": 2}, b"[1, 2]", bsm(3)):
            self.broker.publish("bsm", record)
        self.assertTrue(session.telemetry.settle())
        summary = session.telemetry.summary()
        self.assertEqual([record["tick"] for record in session.telemetry.records()], [1, 3])
        self.assertEqual((summary["duplicates"], summary["unreadable"], summary["complete"]), (1, 3, False))
        self.assertEqual(summary["topics"]["bsm"], {"received": 2, "not_delivered": 0, "first_tick": 1, "last_tick": 3})

    def test_records_of_two_epochs_stay_apart(self):
        session = self.start()
        for speed in (10.0, 20.0, 30.0):
            self.broker.publish("bsm", bsm(4, velocity=speed))
            session.reset()
        self.assertEqual([(record["epoch"], record["tick"], record["speed_mps"]) for record in session.telemetry.records()],
                         [(0, 4, 10.0), (1, 4, 20.0), (2, 4, 30.0)])

    def test_a_broker_that_lost_its_data(self):
        with mock.patch.object(module, "CHECK_S", 0.02):
            session = self.start()
            for tick in range(5):
                self.broker.publish("bsm", bsm(tick))
            self.assertTrue(session.telemetry.settle())
            self.broker.topics["bsm"] = []  # Restarted with empty storage.
            deadline = time.time() + 5
            partition = next(item for item in session.telemetry._next if item.topic == "bsm")
            while session.telemetry._next[partition] and time.time() < deadline:
                time.sleep(0.01)
            self.broker.publish("bsm", bsm(9))
            self.assertTrue(session.telemetry.settle())
        self.assertEqual([record["tick"] for record in session.telemetry.records()], [0, 1, 2, 3, 4, 9])

    def test_filters_and_stored_file(self):
        session = self.start(keep=4)
        for tick in range(6):
            self.broker.publish("bsm", bsm(tick, vehicle=tick % 2))
        self.broker.publish("link_tt", link(7))
        session.tick(5)
        session.close()
        recent = session.telemetry
        self.assertEqual([record["tick"] for record in recent.records("bsm")], [3, 4, 5])
        self.assertEqual([record["tick"] for record in recent.records(vehicle=1)], [3, 5])
        self.assertEqual([record["tick"] for record in recent.records(since_tick=5)], [5, 7])
        self.assertEqual(len(recent.records(limit=2)), 2)
        self.assertEqual([record["tick"] for record in module.read_records(session.run_dir, "bsm")], [0, 1, 2, 3, 4, 5])
        lines = [json.loads(line) for line in open(session.run_dir / "telemetry" / "records.jsonl", encoding="utf-8")]
        self.assertEqual((lines[0]["type"], lines[0]["run_id"], lines[-1]["type"]), ("start", session.run_id, "end"))
        self.assertTrue(self.manifest(session)["telemetry"]["complete"])
        with self.assertRaisesRegex(TelemetryError, "No telemetry was recorded"):
            list(module.read_records(self.folder))

    def test_a_slow_reader_holds_the_clock_and_loses_nothing(self):
        self.broker.batch, self.broker.delay_s = 100, 0.005
        with mock.patch.object(module, "MAX_LAG", 200):
            session = self.start(record=False)
            session.schedule.every(lambda tick: [self.broker.publish("bsm", bsm(tick)) for _ in range(500)], ticks=5,
                                   name="simulator", priority=1)
            for _ in range(10):
                session.tick(5)
                self.assertLessEqual(session.telemetry.summary()["waiting"], 200 + 500)
            self.assertTrue(session.telemetry.settle())
        self.assertEqual(session.telemetry.summary()["topics"]["bsm"]["received"], 5000)
        self.assertFalse((session.run_dir / "telemetry").exists())


class OutageTest(TelemetryCase):
    def fail(self, session, records=3):
        path = session.run_dir / "logs" / "mets_r.log"
        path.parent.mkdir(exist_ok=True)
        with open(path, "a", encoding="utf-8") as file:
            file.write("INFO something else\n" + "ERROR Kafka send failed for topic bsm: timeout\n" * records + "ERROR Kafka send fai")

    def test_continue_lists_the_gap(self):
        session = self.start()
        session.tick(5)
        self.fail(session)
        with self.assertWarnsRegex(RuntimeWarning, "gap from tick 10.*could not deliver 3 records"):
            session.tick(5)
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            session.tick(10)
        summary = session.telemetry.summary()
        self.assertEqual([(item["first_tick"], item["last_tick"]) for item in summary["outages"]], [(10, 15)])
        self.assertEqual((summary["topics"]["bsm"]["not_delivered"], summary["complete"]), (3, False))
        self.assertEqual(session.current_tick, 20, "an outage must not change simulated time")

    def test_stop_ends_the_run(self):
        for before in (0, 5):  # The first check comes before the first tick.
            with self.subTest(ticks=before):
                with self.assertRaisesRegex(TelemetryError, f"failed at tick {before and before + 5}:"), \
                        self.start(on_failure="stop") as session:
                    if before:
                        session.tick(before)
                    self.fail(session)
                    session.tick(20)
                self.assertEqual((session.current_tick, self.manifest(session)["status"]), (before and before + 5, "failed"))
                self.assertEqual(self.started[-1].handles.stopped, 1)

    def test_a_broker_that_goes_away(self):
        session = self.start(timeout_s=0.3)
        self.broker.up = False
        while not session.telemetry._lost:
            time.sleep(0.01)
        with self.assertWarnsRegex(RuntimeWarning, "does not answer"):
            session.tick(5)
        self.assertFalse(session.telemetry.settle())
        self.broker.up = True
        self.broker.publish("bsm", bsm(6))
        while session.telemetry._lost:
            time.sleep(0.01)
        session.tick(5)
        self.assertTrue(session.telemetry.settle())
        self.assertEqual(len(session.telemetry.records()), 1)
        self.assertEqual(session.telemetry.summary()["outages"][0]["last_tick"], 10)

    def test_no_broker_at_the_start(self):
        self.broker.up = False
        with self.assertRaisesRegex(TelemetryError, r"No Kafka broker answered at broker\d+\.test:9092(.|\n)*service='docker'"):
            self.start(timeout_s=0.3)
        self.assertEqual((self.started, list(self.folder.iterdir())), ([], []))

    def test_one_run_per_broker(self):
        first = self.start()
        with self.assertRaisesRegex(TelemetryError, "Another run on this computer"):
            self.start()
        first.close()
        self.start().tick(1)


class SettingsTest(TelemetryCase):
    def test_the_simulator_gets_the_broker(self):
        session = self.start()
        self.assertEqual(self.started[0].environment, {module.SERVERS_VARIABLE: SERVERS})
        self.assertEqual((session.config.get("v2x"), session.config.get("kafka_bootstrap_servers")), (True, SERVERS))
        self.assertNotIn(module.IPV4_ONLY, session.config.get("jvm_extra_options") or "")
        self.assertEqual(set(self.broker.topics), set(module.TOPICS), "topics have to exist before the first tick")
        prepared = metsr.Telemetry("localhost:29092").prepare(metsr.resolve_config("four-zone", overrides={"jvm_extra_options": "-Da=1"}))
        self.assertEqual(prepared.get("jvm_extra_options"), f"-Da=1 {module.IPV4_ONLY}")

    def test_a_new_seed_keeps_the_broker_and_starts_a_new_file(self):
        session = self.start()
        self.broker.publish("bsm", bsm(1))
        self.assertTrue(session.telemetry.settle())
        first = session.run_dir
        session.reset(seed=2)
        self.broker.publish("bsm", bsm(2))
        session.close()
        self.assertEqual([[record["tick"] for record in module.read_records(folder)] for folder in (first, session.run_dir)], [[1], [2]])
        self.assertEqual(len(self.started), 2)

    def test_ways_to_switch_it_on_and_off(self):
        old = {"network_file": "data/Synthetic/Grid4x4/facility/road/Grid4x4.net.xml", "v2x": True,
               "kafka_bootstrap_servers": SERVERS}
        for telemetry, servers in ((None, [SERVERS]), ({"servers": "other.test:1"}, ["other.test:1"]), (True, [SERVERS])):
            with self.subTest(telemetry=telemetry), self.launch(old, telemetry=telemetry) as session:
                self.assertEqual(session.telemetry.servers, servers)
        with self.launch(old, telemetry=False) as session:
            self.assertEqual((session.telemetry, session.config.get("v2x"), self.started[-1].environment), (None, False, {}))
        with self.launch() as session:
            self.assertIsNone(session.telemetry)

    def test_conflicts_and_wrong_values(self):
        cases = [({"servers": "a:1", "service": "docker"}, "not both"), ({"service": "podman"}, "service"),
                 ({"topics": ["bsm", "speed"]}, "topics"), ({"topics": []}, "topics"), ({"on_failure": "ignore"}, "on_failure"),
                 ({"servers": "localhost"}, "host:port"), ({"servers": " , "}, "empty")]
        for options, message in cases:
            with self.subTest(options=options), self.assertRaisesRegex(ConfigurationError, re.escape(message)):
                metsr.Telemetry(**options)
        with self.assertRaisesRegex(ConfigurationError, "metsr.Telemetry"):
            self.launch(v2x=True)
        self.assertEqual(self.started, [])

    def test_copies_keep_the_options(self):
        original = metsr.Telemetry("a:1, b:2", topics="bsm", on_failure="stop", keep=5)
        copy = pickle.loads(pickle.dumps(original))
        self.assertEqual(copy.options(), original.options())
        self.assertEqual((copy.servers, copy.topics, copy.on_failure, copy.keep), (["a:1", "b:2"], ("bsm",), "stop", 5))
        self.assertEqual(metsr.Telemetry("docker").options(), metsr.Telemetry(service="docker").options())

    def test_an_attached_session_reads_a_broker_that_is_in_use(self):
        with FakeSimulator() as server, metsr.connect(port=server.port, config="four-zone") as session:
            telemetry = session.attach_telemetry(metsr.Telemetry(SERVERS))
            self.broker.publish("bsm", bsm(3))
            self.assertTrue(telemetry.settle())
            self.assertEqual(len(telemetry.records("bsm")), 1)
            with self.assertRaisesRegex(ConfigurationError, "already has its broker"):
                session.attach_telemetry(metsr.Telemetry(SERVERS))
        self.assertFalse(server.ended)

    def test_experiments_carry_the_options(self):
        experiment = Experiment("four-zone", horizon_s=2.0, telemetry={"servers": SERVERS})
        path = experiment.save(self.folder / "with_telemetry.json")
        again = Experiment.load(path)
        self.assertEqual((again.telemetry, again.v2x), ({"servers": SERVERS}, None))
        self.assertIn(f"telemetry=metsr.Telemetry(servers={SERVERS!r})", experiment.to_python())
        self.assertNotIn("telemetry", Experiment("four-zone").to_python())
        result = again.run(output_dir=self.folder)
        self.assertTrue(json.loads((result["run_dir"] / "run.json").read_text(encoding="utf-8"))["telemetry"]["complete"])
        with self.assertRaisesRegex(ConfigurationError, "not both"):
            Experiment(telemetry={"servers": SERVERS, "service": "docker"}).resolve()


if __name__ == "__main__":
    import unittest
    unittest.main()
