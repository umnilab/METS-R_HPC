"""Kafka records, topics and failures without a broker or the kafka package."""

from collections import namedtuple
import importlib
import sys
from types import ModuleType
import unittest
from unittest import mock

from clients.KafkaDataProcessor import KafkaDataProcessor, normalize_sensor_record
from utils import util

Partition = namedtuple("Partition", "topic partition")
Record = namedtuple("Record", "topic partition offset value key timestamp")


class FakeConsumer:
    """The KafkaConsumer calls which the processor uses, on an in-memory log."""

    def __init__(self, log, polls_before_assignment=0, polls_before_first_fetch=0):
        self.log = {Partition(topic, 0): list(values) for topic, values in log.items()}
        self.waiting = [polls_before_assignment, polls_before_first_fetch]
        self.positions, self.paused = {}, set()

    def subscribe(self, topics):
        self.topics = topics

    def assignment(self):
        return set(self.positions)

    def pause(self, *partitions):
        self.paused.update(partitions)

    def resume(self, *partitions):
        self.paused.difference_update(partitions)

    def seek(self, partition, offset):
        self.positions[partition] = offset

    def position(self, partition):
        return self.positions[partition]

    def end_offsets(self, partitions):
        return {partition: len(self.log[partition]) for partition in partitions}

    def poll(self, timeout_ms=0, max_records=None):
        if self.waiting[0]:
            self.waiting[0] -= 1
            return {}
        if not self.positions:
            self.positions = dict.fromkeys(self.log, 0)
        if self.waiting[1]:
            self.waiting[1] -= 1
            return {}
        messages = {}
        for partition in sorted(self.assignment() - self.paused):
            start = self.positions[partition]
            values = self.log[partition][start:][:max_records]
            if values:
                messages[partition] = [
                    Record(partition.topic, 0, start + index, value, None, 0)
                    for index, value in enumerate(values)
                ]
                self.positions[partition] = start + len(values)
        return messages


def kafka_modules(consumer=None, producer=None, **error_types):
    """Stand in for the kafka package and its errors module."""
    kafka, errors = ModuleType("kafka"), ModuleType("kafka.errors")
    kafka.errors = errors
    kafka.KafkaConsumer, kafka.KafkaProducer = consumer, producer
    for name, error_type in error_types.items():
        setattr(errors, name, error_type)
    return mock.patch.dict(sys.modules, {"kafka": kafka, "kafka.errors": errors})


class ConsumerTests(unittest.TestCase):
    def processor(self, *args, **kwargs):
        consumer = FakeConsumer(*args, **kwargs)
        with kafka_modules(mock.Mock(return_value=consumer), NoBrokersAvailable=OSError):
            return KafkaDataProcessor({"kafka_normalize_records": False})

    def test_records_of_topics_not_selected_stay_unread(self):
        processor = self.processor({"link_tt": [1, 2], "bsm": [3, 4, 5]})
        self.assertEqual(processor.process(topics="link_tt"), [1, 2])
        self.assertIsNone(processor.process(topics="link_tt"))
        self.assertEqual(processor.process(topics="bsm", max_records=2), [3, 4])
        self.assertEqual(processor.process(), [5])

    def test_clear_waits_for_the_assignment_and_the_first_records(self):
        for before_assignment, before_fetch in ((0, 0), (8, 0), (0, 8), (8, 8)):
            with self.subTest(before_assignment=before_assignment, before_fetch=before_fetch):
                processor = self.processor(
                    {"bsm": [1, 2, 3]}, before_assignment, before_fetch)
                processor.clear(max_empty_polls=2)
                self.assertIsNone(processor.process())
                self.assertEqual(processor.consumer.position(Partition("bsm", 0)), 3)

    def test_missing_broker_is_explained_for_each_kafka_python_version(self):
        class Missing(Exception):
            pass

        for error_types in (
            {"NoBrokersAvailable": Missing},  # kafka-python 2
            {"KafkaTimeoutError": Missing},   # kafka-python 3
        ):
            with self.subTest(errors=list(error_types)):
                with kafka_modules(mock.Mock(side_effect=Missing), **error_types):
                    with self.assertRaisesRegex(ConnectionError, "start_kafka"):
                        KafkaDataProcessor({"kafka_bootstrap_servers": "missing:9092"})


def normalize_bsm_record(record):
    return normalize_sensor_record(record, topic="bsm")


class BsmTests(unittest.TestCase):
    def test_core_data_of_the_simulator_is_read(self):
        core = normalize_bsm_record({"vid": 1, "messaging_layer": {"core_data": {
            "latitude_e7": 404237000, "longitude_e7": -869212000,
            "accuracy": {"semi_major_m": 2.0, "semi_minor_m": 1.6, "orientation_deg": 90.0},
            "accel_set": {"longitudinal_mps2": 1.5, "lateral_mps2": -0.5,
                          "vertical_mps2": 0.0, "yaw_rate_deg_per_s": 2.0},
            "size": {"length_cm": 550, "width_cm": 200},
        }}})["coreData"]
        self.assertEqual((core["lat"], core["long"]), (404237000, -869212000))
        # Units: 5 cm, 360/65535 degrees, 0.01 m/s^2 and 0.01 degrees/s.
        self.assertEqual(core["accuracy"], {"semiMajor": 40, "semiMinor": 32, "orientation": 16384})
        self.assertEqual(core["accelSet"], {"long": 150, "lat": -50, "vert": 0, "yaw": 200})
        self.assertEqual(core["size"], {"width": 200, "length": 550})

    def test_encoded_positions_close_to_the_origin_are_not_degrees(self):
        for value in (0, 71, -71, 180):
            with self.subTest(value=value):
                record = normalize_bsm_record({"vid": 1, "messaging_layer": {
                    "core_data": {"latitude_e7": value // 2, "longitude_e7": value}}})
                self.assertEqual(record["coreData"]["lat"], value // 2)
                self.assertEqual(record["coreData"]["long"], value)
                again = normalize_bsm_record(record)
                self.assertEqual(again["coreData"]["long"], value)

    def test_plain_positions_are_degrees(self):
        core = normalize_bsm_record({"vid": 1, "latitude": 40.4237, "longitude": -71})["coreData"]
        self.assertEqual((core["lat"], core["long"]), (404237000, -710000000))

    def test_coordinate_limits_and_unavailable_values(self):
        for record, expected in [
            ({"lat": -90, "lon": -180}, (-900000000, -1799999999)),
            ({"lat": 90, "lon": 180}, (900000000, 1800000000)),
            ({"lat_e7": 900000001, "lon_e7": 1800000001}, (900000001, 1800000001)),
            ({"lat_e7": 900000002, "lon_e7": -1800000001}, (900000000, -1799999999)),
            ({"lat": "bad", "lon": float("nan")}, (900000001, 1800000001)),
            ({"coreData": {"lat": 1.5, "long": 1}, "longitude": 2}, (15000000, 1)),
        ]:
            with self.subTest(record=record):
                core = normalize_bsm_record(record)["coreData"]
                self.assertEqual((core["lat"], core["long"]), expected)

    def test_acceleration_aliases_preserve_encoded_zero_and_limits(self):
        record = {"acc": 1.5, "lateral_acceleration_mps2": 3, "vertical_acceleration_mps2": 4,
                  "yaw_rate_deg_s": 5, "coreData": {"accelSet": {
                      "long": 0, "longitudinal": 2, "lateral": -3000, "vert": 200, "yaw": -40000}}}
        self.assertEqual(normalize_bsm_record(record)["coreData"]["accelSet"],
                         {"long": 0, "lat": -2000, "vert": 127, "yaw": -32767})
        # Even a null encoded longitudinal field selects the legacy raw fallback.
        record = {"accel_set": {"long": None, "lat": None, "lateral_mps2": 0.5}, "acc": 2}
        self.assertEqual(normalize_bsm_record(record)["coreData"]["accelSet"],
                         {"long": 2, "lat": 50, "vert": -127, "yaw": 0})


class ProducerTests(unittest.TestCase):
    def test_a_record_refused_by_the_broker_is_reported(self):
        producer = mock.Mock()
        with kafka_modules(producer=mock.Mock(return_value=producer)), \
                mock.patch.dict(sys.modules):
            sys.modules.pop("clients.KafkaDataSender", None)
            sender = importlib.import_module("clients.KafkaDataSender").KafkaDataSender()
        sender.send("bsm", [{"vid": 1}, {"vid": 2}])
        self.assertEqual(producer.send.call_count, 2)
        # flush() returns normally; only the future knows about the refusal.
        producer.send.return_value.get.side_effect = ValueError("message too large")
        with self.assertRaisesRegex(ValueError, "message too large"):
            sender.send("bsm", {"vid": 3})


class StartupTests(unittest.TestCase):
    def test_broker_probe_uses_the_timeout_option_of_each_kafka_python_version(self):
        for option in ("api_version_auto_timeout_ms", "bootstrap_timeout_ms"):
            with self.subTest(option=option), kafka_modules():
                calls = []

                class Admin:
                    DEFAULT_CONFIG = {option: 2000, "request_timeout_ms": 30000}

                    def __init__(self, **options):
                        unknown = set(options) - {*self.DEFAULT_CONFIG, "bootstrap_servers"}
                        if unknown:
                            raise TypeError(f"Unrecognized configs: {unknown}")
                        calls.append(options)

                    def close(self):
                        pass

                sys.modules["kafka"].KafkaAdminClient = Admin
                self.assertEqual(util.wait_for_kafka("broker:9092", timeout_s=0.2), "broker:9092")
                self.assertEqual(calls[0][option], 3000)


if __name__ == "__main__":
    unittest.main()
