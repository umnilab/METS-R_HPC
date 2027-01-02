"""An in-memory Kafka broker with the few parts of kafka-python that telemetry uses."""

from collections import namedtuple
from contextlib import contextmanager
import json
import time
from types import ModuleType, SimpleNamespace

from metsr.tests.fake_modules import fake_modules

TopicPartition = namedtuple("TopicPartition", "topic partition")
NewTopic = namedtuple("NewTopic", "name num_partitions replication_factor")


class KafkaError(Exception):
    pass


class NoBrokersAvailable(KafkaError):
    pass


class TopicAlreadyExistsError(KafkaError):
    pass


class FakeBroker:
    """Holds messages. ``up=False`` makes every request fail.

    ``repeat`` delivers that many messages twice. ``batch`` and ``delay_s``
    slow down each poll of a consumer.
    """

    def __init__(self, topics=()):
        self.topics = {topic: [] for topic in topics}
        self.up, self.repeat, self.batch, self.delay_s = True, 0, 5000, 0.0

    def publish(self, topic, record):
        """Store a record as JSON, or bytes as they are."""
        self.topics[topic].append(record if isinstance(record, bytes) else json.dumps(record).encode())

    def check(self):
        if not self.up:
            raise NoBrokersAvailable("the fake broker is down")


def _consumer(broker):
    class KafkaConsumer:
        DEFAULT_CONFIG = {"bootstrap_timeout_ms": 2000}

        def __init__(self, **options):
            broker.check()
            self.options, self._next = options, {}

        def partitions_for_topic(self, topic):
            broker.check()
            return {0} if topic in broker.topics else None

        def end_offsets(self, partitions):
            broker.check()
            return {item: len(broker.topics[item.topic]) for item in partitions}

        def assign(self, partitions):
            self._next = dict.fromkeys(partitions, 0)

        def seek(self, partition, offset):
            self._next[partition] = offset

        def highwater(self, partition):
            return len(broker.topics[partition.topic])

        def poll(self, timeout_ms=0):
            broker.check()
            time.sleep(broker.delay_s)
            batches = {}
            for partition, first in self._next.items():
                values = broker.topics[partition.topic][first:first + broker.batch]
                messages = [SimpleNamespace(offset=first + index, value=value) for index, value in enumerate(values)]
                self._next[partition] += len(messages)
                if messages and broker.repeat:
                    broker.repeat -= 1
                    messages.append(messages[-1])
                if messages:
                    batches[partition] = messages
            if not batches:
                time.sleep(min(timeout_ms, 5) / 1000)
            return batches

        def close(self):
            pass

    return KafkaConsumer


def _admin(broker):
    class KafkaAdminClient:
        DEFAULT_CONFIG = {"bootstrap_timeout_ms": 2000}

        def __init__(self, **options):
            broker.check()

        def list_topics(self):
            return list(broker.topics)

        def create_topics(self, topics):
            for topic in topics:
                broker.topics.setdefault(topic.name, [])

        def close(self):
            pass

    return KafkaAdminClient


@contextmanager
def fake_kafka(topics=()):
    """Replace the kafka package and yield the broker behind it."""
    broker = FakeBroker(topics)
    kafka, admin, errors = ModuleType("kafka"), ModuleType("kafka.admin"), ModuleType("kafka.errors")
    kafka.KafkaConsumer, kafka.KafkaAdminClient, kafka.TopicPartition = _consumer(broker), _admin(broker), TopicPartition
    kafka.admin, kafka.errors, admin.NewTopic = admin, errors, NewTopic
    errors.KafkaError, errors.NoBrokersAvailable = KafkaError, NoBrokersAvailable
    errors.TopicAlreadyExistsError = TopicAlreadyExistsError
    with fake_modules(kafka=kafka, kafka__admin=admin, kafka__errors=errors):
        yield broker
