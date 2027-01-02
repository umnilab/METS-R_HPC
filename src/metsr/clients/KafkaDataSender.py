"""Publish METS-R sensor and V2X records to Kafka."""

import json

from kafka import KafkaProducer

from metsr.utils.configuration import (
    DEFAULT_KAFKA_BOOTSTRAP_SERVERS as DEFAULT_BOOTSTRAP_SERVERS,
    DEFAULT_KAFKA_TOPICS,
    config_value,
)


ALLOWED_TOPICS = set(DEFAULT_KAFKA_TOPICS)


class KafkaDataSender:
    def __init__(self, config=None, bootstrap_servers=None):
        self.config = config
        self.bootstrap_servers = bootstrap_servers or config_value(
            config, "kafka_bootstrap_servers", DEFAULT_BOOTSTRAP_SERVERS
        )
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )

    def send(self, topic, data, flush=True):
        if topic not in ALLOWED_TOPICS:
            raise ValueError(
                "Invalid topic. Choose from: " + ", ".join(sorted(ALLOWED_TOPICS))
            )
        records = data if isinstance(data, list) else [data]
        futures = [self.producer.send(topic, record) for record in records]
        if flush:
            self.producer.flush()
            for future in futures:
                future.get()  # flush() does not report records the broker refused

    def close(self):
        self.producer.flush()
        self.producer.close()


if __name__ == "__main__":
    sender = KafkaDataSender()

    # Example data
    link_tt_data = {"link_id": "L123", "travel_time": 45.5}
    link_energy_data = {"link_id": "L123", "energy_consumed": 3.2}
    bsm_data = {"vehicle_id": "V456", "speed": 65.0, "heading": 120}
    v2x_rx_bsm_data = {
        "sender_id": "V456",
        "receiver_id": "V789",
        "message_name": "BasicSafetyMessage",
        "latency_ms": 35.0,
    }

    # Send to each topic
    sender.send("link_tt", link_tt_data)
    sender.send("link_energy", link_energy_data)
    sender.send("bsm", bsm_data)
    sender.send("v2x_rx_bsm", v2x_rx_bsm_data)

    print("Sample messages sent.")
