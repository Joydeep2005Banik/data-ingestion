

import json

from kafka import KafkaProducer


class KafkaStreamer:
    def __init__(self, bootstrap_servers: str) -> None:
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            acks="all",
        )

    def send(self, topic: str, key: str, message: dict) -> None:
        self.producer.send(topic, key=key, value=message)

    def flush(self) -> None:
        self.producer.flush()