import asyncio
import json
from typing import Any, Protocol

from confluent_kafka import Producer as ConfluentProducer

from core.settings import Settings


class Producer(Protocol):
    async def start(self) -> None:
        ...

    async def stop(self) -> None:
        ...

    async def send(self, topic: str, key: str, value: dict[str, Any]) -> None:
        ...


class KafkaProducer:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._producer: Any = None

    async def start(self) -> None:

        self._producer = ConfluentProducer(
            {
                "bootstrap.servers": self._settings.kafka.bootstrap_servers,
                "client.id": self._settings.kafka.client_id,
                "acks": "all",
                "compression.type": "lz4",
                "linger.ms": 10,
                "enable.idempotence": True,
            }
        )

    async def stop(self) -> None:
        if self._producer is not None:
            await asyncio.to_thread(self._producer.flush, 10)

    async def send(self, topic: str, key: str, value: dict[str, Any]) -> None:
        if self._producer is None:
            raise RuntimeError("Kafka producer is not started")
        await asyncio.to_thread(self._send_sync, topic, key, value)

    def _send_sync(self, topic: str, key: str, value: dict[str, Any]) -> None:
        payload = json.dumps(value, default=str).encode("utf-8")
        delivery_error: list[Exception] = []

        def delivery_callback(error: Any, message: Any) -> None:
            if error is not None:
                delivery_error.append(RuntimeError(str(error)))

        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload,
            on_delivery=delivery_callback,
        )
        self._producer.flush()

        if delivery_error:
            raise delivery_error[0]


def create_producer(settings: Settings) -> Producer:
    return KafkaProducer(settings)
