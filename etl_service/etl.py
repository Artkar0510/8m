import logging
import signal
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition

from etl_service.clickhouse import EventsWriter
from etl_service.models import EventRecord, parse_event_payload
from etl_service.settings import Settings

logger = logging.getLogger(__name__)


@dataclass
class EventBatch:
    max_size: int
    flush_interval_seconds: float
    events: list[EventRecord] = field(default_factory=list)
    messages: list[Message] = field(default_factory=list)
    last_flush_at: float = field(default_factory=time.monotonic)

    def add(self, event: EventRecord, message: Message) -> None:
        self.events.append(event)
        self.messages.append(message)

    def should_flush(self) -> bool:
        if len(self.events) >= self.max_size:
            return True
        if self.events and time.monotonic() - self.last_flush_at >= self.flush_interval_seconds:
            return True
        return False

    def clear(self) -> None:
        self.events.clear()
        self.messages.clear()
        self.last_flush_at = time.monotonic()


class KafkaToClickHouseEtl:
    def __init__(self, settings: Settings, writer: EventsWriter) -> None:
        self._settings = settings
        self._writer = writer
        self._consumer = self._create_consumer()
        self._stopped = False
        self._batch = EventBatch(
            max_size=settings.etl.insert_batch_size,
            flush_interval_seconds=settings.etl.flush_interval_seconds,
        )

    def _create_consumer(self) -> Consumer:
        return Consumer(
            {
                "bootstrap.servers": self._settings.kafka.bootstrap_servers,
                "group.id": self._settings.kafka.group_id,
                "auto.offset.reset": self._settings.kafka.auto_offset_reset,
                "enable.auto.commit": self._settings.kafka.enable_auto_commit,
            }
        )

    def run(self) -> None:
        if self._settings.etl.create_table:
            self._writer.ensure_table()

        self._consumer.subscribe([self._settings.kafka.topic_raw])
        self._install_signal_handlers()

        try:
            while not self._stopped:
                self.poll_once()
        finally:
            self.flush()
            self._consumer.close()
            self._writer.close()

    def poll_once(self) -> None:
        message = self._consumer.poll(self._settings.kafka.poll_timeout_seconds)
        if message is None:
            if self._batch.should_flush():
                self.flush()
            return

        if message.error():
            raise KafkaException(message.error())

        try:
            event = parse_event_payload(message.value())
        except Exception:
            logger.exception("failed_to_parse_event")
            self._consumer.commit(message=message, asynchronous=False)
            return

        self._batch.add(event, message)
        if self._batch.should_flush():
            self.flush()

    def flush(self) -> None:
        if not self._batch.events:
            return

        events = list(self._batch.events)
        messages = list(self._batch.messages)

        self._writer.insert_events(events)
        self._consumer.commit(offsets=self._commit_offsets(messages), asynchronous=False)
        logger.info("events_inserted", extra={"count": len(events)})
        self._batch.clear()

    def stop(self, *_args: Any) -> None:
        self._stopped = True

    def _install_signal_handlers(self) -> None:
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)

    @staticmethod
    def _commit_offsets(messages: Sequence[Message]) -> list[TopicPartition]:
        offsets: dict[tuple[str, int], int] = {}
        for message in messages:
            key = (message.topic(), message.partition())
            offsets[key] = max(offsets.get(key, -1), message.offset() + 1)

        return [
            TopicPartition(topic=topic, partition=partition, offset=offset)
            for (topic, partition), offset in offsets.items()
        ]
