from datetime import datetime, timezone
from uuid import uuid4

from etl_service.etl import EventBatch, KafkaToClickHouseEtl
from etl_service.models import EventRecord, parse_event_payload
from schemas.events import EventOut


class FakeMessage:
    def __init__(self, topic: str, partition: int, offset: int) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


def make_event() -> EventRecord:
    now = datetime.now(timezone.utc)
    return EventRecord(
        event_id=uuid4(),
        type="page_view",
        timestamp=now,
        received_at=now,
        project_id="local",
        anonymous_id="anon-1",
        schema_version="1.0",
        properties={"url": "https://example.com"},
        context={"user_agent": "test"},
    )


def test_event_record_to_clickhouse_row_serializes_nested_fields() -> None:
    row = make_event().to_clickhouse_row()

    assert row[1] == "page_view"
    assert row[4] == "local"
    assert row[9] == '{"url": "https://example.com"}'
    assert row[10] == '{"user_agent": "test"}'


def test_parse_event_payload() -> None:
    event = make_event()

    parsed = parse_event_payload(event.model_dump_json().encode("utf-8"))

    assert parsed.event_id == event.event_id
    assert parsed.type == event.type


def test_parse_event_payload_accepts_ingestion_event_out_schema() -> None:
    now = datetime.now(timezone.utc)
    event = EventOut(
        event_id=uuid4(),
        type="click",
        timestamp=now,
        received_at=now,
        project_id="local",
        anonymous_id="anon-1",
        schema_version="1.0",
        properties={"button": "buy"},
        context={"source_ip": "127.0.0.1"},
    )

    parsed = parse_event_payload(event.model_dump_json().encode("utf-8"))

    assert parsed == EventRecord.model_validate(event.model_dump())


def test_batch_flushes_when_max_size_is_reached() -> None:
    batch = EventBatch(max_size=2, flush_interval_seconds=100)
    event = make_event()

    batch.add(event, FakeMessage("events", 0, 1))
    assert not batch.should_flush()

    batch.add(event, FakeMessage("events", 0, 2))
    assert batch.should_flush()


def test_batch_clear_resets_events_and_messages() -> None:
    batch = EventBatch(max_size=1, flush_interval_seconds=100)
    batch.add(make_event(), FakeMessage("events", 0, 1))

    batch.clear()

    assert batch.events == []
    assert batch.messages == []


def test_commit_offsets_use_last_offset_per_partition() -> None:
    offsets = KafkaToClickHouseEtl._commit_offsets(
        [
            FakeMessage("events", 0, 1),
            FakeMessage("events", 0, 3),
            FakeMessage("events", 1, 7),
        ]
    )

    result = {(item.topic, item.partition): item.offset for item in offsets}

    assert result == {
        ("events", 0): 4,
        ("events", 1): 8,
    }
