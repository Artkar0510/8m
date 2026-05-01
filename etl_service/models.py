import json
from typing import Any

from schemas.events import EventOut


class EventRecord(EventOut):
    def to_clickhouse_row(self) -> tuple[Any, ...]:
        return (
            str(self.event_id),
            self.type,
            self.timestamp,
            self.received_at,
            self.project_id,
            self.user_id,
            self.anonymous_id,
            self.session_id,
            self.schema_version,
            json.dumps(self.properties, default=str),
            json.dumps(self.context, default=str),
        )


def parse_event_payload(payload: bytes) -> EventRecord:
    return EventRecord.model_validate_json(payload)
