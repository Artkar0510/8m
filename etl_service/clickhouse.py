from collections.abc import Sequence
from typing import Protocol

from etl_service.models import EventRecord
from etl_service.settings import ClickHouseSettings


class EventsWriter(Protocol):
    def ensure_table(self) -> None:
        ...

    def insert_events(self, events: Sequence[EventRecord]) -> None:
        ...

    def close(self) -> None:
        ...


class ClickHouseEventsWriter:
    columns = [
        "event_id",
        "type",
        "timestamp",
        "received_at",
        "project_id",
        "user_id",
        "anonymous_id",
        "session_id",
        "schema_version",
        "properties",
        "context",
    ]

    def __init__(self, settings: ClickHouseSettings) -> None:
        self._settings = settings
        self._client = self._create_client()

    def _create_client(self):
        try:
            import clickhouse_connect
        except ImportError as exc:
            raise RuntimeError("clickhouse-connect is required for ETL service") from exc

        return clickhouse_connect.get_client(
            host=self._settings.host,
            port=self._settings.port,
            username=self._settings.username,
            password=self._settings.password,
            database=self._settings.database,
            secure=self._settings.secure,
        )

    def ensure_table(self) -> None:
        self._client.command(
            f"""
            CREATE TABLE IF NOT EXISTS {self._settings.database}.{self._settings.table}
            (
                event_id UUID,
                type LowCardinality(String),
                timestamp DateTime64(3, 'UTC'),
                received_at DateTime64(3, 'UTC'),
                project_id String,
                user_id Nullable(String),
                anonymous_id Nullable(String),
                session_id Nullable(String),
                schema_version String,
                properties String,
                context String
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(received_at)
            ORDER BY (project_id, type, received_at, event_id)
            """
        )

    def insert_events(self, events: Sequence[EventRecord]) -> None:
        if not events:
            return

        rows = [event.to_clickhouse_row() for event in events]
        self._client.insert(
            table=self._settings.table,
            data=rows,
            column_names=self.columns,
            database=self._settings.database,
        )

    def close(self) -> None:
        self._client.close()
