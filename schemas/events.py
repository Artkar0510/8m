from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator, model_validator


EventType = Literal["click", "page_view", "custom_event"]


class EventIn(BaseModel):
    event_id: UUID = Field(default_factory=uuid4)
    type: EventType
    timestamp: datetime
    user_id: str | None = None
    anonymous_id: str | None = None
    session_id: str | None = None
    schema_version: str = "1.0"
    properties: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_identity(self) -> "EventIn":
        if not self.user_id and not self.anonymous_id:
            raise ValueError("user_id or anonymous_id is required")
        return self

    @field_validator("timestamp")
    @classmethod
    def normalize_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


class EventBatchIn(BaseModel):
    batch_id: UUID = Field(default_factory=uuid4)
    sent_at: datetime | None = None
    events: list[EventIn] = Field(min_length=1)


class EventOut(BaseModel):
    event_id: UUID
    type: EventType
    timestamp: datetime
    received_at: datetime
    project_id: str
    user_id: str | None = None
    anonymous_id: str | None = None
    session_id: str | None = None
    schema_version: str
    properties: dict[str, Any]
    context: dict[str, Any] = Field(default_factory=dict)


class BatchAcceptedItem(BaseModel):
    event_id: UUID


class BatchResponse(BaseModel):
    accepted: int
    rejected: int
    events: list[BatchAcceptedItem] = Field(default_factory=list)
