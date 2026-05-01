import json
from datetime import datetime, timezone
from typing import Any

from fastapi import HTTPException, Request, status
from fastapi.encoders import jsonable_encoder

from core.settings import Settings
from schemas.events import EventIn, EventOut


def choose_partition_key(event: EventIn) -> str:
    return str(event.user_id or event.anonymous_id or event.session_id or event.event_id)


def enrich_event(event: EventIn, request: Request, project_id: str) -> EventOut:
    source_ip = request.client.host if request.client else None
    user_agent = request.headers.get("user-agent")

    return EventOut(
        **event.model_dump(),
        received_at=datetime.now(timezone.utc),
        project_id=project_id,
        context={
            "source_ip": source_ip,
            "user_agent": user_agent,
        },
    )


def validate_event_size(event: EventIn, settings: Settings) -> None:
    properties_bytes = len(json.dumps(event.properties, default=str).encode("utf-8"))
    if properties_bytes > settings.limits.max_event_properties_size_bytes:
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail="Event properties are too large",
        )


def to_jsonable_dict(value: Any) -> dict[str, Any]:
    return jsonable_encoder(value)
