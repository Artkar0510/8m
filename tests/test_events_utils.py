from datetime import datetime, timezone

import pytest
from fastapi import HTTPException

from core.settings import LimitsSettings, Settings
from schemas.events import EventIn
from utils.auth import extract_project_id
from utils.events import choose_partition_key, to_jsonable_dict, validate_event_size


def make_event(**overrides) -> EventIn:
    data = {
        "type": "custom_event",
        "timestamp": datetime.now(timezone.utc),
        "anonymous_id": "anon-1",
        "properties": {},
    }
    data.update(overrides)
    return EventIn(**data)


def test_choose_partition_key_prefers_user_id() -> None:
    event = make_event(user_id="user-1", anonymous_id="anon-1", session_id="session-1")

    assert choose_partition_key(event) == "user-1"


def test_choose_partition_key_falls_back_to_anonymous_id() -> None:
    event = make_event(anonymous_id="anon-1", session_id="session-1")

    assert choose_partition_key(event) == "anon-1"


def test_choose_partition_key_falls_back_to_session_id_when_model_has_no_identity() -> None:
    event = EventIn.model_construct(
        event_id="event-1",
        type="custom_event",
        timestamp=datetime.now(timezone.utc),
        user_id=None,
        anonymous_id=None,
        session_id="session-1",
        schema_version="1.0",
        properties={},
    )

    assert choose_partition_key(event) == "session-1"


def test_choose_partition_key_falls_back_to_event_id_when_model_has_no_other_key() -> None:
    event = EventIn.model_construct(
        event_id="event-1",
        type="custom_event",
        timestamp=datetime.now(timezone.utc),
        user_id=None,
        anonymous_id=None,
        session_id=None,
        schema_version="1.0",
        properties={},
    )

    assert choose_partition_key(event) == "event-1"


def test_naive_timestamp_is_normalized_to_utc() -> None:
    event = make_event(timestamp=datetime(2026, 5, 1, 12, 0, 0))

    assert event.timestamp.tzinfo == timezone.utc


def test_aware_timestamp_is_converted_to_utc() -> None:
    tz = timezone.utc
    event = make_event(timestamp=datetime(2026, 5, 1, 12, 0, 0, tzinfo=tz))

    assert event.timestamp == datetime(2026, 5, 1, 12, 0, 0, tzinfo=timezone.utc)


def test_extract_project_id_from_project_scoped_token() -> None:
    assert extract_project_id("project-1:secret") == "project-1"


def test_extract_project_id_defaults_to_local() -> None:
    assert extract_project_id("secret") == "local"


def test_validate_event_size_allows_exact_limit() -> None:
    settings = Settings(limits=LimitsSettings(max_event_properties_size_bytes=2))

    validate_event_size(make_event(properties={}), settings)


def test_validate_event_size_rejects_above_limit() -> None:
    settings = Settings(limits=LimitsSettings(max_event_properties_size_bytes=2))

    with pytest.raises(HTTPException) as exc_info:
        validate_event_size(make_event(properties={"x": "y"}), settings)

    assert exc_info.value.status_code == 413


def test_to_jsonable_dict_serializes_datetime() -> None:
    result = to_jsonable_dict({"timestamp": datetime(2026, 5, 1, tzinfo=timezone.utc)})

    assert result == {"timestamp": "2026-05-01T00:00:00+00:00"}
