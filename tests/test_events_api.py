from datetime import datetime, timezone

from fastapi.testclient import TestClient

from core.settings import ApiSettings, LimitsSettings, Settings, get_settings
from main import create_app


def build_payload(**overrides) -> dict:
    payload = {
        "type": "page_view",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "anonymous_id": "anon-1",
        "properties": {"url": "https://example.com"},
    }
    payload.update(overrides)
    return payload


def test_health(client: TestClient) -> None:
    response = client.get("/api/v1/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_ready_returns_ready_when_producer_initialized(client: TestClient) -> None:
    response = client.get("/api/v1/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_create_single_event(client: TestClient, auth_headers: dict[str, str]) -> None:
    response = client.post(
        "/api/v1/events",
        json=build_payload(),
        headers=auth_headers,
    )
    producer = client.app.state.producer

    assert response.status_code == 202
    assert response.json()["accepted"] == 1
    assert response.json()["rejected"] == 0
    assert len(response.json()["events"]) == 1
    assert len(producer.messages) == 1
    assert producer.messages[0]["topic"] == "analytics.events.raw"
    assert producer.messages[0]["key"] == "anon-1"
    assert producer.messages[0]["value"]["project_id"] == "local"
    assert producer.messages[0]["value"]["context"]["user_agent"] == "testclient"


def test_create_batch(client: TestClient, auth_headers: dict[str, str]) -> None:
    response = client.post(
        "/api/v1/batch",
        json={"events": [build_payload(), build_payload(anonymous_id="anon-2")]},
        headers=auth_headers,
    )
    producer = client.app.state.producer

    assert response.status_code == 202
    assert response.json()["accepted"] == 2
    assert len(producer.messages) == 2
    assert [message["key"] for message in producer.messages] == ["anon-1", "anon-2"]


def test_bearer_token_auth_extracts_project_id(fake_producer_class) -> None:
    settings = Settings(api=ApiSettings(api_keys=["project-42:secret"]))
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: settings

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/events",
            json=build_payload(),
            headers={"Authorization": "Bearer project-42:secret"},
        )
        producer = client.app.state.producer

    assert response.status_code == 202
    assert producer.messages[0]["value"]["project_id"] == "project-42"


def test_authorization_bearer_takes_precedence_over_x_api_key(fake_producer_class) -> None:
    settings = Settings(api=ApiSettings(api_keys=["project-42:secret"]))
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: settings

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/events",
            json=build_payload(),
            headers={
                "Authorization": "Bearer project-42:secret",
                "X-API-Key": "wrong-token",
            },
        )
        producer = client.app.state.producer

    assert response.status_code == 202
    assert producer.messages[0]["value"]["project_id"] == "project-42"


def test_requires_api_key(client: TestClient) -> None:
    response = client.post("/api/v1/events", json=build_payload())

    assert response.status_code == 401
    assert response.json()["detail"] == "Invalid or missing API key"


def test_rejects_invalid_api_key(client: TestClient) -> None:
    response = client.post(
        "/api/v1/events",
        json=build_payload(),
        headers={"X-API-Key": "wrong-token"},
    )

    assert response.status_code == 401


def test_requires_identity(client: TestClient, auth_headers: dict[str, str]) -> None:
    payload = build_payload()
    payload.pop("anonymous_id")

    response = client.post(
        "/api/v1/events",
        json=payload,
        headers=auth_headers,
    )

    assert response.status_code == 422


def test_rejects_invalid_event_type(client: TestClient, auth_headers: dict[str, str]) -> None:
    response = client.post(
        "/api/v1/events",
        json=build_payload(type="unknown"),
        headers=auth_headers,
    )

    assert response.status_code == 422


def test_rejects_missing_timestamp(client: TestClient, auth_headers: dict[str, str]) -> None:
    payload = build_payload()
    payload.pop("timestamp")

    response = client.post(
        "/api/v1/events",
        json=payload,
        headers=auth_headers,
    )

    assert response.status_code == 422


def test_rejects_empty_batch(client: TestClient, auth_headers: dict[str, str]) -> None:
    response = client.post(
        "/api/v1/batch",
        json={"events": []},
        headers=auth_headers,
    )

    assert response.status_code == 422


def test_rejects_batch_above_configured_limit(
    fake_producer_class,
    auth_headers: dict[str, str],
) -> None:
    settings = Settings(limits=LimitsSettings(max_batch_size=1))
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: settings

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/batch",
            json={"events": [build_payload(), build_payload(anonymous_id="anon-2")]},
            headers=auth_headers,
        )

    assert response.status_code == 413
    assert response.json()["detail"] == "Batch size exceeds 1 events"


def test_allows_batch_at_configured_limit(
    fake_producer_class,
    auth_headers: dict[str, str],
) -> None:
    settings = Settings(limits=LimitsSettings(max_batch_size=2))
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: settings

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/batch",
            json={"events": [build_payload(), build_payload(anonymous_id="anon-2")]},
            headers=auth_headers,
        )

    assert response.status_code == 202
    assert response.json()["accepted"] == 2


def test_rejects_event_properties_above_configured_limit(
    fake_producer_class,
    auth_headers: dict[str, str],
) -> None:
    settings = Settings(limits=LimitsSettings(max_event_properties_size_bytes=2))
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: settings

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/events",
            json=build_payload(properties={"x": "y"}),
            headers=auth_headers,
        )

    assert response.status_code == 413
    assert response.json()["detail"] == "Event properties are too large"


def test_allows_event_properties_at_configured_limit(
    fake_producer_class,
    auth_headers: dict[str, str],
) -> None:
    settings = Settings(limits=LimitsSettings(max_event_properties_size_bytes=2))
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: settings

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/events",
            json=build_payload(properties={}),
            headers=auth_headers,
        )

    assert response.status_code == 202


def test_returns_503_when_kafka_send_fails(
    fake_producer_class,
    auth_headers: dict[str, str],
) -> None:
    fake_producer_class.fail_after = 0

    with TestClient(create_app()) as client:
        response = client.post(
            "/api/v1/events",
            json=build_payload(),
            headers=auth_headers,
        )

    assert response.status_code == 503
    assert response.json()["detail"] == "Kafka is temporarily unavailable"


def test_batch_stops_and_returns_503_when_kafka_fails_mid_batch(
    fake_producer_class,
    auth_headers: dict[str, str],
) -> None:
    fake_producer_class.fail_after = 1

    with TestClient(create_app()) as client:
        response = client.post(
            "/api/v1/batch",
            json={"events": [build_payload(), build_payload(anonymous_id="anon-2")]},
            headers=auth_headers,
        )
        producer = client.app.state.producer

    assert response.status_code == 503
    assert len(producer.messages) == 1

