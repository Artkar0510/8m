from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from main import create_app


class FakeProducer:
    fail_after: int | None = None

    def __init__(self, *_args: Any, **_kwargs: Any) -> None:
        self.messages: list[dict[str, Any]] = []

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def send(self, topic: str, key: str, value: dict[str, Any]) -> None:
        if self.fail_after is not None and len(self.messages) >= self.fail_after:
            raise RuntimeError("producer failed")
        self.messages.append({"topic": topic, "key": key, "value": value})


@pytest.fixture
def fake_producer_class(monkeypatch: pytest.MonkeyPatch) -> type[FakeProducer]:
    FakeProducer.fail_after = None
    monkeypatch.setattr("db.kafka.KafkaProducer", FakeProducer)
    return FakeProducer


@pytest.fixture
def client(fake_producer_class: type[FakeProducer]) -> Iterator[TestClient]:
    with TestClient(create_app()) as test_client:
        yield test_client


@pytest.fixture
def auth_headers() -> dict[str, str]:
    return {"X-API-Key": "local-dev-token"}
