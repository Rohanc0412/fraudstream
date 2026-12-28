"""Tests for the console routes, without Kafka, Postgres, MLflow or Prometheus."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest
from confluent_kafka import KafkaError, KafkaException
from fakeredis import FakeRedis
from fastapi import FastAPI
from fastapi.sse import ServerSentEvent
from fastapi.testclient import TestClient
from pydantic import ValidationError

from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION
from fraudstream.serving.api import console_routes
from fraudstream.serving.api.app import create_app
from fraudstream.serving.api.auth import read_epoch_seconds
from fraudstream.serving.api.console_routes import (
    STREAM_GROUP_PREFIX,
    ConsoleBackend,
    get_connection,
    open_console,
    stream_decisions,
)
from fraudstream.serving.model_router import RolloutControls, write_rollout_controls
from fraudstream.settings import Settings
from tests.fixtures.console_login import make_client, make_console_settings, make_cookies

pytestmark = pytest.mark.unit

DECISION = {
    "trans_num": "t-3",
    "ts": datetime(2020, 7, 1, tzinfo=UTC),
    "features": {"amt": 12.5},
    "score": 0.9,
    "decision": "decline",
    "model_version": "1",
    "model_role": "champion",
    "reasons": [{"feature": "amt", "value": 12.5, "shap": 1.5, "text": "amount 12.50"}],
}
ALERT = {
    "labels": {"alertname": "ScorerDown", "severity": "critical"},
    "annotations": {"summary": "No scorer answers"},
    "state": "firing",
    "activeAt": "2026-12-28T10:00:00.123456789Z",
}


@pytest.fixture
def backend(settings: Settings) -> ConsoleBackend:
    """Backend with a Redis and a registry in memory."""
    aliases = {CHAMPION: "3", CHALLENGER: "4"}
    return ConsoleBackend(settings, FakeRedis(decode_responses=True), Mock(get=aliases.get))


@pytest.fixture
def connection() -> MagicMock:
    """Postgres connection that finds what a test puts into it."""
    return MagicMock()


@pytest.fixture
def client(backend: ConsoleBackend, connection: MagicMock) -> TestClient:
    """Client that has logged in."""
    app = create_app()
    app.state.console_settings = make_console_settings()
    app.state.console = backend
    app.dependency_overrides[get_connection] = lambda: connection
    client = make_client(app)
    client.cookies.update(make_cookies(app.state.console_settings))
    return client


def make_message(value: bytes = b"{}", error: KafkaError | None = None) -> Mock:
    """A Kafka message."""
    return Mock(value=lambda: value, error=lambda: error)


@pytest.fixture
def consumers(monkeypatch: pytest.MonkeyPatch) -> list[SimpleNamespace]:
    """Every consumer that a stream creates; each has an empty batch and then two messages."""
    created = []

    def create(_settings: Settings, group_id: str, start_at: str) -> Mock:
        batches = iter([[], [make_message(b'{"n": 1}'), make_message(b'{"n": 2}')]])
        consumer = Mock(consume=Mock(side_effect=lambda *_, **__: next(batches, [])))
        created.append(SimpleNamespace(group_id=group_id, start_at=start_at, client=consumer))
        return consumer

    monkeypatch.setattr(console_routes, "create_kafka_consumer", create)
    monkeypatch.setattr(console_routes, "STREAM_IDLE_SECONDS", 0)
    return created


def read_stream(stream: AsyncIterator[ServerSentEvent], count: int) -> list[str | None]:
    """Read some events, then leave as a client does."""

    async def read() -> list[str | None]:
        events = [(await anext(stream)).raw_data for _ in range(count)]
        await stream.aclose()
        return events

    return asyncio.run(read())


def test_stream_sends_messages_unchanged_and_closes_consumer(
    backend: ConsoleBackend, consumers: list[SimpleNamespace]
) -> None:
    events = read_stream(stream_decisions(backend, read_epoch_seconds() + 60), 2)

    assert events == ['{"n": 1}', '{"n": 2}']
    (consumer,) = consumers
    assert consumer.start_at == "latest"
    consumer.client.subscribe.assert_called_once_with(["decisions"])
    consumer.client.close.assert_called_once_with()


def test_stream_each_connection_has_its_own_group(
    backend: ConsoleBackend, consumers: list[SimpleNamespace]
) -> None:
    for _ in range(2):
        read_stream(stream_decisions(backend, read_epoch_seconds() + 60), 1)

    first, second = (consumer.group_id for consumer in consumers)
    assert first != second
    assert first.startswith(STREAM_GROUP_PREFIX)


def test_stream_ends_with_session(
    backend: ConsoleBackend, consumers: list[SimpleNamespace]
) -> None:
    with pytest.raises(StopAsyncIteration):
        read_stream(stream_decisions(backend, read_epoch_seconds()), 1)

    consumers[0].client.close.assert_called_once_with()


def test_stream_kafka_error_ends_connection(
    backend: ConsoleBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    error = KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
    consumer = Mock(consume=Mock(return_value=[make_message(error=error)]))
    monkeypatch.setattr(console_routes, "create_kafka_consumer", lambda *_, **__: consumer)

    with pytest.raises(KafkaException):
        read_stream(stream_decisions(backend, read_epoch_seconds() + 60), 1)

    consumer.close.assert_called_once_with()


def find_rows(connection: MagicMock, rows: list[dict[str, Any]]) -> MagicMock:
    """Let the queue query find these rows; returns the cursor's execute."""
    execute = connection.cursor.return_value.__enter__.return_value.execute
    execute.return_value.fetchall.return_value = rows
    return execute


def test_queue_full_page_names_the_next_one(client: TestClient, connection: MagicMock) -> None:
    rows = [DECISION | {"trans_num": f"t-{number}"} for number in (3, 2, 1)]
    execute = find_rows(connection, rows)

    page = client.get("/api/queue", params={"status": "open", "limit": 2, "before": "t-4"}).json()

    assert [item["trans_num"] for item in page["items"]] == ["t-3", "t-2"]
    assert page["items"][0]["reasons"] == DECISION["reasons"]
    assert page["next_before"] == "t-2"
    assert execute.call_args.args[1] == {"before": "t-4", "limit": 3}


def test_queue_last_page_has_no_next(client: TestClient, connection: MagicMock) -> None:
    find_rows(connection, [DECISION])

    page = client.get("/api/queue", params={"limit": 1}).json()

    assert (len(page["items"]), page["next_before"]) == (1, None)


@pytest.mark.parametrize(
    "query", [{"status": "closed"}, {"limit": 0}, {"limit": 201}, {"before": "a\0b"}]
)
def test_queue_invalid_query_answers_422(client: TestClient, query: dict[str, Any]) -> None:
    assert client.get("/api/queue", params=query).status_code == 422


def test_labels_known_transaction_answers_with_verdict(client: TestClient) -> None:
    verdict = {"trans_num": "t-3", "label": "fraud"}

    response = client.post("/api/labels", json=verdict)

    assert (response.status_code, response.json()) == (200, verdict)


def test_labels_transaction_without_decision_answers_404(
    client: TestClient, connection: MagicMock
) -> None:
    connection.execute.return_value.fetchone.return_value = None

    response = client.post("/api/labels", json={"trans_num": "unknown", "label": "legit"})

    assert response.status_code == 404
    assert connection.execute.call_count == 1


@pytest.mark.parametrize(
    "body",
    [
        {"trans_num": "t-3", "label": "maybe"},
        {"trans_num": "t\0", "label": "fraud"},
        {"trans_num": "t-3", "label": "fraud", "source": "chargeback"},
    ],
)
def test_labels_invalid_body_answers_422(client: TestClient, body: dict[str, str]) -> None:
    assert client.post("/api/labels", json=body).status_code == 422


def test_model_status_combines_registry_redis_and_prometheus(
    client: TestClient, backend: ConsoleBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_rollout_controls(backend.redis_client, RolloutControls(10, is_shadow_on=True))
    monkeypatch.setattr(console_routes, "fetch_firing_alerts", lambda _url: [ALERT])

    status = client.get("/api/model/status").json()

    assert status == {
        "champion_version": "3",
        "challenger_version": "4",
        "canary_pct": 10,
        "shadow": True,
        "open_alerts": [
            {
                "name": "ScorerDown",
                "severity": "critical",
                "summary": "No scorer answers",
                "active_since": "2026-12-28T10:00:00.123456Z",
            }
        ],
    }


def test_model_status_without_prometheus_has_unknown_alerts(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        console_routes, "fetch_firing_alerts", Mock(side_effect=ConnectionRefusedError)
    )

    status = client.get("/api/model/status").json()

    assert status["open_alerts"] is None
    assert status["champion_version"] == "3"


def test_open_console_prepares_backend(settings: Settings, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(console_routes, "ConsoleSettings", make_console_settings)
    monkeypatch.setattr(console_routes, "Settings", lambda: settings)
    app = FastAPI(lifespan=open_console)

    with TestClient(app):
        assert app.state.console.settings is settings
        assert app.state.console.decisions_topic == "decisions"
        assert app.state.console_settings.console_username == "analyst"


def test_open_console_without_login_settings_stops_start(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail() -> None:
        raise ValidationError.from_exception_data("ConsoleSettings", [])

    monkeypatch.setattr(console_routes, "ConsoleSettings", fail)

    with (
        pytest.raises(ValidationError, match="ConsoleSettings"),
        TestClient(FastAPI(lifespan=open_console)),
    ):
        pass
