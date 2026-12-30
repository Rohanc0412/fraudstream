"""Tests for POST /score, with a fake Redis and a model in memory."""

from types import SimpleNamespace
from typing import Any

import numpy as np
import pandas as pd
import pytest
from fakeredis import FakeRedis
from fastapi import FastAPI
from fastapi.testclient import TestClient

from fraudstream.data.event_models import DecisionEvent, TransactionEvent
from fraudstream.features.state_store import RedisStore, process
from fraudstream.registry.model_loader import LiveModels, LoadedModel
from fraudstream.serving.api import scoring_routes
from fraudstream.serving.api.app import create_app
from fraudstream.serving.api.scoring_routes import TransactionScorer, open_scorer, router
from fraudstream.serving.model_router import CANARY_PCT_KEY
from fraudstream.streaming.transaction_replayer import build_events
from tests.fixtures.fake_explainer import FirstFeaturesExplainer

pytestmark = pytest.mark.unit


class CountModel:
    """Booster whose score grows with the number of earlier transactions of the card."""

    def predict(self, rows: pd.DataFrame) -> np.ndarray:
        """Score rows of model inputs."""
        return rows["cnt_7d"].to_numpy() / 100


MODELS = LiveModels(
    LoadedModel("1", CountModel(), 0.5, 0.02, FirstFeaturesExplainer()),
    LoadedModel("2", CountModel(), 0.5, 0.02, FirstFeaturesExplainer()),
)


@pytest.fixture
def redis_client() -> FakeRedis:
    """An empty Redis in memory."""
    return FakeRedis(decode_responses=True)


@pytest.fixture
def client(redis_client: FakeRedis) -> TestClient:
    """Client for an application that has not opened its real connections."""
    app = create_app()
    app.state.scorer = TransactionScorer(redis_client, SimpleNamespace(models=MODELS))
    return TestClient(app)


@pytest.fixture
def card_events(clean: pd.DataFrame) -> list[TransactionEvent]:
    """Four transactions of one card."""
    return list(build_events(clean[clean["card_id"] == clean["card_id"].iloc[0]].head(4)))


def post(client: TestClient, event: TransactionEvent) -> Any:
    """Send a transaction."""
    return client.post("/score", json=event.model_dump(mode="json"))


def test_score_card_with_history_uses_stored_state(
    client: TestClient, redis_client: FakeRedis, card_events: list[TransactionEvent]
) -> None:
    store = RedisStore(redis_client)
    *earlier, event = card_events
    for prior in earlier:
        process(prior.model_dump(), store)

    response = post(client, event)

    decision = DecisionEvent.model_validate(response.json())
    assert response.status_code == 200
    assert decision.trans_num == event.trans_num
    assert decision.features == process(event.model_dump(), store)
    assert (decision.score, decision.decision) == (0.03, "review")
    assert len(decision.reasons) == 3


def test_score_stores_nothing(
    client: TestClient, redis_client: FakeRedis, card_events: list[TransactionEvent]
) -> None:
    first, second = (post(client, card_events[0]).json() for _ in range(2))

    assert first == second
    assert redis_client.keys() == []


def test_score_during_canary_uses_challenger(
    client: TestClient, redis_client: FakeRedis, card_events: list[TransactionEvent]
) -> None:
    redis_client.set(CANARY_PCT_KEY, 100)

    decision = post(client, card_events[0]).json()

    assert (decision["model_role"], decision["model_version"]) == ("challenger", "2")


def test_score_event_with_label_is_rejected(
    client: TestClient, card_events: list[TransactionEvent]
) -> None:
    body = card_events[0].model_dump(mode="json") | {"is_fraud": True}

    assert client.post("/score", json=body).status_code == 422


def test_application_start_loads_models_and_stop_ends_watcher(
    monkeypatch: pytest.MonkeyPatch, redis_client: FakeRedis, card_events: list[TransactionEvent]
) -> None:
    stops = []

    class FakeWatcher:
        """Watcher that has its models already."""

        models = MODELS

        def __init__(self, *_arguments: object) -> None:
            """Accept the arguments of the real one."""

        def start(self, _interval: float, stop: Any) -> None:
            """Keep the event that ends the thread."""
            stops.append(stop)

    monkeypatch.setattr(scoring_routes, "Settings", lambda: None)
    monkeypatch.setattr(scoring_routes, "select_server", lambda _settings: None)
    monkeypatch.setattr(scoring_routes, "create_redis_client", lambda _settings: redis_client)
    monkeypatch.setattr(scoring_routes, "LiveModelWatcher", FakeWatcher)

    app = FastAPI(lifespan=open_scorer)
    app.include_router(router)
    with TestClient(app) as client:
        assert post(client, card_events[0]).status_code == 200
        assert not stops[0].is_set()

    assert stops[0].is_set()
