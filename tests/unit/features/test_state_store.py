"""Tests for the card state stores."""

import json
from collections import deque
from datetime import UTC, datetime
from unittest.mock import Mock

import pytest
from fakeredis import FakeRedis
from redis.client import Pipeline

from fraudstream.features import state_store
from fraudstream.features.feature_engineering import CardState
from fraudstream.features.state_store import InMemoryStore, RedisStore, StateStore, process

EIGHT_DAYS = 8 * 24 * 3600
STATE = CardState(deque([(1583798399.123457, 0.1), (1583798400.0, 20.0)]), 1583798400.0, 5, 70.3)
EVENT = {
    "card_id": "a",
    "ts": datetime(2020, 3, 9, 23, 59, 59, tzinfo=UTC),
    "amt": 12.5,
    "category": "travel",
    "lat": 0.0,
    "long": 0.0,
    "merch_lat": 0.0,
    "merch_long": 1.0,
}


@pytest.fixture
def redis_client() -> FakeRedis:
    """An empty Redis in memory that returns text, like the client from the factory."""
    return FakeRedis(decode_responses=True)


@pytest.fixture(params=["memory", "redis"])
def store(request: pytest.FixtureRequest, redis_client: FakeRedis) -> StateStore:
    """Each kind of store in turn, empty."""
    return InMemoryStore() if request.param == "memory" else RedisStore(redis_client)


@pytest.mark.unit
def test_get_unknown_card_returns_empty_state(store: StateStore) -> None:
    store.put("a", STATE)

    assert store.get("b") == CardState()


@pytest.mark.unit
def test_put_existing_card_replaces_its_state(store: StateStore) -> None:
    store.put("a", CardState(n_total=1))

    store.put("a", STATE)

    assert store.get("a") == STATE


@pytest.mark.unit
def test_redis_store_put_writes_json_under_card_key(redis_client: FakeRedis) -> None:
    RedisStore(redis_client).put("a", STATE)

    assert redis_client.keys() == ["card:a"]
    assert json.loads(redis_client.get("card:a")) == STATE.to_dict()


@pytest.mark.unit
def test_redis_store_put_restarts_expiry_of_eight_days(redis_client: FakeRedis) -> None:
    store = RedisStore(redis_client)
    store.put("a", STATE)
    redis_client.expire("card:a", 60)

    store.put("a", STATE)

    assert EIGHT_DAYS - 60 < redis_client.ttl("card:a") <= EIGHT_DAYS


@pytest.mark.unit
def test_process_repeated_card_counts_only_prior_events(store: StateStore) -> None:
    counts = [process(EVENT | {"card_id": card}, store)["cnt_1h"] for card in ("a", "a", "b")]

    assert counts == [0, 1, 0]


@pytest.mark.unit
def test_process_invalid_event_stores_nothing() -> None:
    store = Mock(spec=InMemoryStore)
    store.get.return_value = CardState()

    with pytest.raises(KeyError):
        process({key: value for key, value in EVENT.items() if key != "lat"}, store)

    store.put.assert_not_called()


@pytest.mark.unit
def test_put_processed_stores_state_and_marks_transaction_for_14_days(
    redis_client: FakeRedis,
) -> None:
    store = RedisStore(redis_client)

    store.put_processed("a", STATE, "t1")

    assert store.get("a") == STATE
    assert store.is_processed("t1")
    assert not store.is_processed("t2")
    assert redis_client.ttl("card:a") == EIGHT_DAYS
    assert redis_client.ttl("processed:t1") == 1_209_600


@pytest.mark.unit
def test_put_processed_failing_transaction_changes_nothing(
    redis_client: FakeRedis, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = RedisStore(redis_client)
    monkeypatch.setattr(Pipeline, "execute", Mock(side_effect=ConnectionError))

    with pytest.raises(ConnectionError):
        store.put_processed("a", STATE, "t1")

    assert redis_client.keys() == []


@pytest.mark.unit
def test_redis_store_delete_forgets_only_the_given_cards_and_transactions(
    redis_client: FakeRedis, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(state_store, "DELETE_BATCH_SIZE", 2)
    store = RedisStore(redis_client)
    for name in ("a", "b", "c"):
        store.put_processed(name, STATE, f"txn-{name}")

    store.delete(["a", "b"], ["txn-a", "txn-b"])

    assert set(redis_client.keys()) == {"card:c", "processed:txn-c"}
