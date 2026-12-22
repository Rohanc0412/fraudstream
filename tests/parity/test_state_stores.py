"""Parity test: features are the same whether card states are kept in memory or in Redis."""

from collections.abc import Iterator

import pandas as pd
import pytest
from fakeredis import FakeRedis

from fraudstream.clients.redis import create_redis_client
from fraudstream.features.state_store import InMemoryStore, RedisStore, process
from fraudstream.settings import Settings

EVENT_COUNT = 1000


@pytest.fixture(scope="module")
def events(clean: pd.DataFrame) -> list[dict[str, object]]:
    """Evenly spaced fixture rows: they span 60 days, so events also leave the 7-day window."""
    return clean.iloc[:: len(clean) // EVENT_COUNT].to_dict("records")


@pytest.fixture
def fake_redis_store() -> RedisStore:
    """A store on an empty Redis in memory."""
    return RedisStore(FakeRedis(decode_responses=True))


@pytest.fixture
def real_redis_store(events: list[dict[str, object]]) -> Iterator[RedisStore]:
    """A store on the Redis from `make up`, without states of the fixture's cards.

    Only keys of those made-up cards are deleted, so other data in the database is safe.
    """
    keys = {f"card:{event['card_id']}" for event in events}
    with create_redis_client(Settings()) as client:
        client.delete(*keys)
        yield RedisStore(client)
        client.delete(*keys)


@pytest.mark.parametrize(
    "store_fixture",
    [
        pytest.param("fake_redis_store", marks=pytest.mark.unit, id="fakeredis"),
        pytest.param("real_redis_store", marks=pytest.mark.integration, id="real-redis"),
    ],
)
def test_process_redis_and_memory_stores_return_identical_features(
    store_fixture: str, events: list[dict[str, object]], request: pytest.FixtureRequest
) -> None:
    redis_store = request.getfixturevalue(store_fixture)
    memory_store = InMemoryStore()

    assert len(events) == EVENT_COUNT
    for event in events:
        assert process(event, redis_store) == process(event, memory_store), event["trans_num"]
