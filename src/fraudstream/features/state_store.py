"""Keep the state of each card between its transactions.

The scoring consumer keeps states in Redis, so they survive a restart; batch jobs and tests can keep
them in memory. Both stores return equal states, so features do not depend on where a state is kept.
Feature logic stays in feature_engineering.py; this module only loads and saves its state.
"""

import json
from collections.abc import Iterable
from typing import Any, Protocol

from redis import Redis

from fraudstream.features.feature_engineering import (
    HOURS_PER_DAY,
    LONGEST_WINDOW,
    SECONDS_PER_HOUR,
    CardState,
    compute_features,
    update_state,
)

# 8 days: one more than the longest window, so no event expires while a window can still count it.
STATE_TTL_SECONDS = LONGEST_WINDOW + HOURS_PER_DAY * SECONDS_PER_HOUR
# 14 days, in wall-clock time: how long a repeated transaction is recognised.
PROCESSED_TTL_SECONDS = 14 * HOURS_PER_DAY * SECONDS_PER_HOUR
# Keys per command, because Redis serves nobody else while it runs one.
DELETE_BATCH_SIZE = 1_000


class StateStore(Protocol):
    """Storage for one CardState per card."""

    def get(self, card_id: str) -> CardState:
        """Load the state of a card.

        Args:
            card_id: Pseudonym of the card.

        Returns:
            The state last stored, or an empty one if there is none. Callers must not modify it.
        """
        ...

    def put(self, card_id: str, state: CardState) -> None:
        """Replace the state of a card.

        Args:
            card_id: Pseudonym of the card.
            state: State to store. Callers must not modify it afterwards.
        """
        ...


class InMemoryStore:
    """StateStore in a dictionary, for one process. States never expire."""

    def __init__(self) -> None:
        """Create an empty store."""
        self._states: dict[str, CardState] = {}

    def get(self, card_id: str) -> CardState:
        """Load the state of a card; see StateStore.get."""
        return self._states.get(card_id, CardState())

    def put(self, card_id: str, state: CardState) -> None:
        """Replace the state of a card; see StateStore.put."""
        self._states[card_id] = state


class RedisStore:
    """StateStore in Redis, as JSON under one key per card.

    A state expires when its card has had no update for STATE_TTL_SECONDS. Redis measures that in
    wall-clock time; it only limits memory and is not part of any feature window.
    """

    def __init__(self, client: "Redis[str]") -> None:
        """Create a store.

        Args:
            client: Client from clients.redis.create_redis_client.
        """
        self._client = client

    def get(self, card_id: str) -> CardState:
        """Load the state of a card; see StateStore.get."""
        stored = self._client.get(_build_key(card_id))
        return CardState() if stored is None else CardState.from_dict(json.loads(stored))

    def put(self, card_id: str, state: CardState) -> None:
        """Replace the state of a card and restart its expiry; see StateStore.put."""
        _set_state(self._client, card_id, state)

    def is_processed(self, trans_num: str) -> bool:
        """Tell whether the state of a card already includes a transaction.

        Args:
            trans_num: ID of the transaction.

        Returns:
            True if put_processed stored it within PROCESSED_TTL_SECONDS.
        """
        return bool(self._client.exists(_build_processed_key(trans_num)))

    def put_processed(self, card_id: str, state: CardState, trans_num: str) -> None:
        """Replace the state of a card and mark the transaction it now includes, both or neither.

        Args:
            card_id: Pseudonym of the card.
            state: State that includes the transaction.
            trans_num: ID of the transaction.
        """
        with self._client.pipeline(transaction=True) as transaction:
            _set_state(transaction, card_id, state)
            transaction.set(_build_processed_key(trans_num), 1, ex=PROCESSED_TTL_SECONDS)
            transaction.execute()

    def delete(self, card_ids: Iterable[str], trans_nums: Iterable[str]) -> None:
        """Forget cards and processed transactions, such as those of a load test.

        Args:
            card_ids: Cards whose state is deleted.
            trans_nums: Transactions that would count as new again.
        """
        keys = [*map(_build_key, card_ids), *map(_build_processed_key, trans_nums)]
        for start in range(0, len(keys), DELETE_BATCH_SIZE):
            self._client.delete(*keys[start : start + DELETE_BATCH_SIZE])


# Any: see compute_features.
def process(txn: dict[str, Any], store: StateStore) -> dict[str, float | str]:
    """Compute the features of a transaction, then add it to the stored state of its card.

    The state is saved before this returns. The scoring consumer must write its decision first, so
    it calls get, compute_features, update_state and RedisStore.put_processed itself.

    Args:
        txn: Transaction as compute_features needs it, plus card_id; not modified. Transactions of
            one card must come in event-time order, each once.
        store: Store with the states of earlier transactions.

    Returns:
        Output of compute_features.
    """
    card_id = txn["card_id"]
    state = store.get(card_id)
    features = compute_features(txn, state)
    store.put(card_id, update_state(txn, state))
    return features


def _build_key(card_id: str) -> str:
    return f"card:{card_id}"


def _build_processed_key(trans_num: str) -> str:
    return f"processed:{trans_num}"


def _set_state(client: "Redis[str]", card_id: str, state: CardState) -> None:
    client.set(_build_key(card_id), json.dumps(state.to_dict()), ex=STATE_TTL_SECONDS)
