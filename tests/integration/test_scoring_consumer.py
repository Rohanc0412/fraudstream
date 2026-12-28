"""Integration test: the scorer container processes every event exactly once, whatever happens.

Each test starts its own container with its own topics, consumer group, database schema, cards and
model, so it can run next to the real scorer and next to other tests. Card states go to a separate
Redis database. The rollout keys there are shared, so run the tests that set them one at a time.
"""

import json
from collections.abc import Callable, Iterator
from pathlib import Path

import pandas as pd
import pytest
from confluent_kafka import Producer

from fraudstream.clients.kafka import create_kafka_producer
from fraudstream.clients.mlflow import create_selected_store_client
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.features.state_store import RedisStore
from fraudstream.registry.model_aliases import CHALLENGER, ModelAliases
from fraudstream.serving.model_router import CANARY_PCT_KEY, SHADOW_KEY, route
from fraudstream.settings import Settings
from fraudstream.streaming import transaction_replayer
from fraudstream.streaming.topics import DECISIONS, TRANSACTIONS, TRANSACTIONS_DLQ
from fraudstream.streaming.transaction_replayer import build_events
from tests.fixtures.isolated_scorer import (
    KAFKA_SECONDS,
    REDIS_TEST_DATABASE,
    Scorer,
    run_docker,
    run_rpk,
    send,
    wait_until,
)

pytestmark = pytest.mark.integration

DAY, NEXT_DAY = "2019-02-20", "2019-02-21"
BUSY_DAY_ROWS = 5_000
MALFORMED = (b"not json", b"{}", b"", b"\xff\xfe", b"[1, 2]", b'{"trans_num": 1}')


@pytest.fixture
def challenger(model_name: str) -> Iterator[str]:
    """Version 2 as challenger. Request it before scorer, which loads the models as it starts."""
    client = create_selected_store_client()
    ModelAliases(client, model_name).set_challenger("2")
    yield "2"
    client.delete_registered_model_alias(model_name, CHALLENGER)


@pytest.fixture
def set_rollout() -> Iterator[Callable[[int, str], None]]:
    """Function that sets canary_pct and shadow; a new scorer reads them at its first event."""
    with create_redis_client(Settings()) as client:
        client.select(REDIS_TEST_DATABASE)
        yield lambda canary_pct, shadow: client.mset(
            {CANARY_PCT_KEY: canary_pct, SHADOW_KEY: shadow}
        )
        client.delete(CANARY_PCT_KEY, SHADOW_KEY)


def replay_day(
    scorer: Scorer,
    transactions: pd.DataFrame,
    folder: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> pd.DataFrame:
    """Replay the transactions of DAY, wait until they are scored and return them."""
    input_path = folder / "transactions.parquet"
    transactions.to_parquet(input_path, index=False)
    monkeypatch.setattr(transaction_replayer, "TRANSACTIONS", scorer.topic(TRANSACTIONS))
    arguments = ["--input", str(input_path), "--profile", "fixture"]
    transaction_replayer.main([*arguments, "--start", DAY, "--end", NEXT_DAY])
    scorer.wait_until_idle()
    return transactions[transactions["ts"].dt.strftime("%Y-%m-%d") == DAY]


def assert_processed_once(scorer: Scorer, transactions: pd.DataFrame) -> None:
    """Check that each transaction has one decision and counts once in the state of its card."""
    assert scorer.count_decisions() == (len(transactions), len(transactions))
    with create_redis_client(scorer.settings) as client:
        client.select(REDIS_TEST_DATABASE)
        store = RedisStore(client)
        counted = {card: store.get(card).n_total for card in transactions["card_id"].unique()}
    assert counted == transactions["card_id"].value_counts().to_dict()


def test_one_replayed_day_gives_one_valid_decision_per_message(
    scorer: Scorer,
    transactions: pd.DataFrame,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    day = replay_day(scorer, transactions, tmp_path, monkeypatch)

    sent_count = scorer.count_messages(TRANSACTIONS)
    assert sent_count == len(day) > 0
    assert_processed_once(scorer, day)
    assert scorer.count_messages(DECISIONS) == sent_count
    with create_postgres_connection(scorer.settings) as connection:
        rows = connection.execute("SELECT DISTINCT decision, model_role FROM decisions").fetchall()
    assert {decision for decision, _ in rows} <= {"approve", "review", "decline"}
    assert {role for _, role in rows} == {"champion"}


def test_one_replayed_day_stores_three_reasons_for_each_review_and_decline_only(
    scorer: Scorer,
    transactions: pd.DataFrame,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    day = replay_day(scorer, transactions, tmp_path, monkeypatch)

    with create_postgres_connection(scorer.settings) as connection:
        rows = connection.execute("SELECT decision, reasons, features FROM decisions").fetchall()
    assert len(rows) == len(day)
    reason_counts = {(decision == "approve", len(reasons)) for decision, reasons, _ in rows}
    assert reason_counts == {(True, 0), (False, 3)}
    for _, reasons, features in rows:
        sizes = [abs(reason["shap"]) for reason in reasons]
        assert sizes == sorted(sizes, reverse=True)
        assert len({reason["feature"] for reason in reasons}) == len(reasons)
        assert all(reason["value"] == features[reason["feature"]] for reason in reasons)
        assert all(reason["text"] for reason in reasons)


def test_canary_pct_10_on_one_day_sends_a_tenth_to_challenger(
    challenger: str,
    scorer: Scorer,
    set_rollout: Callable[[int, str], None],
    transactions: pd.DataFrame,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A day of the fixture has about 330 rows, so with random IDs the share would often miss the
    # limits by chance. The last 15 days in one make that a 1 in 400,000 event.
    times = transactions["ts"]
    busy_day = pd.Timestamp(DAY, tz="UTC") + (times - times.dt.normalize())
    is_kept = transactions.index < len(transactions) - BUSY_DAY_ROWS
    crowded = transactions.assign(ts=times.where(is_kept, busy_day)).sort_values(
        ["ts", "trans_num"], ignore_index=True
    )
    set_rollout(10, "off")

    day = replay_day(scorer, crowded, tmp_path, monkeypatch)

    assert len(day) == BUSY_DAY_ROWS
    assert_processed_once(scorer, day)
    with create_postgres_connection(scorer.settings) as connection:
        rows = connection.execute(
            "SELECT trans_num, model_role, model_version FROM decisions"
        ).fetchall()
        shadow_count = connection.execute("SELECT count(*) FROM shadow_scores").fetchone()
    assert all(role == route(trans_num, 10) for trans_num, role, _ in rows)
    canary_versions = [version for _, role, version in rows if role == "challenger"]
    assert 0.08 <= len(canary_versions) / len(rows) <= 0.12
    assert set(canary_versions) == {challenger}
    assert shadow_count == (0,)


def test_shadow_on_scores_every_decision_without_changing_any(
    challenger: str,
    scorer: Scorer,
    set_rollout: Callable[[int, str], None],
    transactions: pd.DataFrame,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    set_rollout(0, "on")

    day = replay_day(scorer, transactions, tmp_path, monkeypatch)

    assert_processed_once(scorer, day)
    assert scorer.count_messages(DECISIONS) == len(day)
    with create_postgres_connection(scorer.settings) as connection:
        roles = connection.execute("SELECT DISTINCT model_role FROM decisions").fetchall()
        versions = connection.execute(
            "SELECT model_version, count(*) FROM shadow_scores GROUP BY model_version"
        ).fetchall()
        unmatched = connection.execute(
            "SELECT count(*) FROM decisions FULL JOIN shadow_scores USING (trans_num, ts) "
            "WHERE decisions.score IS NULL OR shadow_scores.score IS NULL"
        ).fetchone()
    assert roles == [("champion",)]
    assert versions == [(challenger, len(day))]
    assert unmatched == (0,)


def test_messages_sent_twice_are_processed_once(scorer: Scorer, transactions: pd.DataFrame) -> None:
    sent = transactions.head(1_000)

    send(scorer, sent)
    send(scorer, sent)
    scorer.wait_until_idle()

    assert scorer.count_messages(TRANSACTIONS) == 2_000
    assert_processed_once(scorer, sent)
    assert scorer.count_messages(DECISIONS) == 1_000


def test_killed_scorer_continues_after_restart_without_loss_or_repeat(
    scorer: Scorer, transactions: pd.DataFrame
) -> None:
    sent = transactions.head(3_000)
    send(scorer, sent)
    wait_until(lambda: scorer.count_decisions()[0] >= 300, "first 300 decisions")

    run_docker("kill", scorer.container)
    count_at_kill = scorer.count_decisions()[0]
    run_docker("start", scorer.container)
    scorer.wait_until_idle()

    assert 300 <= count_at_kill < len(sent)
    assert_processed_once(scorer, sent)


def test_malformed_messages_go_to_dlq_without_stopping_the_scorer(
    scorer: Scorer, transactions: pd.DataFrame
) -> None:
    valid = transactions.head(4_950)
    started_at = scorer.inspect("{{.State.StartedAt}}")
    producer = create_kafka_producer(scorer.settings)
    topic = scorer.topic(TRANSACTIONS).name

    for number, event in enumerate(build_events(valid)):
        if number % 99 == 0:
            producer.produce(topic, key=event.card_id, value=MALFORMED[number % len(MALFORMED)])
        producer.produce(topic, key=event.card_id, value=event.model_dump_json())
    producer.flush()
    scorer.wait_until_idle()

    assert scorer.count_messages(TRANSACTIONS) == 5_000
    assert scorer.count_messages(TRANSACTIONS_DLQ) == 50
    assert_processed_once(scorer, valid)
    assert scorer.inspect("{{.State.Running}} {{.State.StartedAt}}") == f"true {started_at}"
    letter = json.loads(
        run_rpk("topic", "consume", scorer.topic(TRANSACTIONS_DLQ).name, "--num", "1")
    )
    assert {header["key"] for header in letter["headers"]} == {"error"}


def test_oversized_malformed_messages_go_to_dlq_shortened(
    scorer: Scorer, transactions: pd.DataFrame
) -> None:
    # The first two fit on the input topic, but not with an error header. The last is small only
    # while it is compressed.
    sizes = {"none": (999_900, 1_048_400), "gzip": (5_000_000,)}
    valid = transactions.head(20)
    for compression, lengths in sizes.items():
        producer = Producer(
            {
                "bootstrap.servers": scorer.settings.kafka_bootstrap_servers,
                "message.max.bytes": 10_000_000,
                "compression.type": compression,
            }
        )
        for length in lengths:
            producer.produce(scorer.topic(TRANSACTIONS).name, value=b"x" * length)
        assert producer.flush(KAFKA_SECONDS) == 0
    assert scorer.count_messages(TRANSACTIONS) == 3
    send(scorer, valid)

    scorer.wait_until_idle()

    assert scorer.count_messages(TRANSACTIONS_DLQ) == 3
    assert_processed_once(scorer, valid)
