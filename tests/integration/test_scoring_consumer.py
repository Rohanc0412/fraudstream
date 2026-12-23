"""Integration test: the scorer container processes every event exactly once, whatever happens.

Each test starts its own container with its own topics, consumer group, database schema, cards and
model, so it can run next to the real scorer and next to other tests. Card states go to a separate
Redis database. The rollout keys there are shared, so run the tests that set them one at a time.
"""

import hashlib
import json
import os
import subprocess
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

import mlflow
import pandas as pd
import pytest
from confluent_kafka import Producer, TopicPartition
from psycopg.conninfo import make_conninfo

from fraudstream.clients.kafka import create_kafka_consumer, create_kafka_producer
from fraudstream.clients.mlflow import create_selected_store_client, select_experiment
from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.features.state_store import RedisStore
from fraudstream.pipelines import training_pipeline
from fraudstream.registry.model_aliases import CHALLENGER, ModelAliases
from fraudstream.serving.model_router import CANARY_PCT_KEY, SHADOW_KEY, route
from fraudstream.settings import Settings
from fraudstream.streaming import transaction_replayer
from fraudstream.streaming.scoring_consumer import GROUP_ID
from fraudstream.streaming.topics import (
    DECISIONS,
    TOPICS,
    TRANSACTIONS,
    TRANSACTIONS_DLQ,
    Topic,
    create_topics,
    run_rpk,
)
from fraudstream.streaming.transaction_replayer import build_events, publish_events
from fraudstream.training.train_baseline import fit_model

pytestmark = pytest.mark.integration

REDIS_TEST_DATABASE = 15
WAIT_SECONDS = 300
DOCKER_SECONDS = 120
KAFKA_SECONDS = 30
DAY, NEXT_DAY = "2019-02-20", "2019-02-21"
BUSY_DAY_ROWS = 5_000
MALFORMED = (b"not json", b"{}", b"", b"\xff\xfe", b"[1, 2]", b'{"trans_num": 1}')


def run_docker(*arguments: str, environment: dict[str, str] | None = None) -> str:
    """Run a Docker command and return its output."""
    return subprocess.run(  # noqa: S603 - arguments come from this file
        ["docker", *arguments],  # noqa: S607
        check=True,
        stdout=subprocess.PIPE,
        encoding="utf-8",
        timeout=DOCKER_SECONDS,
        env=os.environ | (environment or {}),
    ).stdout.strip()


def wait_until(is_done: Callable[[], bool], what: str) -> None:
    """Wait for another process; fail with a name for what did not happen."""
    deadline = time.monotonic() + WAIT_SECONDS
    while not is_done():
        assert time.monotonic() < deadline, f"no {what} within {WAIT_SECONDS} s"
        time.sleep(0.2)


class Scorer(NamedTuple):
    """A running scorer container and the names of everything it uses."""

    container: str
    prefix: str
    settings: Settings

    def topic(self, topic: Topic) -> Topic:
        """The scorer's own version of a topic."""
        return topic._replace(name=self.prefix + topic.name)

    def inspect(self, template: str) -> str:
        """Read a property of the container."""
        return run_docker("inspect", "--format", template, self.container)

    def wait_until_healthy(self) -> None:
        """Wait until the models are loaded and the consumer polls."""

        def is_healthy() -> bool:
            assert self.inspect("{{.State.Running}}") == "true", run_docker("logs", self.container)
            return self.inspect("{{.State.Health.Status}}") == "healthy"

        wait_until(is_healthy, "healthy scorer")

    def count_messages(self, topic: Topic) -> int:
        """Count the messages on one of the scorer's topics."""
        return sum(self._read_end_offsets(self.topic(topic)).values())

    def wait_until_idle(self) -> None:
        """Wait until the offset of every input message is committed."""
        ends = self._read_end_offsets(self.topic(TRANSACTIONS))
        partitions = [TopicPartition(self.topic(TRANSACTIONS).name, number) for number in ends]
        consumer = create_kafka_consumer(self.settings, self.prefix + GROUP_ID)

        def is_idle() -> bool:
            assert self.inspect("{{.State.Running}}") == "true", run_docker("logs", self.container)
            committed = consumer.committed(partitions, timeout=KAFKA_SECONDS)
            # The offset is negative before the first commit.
            return all(max(entry.offset, 0) == ends[entry.partition] for entry in committed)

        try:
            wait_until(is_idle, "commit of the last message")
        finally:
            consumer.close()

    def count_decisions(self) -> tuple[int, int]:
        """Count the rows of the decisions table, and its different transactions."""
        with create_postgres_connection(self.settings) as connection:
            row = connection.execute(
                "SELECT count(*), count(DISTINCT trans_num) FROM decisions"
            ).fetchone()
        assert row is not None
        return row

    def _read_end_offsets(self, topic: Topic) -> dict[int, int]:
        consumer = create_kafka_consumer(self.settings, f"{self.prefix}offsets")
        try:
            return {
                number: consumer.get_watermark_offsets(
                    TopicPartition(topic.name, number), timeout=KAFKA_SECONDS
                )[1]
                for number in range(topic.partitions)
            }
        finally:
            consumer.close()


@pytest.fixture(scope="module")
def model_name(
    clean: pd.DataFrame,
    restored_mlflow_store: None,  # noqa: ARG001 - requested for its cleanup
) -> Iterator[str]:
    """A small model with two versions on the real MLflow server; the first is champion."""
    name = f"test-scorer-{uuid4().hex}"
    rows = compute_feature_table(clean.head(2_000))
    experiment_id = select_experiment(name, Settings().mlflow_tracking_uri)
    client = create_selected_store_client()
    tags = {"decline_threshold": "0.5", "review_threshold": "0.01"}
    # Version 1 becomes the champion; version 2 is live only in tests that use challenger.
    for tree_count in (20, 10):
        params = {"num_boost_round": tree_count}
        booster = fit_model(select_model_inputs(rows), rows["is_fraud"], params)
        with mlflow.start_run(experiment_id=experiment_id):
            training_pipeline.register.fn(booster, name, tags)
    ModelAliases(client, name).bootstrap()
    yield name
    client.delete_registered_model(name)
    client.delete_experiment(experiment_id)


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


@pytest.fixture
def transactions(clean: pd.DataFrame) -> pd.DataFrame:
    """The fixture's rows with cards and transaction numbers that no other test has."""
    token = uuid4().hex
    return clean.assign(
        trans_num=[f"{token}-{number}" for number in range(len(clean))],
        card_id=[hashlib.sha256((token + card).encode()).hexdigest() for card in clean["card_id"]],
    )


@pytest.fixture
def scorer(
    transactions: pd.DataFrame, model_name: str, temporary_schema: Settings
) -> Iterator[Scorer]:
    """A healthy scorer container that waits for messages."""
    prefix = f"test-{uuid4().hex}-"
    container = f"{prefix}scorer"
    topics = [topic._replace(name=prefix + topic.name) for topic in TOPICS]
    create_topics(topics)
    with create_postgres_connection(temporary_schema) as connection:
        apply_migrations(connection)
    dsn = make_conninfo(
        temporary_schema.postgres_dsn.get_secret_value(), host="postgres", port=5432
    )
    # Passed by name, so that the password is not on a command line.
    environment = {"POSTGRES_DSN": dsn, "REDIS_URL": f"redis://redis:6379/{REDIS_TEST_DATABASE}"}
    command = ["compose", "run", "--detach", "--no-deps", "--name", container]
    command += [argument for name in environment for argument in ("--env", name)]
    command += ["scorer", "--topic-prefix", prefix, "--model-name", model_name]
    try:
        run_docker(*command, environment=environment)
        scorer = Scorer(container, prefix, temporary_schema)
        scorer.wait_until_healthy()
        yield scorer
    finally:
        run_docker("rm", "--force", container)
        run_rpk("topic", "delete", *(topic.name for topic in topics))
        with create_redis_client(temporary_schema) as client:
            client.select(REDIS_TEST_DATABASE)
            client.delete(
                *(f"card:{card_id}" for card_id in transactions["card_id"].unique()),
                *(f"processed:{trans_num}" for trans_num in transactions["trans_num"]),
            )


def send(scorer: Scorer, transactions: pd.DataFrame) -> None:
    """Send transactions as the replayer does, at full speed."""
    producer = create_kafka_producer(scorer.settings)
    publish_events(build_events(transactions), producer, scorer.topic(TRANSACTIONS), speed=None)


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
