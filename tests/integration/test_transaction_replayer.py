"""Integration test: one simulated day of the fixture, replayed to the real Kafka and Postgres.

It uses its own topic and database schema, so messages and labels of real replays stay untouched.
"""

import json
from collections import defaultdict
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

import pandas as pd
import pytest
from confluent_kafka import Message, TopicPartition

from fraudstream.clients.kafka import create_kafka_admin_client, create_kafka_consumer
from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.settings import Settings
from fraudstream.streaming import transaction_replayer
from fraudstream.streaming.topics import TRANSACTIONS, Topic, create_topics
from tests.fixtures.isolated_scorer import run_rpk

pytestmark = pytest.mark.integration

DAY = datetime(2019, 2, 20, tzinfo=UTC)
NEXT_DAY = DAY + timedelta(days=1)
READ_TIMEOUT_SECONDS = 30


class Replay(NamedTuple):
    """Inputs and destination of one replayer run."""

    arguments: list[str]
    expected: pd.DataFrame
    topic: Topic
    settings: Settings


@pytest.fixture
def topic(monkeypatch: pytest.MonkeyPatch) -> Iterator[Topic]:
    """A new topic with the settings of the real one, which the replayer uses instead."""
    temporary = TRANSACTIONS._replace(name=f"test-transactions-{uuid4().hex}")
    create_topics(create_kafka_admin_client(Settings()), [temporary])
    monkeypatch.setattr(transaction_replayer, "TRANSACTIONS", temporary)
    yield temporary
    run_rpk("topic", "delete", temporary.name)


@pytest.fixture
def replay(clean: pd.DataFrame, topic: Topic, temporary_schema: Settings, tmp_path: Path) -> Replay:
    """The first day of the fixture's replay split, sent once at full speed."""
    input_path = tmp_path / "transactions.parquet"
    clean.to_parquet(input_path, index=False)
    arguments = ["--input", str(input_path), "--profile", "fixture", "--speed", "max"]
    arguments += ["--start", f"{DAY:%Y-%m-%d}", "--end", f"{NEXT_DAY:%Y-%m-%d}"]
    with create_postgres_connection(temporary_schema) as connection:
        apply_migrations(connection)

    transaction_replayer.main(arguments)

    expected = clean[(clean["ts"] >= DAY) & (clean["ts"] < NEXT_DAY)]
    return Replay(arguments, expected, topic, temporary_schema)


def read_messages(replay: Replay) -> dict[int, list[Message]]:
    """Read a topic to its end; the offsets of the broker say how many messages there are."""
    consumer = create_kafka_consumer(replay.settings, group_id=replay.topic.name)
    starts = [
        TopicPartition(replay.topic.name, partition, 0)
        for partition in range(replay.topic.partitions)
    ]
    messages: dict[int, list[Message]] = {start.partition: [] for start in starts}
    try:
        counts = {}
        for start in starts:
            low, high = consumer.get_watermark_offsets(start, timeout=READ_TIMEOUT_SECONDS)
            counts[start.partition] = high - low
        # All partitions at once; assigning them one by one costs most of a second each.
        consumer.assign(starts)
        for message in consumer.consume(sum(counts.values()), timeout=READ_TIMEOUT_SECONDS):
            assert message.error() is None
            messages[message.partition()].append(message)
    finally:
        consumer.close()
    assert {partition: len(batch) for partition, batch in messages.items()} == counts
    return messages


def count_labels(settings: Settings) -> int:
    """Count the rows of the labels table."""
    with create_postgres_connection(settings) as connection:
        row = connection.execute("SELECT count(*) FROM labels").fetchone()
    assert row is not None
    return int(row[0])


def test_main_one_day_sends_every_row_and_stores_every_label(replay: Replay) -> None:
    messages = [message for batch in read_messages(replay).values() for message in batch]
    sent = {json.loads(message.value())["trans_num"] for message in messages}

    assert len(replay.expected) > 0
    assert len(messages) == len(replay.expected)
    assert sent == set(replay.expected["trans_num"])
    assert count_labels(replay.settings) == len(replay.expected)


def test_main_one_day_sends_messages_without_label(replay: Replay) -> None:
    for batch in read_messages(replay).values():
        for message in batch:
            body = json.loads(message.value())
            assert "is_fraud" not in body
            assert message.key() == body["card_id"].encode()
            assert int(dict(message.headers())["sent_at"]) > 0


def test_main_one_day_keeps_ts_order_of_every_card_in_one_partition(replay: Replay) -> None:
    partitions = defaultdict(set)
    for partition, batch in read_messages(replay).items():
        last_ts: dict[str, datetime] = {}
        for message in batch:
            body = json.loads(message.value())
            card_id, ts = body["card_id"], datetime.fromisoformat(body["ts"])
            assert ts >= last_ts.get(card_id, ts)
            last_ts[card_id] = ts
            partitions[card_id].add(partition)

    assert partitions
    assert all(len(found) == 1 for found in partitions.values())


def test_main_one_day_stores_label_values_available_after_30_days(replay: Replay) -> None:
    with create_postgres_connection(replay.settings) as connection:
        rows = connection.execute(
            "SELECT trans_num, is_fraud, ts, available_at, source FROM labels"
        ).fetchall()

    expected = {
        (row.trans_num, bool(row.is_fraud), row.ts, row.ts + timedelta(days=30), "chargeback")
        for row in replay.expected.itertuples()
    }
    assert set(rows) == expected


def test_main_second_replay_sends_again_but_adds_no_labels(replay: Replay) -> None:
    transaction_replayer.main(replay.arguments)

    message_count = sum(len(batch) for batch in read_messages(replay).values())
    assert message_count == 2 * len(replay.expected)
    assert count_labels(replay.settings) == len(replay.expected)
