"""Run the scorer container on real services, isolated from the real scorer and from other tests.

Each scorer has its own topics, consumer group, database schema, cards and model. The conftest.py
files of tests/integration and tests/parity make the fixtures here available to their tests. The
fixtures wrap context managers, which review_backend.py uses without pytest.
"""

import os
import subprocess
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import NamedTuple
from uuid import uuid4

import mlflow
import pandas as pd
import pytest
from confluent_kafka import TopicPartition
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pydantic import SecretStr

from fraudstream.clients.kafka import (
    create_kafka_admin_client,
    create_kafka_consumer,
    create_kafka_producer,
)
from fraudstream.clients.mlflow import create_selected_store_client, select_experiment
from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import select_model_inputs
from fraudstream.pipelines import training_pipeline
from fraudstream.registry.model_aliases import ModelAliases
from fraudstream.settings import Settings
from fraudstream.streaming.scoring_consumer import GROUP_ID
from fraudstream.streaming.topics import TOPICS, TRANSACTIONS, Topic, create_topics
from fraudstream.streaming.transaction_replayer import assign_new_ids, build_events, publish_events
from fraudstream.training.train_baseline import fit_model

REDIS_TEST_DATABASE = 15
WAIT_SECONDS = 300
DOCKER_SECONDS = 120
KAFKA_SECONDS = 30


@contextmanager
def create_schema(settings: Settings) -> Iterator[Settings]:
    """Settings whose Postgres connections see only a new and empty schema, until the block ends."""
    name = f"test_{uuid4().hex}"
    with create_postgres_connection(settings) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
    dsn = make_conninfo(settings.postgres_dsn.get_secret_value(), options=f"-csearch_path={name}")
    try:
        yield settings.model_copy(update={"postgres_dsn": SecretStr(dsn)})
    finally:
        with create_postgres_connection(settings) as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))


@pytest.fixture
def temporary_schema(monkeypatch: pytest.MonkeyPatch) -> Iterator[Settings]:
    """Settings from create_schema, which code that reads the environment gets too."""
    with create_schema(Settings()) as settings:
        monkeypatch.setenv("POSTGRES_DSN", settings.postgres_dsn.get_secret_value())
        yield settings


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


def run_rpk(*arguments: str) -> str:
    """Run rpk in the Redpanda container and return its output."""
    return run_docker("compose", "exec", "-T", "redpanda", "rpk", *arguments)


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


@contextmanager
def register_small_model(clean: pd.DataFrame) -> Iterator[str]:
    """A small model with two versions on the real MLflow server; the first is champion."""
    name = f"test-scorer-{uuid4().hex}"
    rows = compute_feature_table(clean.head(2_000))
    experiment_id = select_experiment(name, Settings().mlflow_tracking_uri)
    client = create_selected_store_client()
    tags = {"decline_threshold": "0.5", "review_threshold": "0.01"}
    try:
        # Version 1 becomes the champion; version 2 is live only in tests that use challenger.
        for tree_count in (20, 10):
            params = {"num_boost_round": tree_count}
            booster = fit_model(select_model_inputs(rows), rows["is_fraud"], params)
            with mlflow.start_run(experiment_id=experiment_id):
                training_pipeline.register.fn(booster, name, tags)
        ModelAliases(client, name).bootstrap()
        yield name
    finally:
        client.delete_experiment(experiment_id)
        client.delete_registered_model(name)


@pytest.fixture(scope="module")
def model_name(
    clean: pd.DataFrame,
    restored_mlflow_store: None,  # noqa: ARG001 - requested for its cleanup
) -> Iterator[str]:
    """Name of a model from register_small_model, shared by the tests of a module."""
    with register_small_model(clean) as name:
        yield name


@pytest.fixture
def transactions(clean: pd.DataFrame) -> pd.DataFrame:
    """The fixture's rows with cards and transaction numbers that no other test has."""
    return assign_new_ids(clean, uuid4().hex)


@contextmanager
def start_scorer(
    transactions: pd.DataFrame,
    model_name: str,
    settings: Settings,
    redis_database: int = REDIS_TEST_DATABASE,
    program: str | None = None,
) -> Iterator[Scorer]:
    """Run a scorer container with its own topics until the block ends.

    Args:
        transactions: Every transaction that may be sent; their Redis keys are deleted at the end.
        model_name: Registered model to score with.
        settings: Settings from create_schema.
        redis_database: Number of the Redis database for card states.
        program: Python code to run instead of the scoring consumer's module.

    Yields:
        The scorer, healthy and waiting for messages.
    """
    prefix = f"test-{uuid4().hex}-"
    container = f"{prefix}scorer"
    topics = [topic._replace(name=prefix + topic.name) for topic in TOPICS]
    create_topics(create_kafka_admin_client(settings), topics)
    with create_postgres_connection(settings) as connection:
        apply_migrations(connection)
    dsn = make_conninfo(settings.postgres_dsn.get_secret_value(), host="postgres", port=5432)
    # Passed by name, so that the password is not on a command line.
    environment = {"POSTGRES_DSN": dsn, "REDIS_URL": f"redis://redis:6379/{redis_database}"}
    command = ["compose", "run", "--detach", "--no-deps", "--name", container]
    command += [argument for name in environment for argument in ("--env", name)]
    if program is None:
        command += ["scorer"]
    else:
        command += ["--entrypoint", "python", "scorer", "-c", program]
    command += ["--topic-prefix", prefix, "--model-name", model_name]
    try:
        run_docker(*command, environment=environment)
        scorer = Scorer(container, prefix, settings)
        scorer.wait_until_healthy()
        yield scorer
    finally:
        run_docker("rm", "--force", container)
        run_rpk("topic", "delete", *(topic.name for topic in topics))
        with create_redis_client(settings) as client:
            client.select(redis_database)
            client.delete(
                *(f"card:{card_id}" for card_id in transactions["card_id"].unique()),
                *(f"processed:{trans_num}" for trans_num in transactions["trans_num"]),
            )


@pytest.fixture
def scorer(
    transactions: pd.DataFrame, model_name: str, temporary_schema: Settings
) -> Iterator[Scorer]:
    """A healthy scorer container that waits for messages."""
    with start_scorer(transactions, model_name, temporary_schema) as scorer:
        yield scorer


def send(scorer: Scorer, transactions: pd.DataFrame) -> None:
    """Send transactions as the replayer does, at full speed."""
    producer = create_kafka_producer(scorer.settings)
    publish_events(build_events(transactions), producer, scorer.topic(TRANSACTIONS), speed=None)
