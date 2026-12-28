"""Integration test: the console API with the real Kafka, Postgres, Redis, MLflow and Prometheus."""

import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from itertools import takewhile

import httpx
import pandas as pd
import psycopg
import pytest
import uvicorn
from fastapi import FastAPI
from fastapi.testclient import TestClient

from fraudstream.clients.kafka import create_kafka_producer
from fraudstream.clients.mlflow import create_mlflow_client
from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.data.event_models import DecisionEvent
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.monitoring.label_join import join_released_labels
from fraudstream.registry.model_aliases import ModelAliases
from fraudstream.serving.api.app import create_app
from fraudstream.serving.api.console_routes import ConsoleBackend
from fraudstream.serving.model_router import CANARY_PCT_KEY, SHADOW_KEY
from fraudstream.settings import Settings
from fraudstream.streaming.topics import DECISIONS, TRANSACTIONS
from fraudstream.streaming.transaction_replayer import (
    build_events,
    load_label_delay,
    publish_events,
    write_labels,
)
from fraudstream.training.recent_training_data import collect_labelled_rows
from tests.fixtures.console_login import (
    PASSWORD,
    USERNAME,
    make_client,
    make_console_settings,
    make_cookies,
)
from tests.fixtures.isolated_scorer import REDIS_TEST_DATABASE, Scorer, send, wait_until
from tests.fixtures.stored_decisions import insert_decisions

pytestmark = pytest.mark.integration

DELAY = load_label_delay()
REASON = {"feature": "amt", "value": 12.5, "shap": 1.5, "text": "amount 12.50"}
# One simulated hour per second, so a replay of REPLAY_DAYS lasts longer than any stream needs.
REPLAY_SPEED = 3_600
REPLAY_DAYS = 3
STREAM_TIMEOUT_SECONDS = 60


def make_app(settings: Settings, model_name: str, decisions_topic: str) -> FastAPI:
    """The application with the real services, but with a login, topic and model of the test."""
    app = create_app()
    app.state.console_settings = make_console_settings()
    redis_client = create_redis_client(settings)
    redis_client.select(REDIS_TEST_DATABASE)
    aliases = ModelAliases(create_mlflow_client(settings), model_name)
    app.state.console = ConsoleBackend(settings, redis_client, aliases, decisions_topic)
    return app


@pytest.fixture
def connection(temporary_schema: Settings) -> Iterator[psycopg.Connection]:
    """Autocommitting connection to empty tables of its own, which the API uses too."""
    with create_postgres_connection(temporary_schema) as connection:
        apply_migrations(connection)
        connection.commit()
        connection.autocommit = True
        yield connection


@pytest.fixture
def client(connection: psycopg.Connection, temporary_schema: Settings) -> Iterator[TestClient]:  # noqa: ARG001 - the tables must exist
    """Client of the API that has logged in with the password."""
    app = make_app(temporary_schema, "no-model", DECISIONS.name)
    client = make_client(app)
    login = client.post("/api/login", json={"username": USERNAME, "password": PASSWORD})
    assert login.status_code == 204
    yield client
    app.state.console.redis_client.close()


@pytest.fixture(scope="module")
def table(clean: pd.DataFrame) -> pd.DataFrame:
    """Feature table of the first transactions."""
    return compute_feature_table(clean.head(200))


def store_decisions(connection: psycopg.Connection, table: pd.DataFrame) -> list[str]:
    """Store a decision per row, two thirds of them flagged; returns those IDs, newest first."""
    names = ("approve", "review", "decline")
    decisions = [
        DecisionEvent(
            trans_num=row["trans_num"],
            ts=row["ts"].to_pydatetime(),
            features={name: row[name] for name in FEATURE_NAMES},
            score=0.5,
            decision=names[number % 3],
            model_version="1",
            model_role="champion",
            reasons=(REASON,) if number % 3 else (),
        )
        for number, row in enumerate(table.to_dict("records"))
    ]
    insert_decisions(connection, decisions)
    flagged = sorted(
        ((entry.ts, entry.trans_num) for entry in decisions if entry.decision != "approve"),
        reverse=True,
    )
    return [trans_num for _, trans_num in flagged]


def read_labels(connection: psycopg.Connection, source: str) -> dict[str, bool]:
    """Read the stored labels of one source."""
    rows = connection.execute(
        "SELECT trans_num, is_fraud FROM labels WHERE source = %s", (source,)
    ).fetchall()
    labels = dict(rows)
    assert len(labels) == len(rows)
    return labels


def judge(client: TestClient, trans_num: str, label: str) -> None:
    """Send a verdict."""
    response = client.post("/api/labels", json={"trans_num": trans_num, "label": label})
    assert response.status_code == 200, response.text


def test_queue_pages_through_open_decisions_newest_first(
    client: TestClient, connection: psycopg.Connection, table: pd.DataFrame
) -> None:
    flagged = store_decisions(connection, table)
    judge(client, flagged[1], "legit")

    first = client.get("/api/queue", params={"status": "open", "limit": 50}).json()
    # Neither a verdict on the last item nor a newer decision moves the next page.
    judge(client, first["next_before"], "fraud")
    pages, before = [first], first["next_before"]
    while before is not None:
        params = {"status": "open", "limit": 50, "before": before}
        pages.append(client.get("/api/queue", params=params).json())
        before = pages[-1]["next_before"]

    found = [item["trans_num"] for page in pages for item in page["items"]]
    assert found == [flagged[0], *flagged[2:]]
    assert first["items"][0]["reasons"] == [REASON]


def test_labels_same_verdict_twice_gives_one_row(
    client: TestClient, connection: psycopg.Connection, table: pd.DataFrame
) -> None:
    trans_num = store_decisions(connection, table)[0]

    judge(client, trans_num, "fraud")
    judge(client, trans_num, "fraud")

    rows = connection.execute("SELECT trans_num, is_fraud, source, ts <= available_at FROM labels")
    assert rows.fetchall() == [(trans_num, True, "analyst", True)]


def test_labels_other_verdict_replaces_first(
    client: TestClient, connection: psycopg.Connection, table: pd.DataFrame
) -> None:
    trans_num = store_decisions(connection, table)[0]

    judge(client, trans_num, "fraud")
    judge(client, trans_num, "legit")

    assert read_labels(connection, "analyst") == {trans_num: False}


def test_labels_replay_keeps_verdict_and_verdict_keeps_chargeback(
    client: TestClient, connection: psycopg.Connection, clean: pd.DataFrame, table: pd.DataFrame
) -> None:
    trans_num = store_decisions(connection, table)[0]
    rows = clean.head(200)
    truth = {number: bool(label) for number, label in zip(rows["trans_num"], rows["is_fraud"])}  # noqa: B905
    write_labels(connection, rows, DELAY)

    judge(client, trans_num, "legit" if truth[trans_num] else "fraud")
    write_labels(connection, rows, DELAY)

    assert read_labels(connection, "chargeback") == truth
    assert read_labels(connection, "analyst") == {trans_num: not truth[trans_num]}


def test_training_labels_ignore_contradicting_verdicts(
    client: TestClient, connection: psycopg.Connection, clean: pd.DataFrame, table: pd.DataFrame
) -> None:
    flagged = store_decisions(connection, table)
    rows = clean.head(200)
    # Without a chargeback, a verdict must not become a training label either.
    unlabelled = flagged[0]
    write_labels(connection, rows[rows["trans_num"] != unlabelled], DELAY)
    now = (rows["ts"].max() + DELAY).to_pydatetime()

    def collect() -> tuple[pd.DataFrame, pd.DataFrame]:
        return (
            collect_labelled_rows(connection, table, now, DELAY),
            join_released_labels(connection, now, timedelta(days=365)),
        )

    training, live = collect()
    truth = dict(zip(rows["trans_num"], rows["is_fraud"], strict=True))
    for trans_num in flagged[:20]:
        judge(client, trans_num, "legit" if truth[trans_num] else "fraud")

    training_after, live_after = collect()
    assert len(read_labels(connection, "analyst")) == 20
    assert len(training) == len(live) == len(rows) - 1
    pd.testing.assert_frame_equal(training_after, training)
    pd.testing.assert_frame_equal(live_after, live)


def test_model_status_reads_the_real_services(model_name: str) -> None:
    app = make_app(Settings(), model_name, DECISIONS.name)
    client = make_client(app)
    client.cookies.update(make_cookies(app.state.console_settings))
    with app.state.console.redis_client as redis_client:
        redis_client.mset({CANARY_PCT_KEY: 10, SHADOW_KEY: "on"})
        try:
            status = client.get("/api/model/status").json()
        finally:
            redis_client.delete(CANARY_PCT_KEY, SHADOW_KEY)

    # Which alerts fire depends on what else runs, but Prometheus must have answered.
    assert isinstance(status.pop("open_alerts"), list)
    assert status == {
        "champion_version": "1",
        "challenger_version": None,
        "canary_pct": 10,
        "shadow": True,
    }


@contextmanager
def serve(app: FastAPI) -> Iterator[str]:
    """Run the application on a free port; TestClient cannot read a stream that never ends."""
    config = uvicorn.Config(
        app, host="127.0.0.1", port=0, lifespan="off", timeout_graceful_shutdown=3
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run)
    thread.start()
    try:
        wait_until(lambda: server.started, "started server")
        yield f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"
    finally:
        server.should_exit = True
        thread.join()


def read_event(url: str, cookies: dict[str, str], on_open: Callable[[], object]) -> DecisionEvent:
    """Connect to the stream and wait for its first event."""
    # By hand, because the client would keep the secure cookie from a server without HTTPS.
    headers = {"Cookie": "; ".join(f"{name}={value}" for name, value in cookies.items())}
    path = f"{url}/api/stream/decisions"
    with httpx.stream("GET", path, headers=headers, timeout=STREAM_TIMEOUT_SECONDS) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        on_open()
        data = next(line for line in response.iter_lines() if line.startswith("data: "))
    return DecisionEvent.model_validate_json(data.removeprefix("data: "))


def test_stream_receives_new_decisions_during_replay(
    scorer: Scorer, transactions: pd.DataFrame, model_name: str
) -> None:
    earlier, later = transactions.iloc[:50], transactions.iloc[50:]
    later = later[later["ts"] < later["ts"].iloc[0] + timedelta(days=REPLAY_DAYS)]
    send(scorer, earlier)
    scorer.wait_until_idle()
    app = make_app(scorer.settings, model_name, scorer.topic(DECISIONS).name)
    opened = threading.Barrier(3)

    with (
        app.state.console.redis_client,
        serve(app) as url,
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        cookies = make_cookies(app.state.console_settings)
        streams = [pool.submit(read_event, url, cookies, opened.wait) for _ in range(2)]
        opened.wait(timeout=STREAM_TIMEOUT_SECONDS)
        # The replay goes on only until both clients have an event.
        unfinished = takewhile(lambda _: not all(s.done() for s in streams), build_events(later))
        publish_events(
            unfinished,
            create_kafka_producer(scorer.settings),
            scorer.topic(TRANSACTIONS),
            speed=REPLAY_SPEED,
        )
        events = [stream.result(timeout=STREAM_TIMEOUT_SECONDS) for stream in streams]

    # Nothing from before the connection, and each client has its own events.
    assert {event.trans_num for event in events} <= set(later["trans_num"])
