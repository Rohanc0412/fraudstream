"""Integration test: labels are released and joined by the real Postgres, in event time."""

from collections.abc import Callable, Iterator
from datetime import datetime, timedelta
from threading import Event
from unittest.mock import Mock

import pandas as pd
import psycopg
import pytest
from prefect.testing.utilities import prefect_test_harness
from psycopg.types.json import Jsonb

from fraudstream.clients.postgres import apply_migrations, create_postgres_connection
from fraudstream.monitoring.label_join import (
    LivePerformance,
    compute_live_performance,
    count_released_labels,
    join_released_labels,
    load_live_performance_config,
)
from fraudstream.monitoring.metrics import LABEL_REGISTRY
from fraudstream.pipelines.event_time_schedule import follow_decisions
from fraudstream.pipelines.label_pipeline import RUN_INTERVAL, label_pipeline
from fraudstream.registry.model_loader import LoadedModel
from fraudstream.serving.model_router import decide
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock
from fraudstream.streaming.scoring_consumer import INSERT_DECISION
from fraudstream.streaming.transaction_replayer import load_label_delay, write_labels

pytestmark = pytest.mark.integration

DELAY = load_label_delay()
WINDOW = timedelta(days=load_live_performance_config().window_days)
SECOND = timedelta(seconds=1)
INSERT_ANALYST_LABEL = """
    INSERT INTO labels (trans_num, is_fraud, ts, available_at, source)
    SELECT trans_num, NOT is_fraud, ts, ts, %s FROM labels
"""

type StubModel = Callable[[bool], float]


def score_perfectly(is_fraud: bool) -> float:
    """Stub of a model that knows the label."""
    return 1.0 if is_fraud else 0.0


def approve_everything(_is_fraud: bool) -> float:
    """Stub of a model that never suspects anything."""
    return 0.0


@pytest.fixture
def connection(temporary_schema: Settings) -> Iterator[psycopg.Connection]:
    """Connection to empty tables of its own."""
    with create_postgres_connection(temporary_schema) as connection:
        apply_migrations(connection)
        connection.commit()
        yield connection


@pytest.fixture(scope="module")
def prefect_server() -> Iterator[None]:
    """A Prefect server with a temporary database, so runs stay out of the developer's own."""
    with prefect_test_harness():
        yield


def store_decisions(
    connection: psycopg.Connection, transactions: pd.DataFrame, model: StubModel
) -> None:
    """Store what the scorer would decide with the stub, whose thresholds are those of a model."""
    thresholds = LoadedModel("1", Mock(), decline_threshold=0.5, review_threshold=0.1)
    columns = ["trans_num", "ts", "amt", "is_fraud"]
    decisions = [
        (
            trans_num,
            ts,
            Jsonb({"amt": amt}),
            score,
            decide(score, thresholds),
            "1",
            "champion",
            Jsonb([]),
        )
        for trans_num, ts, amt, is_fraud in transactions[columns].itertuples(index=False, name=None)
        for score in (model(bool(is_fraud)),)
    ]
    with connection.transaction(), connection.cursor() as cursor:
        cursor.executemany(INSERT_DECISION, decisions)


def measure(connection: psycopg.Connection, now: datetime) -> LivePerformance:
    """Measure the window that ends now."""
    return compute_live_performance(join_released_labels(connection, now, WINDOW))


def test_labels_are_released_30_days_after_their_transaction(
    clean: pd.DataFrame, connection: psycopg.Connection
) -> None:
    write_labels(connection, clean, DELAY)
    first, last = clean["ts"].min(), clean["ts"].max()

    assert timedelta(days=30) == DELAY
    assert count_released_labels(connection, first + DELAY - SECOND) == 0
    released = {}
    for day in range((last + DELAY - first).days + 2):
        now = first + timedelta(days=day)
        released[day] = count_released_labels(connection, now)
        assert released[day] == (clean["ts"] <= now - timedelta(days=30)).sum()
    assert not any(released[day] for day in range(30))
    assert released[30] > 0
    assert released[max(released)] == len(clean)


@pytest.mark.parametrize(
    ("model", "capture_rate"), [(score_perfectly, 1.0), (approve_everything, 0.0)]
)
@pytest.mark.usefixtures("prefect_server")
def test_label_pipeline_exports_metrics_of_stub_model(
    clean: pd.DataFrame, connection: psycopg.Connection, model: StubModel, capture_rate: float
) -> None:
    write_labels(connection, clean, DELAY)
    store_decisions(connection, clean, model)
    first, last = clean["ts"].min(), clean["ts"].max()
    now = first + (last - first) // RUN_INTERVAL * RUN_INTERVAL
    is_released = clean["ts"] <= now - DELAY
    window = clean[is_released & (clean["ts"] > now - DELAY - WINDOW)]
    fraud = window[window["is_fraud"] == 1]
    assert len(fraud) > 0

    stop = Event()
    # Ends after one look at the table.
    one_look = Mock(is_set=stop.is_set, wait=lambda _: stop.set())
    follow_decisions(
        connection, SimClock(), RUN_INTERVAL, lambda _, end: label_pipeline(end), 1, one_look
    )

    gauges = {
        name: LABEL_REGISTRY.get_sample_value(name)
        for name in ("live_pr_auc", "capture_rate", "fraud_dollars_caught", "labels_released")
    }
    assert gauges["capture_rate"] == capture_rate
    # Equal scores for everything rank no better than chance, which is the share of fraud.
    assert gauges["live_pr_auc"] == pytest.approx(capture_rate or len(fraud) / len(window))
    assert gauges["fraud_dollars_caught"] == pytest.approx(capture_rate * fraud["amt"].sum())
    assert gauges["labels_released"] == is_released.sum()


def test_join_released_labels_leaves_out_labels_released_before_window(
    clean: pd.DataFrame, connection: psycopg.Connection
) -> None:
    write_labels(connection, clean, DELAY)
    now = clean["ts"].max() + DELAY

    joined = join_released_labels(connection, now, timedelta(days=7))

    assert len(joined) == (clean["ts"] > clean["ts"].max() - timedelta(days=7)).sum()


def test_live_performance_ignores_analyst_labels(
    clean: pd.DataFrame, connection: psycopg.Connection
) -> None:
    rows = clean.head(2_000)
    write_labels(connection, rows, DELAY)
    store_decisions(connection, rows, score_perfectly)
    now = rows["ts"].max() + DELAY
    before = measure(connection, now), count_released_labels(connection, now)

    # Verdicts that contradict every chargeback.
    connection.execute(INSERT_ANALYST_LABEL, ("analyst",))

    assert (measure(connection, now), count_released_labels(connection, now)) == before
    assert before[0].capture_rate == 1.0


def test_live_performance_fraud_without_decision_is_missed(
    clean: pd.DataFrame, connection: psycopg.Connection
) -> None:
    fraud = clean[clean["is_fraud"] == 1].head(4)
    write_labels(connection, fraud, DELAY)
    store_decisions(connection, fraud.head(1), score_perfectly)

    assert measure(connection, fraud["ts"].min() + DELAY + WINDOW - SECOND).capture_rate == 0.25


def test_labels_unknown_source_is_rejected(
    clean: pd.DataFrame, connection: psycopg.Connection
) -> None:
    write_labels(connection, clean.head(1), DELAY)

    with pytest.raises(psycopg.errors.CheckViolation, match="labels_source_check"):
        connection.execute(INSERT_ANALYST_LABEL, ("guess",))
