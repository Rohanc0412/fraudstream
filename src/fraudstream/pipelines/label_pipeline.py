"""Measure the live model every simulated day, with the labels that have been released by then.

A process of its own next to the scorer. It follows event time by reading the latest decision, and
runs one Prefect flow for every simulated day that has passed: release_labels, join_decisions,
measure, export. It upholds the event-time rule: a label counts only once the SimClock has reached
its available_at. Prometheus reads the result from this process, so it keeps running.

Usage: uv run python -m fraudstream.pipelines.label_pipeline
"""

from datetime import datetime, timedelta

import pandas as pd
import psycopg
from prefect import flow, task
from prefect.cache_policies import NO_CACHE

from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.label_join import (
    LivePerformance,
    compute_live_performance,
    count_released_labels,
    join_released_labels,
    load_live_performance_config,
)
from fraudstream.monitoring.metrics import export_live_performance, serve_label_metrics
from fraudstream.pipelines.event_time_schedule import follow_until_stopped
from fraudstream.settings import Settings

RUN_INTERVAL = timedelta(days=1)


@task(name="release_labels", cache_policy=NO_CACHE)
def release_labels(connection: psycopg.Connection, now: datetime) -> int:
    """Count the labels that are known now.

    Args:
        connection: Open connection to the database with the labels table.
        now: Event time.

    Returns:
        Number of labels released so far.
    """
    return count_released_labels(connection, now)


@task(name="join_decisions", cache_policy=NO_CACHE)
def join_decisions(
    connection: psycopg.Connection, now: datetime, window: timedelta
) -> pd.DataFrame:
    """Match the labels released in the latest window with their decisions.

    Args:
        connection: Open connection to the database with the labels and decisions tables.
        now: Event time at the end of the window.
        window: Length of the window.

    Returns:
        One row per label.
    """
    return join_released_labels(connection, now, window)


@task(name="measure", cache_policy=NO_CACHE)
def measure(joined: pd.DataFrame) -> LivePerformance:
    """Measure the decisions against their labels.

    Args:
        joined: Output of join_decisions.

    Returns:
        The live metrics.
    """
    return compute_live_performance(joined)


@task(name="export", cache_policy=NO_CACHE)
def export(
    performance: LivePerformance, released_count: int, fraud_count: int, now: datetime
) -> None:
    """Show the result to Prometheus until the next simulated day.

    Args:
        performance: Metrics of the latest window.
        released_count: Number of labels released so far.
        fraud_count: Number of frauds in the latest window.
        now: Event time at the end of the window.
    """
    export_live_performance(
        performance.live_pr_auc,
        performance.capture_rate,
        performance.fraud_dollars_caught,
        released_count,
        fraud_count,
        now,
    )


@flow(name="label-pipeline")
def label_pipeline(now: datetime) -> None:
    """Measure the decisions whose labels were released in the window that ends now.

    Args:
        now: Event time. The process uses the end of each simulated day, which the SimClock has
            passed, so a run that starts late still sees only the labels of its own day.
    """
    window = timedelta(days=load_live_performance_config().window_days)
    with create_postgres_connection(Settings()) as connection:
        released_count = release_labels(connection, now)
        joined = join_decisions(connection, now, window)
    performance = measure(joined)
    fraud_count = int(joined["is_fraud"].sum())
    export(performance, released_count, fraud_count, now)

    get_logger("label_pipeline").info(
        "measured live performance",
        extra={
            "now": now.isoformat(),
            "labels_released": released_count,
            "labels_in_window": len(joined),
            "fraud_in_window": fraud_count,
            "labels_without_decision": int(joined["decision"].isna().sum()),
            **performance._asdict(),
        },
    )


def main() -> None:
    """Serve the live metrics and update them every simulated day until told to stop."""
    serve_label_metrics()
    follow_until_stopped(
        RUN_INTERVAL,
        lambda _start, end: label_pipeline(end),
        load_live_performance_config().poll_seconds,
    )


if __name__ == "__main__":
    main()
