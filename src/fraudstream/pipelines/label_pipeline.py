"""Measure the live model every simulated day, with the labels that have been released by then.

A process of its own next to the scorer. It follows event time by reading the latest decision, and
runs one Prefect flow for every simulated day that has passed: release_labels, join_decisions,
measure, load_capture_baseline, export. It upholds the event-time rule: a label counts only once the
SimClock has reached its available_at. Prometheus reads the result from this process, so it keeps
running.

Usage: uv run python -m fraudstream.pipelines.label_pipeline [--model-name NAME]
"""

import argparse
from collections.abc import Sequence
from datetime import datetime, timedelta

import pandas as pd
import psycopg
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException
from prefect import flow, task
from prefect.cache_policies import NO_CACHE

from fraudstream.clients.mlflow import select_server
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.exceptions import ModelRegistryError
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.label_join import (
    LivePerformance,
    VersionCapture,
    compute_capture_by_version,
    compute_live_performance,
    count_released_labels,
    join_released_labels,
    load_live_performance_config,
)
from fraudstream.monitoring.metrics import export_live_performance, serve_label_metrics
from fraudstream.pipelines.event_time_schedule import follow_until_stopped
from fraudstream.registry.model_loader import load_baseline
from fraudstream.settings import Settings
from fraudstream.training.train_baseline import load_model_config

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


@task(name="load_capture_baseline", cache_policy=NO_CACHE)
def load_capture_baseline(client: MlflowClient, model_name: str) -> float | None:
    """Read the capture rate that the champion had on holdout.

    Only the alert CaptureDrop needs it, so the live metrics are measured without it too.

    Args:
        client: Client for the store that holds the model.
        model_name: Name of the model in the registry.

    Returns:
        The rate; None if the registry does not answer or the champion has no rate.
    """
    try:
        return load_baseline(client, model_name).capture_rate
    except (ModelRegistryError, MlflowException) as error:
        get_logger("label_pipeline").warning(
            "cannot read capture baseline", extra={"reason": str(error)}
        )
        return None


@task(name="measure", cache_policy=NO_CACHE)
def measure(joined: pd.DataFrame) -> tuple[LivePerformance, dict[str, VersionCapture]]:
    """Measure the decisions against their labels, as a whole and per model version.

    Args:
        joined: Output of join_decisions.

    Returns:
        The live metrics, and the capture of each model version.
    """
    return compute_live_performance(joined), compute_capture_by_version(joined)


@task(name="export", cache_policy=NO_CACHE)
def export(
    performance: LivePerformance,
    capture_by_version: dict[str, VersionCapture],
    capture_baseline: float | None,
    released_count: int,
    fraud_count: int,
    now: datetime,
) -> None:
    """Show the result to Prometheus until the next simulated day.

    Args:
        performance: Metrics of the latest window.
        capture_by_version: Capture of each model version in the same window.
        capture_baseline: Capture rate of the champion on holdout; None if unknown.
        released_count: Number of labels released so far.
        fraud_count: Number of frauds in the latest window.
        now: Event time at the end of the window.
    """
    export_live_performance(
        performance.live_pr_auc,
        performance.capture_rate,
        capture_baseline,
        {version: capture.capture_rate for version, capture in capture_by_version.items()},
        performance.fraud_dollars_caught,
        released_count,
        fraud_count,
        now,
    )


@flow(name="label-pipeline")
def label_pipeline(now: datetime, model_name: str | None = None) -> None:
    """Measure the decisions whose labels were released in the window that ends now.

    Args:
        now: Event time. The process uses the end of each simulated day, which the SimClock has
            passed, so a run that starts late still sees only the labels of its own day.
        model_name: Registered model; None uses the one in config/model.yaml.
    """
    window = timedelta(days=load_live_performance_config().window_days)
    settings = Settings()
    with create_postgres_connection(settings) as connection:
        released_count = release_labels(connection, now)
        joined = join_decisions(connection, now, window)
    performance, capture_by_version = measure(joined)
    fraud_count = int(joined["is_fraud"].sum())
    capture_baseline = load_capture_baseline(
        select_server(settings), model_name or load_model_config().registered_model_name
    )
    export(performance, capture_by_version, capture_baseline, released_count, fraud_count, now)

    get_logger("label_pipeline").info(
        "measured live performance",
        extra={
            "now": now.isoformat(),
            "labels_released": released_count,
            "labels_in_window": len(joined),
            "fraud_in_window": fraud_count,
            "labels_without_decision": int(joined["decision"].isna().sum()),
            **performance._asdict(),
            "capture_by_version": {
                version: capture._asdict() for version, capture in capture_by_version.items()
            },
            "capture_baseline": capture_baseline,
        },
    )


def main(arguments: Sequence[str] | None = None) -> None:
    """Serve the live metrics and update them every simulated day until told to stop.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Measure the live model with released labels.")
    parser.add_argument(
        "--model-name",
        default=load_model_config().registered_model_name,
        help="registered model whose champion gives the baseline; default in config/model.yaml",
    )
    options = parser.parse_args(arguments)
    serve_label_metrics()
    follow_until_stopped(
        RUN_INTERVAL,
        lambda _start, end: label_pipeline(end, options.model_name),
        load_live_performance_config().poll_seconds,
    )


if __name__ == "__main__":
    main()
