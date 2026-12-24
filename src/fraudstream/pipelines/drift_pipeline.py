"""Check each week of decisions for drift against the champion's training data.

A process of its own next to the scorer. It follows event time by reading the latest decision, and
runs one Prefect flow for every window that has passed: load_reference, load_window, detect, export.
It upholds the event-time rule: windows are measured on a SimClock, so a replay gives the same
windows at any speed. Prometheus reads the result from this process, so it keeps running.

Usage: uv run python -m fraudstream.pipelines.drift_pipeline [--model-name NAME]
"""

import argparse
import signal
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from typing import NamedTuple

import numpy as np
import numpy.typing as npt
import pandas as pd
import psycopg
from mlflow import MlflowClient
from prefect import flow, task
from prefect.cache_policies import NO_CACHE

from fraudstream.clients.mlflow import select_server
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.exceptions import ModelRegistryError
from fraudstream.features.feature_engineering import FEATURE_NAMES
from fraudstream.logging_config import get_logger
from fraudstream.monitoring.drift_detector import (
    DRIFT_REFERENCE_PATH,
    UNKNOWN_DRIFT,
    DriftReference,
    DriftResult,
    detect_drift,
    load_drift_config,
    read_reference,
)
from fraudstream.monitoring.metrics import export_drift, serve_drift_metrics
from fraudstream.registry.model_aliases import CHAMPION, ModelAliases
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock, sim_clock
from fraudstream.training.train_baseline import load_model_config

SELECT_EVENT_SPAN = "SELECT min(ts), max(ts) FROM decisions"
SELECT_WINDOW = """
    SELECT features, score, model_version
    FROM decisions
    WHERE ts >= %s AND ts < %s
"""

# Called with the start and the end of a window.
type WindowRun = Callable[[datetime, datetime], object]


class DecisionWindow(NamedTuple):
    """The decisions of one window.

    Attributes:
        features: Features of every decision, with the columns FEATURE_NAMES.
        champion_scores: Scores of the decisions that the champion version made. Other versions
            give other scores for the same traffic.
    """

    features: pd.DataFrame
    champion_scores: npt.NDArray[np.float64]


class DriftSchedule:
    """Starts one run for each window of event time that has passed.

    Prefect's own schedules use real time, so they cannot follow a replay.
    """

    def __init__(self, clock: SimClock, start: datetime, window: timedelta, run: WindowRun) -> None:
        """Plan the first window.

        Args:
            clock: Event-time clock that the caller advances.
            start: Start of the first window.
            window: Length of every window; each starts where the one before it ends.
            run: Called for each window.
        """
        self._clock = clock
        self._start = start
        self._window = window
        self._run = run

    def run_due(self) -> None:
        """Run every window that has passed since the last call, oldest first."""
        while (end := self._start + self._window) <= self._clock.now():
            self._run(self._start, end)
            self._start = end


def find_first_window(first: datetime, latest: datetime, window: timedelta) -> datetime:
    """Choose where a new schedule starts.

    Args:
        first: Event time of the oldest decision. Every window starts a whole number of windows
            after it, so a restart does not move them.
        latest: Event time of the newest decision.
        window: Length of a window.

    Returns:
        Start of the latest window that has passed, so that the gauges have values again soon after
        a restart; ``first`` if none has passed.
    """
    passed = (latest - first) // window
    return first + max(passed - 1, 0) * window


def read_event_span(connection: psycopg.Connection) -> tuple[datetime, datetime] | None:
    """Read how far the scorer is in event time.

    Args:
        connection: Open connection to the database with the decisions table.

    Returns:
        Event times of the oldest and the newest decision; None if there are no decisions.
    """
    with connection.transaction():
        row = connection.execute(SELECT_EVENT_SPAN).fetchone()
    return None if row is None or row[0] is None else (row[0], row[1])


@task(name="load_reference", cache_policy=NO_CACHE)
def load_reference(client: MlflowClient, model_name: str, version: str) -> DriftReference:
    """Download the reference that the training pipeline saved with a model version.

    Args:
        client: Client for the store that holds the model.
        model_name: Name of the model in the registry.
        version: Number of the version.

    Returns:
        The reference.

    Raises:
        ModelRegistryError: If the version was trained before references were saved.
    """
    run_id = client.get_model_version(model_name, version).run_id
    if not run_id or not client.list_artifacts(run_id, DRIFT_REFERENCE_PATH):
        raise ModelRegistryError(f"{model_name} version {version} has no {DRIFT_REFERENCE_PATH}")
    with TemporaryDirectory() as folder:
        return read_reference(Path(client.download_artifacts(run_id, DRIFT_REFERENCE_PATH, folder)))


@task(name="load_window", cache_policy=NO_CACHE)
def load_window(
    connection: psycopg.Connection, start: datetime, end: datetime, champion_version: str
) -> DecisionWindow:
    """Read the decisions of a window.

    Args:
        connection: Open connection to the database with the decisions table.
        start: First event time of the window.
        end: Event time right after the window.
        champion_version: Model version whose scores to return.

    Returns:
        The decisions, without rows if there are none.
    """
    rows = connection.execute(SELECT_WINDOW, (start, end)).fetchall()
    scores = [score for _, score, version in rows if version == champion_version]
    return DecisionWindow(
        pd.DataFrame([features for features, _, _ in rows], columns=list(FEATURE_NAMES)),
        np.array(scores, dtype=np.float64),
    )


@task(name="detect", cache_policy=NO_CACHE)
def detect(
    reference: DriftReference,
    window: DecisionWindow,
    min_window_rows: int,
    feature_threshold: float,
) -> DriftResult:
    """Compare the window with the reference, if it has enough decisions.

    Args:
        reference: Reference of the champion.
        window: Decisions to compare.
        min_window_rows: Fewest decisions to compare; fewer differ from any reference by chance.
        feature_threshold: Score from which a feature counts as drifted.

    Returns:
        The drift; UNKNOWN_DRIFT if there are too few decisions, and an unknown score_psi if too
        few are the champion's.
    """
    if len(window.features) < min_window_rows:
        return UNKNOWN_DRIFT
    has_enough_scores = window.champion_scores.size >= min_window_rows
    scores = window.champion_scores if has_enough_scores else np.empty(0)
    return detect_drift(reference, window.features, scores, feature_threshold)


@task(name="export", cache_policy=NO_CACHE)
def export(result: DriftResult) -> None:
    """Show the result to Prometheus until the next window.

    Args:
        result: Drift of the latest window.
    """
    export_drift(result.drift_share, result.score_psi, result.feature_drift)


@flow(name="drift-pipeline")
def drift_pipeline(
    window_start: datetime, window_end: datetime, model_name: str | None = None
) -> None:
    """Compare one window of decisions with the champion's reference and export the drift.

    Args:
        window_start: First event time of the window.
        window_end: Event time right after the window.
        model_name: Registered model; None uses the one in config/model.yaml.

    Raises:
        ModelRegistryError: If there is no champion or it has no reference.
    """
    config = load_drift_config()
    settings = Settings()
    model_name = model_name or load_model_config().registered_model_name
    client = select_server(settings)
    version = ModelAliases(client, model_name).get(CHAMPION)
    if version is None:
        raise ModelRegistryError(f"{model_name} has no {CHAMPION}")

    reference = load_reference(client, model_name, version)
    with create_postgres_connection(settings) as connection:
        window = load_window(connection, window_start, window_end, version)
    result = detect(reference, window, config.min_window_rows, config.feature_threshold)
    export(result)

    has_drifted = (
        result.drift_share is not None and result.drift_share > config.share_alert_threshold
    )
    logger = get_logger("drift_pipeline")
    (logger.warning if has_drifted else logger.info)(
        "checked drift",
        extra={
            "model_version": version,
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
            "rows": len(window.features),
            "drift_share": result.drift_share,
            "score_psi": result.score_psi,
            "has_drifted": has_drifted,
            "drifted_features": [
                name
                for name, drift in result.feature_drift.items()
                if drift >= config.feature_threshold
            ],
        },
    )


def follow_decisions(
    connection: psycopg.Connection,
    clock: SimClock,
    window: timedelta,
    run: WindowRun,
    poll_seconds: float,
    stop: Event,
) -> None:
    """Advance the clock with the scorer and run every window that has passed.

    Args:
        connection: Open connection to the database with the decisions table.
        clock: Event-time clock to advance.
        window: Length of a window.
        run: Called for each window.
        poll_seconds: Real time between two looks at the table.
        stop: Set it to end the loop.
    """
    schedule = None
    while not stop.is_set():
        span = read_event_span(connection)
        if span is not None:
            first, latest = span
            clock.advance(latest)
            if schedule is None:
                start = find_first_window(first, latest, window)
                schedule = DriftSchedule(clock, start, window, run)
            schedule.run_due()
        stop.wait(poll_seconds)


def main(arguments: Sequence[str] | None = None) -> None:
    """Serve the drift gauges and check every window until the process is told to stop.

    Args:
        arguments: Command-line arguments; None reads them from the process.
    """
    parser = argparse.ArgumentParser(description="Check the decisions for drift.")
    parser.add_argument(
        "--model-name",
        default=load_model_config().registered_model_name,
        help="registered model whose champion is checked; default in config/model.yaml",
    )
    options = parser.parse_args(arguments)
    config = load_drift_config()

    stop = Event()
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signal_number, lambda *_: stop.set())

    serve_drift_metrics()
    with create_postgres_connection(Settings()) as connection:
        follow_decisions(
            connection,
            sim_clock,
            timedelta(days=config.drift_window_days),
            partial(drift_pipeline, model_name=options.model_name),
            config.poll_seconds,
            stop,
        )


if __name__ == "__main__":
    main()
