"""Check each week of decisions for drift against the champion's training data.

A process of its own next to the scorer. It follows event time by reading the latest decision, and
runs one Prefect flow for every window that has passed: load_reference, load_window, detect, export.
It upholds the event-time rule: windows are measured on a SimClock, so a replay gives the same
windows at any speed. Prometheus reads the result from this process, so it keeps running.

Usage: uv run python -m fraudstream.pipelines.drift_pipeline [--model-name NAME]
"""

import argparse
from collections.abc import Sequence
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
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
from fraudstream.pipelines.event_time_schedule import follow_until_stopped
from fraudstream.registry.model_aliases import CHAMPION, ModelAliases
from fraudstream.settings import Settings
from fraudstream.training.train_baseline import load_model_config

SELECT_WINDOW = """
    SELECT features, score, model_version
    FROM decisions
    WHERE ts >= %s AND ts < %s
"""


class DecisionWindow(NamedTuple):
    """The decisions of one window.

    Attributes:
        features: Features of every decision, with the columns FEATURE_NAMES.
        champion_scores: Scores of the decisions that the champion version made. Other versions
            give other scores for the same traffic.
    """

    features: pd.DataFrame
    champion_scores: npt.NDArray[np.float64]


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
def export(result: DriftResult, window_end: datetime) -> None:
    """Show the result to Prometheus until the next window.

    Args:
        result: Drift of the latest window.
        window_end: Event time right after that window.
    """
    export_drift(result.drift_share, result.score_psi, result.feature_drift, window_end)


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
    export(result, window_end)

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

    serve_drift_metrics()
    follow_until_stopped(
        timedelta(days=config.drift_window_days),
        partial(drift_pipeline, model_name=options.model_name),
        config.poll_seconds,
    )


if __name__ == "__main__":
    main()
