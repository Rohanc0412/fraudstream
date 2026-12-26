"""Measure the live model against the labels that have arrived so far.

The label pipeline calls this once per simulated day. The replayer stores every label before its
transaction is sent, so this module decides what counts as known: a label is released once event
time has reached its available_at. Only chargebacks count. Analysts look mostly at transactions that
the model has flagged, so their verdicts would make the model look better than it is.
"""

from datetime import datetime, timedelta
from pathlib import Path
from typing import NamedTuple

import pandas as pd
import psycopg
import yaml

from fraudstream.exceptions import ConfigurationError
from fraudstream.monitoring.metrics import MONITORING_CONFIG_PATH
from fraudstream.training.evaluation import has_both_classes, pr_auc, validate_scores

CAUGHT_DECISIONS = ("review", "decline")
JOINED_COLUMNS = ["is_fraud", "score", "decision", "amt", "model_version"]

COUNT_RELEASED = """
    SELECT count(*)
    FROM labels
    WHERE source = 'chargeback' AND available_at <= %s
"""
# A LEFT JOIN, because fraud that never got a decision was not caught either.
SELECT_JOINED = """
    SELECT labels.is_fraud, decisions.score, decisions.decision,
        (decisions.features ->> 'amt')::double precision, decisions.model_version
    FROM labels LEFT JOIN decisions USING (trans_num)
    WHERE labels.source = 'chargeback' AND labels.available_at > %s AND labels.available_at <= %s
"""


class LivePerformanceConfig(NamedTuple):
    """Settings of the live metrics from config/monitoring.yaml.

    Attributes:
        window_days: Days of event time in which the labels of one measurement were released.
        poll_seconds: Real time between two looks at the decisions table.
    """

    window_days: int
    poll_seconds: float


class LivePerformance(NamedTuple):
    """How well the decisions of one window hold up against their labels.

    Attributes:
        live_pr_auc: Average precision of the scores; None without both fraud and legitimate
            transactions.
        capture_rate: Share of the fraud that was reviewed or declined; None without fraud.
        fraud_dollars_caught: Total amount of the fraud that was reviewed or declined.
    """

    live_pr_auc: float | None
    capture_rate: float | None
    fraud_dollars_caught: float


class VersionCapture(NamedTuple):
    """How much fraud one model version caught.

    Attributes:
        capture_rate: Share of the fraud it decided that it reviewed or declined.
        fraud_count: Number of frauds it decided. With few, the rate says little.
    """

    capture_rate: float
    fraud_count: int


def load_live_performance_config(path: Path = MONITORING_CONFIG_PATH) -> LivePerformanceConfig:
    """Read the settings of the live metrics.

    Args:
        path: YAML file with a ``live_performance`` mapping.

    Returns:
        The settings.

    Raises:
        ConfigurationError: If a value is not positive.
    """
    values = yaml.safe_load(path.read_text(encoding="utf-8"))["live_performance"]
    config = LivePerformanceConfig(**values)
    if min(config) <= 0:
        raise ConfigurationError(f"{path} needs live_performance values above 0")
    return config


def count_released_labels(connection: psycopg.Connection, now: datetime) -> int:
    """Count the chargebacks that are known at a point in event time.

    Args:
        connection: Open connection to the database with the labels table.
        now: Event time; a label that becomes available exactly then is included.

    Returns:
        Number of labels released since the first transaction.
    """
    row = connection.execute(COUNT_RELEASED, (now,)).fetchone()
    return 0 if row is None else int(row[0])


def join_released_labels(
    connection: psycopg.Connection, now: datetime, window: timedelta
) -> pd.DataFrame:
    """Match the chargebacks released in the window that ends now with their decisions.

    Args:
        connection: Open connection to the database with the labels and decisions tables.
        now: Event time at the end of the window, which is included.
        window: Length of the window; its start is excluded.

    Returns:
        One row per label with the columns JOINED_COLUMNS. All but is_fraud are missing if the
        transaction has no decision.
    """
    rows = connection.execute(SELECT_JOINED, (now - window, now)).fetchall()
    return pd.DataFrame(rows, columns=JOINED_COLUMNS)


def compute_live_performance(joined: pd.DataFrame) -> LivePerformance:
    """Measure the decisions against their labels.

    Args:
        joined: Output of join_released_labels; not modified.

    Returns:
        The metrics. Fraud without a decision counts as missed, but has no score for the PR-AUC.

    Raises:
        DataValidationError: If a score is outside 0 to 1.
    """
    is_fraud = joined["is_fraud"].astype(bool)
    is_caught = is_fraud & joined["decision"].isin(CAUGHT_DECISIONS)
    fraud_count = int(is_fraud.sum())
    return LivePerformance(
        live_pr_auc=_compute_live_pr_auc(joined),
        capture_rate=int(is_caught.sum()) / fraud_count if fraud_count else None,
        fraud_dollars_caught=float(joined.loc[is_caught, "amt"].sum()),
    )


def compute_capture_by_version(joined: pd.DataFrame) -> dict[str, VersionCapture]:
    """Measure each model version on the fraud that it decided itself.

    After a promotion, the window still holds fraud that the old champion decided. Here, the new one
    has its own rate from its first released label on.

    Args:
        joined: Output of join_released_labels; not modified.

    Returns:
        Result by model version, without versions that decided no fraud. Fraud without a decision
        belongs to no version, so it lowers only the overall capture rate.
    """
    fraud = joined[joined["is_fraud"].astype(bool)]
    is_caught = fraud["decision"].isin(CAUGHT_DECISIONS)
    return {
        str(version): VersionCapture(float(caught.mean()), len(caught))
        for version, caught in is_caught.groupby(fraud["model_version"])
    }


def _compute_live_pr_auc(joined: pd.DataFrame) -> float | None:
    scored = joined[joined["score"].notna()]
    if scored.empty:
        return None
    labels, scores = validate_scores(scored["is_fraud"].astype(int), scored["score"])
    return pr_auc(labels, scores) if has_both_classes(labels) else None
