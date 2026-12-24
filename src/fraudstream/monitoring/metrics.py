"""Measurements of the running system: the only home of metrics.

The scoring consumer counts its work here, the drift and label pipelines set their gauges, and
Prometheus collects the numbers of each over HTTP. The module also holds the one wall-clock read
that the pipeline stages may use. The replayer stamps each message with it, so that the time from
sending to decision can be measured. Everything else runs on event time.
"""

import time
from collections.abc import Mapping
from pathlib import Path

import yaml
from prometheus_client import (
    REGISTRY,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    start_http_server,
)

MONITORING_CONFIG_PATH = Path("config/monitoring.yaml")
NANOSECONDS_PER_SECOND = 1e9
# Digits of a time in nanoseconds until the year 2286; anything longer is not a time.
MAX_NS_DIGITS = 19

# Values of the label kind of SCORING_ERRORS.
SHADOW_SCORING = "shadow_scoring"
CHALLENGER_LOAD = "challenger_load"
MODEL_REFRESH = "model_refresh"

EVENT_TO_DECISION_SECONDS = Histogram(
    "event_to_decision_seconds",
    "Wall-clock time from sending a transaction until its decision is stored and published.",
    # Percentiles are interpolated within a bucket, so the buckets are finer where the load test has
    # them: 10 to 100 ms at a steady load, 5 to 20 s with a full queue.
    buckets=(
        *(0.005, 0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.075, 0.1, 0.25, 0.5, 1),
        *(2.5, 5, 7.5, 10, 12.5, 15, 20, 30),
    ),
)
FRAUD_SCORE = Histogram(
    "fraud_score",
    "Fraud probability behind each decision; scores from shadow mode are not included.",
    ["model_role"],
    # Finer near 0, where most transactions are.
    buckets=(0.01, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1),
)
DECISIONS_MADE = Counter(
    "decisions_total", "Scored transactions.", ["decision", "model_role", "model_version"]
)
SCORING_ERRORS = Counter(
    "scoring_errors_total",
    "Errors that the scorer survived. Any other error stops it, which resets every counter.",
    ["kind"],
)
DEAD_LETTERS = Counter("dlq_total", "Messages that failed validation and went to the DLQ.")
DUPLICATES_SKIPPED = Counter(
    "duplicates_skipped_total", "Transactions skipped because they were already processed."
)
# Registries of their own, because each process imports this whole module and would also show the
# gauges that only another one sets.
DRIFT_REGISTRY = CollectorRegistry()
LABEL_REGISTRY = CollectorRegistry()
DRIFT_SHARE = Gauge(
    "drift_share",
    "Share of the features that drifted in the latest window; NaN if unknown.",
    registry=DRIFT_REGISTRY,
)
SCORE_PSI = Gauge(
    "score_psi",
    "Population stability index of the champion's scores against holdout; NaN if unknown.",
    registry=DRIFT_REGISTRY,
)
FEATURE_DRIFT = Gauge(
    "feature_drift",
    "Drift score of a feature in the latest window, higher for more drift; missing if unknown.",
    ["feature"],
    registry=DRIFT_REGISTRY,
)
LIVE_PR_AUC = Gauge(
    "live_pr_auc",
    "Average precision of the live scores on recently released labels; NaN if unknown.",
    registry=LABEL_REGISTRY,
)
CAPTURE_RATE = Gauge(
    "capture_rate",
    "Share of the fraud in recently released labels that was reviewed or declined; NaN if unknown.",
    registry=LABEL_REGISTRY,
)
FRAUD_DOLLARS_CAUGHT = Gauge(
    "fraud_dollars_caught",
    "Amount of the fraud in recently released labels that was reviewed or declined.",
    registry=LABEL_REGISTRY,
)
LABELS_RELEASED = Gauge(
    "labels_released",
    "Chargeback labels whose delay has passed, since the first transaction.",
    registry=LABEL_REGISTRY,
)
# Gauges start at 0, which would read as a measured value before the first run.
for _gauge in (
    *(DRIFT_SHARE, SCORE_PSI),
    *(LIVE_PR_AUC, CAPTURE_RATE, FRAUD_DOLLARS_CAUGHT, LABELS_RELEASED),
):
    _gauge.set(float("nan"))
# Starts every kind at 0, or Prometheus would miss the increase from nothing to the first error.
for _kind in (SHADOW_SCORING, CHALLENGER_LOAD, MODEL_REFRESH):
    SCORING_ERRORS.labels(_kind)


def read_wall_clock_ns() -> int:
    """Read the real time, for latency only.

    Returns:
        Nanoseconds since 1970-01-01 00:00 UTC.
    """
    return time.time_ns()


def observe_decision_latency(sent_at: str | bytes | None) -> None:
    """Record how long a decision took, if the sender said when it sent the transaction.

    Args:
        sent_at: Value of the header SENT_AT_HEADER. It comes from outside, so a missing or invalid
            value is not recorded instead of raising.
    """
    if not isinstance(sent_at, bytes) or not sent_at.isdigit() or len(sent_at) > MAX_NS_DIGITS:
        return
    elapsed_ns = read_wall_clock_ns() - int(sent_at)
    # The clocks of two machines can differ by more than the latency.
    EVENT_TO_DECISION_SECONDS.observe(max(elapsed_ns, 0) / NANOSECONDS_PER_SECOND)


def export_drift(
    drift_share: float | None, score_psi: float | None, feature_drift: Mapping[str, float]
) -> None:
    """Replace the drift gauges with the values of a new window.

    Args:
        drift_share: Share of the features that drifted; None if unknown.
        score_psi: Population stability index of the scores; None if unknown.
        feature_drift: Drift score of each feature; empty if unknown.
    """
    DRIFT_SHARE.set(float("nan") if drift_share is None else drift_share)
    SCORE_PSI.set(float("nan") if score_psi is None else score_psi)
    FEATURE_DRIFT.clear()
    for feature, drift in feature_drift.items():
        FEATURE_DRIFT.labels(feature).set(drift)


def export_live_performance(
    live_pr_auc: float | None,
    capture_rate: float | None,
    fraud_dollars_caught: float,
    labels_released: int,
) -> None:
    """Replace the live performance gauges with the values of a new window.

    Args:
        live_pr_auc: Average precision of the scores; None if unknown.
        capture_rate: Share of the fraud that was reviewed or declined; None if unknown.
        fraud_dollars_caught: Amount of the fraud that was reviewed or declined.
        labels_released: Number of labels released since the first transaction.
    """
    LIVE_PR_AUC.set(float("nan") if live_pr_auc is None else live_pr_auc)
    CAPTURE_RATE.set(float("nan") if capture_rate is None else capture_rate)
    FRAUD_DOLLARS_CAUGHT.set(fraud_dollars_caught)
    LABELS_RELEASED.set(labels_released)


def serve_scorer_metrics(path: Path = MONITORING_CONFIG_PATH) -> None:
    """Serve the scorer's metrics at /metrics from a background thread.

    Args:
        path: YAML file with ``metrics.scorer_port``.

    Raises:
        OSError: If the port is in use.
    """
    start_http_server(_read_port("scorer_port", path), registry=REGISTRY)


def serve_drift_metrics(path: Path = MONITORING_CONFIG_PATH) -> None:
    """Serve the drift gauges at /metrics from a background thread.

    Args:
        path: YAML file with ``metrics.drift_port``.

    Raises:
        OSError: If the port is in use.
    """
    _serve_on_host("drift_port", path, DRIFT_REGISTRY)


def serve_label_metrics(path: Path = MONITORING_CONFIG_PATH) -> None:
    """Serve the live performance gauges at /metrics from a background thread.

    Args:
        path: YAML file with ``metrics.label_port``.

    Raises:
        OSError: If the port is in use.
    """
    _serve_on_host("label_port", path, LABEL_REGISTRY)


def _serve_on_host(port_name: str, path: Path, registry: CollectorRegistry) -> None:
    # Pipelines run on the host, where no port is open to other machines. The scorer runs in a
    # container.
    start_http_server(_read_port(port_name, path), addr="127.0.0.1", registry=registry)


def _read_port(name: str, path: Path) -> int:
    return int(yaml.safe_load(path.read_text(encoding="utf-8"))["metrics"][name])
