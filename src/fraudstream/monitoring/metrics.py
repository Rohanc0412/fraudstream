"""Measurements of the running system: the only home of metrics.

The scoring consumer counts its work here, the drift and label pipelines set their gauges, the
rollout pipeline counts its rollbacks, and Prometheus collects the numbers of each over HTTP. The
module also holds the one wall-clock read that the pipeline stages may use. The replayer stamps each
message with it, so that the time from sending to decision can be measured. The rollout pipeline
also notices with it that event time stands still, and the API ends sessions with it. Everything
else runs on event time.
"""

import json
import math
import time
import urllib.parse
import urllib.request
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any, get_args

import yaml
from prometheus_client import (
    REGISTRY,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    start_http_server,
)
from prometheus_client.parser import text_string_to_metric_families

from fraudstream.data.event_models import ModelRole

MONITORING_CONFIG_PATH = Path("config/monitoring.yaml")
NANOSECONDS_PER_SECOND = 1e9
# Digits of a time in nanoseconds until the year 2286; anything longer is not a time.
MAX_NS_DIGITS = 19
# Pipelines run on the host, where no port is open to other machines.
PIPELINE_HOST = "127.0.0.1"
FETCH_TIMEOUT_SECONDS = 5
DRIFT_PORT = "drift_port"
LABEL_PORT = "label_port"
TRIGGER_PORT = "trigger_port"
ROLLOUT_PORT = "rollout_port"

# Values of the label kind of SCORING_ERRORS.
SHADOW_SCORING = "shadow_scoring"
CHALLENGER_LOAD = "challenger_load"
MODEL_REFRESH = "model_refresh"

# Values of the label reason of ROLLBACKS. The first four are the problems of the health check.
TOO_FEW_DECISIONS = "too_few_decisions"
ERROR_RATE = "error_rate"
P99_LATENCY = "p99_latency"
DECLINE_RATE = "decline_rate"
SCORER_STALLED = "scorer_stalled"
PIPELINE_ERROR = "pipeline_error"
GATE_BYPASSED = "gate_bypassed"
ROLLBACK_REASONS = (
    *(TOO_FEW_DECISIONS, ERROR_RATE, P99_LATENCY, DECLINE_RATE),
    *(SCORER_STALLED, PIPELINE_ERROR, GATE_BYPASSED),
)

EVENT_TO_DECISION_SECONDS = Histogram(
    "event_to_decision_seconds",
    "Wall-clock time from sending a transaction until its decision is stored and published.",
    ["model_role"],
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
CANARY_PCT = Gauge(
    "canary_pct",
    "Percentage of transactions routed to the challenger, as last read; NaN before the first one.",
)
# Registries of their own, because each process imports this whole module and would also show the
# gauges that only another one sets.
DRIFT_REGISTRY = CollectorRegistry()
LABEL_REGISTRY = CollectorRegistry()
ROLLOUT_REGISTRY = CollectorRegistry()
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
DRIFT_MEASURED_AT = Gauge(
    "drift_measured_at_seconds",
    "Event time at the end of the latest window, in Unix seconds; NaN before the first one.",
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
CAPTURE_RATE_BY_VERSION = Gauge(
    "capture_rate_by_version",
    "The capture rate of each model version on the fraud that it decided; missing without fraud.",
    ["model_version"],
    registry=LABEL_REGISTRY,
)
CAPTURE_RATE_BASELINE = Gauge(
    "capture_rate_baseline",
    "Share of the holdout fraud that the champion catches; NaN if unknown.",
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
FRAUD_IN_WINDOW = Gauge(
    "fraud_in_window",
    "Number of frauds that capture_rate is measured on.",
    registry=LABEL_REGISTRY,
)
LIVE_MEASURED_AT = Gauge(
    "live_measured_at_seconds",
    "Event time of the latest live metrics, in Unix seconds; NaN before the first ones.",
    registry=LABEL_REGISTRY,
)
ROLLBACKS = Counter(
    "rollbacks_total",
    "Rollouts that gave all traffic back to the champion without being told to stop.",
    ["reason"],
    registry=ROLLOUT_REGISTRY,
)
# Gauges start at 0, which would read as a measured value before the first run.
for _gauge in (
    *(CANARY_PCT, DRIFT_SHARE, SCORE_PSI, DRIFT_MEASURED_AT, LIVE_MEASURED_AT, LIVE_PR_AUC),
    *(CAPTURE_RATE, CAPTURE_RATE_BASELINE, FRAUD_DOLLARS_CAUGHT, LABELS_RELEASED, FRAUD_IN_WINDOW),
):
    _gauge.set(float("nan"))
# Starts every kind at 0, or Prometheus would miss the increase from nothing to the first error.
for _kind in (SHADOW_SCORING, CHALLENGER_LOAD, MODEL_REFRESH):
    SCORING_ERRORS.labels(_kind)
# The same for the first rollback and the first decision of each role.
for _reason in ROLLBACK_REASONS:
    ROLLBACKS.labels(_reason)
for _role in get_args(ModelRole.__value__):
    EVENT_TO_DECISION_SECONDS.labels(_role)


def read_wall_clock_ns() -> int:
    """Read the real time, for latency and for noticing that event time stands still.

    Returns:
        Nanoseconds since 1970-01-01 00:00 UTC.
    """
    return time.time_ns()


def observe_decision_latency(sent_at: str | bytes | None, model_role: ModelRole) -> None:
    """Record how long a decision took, if the sender said when it sent the transaction.

    Args:
        sent_at: Value of the header SENT_AT_HEADER. It comes from outside, so a missing or invalid
            value is not recorded instead of raising.
        model_role: Role of the model that made the decision.
    """
    if not isinstance(sent_at, bytes) or not sent_at.isdigit() or len(sent_at) > MAX_NS_DIGITS:
        return
    elapsed_ns = read_wall_clock_ns() - int(sent_at)
    # The clocks of two machines can differ by more than the latency.
    EVENT_TO_DECISION_SECONDS.labels(model_role).observe(
        max(elapsed_ns, 0) / NANOSECONDS_PER_SECOND
    )


def export_drift(
    drift_share: float | None,
    score_psi: float | None,
    feature_drift: Mapping[str, float],
    measured_at: datetime,
) -> None:
    """Replace the drift gauges with the values of a new window.

    Args:
        drift_share: Share of the features that drifted; None if unknown.
        score_psi: Population stability index of the scores; None if unknown.
        feature_drift: Drift score of each feature; empty if unknown.
        measured_at: Event time at the end of the window.
    """
    DRIFT_SHARE.set(float("nan") if drift_share is None else drift_share)
    SCORE_PSI.set(float("nan") if score_psi is None else score_psi)
    FEATURE_DRIFT.clear()
    for feature, drift in feature_drift.items():
        FEATURE_DRIFT.labels(feature).set(drift)
    # Last, so that a reader who sees a new time also sees the new values.
    DRIFT_MEASURED_AT.set(measured_at.timestamp())


def export_live_performance(
    live_pr_auc: float | None,
    capture_rate: float | None,
    capture_rate_baseline: float | None,
    capture_rate_by_version: Mapping[str, float],
    fraud_dollars_caught: float,
    labels_released: int,
    fraud_in_window: int,
    measured_at: datetime,
) -> None:
    """Replace the live performance gauges with the values of a new window.

    Args:
        live_pr_auc: Average precision of the scores; None if unknown.
        capture_rate: Share of the fraud that was reviewed or declined; None if unknown.
        capture_rate_baseline: Capture rate of the champion on holdout; None if unknown.
        capture_rate_by_version: Capture rate of each model version that decided fraud.
        fraud_dollars_caught: Amount of the fraud that was reviewed or declined.
        labels_released: Number of labels released since the first transaction.
        fraud_in_window: Number of frauds that the capture rate is measured on.
        measured_at: Event time at the end of the window.
    """
    LIVE_PR_AUC.set(float("nan") if live_pr_auc is None else live_pr_auc)
    CAPTURE_RATE.set(float("nan") if capture_rate is None else capture_rate)
    CAPTURE_RATE_BASELINE.set(
        float("nan") if capture_rate_baseline is None else capture_rate_baseline
    )
    CAPTURE_RATE_BY_VERSION.clear()
    for version, version_rate in capture_rate_by_version.items():
        CAPTURE_RATE_BY_VERSION.labels(version).set(version_rate)
    FRAUD_DOLLARS_CAUGHT.set(fraud_dollars_caught)
    LABELS_RELEASED.set(labels_released)
    FRAUD_IN_WINDOW.set(fraud_in_window)
    # Last, for the same reason as in export_drift.
    LIVE_MEASURED_AT.set(measured_at.timestamp())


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
    _serve_on_host(DRIFT_PORT, path, DRIFT_REGISTRY)


def serve_label_metrics(path: Path = MONITORING_CONFIG_PATH) -> None:
    """Serve the live performance gauges at /metrics from a background thread.

    Args:
        path: YAML file with ``metrics.label_port``.

    Raises:
        OSError: If the port is in use.
    """
    _serve_on_host(LABEL_PORT, path, LABEL_REGISTRY)


def serve_rollout_metrics(port_name: str, path: Path = MONITORING_CONFIG_PATH) -> None:
    """Serve the number of rollbacks at /metrics from a background thread.

    Args:
        port_name: TRIGGER_PORT or ROLLOUT_PORT. They differ, so that a rollout can be started by
            hand while the retrain trigger runs.
        path: YAML file with ``metrics`` and that port.

    Raises:
        OSError: If the port is in use.
    """
    _serve_on_host(port_name, path, ROLLOUT_REGISTRY)


def wait_for_last_scrape(path: Path = MONITORING_CONFIG_PATH) -> None:
    """Give Prometheus the time to read the metrics of a process that is about to exit.

    Args:
        path: YAML file with ``metrics.last_scrape_seconds``.
    """
    time.sleep(yaml.safe_load(path.read_text(encoding="utf-8"))["metrics"]["last_scrape_seconds"])


def fetch_pipeline_gauges(port_name: str, path: Path = MONITORING_CONFIG_PATH) -> dict[str, float]:
    """Read the gauges that the drift or the label pipeline serves.

    Args:
        port_name: DRIFT_PORT or LABEL_PORT.
        path: YAML file with ``metrics`` and that port.

    Returns:
        Value by name, without the gauges that are unknown (NaN) or have labels.

    Raises:
        OSError: If the pipeline does not run or does not answer in time.
    """
    url = f"http://{PIPELINE_HOST}:{_read_port(port_name, path)}/metrics"
    with urllib.request.urlopen(url, timeout=FETCH_TIMEOUT_SECONDS) as response:
        page = response.read().decode()
    return {
        sample.name: sample.value
        for metric in text_string_to_metric_families(page)
        for sample in metric.samples
        if not sample.labels and not math.isnan(sample.value)
    }


def query_prometheus(url: str, expression: str, at: float | None = None) -> float | None:
    """Run a PromQL query that gives one number.

    Args:
        url: Base URL of Prometheus.
        expression: The query.
        at: Unix time for which it is evaluated; None means now.

    Returns:
        The number; None if there is not exactly one result or it is not a number.

    Raises:
        OSError: If Prometheus does not answer in time.
    """
    parameters = {"query": expression} | ({} if at is None else {"time": str(at)})
    results = _call_prometheus(url, f"query?{urllib.parse.urlencode(parameters)}")["result"]
    value = float(results[0]["value"][1]) if len(results) == 1 else math.nan
    return None if math.isnan(value) else value


# Any: labels and annotations depend on the alert rule.
def fetch_firing_alerts(url: str) -> list[dict[str, Any]]:
    """Read the alerts that fire now, without those whose condition has not held long enough yet.

    Args:
        url: Base URL of Prometheus.

    Returns:
        The alerts as the Prometheus API gives them, with labels, annotations and activeAt.

    Raises:
        OSError: If Prometheus does not answer in time.
    """
    alerts = _call_prometheus(url, "alerts")["alerts"]
    return [alert for alert in alerts if alert["state"] == "firing"]


# Any: the shape depends on the endpoint.
def _call_prometheus(url: str, endpoint: str) -> dict[str, Any]:
    with urllib.request.urlopen(  # noqa: S310 - address from our settings
        f"{url}/api/v1/{endpoint}", timeout=FETCH_TIMEOUT_SECONDS
    ) as response:
        data: dict[str, Any] = json.load(response)["data"]
    return data


def _serve_on_host(port_name: str, path: Path, registry: CollectorRegistry) -> None:
    start_http_server(_read_port(port_name, path), addr=PIPELINE_HOST, registry=registry)


def _read_port(name: str, path: Path) -> int:
    return int(yaml.safe_load(path.read_text(encoding="utf-8"))["metrics"][name])
