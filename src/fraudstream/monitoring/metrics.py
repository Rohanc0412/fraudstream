"""Measurements of the running system: the only home of metrics.

The scoring consumer counts its work here, and Prometheus collects the numbers over HTTP. The module
also holds the one wall-clock read that the pipeline stages may use. The replayer stamps each
message with it, so that the time from sending to decision can be measured. Everything else runs on
event time.
"""

import time
from pathlib import Path

import yaml
from prometheus_client import Counter, Histogram, start_http_server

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


def serve_scorer_metrics(path: Path = MONITORING_CONFIG_PATH) -> None:
    """Serve the metrics of this process at /metrics from a background thread.

    Args:
        path: YAML file with ``metrics.scorer_port``.

    Raises:
        OSError: If the port is in use.
    """
    start_http_server(yaml.safe_load(path.read_text(encoding="utf-8"))["metrics"]["scorer_port"])
