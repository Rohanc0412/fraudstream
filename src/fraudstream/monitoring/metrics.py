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

DECISIONS_MADE = Counter(
    "fraudstream_decisions", "Scored transactions.", ["decision", "model_role"]
)
DUPLICATES_SKIPPED = Counter(
    "fraudstream_duplicates_skipped", "Transactions skipped because they were already processed."
)
SHADOW_FAILURES = Counter(
    "fraudstream_shadow_failures",
    "Transactions that the challenger could not score in shadow mode.",
)
DEAD_LETTERS = Counter(
    "fraudstream_dead_letters", "Messages that failed validation and went to the DLQ."
)
DECISION_LATENCY = Histogram(
    "fraudstream_decision_latency_seconds",
    "Wall-clock time from sending a transaction until its decision is stored and published.",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 60, 300),
)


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
    DECISION_LATENCY.observe(max(elapsed_ns, 0) / NANOSECONDS_PER_SECOND)


def serve_scorer_metrics(path: Path = MONITORING_CONFIG_PATH) -> None:
    """Serve the metrics of this process at /metrics from a background thread.

    Args:
        path: YAML file with ``metrics.scorer_port``.

    Raises:
        OSError: If the port is in use.
    """
    start_http_server(yaml.safe_load(path.read_text(encoding="utf-8"))["metrics"]["scorer_port"])
