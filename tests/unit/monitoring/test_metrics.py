"""Tests for the metrics module."""

import math
import socket
import time
import urllib.request
from collections.abc import Callable
from pathlib import Path

import pytest
from prometheus_client import REGISTRY

from fraudstream.monitoring import metrics
from fraudstream.monitoring.metrics import observe_decision_latency, read_wall_clock_ns

METRIC_NAMES = {
    "event_to_decision_seconds",
    "fraud_score",
    "decisions_total",
    "scoring_errors_total",
    "dlq_total",
    "duplicates_skipped_total",
}


@pytest.mark.unit
def test_read_wall_clock_ns_returns_current_time() -> None:
    before = time.time_ns()

    now = read_wall_clock_ns()

    assert before <= now <= time.time_ns()


def read_latency(statistic: str) -> float:
    """Read the count or sum of the latency histogram."""
    value = REGISTRY.get_sample_value(f"event_to_decision_seconds_{statistic}")
    assert value is not None
    return value


@pytest.mark.unit
def test_observe_decision_latency_records_seconds_since_sending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(metrics, "read_wall_clock_ns", lambda: 3_500_000_000)
    count, total = read_latency("count"), read_latency("sum")

    observe_decision_latency(b"1000000000")

    assert read_latency("count") == count + 1
    assert read_latency("sum") == pytest.approx(total + 2.5)


@pytest.mark.unit
@pytest.mark.parametrize("sent_at", [None, b"", b"soon", b"-1", b"9" * 5_000])
def test_observe_decision_latency_invalid_header_records_nothing(sent_at: bytes | None) -> None:
    count = read_latency("count")

    observe_decision_latency(sent_at)

    assert read_latency("count") == count


def fetch_from_free_port(serve: Callable[[Path], None], port_name: str, folder: Path) -> str:
    """Serve metrics on a free port and return what is on the page."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    path = folder / "monitoring.yaml"
    path.write_text(f"metrics: {{ {port_name}: {port} }}", encoding="utf-8")
    serve(path)
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as response:
        return response.read().decode()


@pytest.mark.unit
def test_serve_scorer_metrics_answers_without_pipeline_gauges(tmp_path: Path) -> None:
    body = fetch_from_free_port(metrics.serve_scorer_metrics, "scorer_port", tmp_path)

    served = {line.split()[2] for line in body.splitlines() if line.startswith("# TYPE")}
    assert served >= METRIC_NAMES
    assert not served & {"drift_share", "score_psi", "feature_drift"}
    assert not served & {"live_pr_auc", "capture_rate", "fraud_dollars_caught", "labels_released"}


@pytest.mark.unit
def test_serve_drift_metrics_answers_with_exported_values(tmp_path: Path) -> None:
    metrics.export_drift(0.25, 0.5, {"amt": 0.75})

    body = fetch_from_free_port(metrics.serve_drift_metrics, "drift_port", tmp_path)

    values = [line for line in body.splitlines() if not line.startswith("#")]
    assert values == ["drift_share 0.25", "score_psi 0.5", 'feature_drift{feature="amt"} 0.75']


@pytest.mark.unit
def test_export_drift_unknown_values_replace_older_ones() -> None:
    metrics.export_drift(0.25, 0.5, {"amt": 0.75})

    metrics.export_drift(None, None, {})

    share, psi, feature = (
        metrics.DRIFT_REGISTRY.get_sample_value(name, labels)
        for name, labels in (
            ("drift_share", {}),
            ("score_psi", {}),
            ("feature_drift", {"feature": "amt"}),
        )
    )
    assert share is not None
    assert math.isnan(share)
    assert psi is not None
    assert math.isnan(psi)
    assert feature is None


@pytest.mark.unit
def test_serve_label_metrics_answers_with_exported_values(tmp_path: Path) -> None:
    metrics.export_live_performance(0.75, 0.5, 1234.5, 10)

    body = fetch_from_free_port(metrics.serve_label_metrics, "label_port", tmp_path)

    values = [line for line in body.splitlines() if not line.startswith("#")]
    assert values == [
        "live_pr_auc 0.75",
        "capture_rate 0.5",
        "fraud_dollars_caught 1234.5",
        "labels_released 10.0",
    ]


@pytest.mark.unit
def test_export_live_performance_unknown_values_replace_older_ones() -> None:
    metrics.export_live_performance(0.75, 0.5, 1234.5, 10)

    metrics.export_live_performance(None, None, 0, 0)

    values = {
        name: metrics.LABEL_REGISTRY.get_sample_value(name)
        for name in ("live_pr_auc", "capture_rate", "fraud_dollars_caught", "labels_released")
    }
    assert values == pytest.approx(
        {
            "live_pr_auc": math.nan,
            "capture_rate": math.nan,
            "fraud_dollars_caught": 0,
            "labels_released": 0,
        },
        nan_ok=True,
    )


@pytest.mark.unit
def test_latency_buckets_run_from_5_ms_to_30_s() -> None:
    buckets = [
        float(sample.labels["le"])
        for metric in metrics.EVENT_TO_DECISION_SECONDS.collect()
        for sample in metric.samples
        if sample.name.endswith("_bucket")
    ]

    up_to_100_ms = [0.005, 0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.075, 0.1]
    assert buckets == [*up_to_100_ms, 0.25, 0.5, 1, 2.5, 5, 7.5, 10, 12.5, 15, 20, 30, float("inf")]


@pytest.mark.unit
def test_scoring_errors_start_at_zero_for_every_kind() -> None:
    kinds = {
        sample.labels["kind"]
        for metric in metrics.SCORING_ERRORS.collect()
        for sample in metric.samples
        if sample.name == "scoring_errors_total"
    }

    assert kinds == {"shadow_scoring", "challenger_load", "model_refresh"}
