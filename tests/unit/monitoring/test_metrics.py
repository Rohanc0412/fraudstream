"""Tests for the metrics module."""

import io
import json
import math
import socket
import time
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from prometheus_client import REGISTRY

from fraudstream.monitoring import metrics
from fraudstream.monitoring.metrics import (
    MONITORING_CONFIG_PATH,
    observe_decision_latency,
    read_wall_clock_ns,
)

PROMETHEUS_CONFIG = Path("observability/prometheus/prometheus.yml")
NOW = datetime.fromtimestamp(1_500_000_000, UTC)
METRIC_NAMES = {
    "event_to_decision_seconds",
    "fraud_score",
    "decisions_total",
    "scoring_errors_total",
    "dlq_total",
    "duplicates_skipped_total",
    "canary_pct",
}


@pytest.mark.unit
def test_read_wall_clock_ns_returns_current_time() -> None:
    before = time.time_ns()

    now = read_wall_clock_ns()

    assert before <= now <= time.time_ns()


def read_latency(statistic: str, model_role: str = "champion") -> float:
    """Read the count or sum of the latency histogram for one role."""
    value = REGISTRY.get_sample_value(
        f"event_to_decision_seconds_{statistic}", {"model_role": model_role}
    )
    assert value is not None
    return value


@pytest.mark.unit
def test_observe_decision_latency_records_seconds_since_sending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(metrics, "read_wall_clock_ns", lambda: 3_500_000_000)
    count, total = read_latency("count"), read_latency("sum")
    other_count = read_latency("count", "challenger")

    observe_decision_latency(b"1000000000", "champion")

    assert read_latency("count") == count + 1
    assert read_latency("sum") == pytest.approx(total + 2.5)
    assert read_latency("count", "challenger") == other_count


@pytest.mark.unit
@pytest.mark.parametrize("sent_at", [None, b"", b"soon", b"-1", b"9" * 5_000])
def test_observe_decision_latency_invalid_header_records_nothing(sent_at: bytes | None) -> None:
    count = read_latency("count")

    observe_decision_latency(sent_at, "champion")

    assert read_latency("count") == count


def write_free_port(port_name: str, folder: Path) -> tuple[Path, int]:
    """Write a configuration with a port that nobody uses."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    path = folder / "monitoring.yaml"
    path.write_text(f"metrics: {{ {port_name}: {port} }}", encoding="utf-8")
    return path, port


def fetch_from_free_port(serve: Callable[[Path], None], port_name: str, folder: Path) -> str:
    """Serve metrics on a free port and return what is on the page."""
    path, port = write_free_port(port_name, folder)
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
    metrics.export_drift(0.25, 0.5, {"amt": 0.75}, NOW)

    body = fetch_from_free_port(metrics.serve_drift_metrics, "drift_port", tmp_path)

    values = [line for line in body.splitlines() if not line.startswith("#")]
    assert values == [
        "drift_share 0.25",
        "score_psi 0.5",
        'feature_drift{feature="amt"} 0.75',
        "drift_measured_at_seconds 1.5e+09",
    ]


@pytest.mark.unit
def test_export_drift_unknown_values_replace_older_ones() -> None:
    metrics.export_drift(0.25, 0.5, {"amt": 0.75}, NOW)

    metrics.export_drift(None, None, {}, NOW)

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
    metrics.export_live_performance(0.75, 0.5, 0.9, {"3": 0.25, "4": 1.0}, 1234.5, 10, 4, NOW)

    body = fetch_from_free_port(metrics.serve_label_metrics, "label_port", tmp_path)

    values = [line for line in body.splitlines() if not line.startswith("#")]
    assert values == [
        "live_pr_auc 0.75",
        "capture_rate 0.5",
        'capture_rate_by_version{model_version="3"} 0.25',
        'capture_rate_by_version{model_version="4"} 1.0',
        "capture_rate_baseline 0.9",
        "fraud_dollars_caught 1234.5",
        "labels_released 10.0",
        "fraud_in_window 4.0",
        "live_measured_at_seconds 1.5e+09",
    ]


@pytest.mark.unit
def test_export_live_performance_unknown_values_replace_older_ones() -> None:
    metrics.export_live_performance(0.75, 0.5, 0.9, {"3": 0.25}, 1234.5, 10, 4, NOW)

    metrics.export_live_performance(None, None, None, {}, 0, 0, 0, NOW)

    values = {
        name: metrics.LABEL_REGISTRY.get_sample_value(name)
        for name in (
            *("live_pr_auc", "capture_rate", "capture_rate_baseline"),
            *("fraud_dollars_caught", "labels_released"),
        )
    }
    assert values == pytest.approx(
        {
            "live_pr_auc": math.nan,
            "capture_rate": math.nan,
            "capture_rate_baseline": math.nan,
            "fraud_dollars_caught": 0,
            "labels_released": 0,
        },
        nan_ok=True,
    )
    by_version = metrics.LABEL_REGISTRY.get_sample_value(
        "capture_rate_by_version", {"model_version": "3"}
    )
    assert by_version is None


@pytest.mark.unit
def test_fetch_pipeline_gauges_returns_known_values_without_labels(tmp_path: Path) -> None:
    metrics.export_drift(0.25, None, {"amt": 0.75}, NOW)
    path, _ = write_free_port(metrics.DRIFT_PORT, tmp_path)
    metrics.serve_drift_metrics(path)

    gauges = metrics.fetch_pipeline_gauges(metrics.DRIFT_PORT, path)

    assert gauges == {"drift_share": 0.25, "drift_measured_at_seconds": NOW.timestamp()}


@pytest.mark.unit
def test_fetch_pipeline_gauges_without_server_raises(tmp_path: Path) -> None:
    path, _ = write_free_port(metrics.LABEL_PORT, tmp_path)

    with pytest.raises(OSError, match="refused"):
        metrics.fetch_pipeline_gauges(metrics.LABEL_PORT, path)


@pytest.mark.unit
def test_latency_buckets_run_from_5_ms_to_30_s() -> None:
    buckets = [
        float(sample.labels["le"])
        for metric in metrics.EVENT_TO_DECISION_SECONDS.collect()
        for sample in metric.samples
        if sample.name.endswith("_bucket") and sample.labels["model_role"] == "challenger"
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


@pytest.mark.unit
def test_serve_rollout_metrics_shows_every_reason_before_the_first_rollback(tmp_path: Path) -> None:
    metrics.ROLLBACKS.clear()
    for reason in metrics.ROLLBACK_REASONS:
        metrics.ROLLBACKS.labels(reason)

    body = fetch_from_free_port(
        lambda path: metrics.serve_rollout_metrics(metrics.ROLLOUT_PORT, path),
        metrics.ROLLOUT_PORT,
        tmp_path,
    )

    assert [line for line in body.splitlines() if line.startswith("rollbacks_total")] == [
        f'rollbacks_total{{reason="{reason}"}} 0.0' for reason in metrics.ROLLBACK_REASONS
    ]


@pytest.mark.unit
def test_pipeline_ports_are_the_ones_prometheus_scrapes() -> None:
    ports = yaml.safe_load(MONITORING_CONFIG_PATH.read_text(encoding="utf-8"))["metrics"]
    scraped = PROMETHEUS_CONFIG.read_text(encoding="utf-8")

    names = (metrics.DRIFT_PORT, metrics.LABEL_PORT, metrics.TRIGGER_PORT, metrics.ROLLOUT_PORT)
    assert all(f"host.docker.internal:{ports[name]}" in scraped for name in names)
    scrape_seconds = yaml.safe_load(scraped)["global"]["scrape_interval"].removesuffix("s")
    assert ports["last_scrape_seconds"] > int(scrape_seconds)


@pytest.mark.unit
def test_wait_for_last_scrape_sleeps_as_configured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "monitoring.yaml"
    path.write_text("metrics: { last_scrape_seconds: 7 }", encoding="utf-8")
    slept: list[float] = []
    monkeypatch.setattr(metrics.time, "sleep", slept.append)

    metrics.wait_for_last_scrape(path)

    assert slept == [7]


@pytest.mark.unit
def test_fetch_firing_alerts_leaves_out_pending_ones(monkeypatch: pytest.MonkeyPatch) -> None:
    alerts = [{"state": state, "labels": {"alertname": state}} for state in ("firing", "pending")]
    urls = []

    def urlopen(url: str, timeout: float) -> io.StringIO:  # noqa: ARG001 - as in urllib
        urls.append(url)
        return io.StringIO(json.dumps({"data": {"alerts": alerts}}))

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)

    assert metrics.fetch_firing_alerts("http://prometheus") == alerts[:1]
    assert urls == ["http://prometheus/api/v1/alerts"]
