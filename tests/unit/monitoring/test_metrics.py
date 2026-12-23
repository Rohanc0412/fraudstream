"""Tests for the metrics module."""

import socket
import time
import urllib.request
from pathlib import Path

import pytest
from prometheus_client import REGISTRY

from fraudstream.monitoring import metrics
from fraudstream.monitoring.metrics import observe_decision_latency, read_wall_clock_ns


@pytest.mark.unit
def test_read_wall_clock_ns_returns_current_time() -> None:
    before = time.time_ns()

    now = read_wall_clock_ns()

    assert before <= now <= time.time_ns()


def read_latency(statistic: str) -> float:
    """Read the count or sum of the latency histogram."""
    value = REGISTRY.get_sample_value(f"fraudstream_decision_latency_seconds_{statistic}")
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


@pytest.mark.unit
def test_serve_scorer_metrics_answers_on_configured_port(tmp_path: Path) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    path = tmp_path / "monitoring.yaml"
    path.write_text(f"metrics: {{ scorer_port: {port} }}", encoding="utf-8")

    metrics.serve_scorer_metrics(path)

    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as response:
        assert b"fraudstream_decisions_total" in response.read()
