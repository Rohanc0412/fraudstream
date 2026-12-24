"""Tests for the Prometheus queries of the load test. No service is contacted."""

import io
import json

import pytest

from fraudstream.exceptions import LoadTestError
from scripts import prometheus_queries
from scripts.prometheus_queries import measure, query_prometheus, read_dashboard_query

pytestmark = pytest.mark.unit


def answer_with(monkeypatch: pytest.MonkeyPatch, *values: str) -> list[str]:
    """Let Prometheus answer every query with these series; returns the requested URLs."""
    urls: list[str] = []
    results = [{"value": [0, value]} for value in values]

    def urlopen(url: str, timeout: float) -> io.StringIO:  # noqa: ARG001 - as in urllib
        urls.append(url)
        return io.StringIO(json.dumps({"data": {"result": results}}))

    monkeypatch.setattr(prometheus_queries.urllib.request, "urlopen", urlopen)
    return urls


def test_measure_queries_the_replay_window(monkeypatch: pytest.MonkeyPatch) -> None:
    urls = answer_with(monkeypatch, "12.5")

    result = measure("http://prometheus", 600, ended_at=1_000)

    assert result == (12.5, 12.5, 12.5, 12.5)
    assert all("600s" in url and url.endswith("time=1000") for url in urls)
    assert not any("rate_interval" in url for url in urls)


@pytest.mark.parametrize("values", [(), ("NaN",), ("1", "2")])
def test_query_prometheus_without_single_number_raises(
    monkeypatch: pytest.MonkeyPatch, values: tuple[str, ...]
) -> None:
    answer_with(monkeypatch, *values)

    with pytest.raises(LoadTestError, match="no single result for up"):
        query_prometheus("http://prometheus", "up", 0)


def test_read_dashboard_query_unknown_panel_raises() -> None:
    with pytest.raises(ValueError, match="not enough values"):
        read_dashboard_query("Renamed", "p99")
