"""Read the results of a load test from Prometheus, with the queries of the Grafana dashboard.

The load test (scripts/run_load_test.py) calls it once the replay is over.
"""

import json
import math
import urllib.parse
import urllib.request
from pathlib import Path
from typing import NamedTuple

from fraudstream.exceptions import LoadTestError
from scripts.scorer_group import REPO_ROOT, TIMEOUT_SECONDS

DASHBOARD_PATH = REPO_ROOT / "observability" / "grafana" / "dashboards" / "fraudstream.json"


class Measurement(NamedTuple):
    """What Prometheus recorded during the replay.

    Attributes:
        events_per_second: Mean rate of decisions.
        p50_seconds: Median of the time from sending to decision.
        p99_seconds: 99th percentile of the same.
        peak_lag: Highest consumer lag at any scrape.
    """

    events_per_second: float
    p50_seconds: float
    p99_seconds: float
    peak_lag: float


def query_prometheus(url: str, expression: str, at: float) -> float:
    """Run a PromQL query that gives one number.

    Args:
        url: Base URL of Prometheus.
        expression: The query.
        at: Unix time for which it is evaluated.

    Returns:
        The number.

    Raises:
        LoadTestError: If there is no result, for example because nothing was scraped.
    """
    parameters = urllib.parse.urlencode({"query": expression, "time": at})
    with urllib.request.urlopen(  # noqa: S310 - address from our settings
        f"{url}/api/v1/query?{parameters}", timeout=TIMEOUT_SECONDS
    ) as response:
        results = json.load(response)["data"]["result"]
    value = float(results[0]["value"][1]) if len(results) == 1 else math.nan
    if math.isnan(value):
        raise LoadTestError(f"Prometheus has no single result for {expression}")
    return value


def read_dashboard_query(title: str, legend: str, path: Path = DASHBOARD_PATH) -> str:
    """Find a query of the Grafana dashboard, so that both show the same number.

    Args:
        title: Title of the panel.
        legend: Legend of the query in that panel.
        path: Dashboard file.

    Returns:
        The PromQL expression; it can contain ``$__rate_interval``.
    """
    panels = json.loads(path.read_text(encoding="utf-8"))["panels"]
    (expression,) = (
        target["expr"]
        for panel in panels
        for target in panel["targets"]
        if (panel["title"], target["legendFormat"]) == (title, legend)
    )
    return str(expression)


def measure(url: str, seconds: int, ended_at: float) -> Measurement:
    """Read the results of the replay from Prometheus.

    Args:
        url: Base URL of Prometheus.
        seconds: Length of the replay.
        ended_at: Unix time of its end.

    Returns:
        The results.
    """
    p50, p99 = (
        read_dashboard_query("Decision latency", legend).replace("$__rate_interval", f"{seconds}s")
        for legend in ("p50", "p99")
    )
    lag = read_dashboard_query("Consumer lag", "lag")
    # Counts the observations of the latency, one per decision. Unlike decisions_total, it has no
    # labels, so it starts at 0 with the scorer and no first value is lost.
    rate = f"sum(rate(event_to_decision_seconds_count[{seconds}s]))"
    return Measurement(
        events_per_second=query_prometheus(url, rate, ended_at),
        p50_seconds=query_prometheus(url, p50, ended_at),
        p99_seconds=query_prometheus(url, p99, ended_at),
        peak_lag=query_prometheus(url, f"max_over_time(({lag})[{seconds}s:5s])", ended_at),
    )
