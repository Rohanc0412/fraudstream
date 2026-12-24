"""Integration test: Prometheus collects the scorer's metrics, and the dashboard's queries work.

The first tests read the services from `make up` and `make scorer`. The replay runs on a scorer and
a Prometheus container of its own, so that no test data reaches the real topics, tables or graphs.
"""

import json
import math
import urllib.parse
import urllib.request
from base64 import b64encode
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from dotenv import dotenv_values

from fraudstream.settings import Settings
from fraudstream.streaming.scoring_consumer import GROUP_ID
from fraudstream.streaming.topics import TRANSACTIONS
from tests.fixtures.isolated_scorer import Scorer, run_docker, send, wait_until

pytestmark = pytest.mark.integration

SCORER_METRICS_URL = "http://127.0.0.1:8000/metrics"
PROMETHEUS_CONFIG = Path("observability/prometheus/prometheus.yml")
DASHBOARD = Path("observability/grafana/dashboards/scoring.json")
METRIC_NAMES = (
    "event_to_decision_seconds",
    "fraud_score",
    "decisions_total",
    "scoring_errors_total",
    "dlq_total",
    "duplicates_skipped_total",
)


def fetch(url: str, headers: dict[str, str] | None = None) -> str:
    """Read a page of a local service."""
    request = urllib.request.Request(url, headers=headers or {})  # noqa: S310 - local addresses
    with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310
        return response.read().decode()


def is_up(prometheus_url: str, job: str) -> bool:
    """Tell whether every target of a job answered its last scrape."""
    targets = json.loads(fetch(f"{prometheus_url}/api/v1/targets"))["data"]["activeTargets"]
    states = [target["health"] for target in targets if target["labels"]["job"] == job]
    return bool(states) and set(states) == {"up"}


def query(prometheus_url: str, expression: str) -> list[float]:
    """Run a PromQL query and return its values, without those that are not a number."""
    parameters = urllib.parse.urlencode({"query": expression})
    answer = json.loads(fetch(f"{prometheus_url}/api/v1/query?{parameters}"))
    values = [float(series["value"][1]) for series in answer["data"]["result"]]
    return [value for value in values if not math.isnan(value)]


def read_dashboard_queries(scorer: Scorer) -> dict[tuple[str, str], str]:
    """The dashboard's queries by panel and legend, for the names of an isolated scorer."""
    dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    names = {
        "$__rate_interval": "30s",
        f'"{GROUP_ID}"': f'"{scorer.prefix}{GROUP_ID}"',
        f'"{TRANSACTIONS.name}"': f'"{scorer.topic(TRANSACTIONS).name}"',
    }
    queries = {}
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            expression = target["expr"]
            for name, isolated_name in names.items():
                expression = expression.replace(name, isolated_name)
            queries[panel["title"], target["legendFormat"]] = expression
    return queries


@pytest.fixture
def isolated_prometheus(scorer: Scorer, tmp_path: Path) -> Iterator[str]:
    """URL of a Prometheus with the real configuration, but this scorer as target."""
    config = PROMETHEUS_CONFIG.read_text(encoding="utf-8")
    for old, new in (("names: [scorer]", f"names: [{scorer.container}]"), ("15s", "1s")):
        assert config.count(old) == 1
        config = config.replace(old, new)
    path = tmp_path / "prometheus.yml"
    path.write_text(config, encoding="utf-8")
    container = f"{scorer.prefix}prometheus"
    command = ["compose", "run", "--detach", "--no-deps", "--name", container]
    command += ["--publish", "127.0.0.1::9090"]
    command += ["--volume", f"{path.as_posix()}:/etc/prometheus/prometheus.yml:ro", "prometheus"]
    # Away from the volume, which the real Prometheus has locked.
    command += ["--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/tmp/tsdb"]
    try:
        run_docker(*command)
        url = f"http://{run_docker('port', container, '9090')}"

        def is_scraping() -> bool:
            try:
                return is_up(url, "scorer") and is_up(url, "redpanda")
            except OSError:  # Not listening yet.
                return False

        wait_until(is_scraping, "first scrape")
        yield url
    finally:
        run_docker("rm", "--force", "--volumes", container)


def test_scorer_metrics_endpoint_lists_every_metric() -> None:
    body = fetch(SCORER_METRICS_URL)

    listed = {line.split()[2] for line in body.splitlines() if line.startswith("# TYPE")}
    assert listed >= set(METRIC_NAMES)


@pytest.mark.parametrize("job", ["scorer", "redpanda"])
def test_prometheus_target_is_up(job: str) -> None:
    url = Settings().prometheus_url

    wait_until(lambda: is_up(url, job), f"healthy target {job}")


def test_grafana_has_the_provisioned_dashboard() -> None:
    credentials = dotenv_values(".env")
    login = f"{credentials['GRAFANA_ADMIN_USER']}:{credentials['GRAFANA_ADMIN_PASSWORD']}"
    headers = {"Authorization": f"Basic {b64encode(login.encode()).decode()}"}
    expected: dict[str, Any] = json.loads(DASHBOARD.read_text(encoding="utf-8"))

    url = f"{Settings().grafana_url}/api/dashboards/uid/{expected['uid']}"
    found = json.loads(fetch(url, headers))

    assert found["meta"]["provisioned"]
    titles = [panel["title"] for panel in found["dashboard"]["panels"]]
    assert titles == [panel["title"] for panel in expected["panels"]]


def test_dashboard_queries_follow_a_replay(
    scorer: Scorer, isolated_prometheus: str, transactions: pd.DataFrame
) -> None:
    queries = read_dashboard_queries(scorer)
    lag = queries["Consumer lag", "lag"]

    send(scorer, transactions.head(3_000))

    def is_measured() -> bool:
        results = [query(isolated_prometheus, expression) for expression in queries.values()]
        return all(results) and query(isolated_prometheus, lag) > [0]

    wait_until(is_measured, "result for every dashboard query during the replay")
    assert scorer.count_decisions()[0] < 3_000, "the replay ended before the queries had results"
    scorer.wait_until_idle()
    wait_until(lambda: query(isolated_prometheus, lag) == [0], "lag of 0 after the replay")


def test_consumer_lag_counts_what_a_stopped_scorer_missed(
    scorer: Scorer, isolated_prometheus: str, transactions: pd.DataFrame
) -> None:
    lag = read_dashboard_queries(scorer)["Consumer lag", "lag"]
    send(scorer, transactions.head(100))
    scorer.wait_until_idle()

    run_docker("stop", scorer.container)
    send(scorer, transactions.iloc[100:350])

    wait_until(lambda: query(isolated_prometheus, lag) == [250], "lag of 250")
