"""Integration test: Prometheus collects the scorer's metrics, and the dashboard's queries work.

The first tests read the services from `make up` and `make scorer`. The replay runs on a scorer and
a Prometheus container of its own, so that no test data reaches the real topics, tables or graphs.
"""

import json
from base64 import b64encode
from typing import Any

import pandas as pd
import pytest
from dotenv import dotenv_values

from fraudstream.settings import Settings
from fraudstream.streaming.scoring_consumer import GROUP_ID
from fraudstream.streaming.topics import TRANSACTIONS
from tests.fixtures.isolated_prometheus import DASHBOARD, PIPELINE_PANELS, fetch, is_up, query
from tests.fixtures.isolated_scorer import Scorer, run_docker, send, wait_until

pytestmark = pytest.mark.integration

SCORER_METRICS_URL = "http://127.0.0.1:8000/metrics"
METRIC_NAMES = (
    "event_to_decision_seconds",
    "fraud_score",
    "decisions_total",
    "scoring_errors_total",
    "dlq_total",
    "duplicates_skipped_total",
    "canary_pct",
)


def read_dashboard_queries(scorer: Scorer) -> dict[tuple[str, str], str]:
    """The queries of the scorer's panels by panel and legend, for an isolated scorer."""
    dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    names = {
        "$__rate_interval": "30s",
        f'"{GROUP_ID}"': f'"{scorer.prefix}{GROUP_ID}"',
        f'"{TRANSACTIONS.name}"': f'"{scorer.topic(TRANSACTIONS).name}"',
    }
    queries = {}
    for panel in dashboard["panels"]:
        if panel["title"] in PIPELINE_PANELS:
            continue
        for target in panel["targets"]:
            expression = target["expr"]
            for name, isolated_name in names.items():
                expression = expression.replace(name, isolated_name)
            queries[panel["title"], target["legendFormat"]] = expression
    return queries


def test_scorer_metrics_endpoint_lists_every_metric() -> None:
    body = fetch(SCORER_METRICS_URL)

    listed = {line.split()[2] for line in body.splitlines() if line.startswith("# TYPE")}
    assert listed >= set(METRIC_NAMES)


@pytest.mark.parametrize("job", ["scorer", "redpanda"])
def test_prometheus_target_is_up(job: str) -> None:
    url = Settings().prometheus_url

    wait_until(lambda: is_up(url, job), f"healthy target {job}")


@pytest.fixture
def grafana_login() -> dict[str, str]:
    """Header that logs in to Grafana."""
    credentials = dotenv_values(".env")
    login = f"{credentials['GRAFANA_ADMIN_USER']}:{credentials['GRAFANA_ADMIN_PASSWORD']}"
    return {"Authorization": f"Basic {b64encode(login.encode()).decode()}"}


def test_grafana_search_finds_one_dashboard(grafana_login: dict[str, str]) -> None:
    url = f"{Settings().grafana_url}/api/search?type=dash-db&tag=fraudstream"

    found = json.loads(fetch(url, grafana_login))

    assert [dashboard["uid"] for dashboard in found] == ["fraudstream-scoring"]


def test_grafana_has_the_provisioned_dashboard(grafana_login: dict[str, str]) -> None:
    expected: dict[str, Any] = json.loads(DASHBOARD.read_text(encoding="utf-8"))

    url = f"{Settings().grafana_url}/api/dashboards/uid/{expected['uid']}"
    found = json.loads(fetch(url, grafana_login))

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
