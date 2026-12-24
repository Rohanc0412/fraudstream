"""End-to-end test: the deployment that `make kind-up` has made in the local kind cluster.

The replay goes through the real topics and tables of the cluster. Its cards and transaction numbers
are new in each run, and its rows are deleted afterwards.
"""

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from scripts.kind_up import FIXTURE_REPLAY, kubectl, run_jobs, wait_for_rollouts
from tests.fixtures.isolated_scorer import transactions, wait_until

__all__ = ["transactions"]

pytestmark = pytest.mark.e2e

# The arguments of the Job fraudstream-fixture-replay name the same day.
DAY = "2019-02-20"
# The replayer needs rows in every split of the profile. The day after DAY shows that --end works.
OTHER_DAYS = ("2019-01-01", "2019-01-31", "2019-02-10", "2019-02-21")
FIXTURE_CONFIG_MAP = "fraudstream-fixture-replay"
DEPLOYMENTS = {"scorer", "api", "mlflow", "prometheus", "grafana"}
STATEFUL_SETS = {"redpanda", "redis", "postgres"}


def list_items(kind: str) -> list[dict[str, Any]]:
    """Read every resource of a kind in the namespace."""
    return json.loads(kubectl("get", kind, "--output=json"))["items"]


def query_postgres(statement: str) -> str:
    """Run SQL in the Postgres pod and return the plain result."""
    psql = 'psql --username="$POSTGRES_USER" --dbname=fraud --no-align --tuples-only --quiet'
    return kubectl(
        "exec", "--stdin", "fraudstream-postgres-0", "--", "sh", "-c", psql, stdin=statement
    ).strip()


@pytest.fixture
def replayed_day(transactions: pd.DataFrame, tmp_path: Path) -> Iterator[pd.DataFrame]:
    """The transactions of DAY, after the replay Job has sent them."""
    days = transactions["ts"].dt.strftime("%Y-%m-%d")
    path = tmp_path / "transactions.parquet"
    transactions[days.isin([DAY, *OTHER_DAYS])].to_parquet(path, index=False)
    kubectl("delete", "configmap", FIXTURE_CONFIG_MAP, "--ignore-not-found")
    kubectl("create", "configmap", FIXTURE_CONFIG_MAP, f"--from-file={path}")
    # Every number starts with the token of this run.
    is_from_this_run = f"trans_num LIKE '{transactions['trans_num'].iloc[0].split('-')[0]}-%'"
    try:
        run_jobs(FIXTURE_REPLAY)
        yield transactions[days == DAY]
    finally:
        kubectl("delete", "job,configmap", FIXTURE_CONFIG_MAP, "--ignore-not-found")
        for table in ("decisions", "labels"):
            query_postgres(f"DELETE FROM {table} WHERE {is_from_this_run}")  # noqa: S608


def test_every_workload_is_rolled_out() -> None:
    found = {
        kind: {item["metadata"]["name"].removeprefix("fraudstream-") for item in list_items(kind)}
        for kind in ("deployments", "statefulsets")
    }

    assert found == {"deployments": DEPLOYMENTS, "statefulsets": STATEFUL_SETS}
    wait_for_rollouts()


def test_every_pod_is_running_or_a_finished_job() -> None:
    def find_problems() -> dict[str, str]:
        return {
            pod["metadata"]["name"]: pod["status"]["phase"]
            for pod in list_items("pods")
            if not is_healthy(pod)
        }

    def is_healthy(pod: dict[str, Any]) -> bool:
        if pod["metadata"]["ownerReferences"][0]["kind"] == "Job":
            return pod["status"]["phase"] == "Succeeded"
        statuses = pod["status"].get("containerStatuses", [])
        return pod["status"]["phase"] == "Running" and all(status["ready"] for status in statuses)

    # The autoscaler can be adding or removing a scorer.
    wait_until(lambda: not find_problems(), "cluster with only healthy pods")


def test_autoscaler_limits_scorer_to_the_partitions_of_its_topic() -> None:
    (autoscaler,) = list_items("horizontalpodautoscalers")

    spec = autoscaler["spec"]
    assert spec["scaleTargetRef"]["name"] == "fraudstream-scorer"
    assert (spec["minReplicas"], spec["maxReplicas"]) == (1, 6)
    (metric,) = spec["metrics"]
    assert metric["resource"] == {
        "name": "cpu",
        "target": {"type": "Utilization", "averageUtilization": 70},
    }


def test_autoscaler_receives_cpu_usage() -> None:
    def has_cpu_usage() -> bool:
        (autoscaler,) = list_items("horizontalpodautoscalers")
        metrics = autoscaler["status"].get("currentMetrics") or []
        # Before the first measurement, the list has an entry without a resource.
        return any(
            "averageUtilization" in m["resource"]["current"] for m in metrics if "resource" in m
        )

    wait_until(has_cpu_usage, "CPU usage from metrics-server")


@pytest.mark.parametrize("job", ["scorer", "redpanda"])
def test_prometheus_target_is_up(job: str) -> None:
    url = f"http://127.0.0.1:9090/api/v1/query?query=up{{job=%22{job}%22}}"

    def is_up() -> bool:
        answer = kubectl("exec", "deployment/fraudstream-prometheus", "--", "wget", "-qO-", url)
        results = json.loads(answer)["data"]["result"]
        return bool(results) and all(result["value"][1] == "1" for result in results)

    wait_until(is_up, f"healthy target {job}")


def test_replayed_day_gives_one_decision_per_transaction(replayed_day: pd.DataFrame) -> None:
    token = replayed_day["trans_num"].iloc[0].split("-")[0]
    count = f"SELECT count(*) FROM decisions WHERE trans_num LIKE '{token}-%'"  # noqa: S608

    wait_until(lambda: int(query_postgres(count)) >= len(replayed_day), "decision for each")

    stored = query_postgres(count.replace("count(*)", "trans_num")).splitlines()
    assert sorted(stored) == sorted(replayed_day["trans_num"])
    assert len(stored) > 0
