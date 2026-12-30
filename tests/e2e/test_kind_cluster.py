"""End-to-end test: the deployment that `make kind-up` has made in the local kind cluster.

The replay goes through the real topics and tables of the cluster, see fixtures/kind_replay.py.
"""

import json
from collections.abc import Iterator
from typing import Any

import pandas as pd
import pytest

from scripts.kind_up import kubectl, wait_for_rollouts
from tests.fixtures.isolated_scorer import transactions, wait_until
from tests.fixtures.kind_replay import (
    clean_up_replay,
    match_run,
    query_postgres,
    replay_day,
    select_replayed,
)

__all__ = ["transactions"]

pytestmark = pytest.mark.e2e

DEPLOYMENTS = {"scorer", "api", "frontend", "mlflow", "prometheus", "grafana"}
STATEFUL_SETS = {"redpanda", "redis", "postgres"}


def list_items(kind: str) -> list[dict[str, Any]]:
    """Read every resource of a kind in the namespace."""
    return json.loads(kubectl("get", kind, "--output=json"))["items"]


@pytest.fixture
def replayed_day(transactions: pd.DataFrame) -> Iterator[pd.DataFrame]:
    """The transactions of DAY, after the replay Job has sent them."""
    with clean_up_replay(transactions):
        replay_day(transactions)
        yield select_replayed(transactions)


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
    count = f"SELECT count(*) FROM decisions WHERE {match_run(replayed_day)}"  # noqa: S608

    wait_until(lambda: int(query_postgres(count)) >= len(replayed_day), "decision for each")

    stored = query_postgres(count.replace("count(*)", "trans_num")).splitlines()
    assert sorted(stored) == sorted(replayed_day["trans_num"])
    assert len(stored) > 0
