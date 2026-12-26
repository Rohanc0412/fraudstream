"""Run Prometheus and Alertmanager containers with the real configuration, apart from the real ones.

They scrape, evaluate and notify every second, keep their data out of the real volumes, and send no
test alert to the real Alertmanager.
"""

import json
import math
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path

import pytest

from tests.fixtures.isolated_scorer import Scorer, run_docker, wait_until

CONFIG_FOLDER = Path("observability/prometheus")
DASHBOARD = Path("observability/grafana/dashboards/fraudstream.json")
# Their queries have results only while the drift or the label pipeline runs.
PIPELINE_PANELS = ("Drifted features", "Score drift", "Live capture rate")
REAL_ALERTMANAGER = "alertmanager:9093"
# Nothing listens there.
NO_ALERTMANAGER = "localhost:9"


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


def list_firing_alerts(prometheus_url: str) -> set[str]:
    """Names of the alerts that fire now."""
    alerts = json.loads(fetch(f"{prometheus_url}/api/v1/alerts"))["data"]["alerts"]
    return {alert["labels"]["alertname"] for alert in alerts if alert["state"] == "firing"}


def write_config(file_name: str, replacements: Mapping[str, str], folder: Path) -> Path:
    """Copy a real configuration file with some values replaced; each must be in it."""
    config = (CONFIG_FOLDER / file_name).read_text(encoding="utf-8")
    for old, new in replacements.items():
        assert old in config, f"{file_name} has no {old}"
        config = config.replace(old, new)
    path = folder / file_name
    path.write_text(config, encoding="utf-8")
    return path


@contextmanager
def _run_service(
    service: str, container: str, port: int, volume: str, arguments: list[str]
) -> Iterator[str]:
    command = ["compose", "run", "--detach", "--no-deps", "--name", container]
    command += ["--publish", f"127.0.0.1::{port}", "--volume", volume, service, *arguments]
    try:
        run_docker(*command)
        yield f"http://{run_docker('port', container, str(port))}"
    finally:
        run_docker("rm", "--force", "--volumes", container)


def _answers(check: Callable[[], bool]) -> Callable[[], bool]:
    def is_true() -> bool:
        try:
            return check()
        except OSError:  # Not listening yet.
            return False

    return is_true


@contextmanager
def start_prometheus(
    container: str, replacements: Mapping[str, str], folder: Path, jobs: tuple[str, ...]
) -> Iterator[str]:
    """Run Prometheus until the block ends.

    Args:
        container: Name of the container.
        replacements: New values for parts of prometheus.yml.
        folder: Empty folder for the changed configuration.
        jobs: Jobs whose targets must answer before the block starts.

    Yields:
        Its URL.
    """
    faster = {"15s": "1s", REAL_ALERTMANAGER: NO_ALERTMANAGER}
    path = write_config("prometheus.yml", faster | dict(replacements), folder)
    volume = f"{path.as_posix()}:/etc/prometheus/prometheus.yml:ro"
    # Away from the volume, which the real Prometheus has locked.
    arguments = ["--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/tmp/tsdb"]
    with _run_service("prometheus", container, 9090, volume, arguments) as url:
        wait_until(_answers(lambda: all(is_up(url, job) for job in jobs)), "first scrape")
        yield url


@contextmanager
def start_alertmanager(container: str, webhook_port: int, folder: Path) -> Iterator[str]:
    """Run Alertmanager until the block ends.

    Args:
        container: Name of the container.
        webhook_port: Port on the host that receives the alerts instead of the retrain trigger's.
        folder: Empty folder for the changed configuration.

    Yields:
        Its address for other containers.
    """
    replacements = {":8005/": f":{webhook_port}/", "group_wait: 10s": "group_wait: 1s"}
    path = write_config("alertmanager.yml", replacements, folder)
    volume = f"{path.as_posix()}:/etc/alertmanager/alertmanager.yml:ro"
    arguments = ["--config.file=/etc/alertmanager/alertmanager.yml", "--storage.path=/tmp/data"]
    # Alone, so it need not wait for others of a cluster.
    arguments += ["--cluster.listen-address="]
    with _run_service("alertmanager", container, 9093, volume, arguments) as url:
        wait_until(_answers(lambda: bool(fetch(f"{url}/-/ready"))), "ready Alertmanager")
        yield f"{container}:9093"


@pytest.fixture
def isolated_prometheus(scorer: Scorer, tmp_path: Path) -> Iterator[str]:
    """URL of a Prometheus that scrapes the isolated scorer instead of the real one."""
    target = {"names: [scorer]": f"names: [{scorer.container}]"}
    container = f"{scorer.prefix}prometheus"
    with start_prometheus(container, target, tmp_path, ("scorer", "redpanda")) as url:
        yield url
