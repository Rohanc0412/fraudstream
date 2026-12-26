"""Tests for the stack health check. No service is contacted."""

import subprocess
from unittest.mock import patch

import pytest
from redis import ConnectionError as RedisConnectionError

from fraudstream.settings import Settings
from scripts.verify import stack_health


@pytest.mark.unit
def test_build_checks_covers_every_service(settings: Settings) -> None:
    assert set(stack_health.build_checks(settings)) == {
        "MLflow /health",
        "Prefect /api/health",
        "Prometheus /-/ready",
        "Grafana /api/health",
        "Alertmanager /-/ready",
        "Redis PING",
        "Redpanda rpk cluster info",
        "Postgres login from host",
        "Postgres psql mlflow",
        "Postgres psql fraud",
    }


@pytest.mark.unit
def test_build_checks_prefect_uses_api_url(settings: Settings) -> None:
    check = stack_health.build_checks(settings)["Prefect /api/health"]

    with patch.object(stack_health.urllib.request, "urlopen") as urlopen:
        check()

    assert urlopen.call_args.args == ("http://localhost:4200/api/health",)


@pytest.mark.unit
def test_find_failure_passing_check_returns_none() -> None:
    assert stack_health.find_failure(lambda: None) is None


@pytest.mark.unit
@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (OSError("connection refused"), "connection refused"),
        (RedisConnectionError("redis is down"), "redis is down"),
        (subprocess.CalledProcessError(1, "docker", stderr="no such database\n"), "no such"),
        (TimeoutError(), "TimeoutError"),
    ],
)
def test_find_failure_failing_check_returns_reason(error: Exception, expected: str) -> None:
    def failing_check() -> None:
        raise error

    assert expected in str(stack_health.find_failure(failing_check))


@pytest.mark.unit
@pytest.mark.parametrize(("is_healthy", "expected_exit_code"), [(True, 0), (False, 1)])
def test_main_returns_exit_code(
    settings: Settings, is_healthy: bool, expected_exit_code: int
) -> None:
    def second_check() -> None:
        if not is_healthy:
            raise OSError("connection refused")

    checks = {"first": lambda: None, "second": second_check}
    with (
        patch.object(stack_health, "Settings", return_value=settings),
        patch.object(stack_health, "build_checks", return_value=checks),
    ):
        assert stack_health.main() == expected_exit_code
