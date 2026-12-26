"""Check that every service started by `make up` answers.

HTTP services, Redis and the Postgres connection string are tested from the host with the values
in settings.py, as the application uses them. rpk and psql run inside their containers, so the
host does not need them installed.
"""

import subprocess
import sys
import urllib.request
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path

import psycopg
from redis import RedisError

from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.settings import Settings

REPO_ROOT = Path(__file__).resolve().parents[2]
HTTP_TIMEOUT_SECONDS = 10
COMMAND_TIMEOUT_SECONDS = 30
DATABASES = ("mlflow", "fraud")

type Check = Callable[[], None]


def check_http(url: str) -> None:
    """Request a health endpoint.

    Args:
        url: Address that answers 200 when the service is ready.

    Raises:
        OSError: If the service cannot be reached or answers with an error status.
    """
    with urllib.request.urlopen(url, timeout=HTTP_TIMEOUT_SECONDS):  # noqa: S310 - our settings
        pass


def check_redis(settings: Settings) -> None:
    """Send PING to Redis.

    Args:
        settings: Connection settings.

    Raises:
        RedisError: If Redis does not answer.
    """
    with create_redis_client(settings) as client:
        client.ping()


def check_postgres_dsn(settings: Settings) -> None:
    """Log in from the host with the configured connection string.

    Args:
        settings: Connection settings.

    Raises:
        psycopg.Error: If the server rejects the login or cannot be reached.
    """
    with create_postgres_connection(settings) as connection:
        connection.execute("SELECT 1")


def check_in_container(service: str, command: list[str]) -> None:
    """Run a command inside a running service container.

    Args:
        service: Service name in docker-compose.yml.
        command: Command and arguments.

    Raises:
        subprocess.SubprocessError: If the command fails or takes too long.
    """
    subprocess.run(  # noqa: S603 - arguments are constants in this file
        ["docker", "compose", "exec", "-T", service, *command],  # noqa: S607
        cwd=REPO_ROOT,
        capture_output=True,
        check=True,
        encoding="utf-8",
        errors="replace",
        timeout=COMMAND_TIMEOUT_SECONDS,
    )


def build_checks(settings: Settings) -> dict[str, Check]:
    """List the checks for the whole stack.

    Args:
        settings: Connection settings.

    Returns:
        Checks by display name. A check raises if its service is not healthy.
    """
    checks: dict[str, Check] = {
        "MLflow /health": partial(check_http, f"{settings.mlflow_tracking_uri}/health"),
        "Prefect /api/health": partial(check_http, f"{settings.prefect_api_url}/health"),
        "Prometheus /-/ready": partial(check_http, f"{settings.prometheus_url}/-/ready"),
        "Grafana /api/health": partial(check_http, f"{settings.grafana_url}/api/health"),
        "Redis PING": partial(check_redis, settings),
        "Redpanda rpk cluster info": partial(
            check_in_container, "redpanda", ["rpk", "cluster", "info"]
        ),
        "Alertmanager /-/ready": partial(
            check_in_container,
            "alertmanager",
            ["wget", "-q", "-O", "/dev/null", "http://127.0.0.1:9093/-/ready"],
        ),
        "Postgres login from host": partial(check_postgres_dsn, settings),
    }
    for database in DATABASES:
        # The container's shell expands the user name, which only the container knows.
        query = f'psql --username="$POSTGRES_USER" --dbname={database} --command="SELECT 1"'
        checks[f"Postgres psql {database}"] = partial(
            check_in_container, "postgres", ["sh", "-c", query]
        )
    return checks


def find_failure(check: Check) -> str | None:
    """Run one check.

    Args:
        check: Function that raises when its service is not healthy.

    Returns:
        The reason for the failure, or None if the check passed.
    """
    try:
        check()
    except subprocess.CalledProcessError as error:
        return str(error.stderr).strip() or str(error)
    except (OSError, RedisError, psycopg.Error, subprocess.SubprocessError) as error:
        return str(error) or type(error).__name__
    return None


def main() -> int:
    """Run every check at the same time and print one line for each.

    Returns:
        0 if every service is healthy, 1 otherwise.
    """
    checks = build_checks(Settings())
    with ThreadPoolExecutor(max_workers=len(checks)) as executor:
        failures = dict(zip(checks, executor.map(find_failure, checks.values()), strict=True))
    for name, failure in failures.items():
        if failure is None:
            print(f"ok    {name}")
        else:
            print(f"FAIL  {name}: {failure}", file=sys.stderr)
    return 1 if any(failures.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
