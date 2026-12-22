# Runbook

Purpose: list the commands, configuration and known failures, with their fixes.

## Commands

Run `make help` for the full list.

| Command | Use |
| --- | --- |
| `uv sync` | Install the locked dependencies |
| `uv run pre-commit install` | Turn on the pre-commit and commit-msg hooks |
| `make lint` | Run every static check |
| `make test` | Run the tests and enforce the 80% coverage floor |
| `make verify` | Run every check that needs no running services |
| `uv run python tests/fixtures/generate_sparkov_fixture.py` | Regenerate the test fixture |
| `make up` | Start the local services and wait until all are healthy |
| `make down` | Stop the local services and keep their data |
| `make verify-stack` | Run every check that needs running services |
| `docker compose logs <service>` | Read the logs of one service |
| `docker compose build mlflow` | Rebuild the MLflow image after `uv.lock` changes |
| `docker compose down --volumes` | Stop the services and delete all their data |
| `make docs-check` | Build the docs and check style and links |
| `make docs-serve` | Preview the docs with live reload |

`make docs-check` also needs [lychee](https://github.com/lycheeverse/lychee) on PATH. On Windows,
run `winget install lycheeverse.lychee`, then open a new terminal.

## Environment variables

Copy `.env.example` to `.env` and change both passwords before the first `make up`. Every variable
is required.

| Variable | Use |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka brokers, as comma-separated `host:port` |
| `REDIS_URL` | Redis URL with the database number |
| `POSTGRES_DSN` | Connection string for the `fraud` database |
| `MLFLOW_TRACKING_URI` | MLflow tracking server and model registry |
| `PREFECT_API_URL` | Prefect API, ending in `/api` |
| `PROMETHEUS_URL` | Prometheus server |
| `GRAFANA_URL` | Grafana server |
| `POSTGRES_USER`, `POSTGRES_PASSWORD` | Postgres superuser; Docker Compose only |
| `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` | Grafana login; Docker Compose only |

## Ports

The services listen on 127.0.0.1 only.

| Port | Use |
| --- | --- |
| 3000 | Grafana |
| 4200 | Prefect |
| 5000 | MLflow |
| 5432 | Postgres |
| 6379 | Redis |
| 8000 | `make docs-serve` |
| 9090 | Prometheus |
| 9092 | Redpanda (Kafka API) |

## Failures and fixes

| Symptom | Cause | Fix |
| --- | --- | --- |
| `ValidationError` for `Settings` | A required variable is missing | Add it to `.env` |
| `required variable ... is missing a value` | There is no `.env` | Copy `.env.example` to `.env` |
| `port is already allocated` | Another program uses the port | Stop it, then run `make up` |
| `password authentication failed` | The password changed after the first start | See below |
| `database "mlflow" does not exist` | The first Postgres start was interrupted | See below |
| Each connection takes 2 s on Windows | `localhost` tries IPv6 first | Use `127.0.0.1` in `.env` |
| MLflow answers `Invalid Host header` | New host name | Add it to `MLFLOW_SERVER_ALLOWED_HOSTS` |
| `UnicodeEncodeError` from MLflow on Windows | Redirected output is not UTF-8 | Set `PYTHONUTF8=1` |
| Make cannot start Bash on Windows | Git is not in its default folder | `make SHELL=<path to bash.exe>` |
| `lychee: command not found` | lychee is not installed | See [Commands](#commands) |
| `ClockNotStartedError` | Event time was read before the first event | Call `advance` first |
| Fixture test fails | The CSV and its generator differ | Regenerate the fixture |
| Hygiene check: outside the layout | The file has no place in the AGENTS.md tree | Move it |

Postgres reads its user, password and init script only when its volume is empty. To apply a change,
run `docker compose down --volumes` and then `make up`. This deletes the data of every service.
