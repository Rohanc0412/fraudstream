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
| `make docs-check` | Build the docs and check style and links |
| `make docs-serve` | Preview the docs with live reload |

`make docs-check` also needs [lychee](https://github.com/lycheeverse/lychee) on PATH. On Windows,
run `winget install lycheeverse.lychee`, then open a new terminal.

## Environment variables

Copy `.env.example` to `.env` and fill in your values. Every variable is required.

| Variable | Use |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka brokers, as comma-separated `host:port` |
| `REDIS_URL` | Redis URL with the database number |
| `POSTGRES_DSN` | Postgres connection string |
| `MLFLOW_TRACKING_URI` | MLflow tracking server and model registry |

## Ports

| Port | Use |
| --- | --- |
| 8000 | `make docs-serve` |

## Failures and fixes

| Symptom | Cause | Fix |
| --- | --- | --- |
| `ValidationError` for `Settings` | A required variable is missing | Add it to `.env` |
| Make cannot start Bash on Windows | Git is not in its default folder | `make SHELL=<path to bash.exe>` |
| `lychee: command not found` | lychee is not installed | See [Commands](#commands) |
| Hygiene check: outside the layout | The file has no place in the AGENTS.md tree | Move it |
