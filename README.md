# FraudStream

FraudStream scores card transactions for fraud as they arrive on a Kafka stream. It watches for
drift, retrains when the data changes, and releases a new model only after a promotion gate, a
shadow run and a canary, with automatic rollback.

**Status:** the local service stack, client factories, event-time clock, data ingestion, time-based
splits, the feature table, baseline training, the training pipeline with its promotion gate, the
Kafka topics, the transaction replayer, the scoring consumer with shadow mode, canary routing and
reason codes, metrics, drift detection, live metrics from delayed labels, the retrain trigger, the
step-by-step rollout with automatic rollback and the deployment to a local Kubernetes cluster exist.
The API scores single transactions and serves the data of the analyst console, a web page with the
live decisions and the review queue.

**Latency:** at a steady 100 events per second, a decision takes 18 ms (p50) and 43 ms (p99) from
sending the transaction to the stored decision. One scorer sustains 159 events per second, three
sustain 422. These are 10-minute runs on a laptop on 2026-12-24. The p99 of later
runs was between 30 ms and 8.79 s, depending on what else ran; see [Load test](docs/results.md#load-test).

![A flagged transaction in the analyst console](docs/images/console/case-paper.png)

## Quickstart

You need [uv](https://docs.astral.sh/uv/), Docker with Compose, Node.js 24.15 or newer, GNU Make
and Git. On Windows, install Git for Windows in its default folder; Make runs its recipes in Git
Bash.

```bash
uv sync                    # create .venv with the locked dependencies
uv run pre-commit install  # turn on the commit hooks
make verify                # run every check that needs no running services
cp .env.example .env       # then change the passwords, CARD_ID_SALT and the CONSOLE_ secrets
make up                    # start the local services and wait until they are healthy
make verify-stack          # run every check that needs the services
make data                  # download the Kaggle datasets
uv run python -m fraudstream.data.ingest  # build the Parquet file
make features              # build the feature table from card history
make train-baseline        # train the baseline model and log it to MLflow
make train                 # tune, train, register and gate a model
make topics                # create the Kafka topics
make migrate               # create the database tables
make scorer                # start the scoring consumer
make console-container     # start the HTTP API on port 8002 and the analyst console on port 8081
uv run python -m fraudstream.streaming.transaction_replayer --end 2020-07-02  # replay one day
make demo FAST=1           # show drift, retraining, rollout and rollback in 12 to 17 minutes
make load-test             # measure the scorer's throughput for 10 minutes
make load-test MODE=steady # measure the latency at 100 events per second
make kind-up               # or run everything in a local Kubernetes cluster (needs kind, kubectl)
make down                  # stop the services and keep their data
make help                  # list all commands
```

## Documentation

- [Architecture](docs/architecture.md): components and data flow
- [Decisions](docs/decisions.md): design choices and their trade-offs
- [Runbook](docs/runbook.md): commands, configuration and fixes for common failures
- [Demo guide](docs/demo-guide.md): the nine steps of the demo, with talking points
- [Code tour](docs/code-tour.md): where each concept lives in the code
