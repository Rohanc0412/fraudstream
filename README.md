# FraudStream

FraudStream scores card transactions for fraud as they arrive on a Kafka stream. It watches for
drift, retrains when the data changes, and releases a new model only after a promotion gate, a
shadow run and a canary, with automatic rollback.

**Status:** the local service stack, client factories, event-time clock, data ingestion, time-based
splits, the feature table, baseline training, the training pipeline with its promotion gate, the Kafka
topics, the transaction replayer, the scoring consumer with shadow mode and canary routing, metrics
and the deployment to a local Kubernetes cluster exist. The API answers only a health check yet.

## Quickstart

You need [uv](https://docs.astral.sh/uv/), Docker with Compose, Node.js, GNU Make and Git. On
Windows, install Git for Windows in its default folder; Make runs its recipes in Git Bash.

```bash
uv sync                    # create .venv with the locked dependencies
uv run pre-commit install  # turn on the commit hooks
make verify                # run every check that needs no running services
cp .env.example .env       # then change the two passwords and CARD_ID_SALT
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
uv run python -m fraudstream.streaming.transaction_replayer --end 2020-07-02  # replay one day
make kind-up               # or run everything in a local Kubernetes cluster (needs kind, kubectl)
make down                  # stop the services and keep their data
make help                  # list all commands
```

## Documentation

- [Architecture](docs/architecture.md): components and data flow
- [Decisions](docs/decisions.md): design choices and their trade-offs
- [Runbook](docs/runbook.md): commands, configuration and fixes for common failures
- [Code tour](docs/code-tour.md): where each concept lives in the code
