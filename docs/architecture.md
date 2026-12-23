# Architecture

Purpose: explain the components, how data moves between them, and what is built so far.

## Data flow

This is the target design. Ingestion, table validation, the time split, baseline training, the local
services, client factories, settings, logging and the event-time clock exist today. The features
from card history and the stores for card state exist too. The batch feature builder uses them to
write the feature table. The transaction replayer sends the `replay` split to Kafka and stores its
labels in Postgres; nothing reads either of them yet. The training pipeline reads that table,
registers a model version and makes it the champion if it passes the promotion gate. Baseline
training logs a run to MLflow for comparison and registers nothing.

```mermaid
flowchart LR
    csv[Sparkov CSV files] --> ingest[Ingestion]
    ingest -->|transactions.parquet, card_id only| split[Time split]
    ingest -->|transactions.parquet| builder[Batch feature builder]
    builder -->|feature table| training
    split -->|train, val, holdout| training
    split -->|replay| replayer
    replayer[Transaction replayer] -->|transactions, keyed by card_id| scorer[Scoring consumer]
    replayer -->|labels| postgres
    scorer <-->|card state, canary_pct| redis[(Redis)]
    registry[MLflow registry] -->|champion, challenger| scorer
    scorer -->|decision rows| postgres[(Postgres)]
    scorer -->|decisions topic| console[Console API]
    postgres --> drift[Drift detection]
    drift -->|retrain| training[Training pipeline]
    training -->|promotion gate| registry
```

## Training pipeline

`make train` runs one Prefect flow. Every step is a Prefect task, and one MLflow run holds the results.

```mermaid
flowchart LR
    validate --> build_features --> tune --> train_final --> evaluate --> choose_thresholds --> register
    register --> gate_and_promote
```

| Step | Reads | Result |
| --- | --- | --- |
| `validate` | `transactions.parquet` | Stops on invalid rows or an empty split |
| `build_features` | `transactions.parquet` | Feature table, reused if the data is unchanged |
| `tune` | `train`, `val` | Best parameters; one child run per trial |
| `train_final` | `train` | The model |
| `evaluate` | `holdout` | PR-AUC, recall at 1% FPR and `slices.json` |
| `choose_thresholds` | `val` | Decline and review thresholds |
| `register` | | New version of `fraud-scorer` with its tags |
| `gate_and_promote` | `holdout` | Moves `champion` to the new version if it passes the gate |

The version tags are `decline_threshold`, `review_threshold`, `pr_auc`, `recall_at_1pct_fpr` and
`false_decline_rate`. The last three are measured on `holdout`. `slices.json` is an artifact of the
MLflow run that the version's `run_id` names.

The gate scores the champion and the new version on the same `holdout` rows. The limits are in
`config/model.yaml`. The version is rejected for each of these reasons:

| Reason | Meaning |
| --- | --- |
| `pr_auc` | PR-AUC is not at least 0.005 above the champion's |
| `slice:<name>` | PR-AUC of a category or part of the day fell by more than 0.03 |
| `fdr` | More legitimate transactions are declined, each model at its own threshold |

The MLflow run gets the tags `gate_result` (`passed`, `rejected` or `bootstrap`), `gate_reasons` and
`gate_champion_version`. Without a champion, the first registered version becomes champion. If that
is the new version itself, the result is `bootstrap` and nothing is compared.

## Components

| Component | Code | Status |
| --- | --- | --- |
| Ingestion | `src/fraudstream/data/ingest.py` | Built |
| Table validation | `src/fraudstream/data/schemas.py` | Built |
| Time split | `src/fraudstream/data/time_split.py` | Built |
| Feature logic | `src/fraudstream/features/feature_engineering.py` | Built |
| Card state stores | `src/fraudstream/features/state_store.py` | Built; only the batch builder uses one |
| Batch feature builder | `src/fraudstream/features/batch_feature_builder.py` | Built |
| Baseline training | `src/fraudstream/training/train_baseline.py` | Built |
| Hyperparameter search | `src/fraudstream/training/hyperparameter_tuning.py` | Built |
| Training pipeline | `src/fraudstream/pipelines/training_pipeline.py` | Built |
| Evaluation | `src/fraudstream/training/evaluation.py` | Built; the baseline uses only `pr_auc` |
| Threshold choice | `src/fraudstream/training/thresholds.py` | Built |
| Promotion gate | `src/fraudstream/training/promotion_gate.py` | Built |
| Model aliases | `src/fraudstream/registry/model_aliases.py` | Built; no stage sets `challenger` yet |
| Model loading | `src/fraudstream/registry/model_loader.py` | Built; only the gate uses it |
| Event models | `src/fraudstream/data/event_models.py` | Built; `TransactionEvent` only |
| Topics | `src/fraudstream/streaming/topics.py` | Built |
| Transaction replayer | `src/fraudstream/streaming/transaction_replayer.py` | Built |
| Metrics | `src/fraudstream/monitoring/metrics.py` | Only the wall-clock read for latency |
| Client factories | `src/fraudstream/clients/` | Built |
| Database migrations | `migrations/`, applied by `src/fraudstream/clients/postgres.py` | Built |
| Local services | `docker-compose.yml` | Built |
| Event-time clock | `src/fraudstream/sim_clock.py` | Built |
| Settings | `src/fraudstream/settings.py` | Built |
| JSON logging | `src/fraudstream/logging_config.py` | Built |
| Other stages under `src/fraudstream/` | One package per pipeline stage | Not built |

## Local services

`make up` starts these containers. They reach each other by service name; programs on the host use
the published ports, which are open on 127.0.0.1 only.

| Service | Role | Address for containers | Data volume |
| --- | --- | --- | --- |
| Redpanda | Kafka-compatible broker, one node | `redpanda:29092` | `redpanda-data` |
| Redis | Card state and `canary_pct` | `redis:6379` | `redis-data` |
| Postgres | Databases `fraud` and `mlflow` | `postgres:5432` | `postgres-data` |
| MLflow | Tracking server, model registry and artifact proxy | `mlflow:5000` | `mlflow-artifacts` |
| Prefect | Pipeline scheduling and run history | `prefect:4200` | `prefect-data` |
| Prometheus | Scrapes itself and Redpanda | `prometheus:9090` | `prometheus-data` |
| Grafana | Dashboards, with Prometheus as the data source | `grafana:3000` | `grafana-data` |

## Redis keys

| Key | Value | Expiry |
| --- | --- | --- |
| `card:{card_id}` | `CardState` of the card as JSON | 8 days after its last update |

## Topics, tables and aliases

| Name | Kind | Use |
| --- | --- | --- |
| `transactions` | Kafka topic, 6 partitions | Replayed card transactions, keyed by `card_id` |
| `decisions` | Kafka topic, 6 partitions | Scored decisions; nothing writes them yet |
| `transactions.dlq` | Kafka topic, 1 partition | Messages that fail validation; nothing writes them yet |
| `labels` | Postgres table | Fraud label of each replayed transaction |
| `schema_migrations` | Postgres table | Names of the migrations that have run |
| `fraud-scorer` | MLflow registered model | One version per training pipeline run |
| `champion`, `challenger` | MLflow aliases | Live model and rollout candidate |

## Transaction messages

A message on `transactions` is a `TransactionEvent` as JSON. It has every column that ingestion
writes, except `is_fraud`. `ts` is the event time in UTC. A message with an unknown field, such as
`is_fraud`, or a `card_id` that is not a 64-character hash is invalid.

| Part | Value |
| --- | --- |
| Key | `card_id`, so all events of a card are in one partition, in `ts` order |
| Value | `TransactionEvent` as JSON |
| Header `sent_at` | Wall-clock time of sending in nanoseconds, as text; for latency only |

## Labels table

| Column | Meaning |
| --- | --- |
| `trans_num` | Primary key |
| `is_fraud` | True for fraud |
| `ts` | Event time of the transaction |
| `available_at` | `ts` plus `labels.delay_days` from `config/monitoring.yaml` |
| `source` | `chargeback` |

The replayer writes the labels before it sends the transactions. A reader must therefore compare
`available_at` with the event-time clock and skip labels that are not available yet.
