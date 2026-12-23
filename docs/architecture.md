# Architecture

Purpose: explain the components, how data moves between them, and what is built so far.

## Data flow

This is the target design. Ingestion, table validation, the time split, baseline training, the local
services, client factories, settings, logging and the event-time clock exist today. The features
from card history and the stores for card state exist too. The batch feature builder uses them to
write the feature table. The training pipeline reads that table, registers a model version and makes
it the champion if it passes the promotion gate. Baseline training logs a run to MLflow for
comparison and registers nothing.

```mermaid
flowchart LR
    csv[Sparkov CSV files] --> ingest[Ingestion]
    ingest -->|transactions.parquet, card_id only| split[Time split]
    ingest -->|transactions.parquet| builder[Batch feature builder]
    builder -->|feature table| training
    split -->|train, val, holdout| training
    split -->|replay| replayer
    replayer[Transaction replayer] -->|transactions, keyed by card_id| scorer[Scoring consumer]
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
| Client factories | `src/fraudstream/clients/` | Built |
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
| `transactions` | Kafka topic | Replayed card transactions, keyed by `card_id` |
| `decisions` | Kafka topic | Scored decisions |
| `fraud-scorer` | MLflow registered model | One version per training pipeline run |
| `champion`, `challenger` | MLflow aliases | Live model and rollout candidate |
