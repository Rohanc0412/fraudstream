# Architecture

Purpose: explain the components, how data moves between them, and what is built so far.

## Data flow

This is the target design. Ingestion, table validation, the time split, baseline training, the local
services, client factories, settings, logging and the event-time clock exist today. The features
from card history and the stores for card state exist too. The batch feature builder uses them to
write the feature table, which no training stage reads yet. Baseline training validates and splits
the ingested table, then logs a run to MLflow. It registers no model yet. The evaluation and threshold
functions exist, but no pipeline calls them yet.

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

## Components

| Component | Code | Status |
| --- | --- | --- |
| Ingestion | `src/fraudstream/data/ingest.py` | Built |
| Table validation | `src/fraudstream/data/schemas.py` | Built |
| Time split | `src/fraudstream/data/time_split.py` | Built |
| Feature logic | `src/fraudstream/features/feature_engineering.py` | Built; models use only the raw features |
| Card state stores | `src/fraudstream/features/state_store.py` | Built; only the batch builder uses one |
| Batch feature builder | `src/fraudstream/features/batch_feature_builder.py` | Built; no model reads its table yet |
| Baseline training | `src/fraudstream/training/train_baseline.py` | Built |
| Evaluation | `src/fraudstream/training/evaluation.py` | Built; the baseline uses only `pr_auc` |
| Threshold choice | `src/fraudstream/training/thresholds.py` | Built; no pipeline calls it yet |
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
| `champion`, `challenger` | MLflow aliases | Live model and rollout candidate |
