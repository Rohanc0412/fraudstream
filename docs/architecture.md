# Architecture

Purpose: explain the components, how data moves between them, and what is built so far.

## Data flow

This is the target design. Only the client factories, settings and logging exist today.

```mermaid
flowchart LR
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
| Client factories | `src/fraudstream/clients/` | Built |
| Settings | `src/fraudstream/settings.py` | Built |
| JSON logging | `src/fraudstream/logging_config.py` | Built |
| Other packages under `src/fraudstream/` | One package per pipeline stage | Not built |

## Topics, tables and aliases

| Name | Kind | Use |
| --- | --- | --- |
| `transactions` | Kafka topic | Replayed card transactions, keyed by `card_id` |
| `decisions` | Kafka topic | Scored decisions |
| `champion`, `challenger` | MLflow aliases | Live model and rollout candidate |
