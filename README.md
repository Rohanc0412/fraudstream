# FraudStream

FraudStream scores card payments for fraud while they happen, notices when fraudsters change their
tactics, and replaces its own model safely.

![Console with the live feed, the review queue and one flagged payment](docs/images/demo.gif)

*Pictures of the analyst console with sample data. A recording of the demo will replace them.*

| Headline | What it means | Measured in |
| --- | --- | --- |
| **0.982** PR-AUC | Quality on three unseen months; an untuned baseline without card history reaches 0.903 | [Training pipeline](docs/results.md#training-pipeline) |
| **43 ms** p99 latency | From sending a payment to its stored decision, at 100 events per second on a laptop | [Load test](docs/results.md#load-test) |
| **0.03 to 0.67** | Share of fraud caught after a new tactic, before and after the automatic retraining; it was 0.96 before the tactic | [Scripted demo](docs/results.md#scripted-demo) |

The data is simulated, so read the first number as a comparison and not as a promise. Later latency
runs were between 30 ms and 8.79 s, depending on what else the laptop did.

## What it does

- **Scores each payment once.** One Kafka consumer checks it, computes 15 features from the card's
  history, and approves, reviews or declines it.
- **Explains itself.** Analysts see three reasons for each flagged payment in a web console.
- **Notices change.** It watches the features and the scores each week, and the share of caught
  fraud as soon as labels arrive.
- **Retrains and tests.** A new model must beat the current one on the latest labelled days.
- **Releases in steps.** The new model scores in shadow, then decides 10%, 50% and 100% of the
  payments. A failed health check gives the traffic back without a person.

## Architecture

```mermaid
flowchart LR
    replayer[Replayer] -->|payments| kafka[(Kafka)]
    kafka --> scorer[Scoring consumer]
    scorer <-->|card history| redis[(Redis)]
    scorer -->|decisions| postgres[(Postgres)]
    replayer -->|labels, 30 days late| postgres
    postgres --> console[Analyst console]
    postgres --> monitoring[Drift and live metrics]
    monitoring -->|limit exceeded| training[Retraining]
    training --> gate{Promotion gate}
    gate -->|passed| rollout[Shadow and canary]
    rollout -->|share of traffic| scorer
```

The [architecture page](docs/architecture.md) follows one payment through the scorer and one model
through its release.

## Quickstart

You need [uv](https://docs.astral.sh/uv/), Docker with Compose, GNU Make and Git, and Node.js 24.15
or newer for the console and `make verify`. On Windows, install Git for Windows in its default
folder; Make runs its recipes in Git Bash. The demo needs Docker Desktop and was tested on Windows;
with Docker on Linux it stops at step 4 ([why](docs/demo-guide.md#if-something-goes-wrong)).

Set up once:

```bash
uv sync               # create .venv with the locked dependencies
cp .env.example .env  # then change the passwords, CARD_ID_SALT and the CONSOLE_ secrets
```

**The short way, about 12 minutes and no dataset to download.** It uses a small synthetic fixture:

```bash
make up && make demo FAST=1
```

**The full way, about 70 minutes.** It downloads the datasets, and Kaggle may ask for an API token:

```bash
make data && make up && make demo
```

Expected output of the full way, shortened:

```text
=== Step 1/9: Start with champion v1
    OK  the champion is version 1
=== Step 4/9: Wait for the alert
    OK  CaptureDrop fires, 34 simulated days after the shift
=== Step 5/9: Confirm the capture drop
    OK  capture_rate fell from 0.96 to 0.77, below the limit of 0.79, on 348 labelled frauds
=== Step 6/9: Retrain, shadow, 10% canary
    OK  retraining of 2020-09-04 finished; the gate says rejected (slice:misc_pos,cost)
    OK  retraining of 2020-10-04 finished; the gate says passed
=== Step 7/9: Promote and recover
    OK  version 3 is the champion for 100% of the transactions
=== Step 9/9: Roll back a bad model
    OK  version 4 was rolled back at 10%: decline_rate

The demo took 69.8 minutes. Its row in docs/results.md is updated.
```

`make demo-open` opens the web pages and `make down` stops the services. `make verify` runs every
check that needs no services, and `make help` lists all commands. The [runbook](docs/runbook.md) has
the rest, such as training on the full data, the console and Kubernetes.

## Results

`make results-table` writes this table from the [results page](docs/results.md), which has the date,
the machine and the conditions of each number.

| Measurement | Result | Measured in |
| --- | --- | --- |
| PR-AUC on 3 unseen months, baseline without card history | 0.903 | [Training pipeline](docs/results.md#training-pipeline) |
| The same, tuned model with card-history features | 0.982 | [Training pipeline](docs/results.md#training-pipeline) |
| Fraud caught when 1% of legitimate transactions are flagged | 0.994 | [Training pipeline](docs/results.md#training-pipeline) |
| Legitimate transactions declined at the chosen threshold | 0.13% | [Training pipeline](docs/results.md#training-pipeline) |
| Feature values that are equal in training and serving | 100% | [Feature parity](docs/results.md#feature-parity) |
| Median latency at 100 events per second | 18 ms | [Load test](docs/results.md#load-test) |
| p99 latency at 100 events per second | 43 ms | [Load test](docs/results.md#load-test) |
| Events per second, one scorer | 159 | [Load test](docs/results.md#load-test) |
| Events per second, three scorers | 422 | [Load test](docs/results.md#load-test) |
| Retrainings fired by 152 days of clean data | 0 false triggers (target 0) | [Clean data](docs/results.md#clean-data) |
| Fraud caught before a new fraud tactic, as a share | 0.96 | [Scripted demo](docs/results.md#scripted-demo) |
| Lowest share caught after the tactic starts | 0.03 | [Scripted demo](docs/results.md#scripted-demo) |
| Share caught by the automatically retrained model | 0.67 | [Scripted demo](docs/results.md#scripted-demo) |
| Failed health check to rollback of a bad model | 9 ms | [Rollback](docs/results.md#rollback) |

## Tech stack

| Layer | Tool | Why |
| --- | --- | --- |
| Stream | Redpanda, with the Kafka API | Keeps the payments of a card in order; one container instead of a cluster |
| Card history | Redis | Reads and writes a card's history in one step, in memory |
| Decisions and labels | PostgreSQL | A unique key makes repeated writes harmless |
| Model | LightGBM, tuned with Optuna | Strong on tables, and fast on one thread |
| Explanations | SHAP | Exact contributions for tree models |
| Model registry | MLflow | Aliases release a model without a deployment |
| Pipelines | Prefect | Plain Python functions, with a history of runs |
| Drift | Evidently | Tested comparisons of distributions |
| API | FastAPI and Pydantic | One definition for validation and documentation |
| Console | React and TypeScript, served by nginx | Static files behind one address, so the session cookie stays on it |
| Monitoring | Prometheus, Alertmanager, Grafana | Metrics, alerts and dashboards as files in Git |
| Deployment | Docker Compose, and Kubernetes on kind | The same images for a laptop and a cluster |
| Quality | pytest, mypy, ruff, Playwright, GitHub Actions | CI runs the same Make targets as a developer |

## Repository map

| Folder | Content |
| --- | --- |
| [src/fraudstream](src/fraudstream) | Python package: data, features, training, streaming, API, monitoring |
| [frontend](frontend) | Analyst console |
| [config](config) | Split dates, model settings, limits of the gate and the rollout |
| [migrations](migrations) | Tables of the database, as numbered SQL files |
| [deploy](deploy) | Dockerfiles and Kubernetes manifests |
| [observability](observability) | Prometheus rules and Grafana dashboards |
| [load_tests](load_tests) | HTTP load test |
| [scripts](scripts) | Demo, load test, document generators and checks |
| [tests](tests) | Unit, integration and parity tests with their fixtures |
| [docs](docs) | The pages below |

## Documentation

- [Overview](docs/index.md): which page answers which question
- [Architecture](docs/architecture.md): components, diagrams and data stores
- [Data and features](docs/data-and-features.md): datasets, time split, labels and all features
- [Results](docs/results.md): every measured number, with date and machine
- [Decisions](docs/decisions.md): design choices, alternatives and consequences
- [Code tour](docs/code-tour.md): the file and function behind each concept
- [API](docs/api.md): endpoints, bodies and errors
- [Demo guide](docs/demo-guide.md): the steps, with a 3-minute and a 10-minute version
- [Interview guide](docs/interview-guide.md): the pitch, deep dives and likely questions
- [Runbook](docs/runbook.md): commands, configuration and fixes

## Known limitations

- **A replay, not live traffic.** The stream is a historical dataset, sent in time order and faster
  than real time.
- **Simulated data.** Both datasets are generated, and the fraud follows rules that a model can
  learn. Real scores would be lower. The new fraud tactic is injected by this project.
- **A single node.** Kafka, Redis and Postgres run once each, on one machine, with no failover.
  There is no cloud deployment; the [AWS costs](docs/results.md#aws-cost-estimate) are an estimate
  from list prices.
- **One analyst account.** The console has no roles, no logout and no limit on login attempts.
