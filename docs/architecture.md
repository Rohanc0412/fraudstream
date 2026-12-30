# Architecture

Purpose: explain the components and how data moves between them.

## Overview

FraudStream has three loops. The **scoring loop** decides each transaction in milliseconds. The
**monitoring loop** measures drift every simulated week and caught fraud every simulated day. The
**release loop** retrains when a measurement is beyond its limit, and gives the new model traffic step
by step.

```mermaid
flowchart LR
    replayer[Transaction replayer] -->|transactions| kafka[(Kafka)]
    kafka --> scorer[Scoring consumer]
    scorer <-->|card state| redis[(Redis)]
    scorer -->|decisions| postgres[(Postgres)]
    replayer -->|labels, 30 days late| postgres
    postgres --> monitoring[Drift and label pipelines]
    monitoring --> trigger[Retrain trigger]
    trigger --> training[Training pipeline]
    training --> gate{Promotion gate}
    gate -->|passed| rollout[Rollout pipeline]
    rollout -->|canary share| redis
    rollout -->|champion alias| registry[(MLflow registry)]
    registry -->|models| scorer
    postgres --> console[Analyst console]
    monitoring --> grafana[Prometheus and Grafana]
```

Where to read on:

| Question | Section |
| --- | --- |
| What happens to one transaction? | [Scoring consumer](#scoring-consumer) |
| When does the system retrain? | [Retrain trigger](#retrain-trigger) |
| When may a new model replace the old one? | [Training pipeline](#training-pipeline) with its promotion gate |
| How does it get traffic, and how is it stopped? | [Rollout pipeline](#rollout-pipeline) |
| Where is what stored? | [Data stores](#data-stores) |
| Which file does what? | [Components](#components) |

## Data stores

Each kind of data has one writer. A reader never changes it.

| Store | What it holds | Who writes | Who reads |
| --- | --- | --- | --- |
| Kafka `transactions` | The stream, keyed by `card_id` | Transaction replayer | Scoring consumer |
| Kafka `decisions` | One message per decision | Scoring consumer | Console API, for the live feed |
| Kafka `transactions.dlq` | Invalid messages with the reason | Scoring consumer | People, with `rpk` |
| Redis `card:*`, `processed:*` | Card states and transactions that are done | Scoring consumer | Scoring consumer, `POST /score` |
| Redis `rollout:*` | Canary share and shadow switch | Rollout pipeline | Scoring consumer, API |
| Postgres `decisions` | Every decision with features, score and reasons | Scoring consumer | Drift, label and rollout pipelines, retraining, console API |
| Postgres `shadow_scores` | What the challenger would have decided | Scoring consumer | Rollout pipeline |
| Postgres `labels` | Chargebacks; verdicts of analysts | Transaction replayer; console API | Label pipeline and retraining, chargebacks only; console API |
| Postgres `retrain_triggers` | When and why a retraining started | Retrain trigger | Retrain trigger, for its cooldown |
| Postgres `rollout_events` | History of each rollout | Rollout pipeline | People |
| MLflow | Runs, model versions, their thresholds, the aliases | Training and rollout pipelines | Scoring consumer, API, drift and label pipelines, retrain trigger |
| Parquet in `data/processed` | Ingested transactions and the feature table | Ingestion, batch feature builder | Training pipeline, replayer |
| Prometheus | Metrics of the last 15 days | Scrapes every component | Grafana, alert rules, rollout health check, console API |

The scripted demo and the load tests also read these stores, and delete what they have written.

## Data flow

The same system with every component and connection. Ingestion turns the source files into one table
without card numbers, which is split by time. The training pipeline learns from the first three splits.
The replayer sends the last one to Kafka as the live stream and stores its labels in Postgres; on
request, it adds drift from a chosen day on. Alerts only inform; the retrain trigger alone starts a
training. Baseline training, which is not shown, logs a run to MLflow for comparison and registers
nothing.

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
    scorer <-->|card state, rollout controls| redis[(Redis)]
    registry[MLflow registry] -->|champion, challenger| scorer
    redis -->|card state, rollout controls| api[API: POST /score]
    registry -->|champion, challenger| api
    scorer -->|decision rows, shadow scores| postgres[(Postgres)]
    scorer -->|decisions topic| console[Console API]
    postgres <-->|review queue, analyst labels| console
    redis -->|rollout controls| console
    registry -->|aliases| console
    prometheus -->|firing alerts| console
    console <-->|/api, session cookie| browser[Analyst console in the browser]
    scorer -->|invalid messages| dlq[transactions.dlq]
    postgres -->|decisions of a week| drift[Drift pipeline]
    registry -->|reference of the champion| drift
    postgres -->|decisions, released labels| labels[Label pipeline]
    drift -->|drift_share, score_psi| trigger[Retrain trigger]
    labels -->|capture_rate| trigger
    registry -->|baseline capture rate| trigger
    trigger -->|trigger row| postgres
    trigger -->|retrain| training[Training pipeline]
    trigger -->|after a gate pass| rollout[Rollout pipeline]
    rollout -->|canary_pct, shadow| redis
    rollout -->|promotes challenger| registry
    rollout -->|rollout events| postgres
    postgres -->|decisions, shadow scores| rollout
    prometheus -->|latency, errors| rollout
    rollout -->|number of rollbacks| prometheus
    postgres -->|recent labelled decisions| training
    drift -->|gauges| prometheus[Prometheus]
    labels -->|gauges| prometheus
    scorer -->|metrics| prometheus
    prometheus -->|alerts| alertmanager[Alertmanager]
    alertmanager -->|webhook, log only| trigger
    prometheus --> grafana[Grafana]
    training -->|promotion gate| registry
```

## Training pipeline

`make train` runs one Prefect flow. Every step is a Prefect task, and one MLflow run holds the results.

```mermaid
flowchart LR
    validate --> build_features --> tune --> train_final --> evaluate --> save_drift_reference --> choose_thresholds --> register
    register --> gate_and_promote
```

| Step | Reads | Result |
| --- | --- | --- |
| `validate` | `transactions.parquet` | Stops on invalid rows or an empty split |
| `build_features` | `transactions.parquet` | Feature table, reused if the data is unchanged |
| `tune` | `train`, `val` | Best parameters; one child run per trial |
| `train_final` | `train` | The model |
| `evaluate` | `holdout` | PR-AUC, recall at 1% FPR and `slices.json` |
| `save_drift_reference` | `train`, `holdout` scores | Artifact folder `drift_reference` for the [drift pipeline](#drift-pipeline) |
| `choose_thresholds` | `val` | Decline and review thresholds |
| `register` | | New version of `fraud-scorer` with its tags |
| `gate_and_promote` | `holdout` | If the new version passes the gate, moves `champion` to it, or `challenger` in a retraining |

The version tags are `decline_threshold`, `review_threshold`, `pr_auc`, `recall_at_1pct_fpr`,
`false_decline_rate` and `capture_rate`. The last four are measured on `holdout`. `slices.json`
is an artifact of the MLflow run that the version's `run_id` names.

When the [retrain trigger](#retrain-trigger) starts the flow, one more step, `split_recent_rows`,
replaces the fixed splits. It takes the 12 months that end 30 days before the trigger, because later
labels are not known yet. Of these, the last 14 days are `holdout` and the 14 days before them `val`.
Rows from the first decision on come from the tables `decisions` and `labels`, so the model learns
from what was really on the stream. Older rows come from the feature table. The lengths are under
`retraining` in `config/model.yaml`. A version that passes the gate becomes `challenger`, and the
[rollout pipeline](#rollout-pipeline) decides whether it becomes champion.

The gate scores the champion and the new version on the same `holdout` rows. In a retraining, these
are the latest 14 days with released labels, as they were on the stream. `make train` has no event
time to count back from and uses the `holdout` of its split profile. Each model declines at its own
threshold. The limits are in `config/model.yaml`. The version is rejected for each of these reasons:

| Reason | Meaning |
| --- | --- |
| `pr_auc` | PR-AUC is not at least 0.005 above the champion's |
| `slice:<name>` | PR-AUC of a category or part of the day fell by more than 0.03 |
| `cost` | Missed fraud dollars plus 15 dollars per false decline are not below the champion's |
| `fdr_increase` | The share of declined legitimate transactions is more than 1 percentage point above the champion's |

The MLflow run gets the tags `gate_result` (`passed`, `rejected` or `bootstrap`), `gate_reasons` and
`gate_champion_version`. Without a champion, the first registered version becomes champion. If that
is the new version itself, the result is `bootstrap` and nothing is compared.

## Scoring consumer

One process handles one event at a time, in this order:

```mermaid
sequenceDiagram
    participant K as Kafka
    participant S as Scoring consumer
    participant R as Redis
    participant P as Postgres
    K->>S: next message of transactions
    S->>S: validate
    alt invalid
        S->>K: message and reason to transactions.dlq
    else valid
        S->>R: dedupe: is trans_num processed?
        alt already processed
            S->>S: skip
        else new
            S->>R: read card state
            S->>S: compute features from earlier events only
            S->>S: route: challenger or champion
            S->>S: score, decide, explain unless approved
            S->>P: write decision, ON CONFLICT DO NOTHING
            S->>K: decision to decisions
            opt shadow mode is on
                S->>P: write shadow score of the challenger
            end
            S->>R: update card state and mark as processed, in one step
            S->>S: advance event-time clock
        end
    end
    S->>K: commit offset
```

The offset is committed last, so a crash at any point leads to a retry of the same event. Every step
is safe to repeat ([ADR-0031](decisions.md)).

| Topic | Rule |
| --- | --- |
| Model choice | Challenger if `int(sha256(trans_num), 16) % 100 < canary_pct`, else champion |
| No challenger | The champion scores everything, and shadow mode does nothing |
| Shadow mode | If `rollout:shadow` is `on`, the challenger also scores every event, also those it decides as canary. The result goes only to `shadow_scores` |
| Challenger fails in shadow mode | Logged and counted in `scoring_errors_total{kind="shadow_scoring"}`; the decision stands and the event has no shadow row |
| Rollout controls | Read from Redis every 100 scored events (`controls_refresh_events` in `config/rollout.yaml`) and at the first event after a start |
| Decision | `decline` from `decline_threshold` upwards, `review` from `review_threshold` upwards, else `approve`; both are tags of the model version |
| Reasons | For `review` and `decline`, the 3 features with the largest absolute SHAP value, worded by `config/reason_text.yaml`; see [Reasons](#reasons) |
| New models | A background thread reads the aliases every 30 s (`alias_poll_seconds` in `config/model.yaml`) and swaps the models without a restart. It builds the SHAP explainer of a new model before the swap |
| Invalid messages | The original key, body and headers go to `transactions.dlq`, with the reason in the header `error` |
| Invalid and too large | If that does not fit into Kafka's size limit: the first 10,000 bytes, `error` and the headers `source_topic`, `source_partition`, `source_offset` and `source_bytes` |
| Metrics | Port 8000, path `/metrics`; see [Metrics](#metrics) |

## Drift pipeline

`make drift` runs next to the scorer. It reads the time of the latest decision every 5 s, sets its
event-time clock to it, and runs one Prefect flow for each 7-day window that has passed. The first
window starts at the oldest decision. After a restart, it continues with the latest window that has
passed.

```mermaid
flowchart LR
    clock[clock passes the end of a window] --> load_reference --> load_window --> detect --> export[set gauges]
```

| Compared | Reference | Window | Score |
| --- | --- | --- | --- |
| Each feature | Sample of 10,000 rows that the champion was trained on | Features of all decisions | Wasserstein distance in standard deviations; Jensen-Shannon distance for `category` |
| Fraud scores | The champion's scores on `holdout` | Scores that the champion version gave | Population stability index (PSI) of the log-odds |

A feature has drifted from a score of 0.1. The window has drifted if more than 40% of the features
have, and the log entry `checked drift` is then a warning. A window with fewer than 1,000 decisions
is not compared. The settings are under `drift` in `config/monitoring.yaml`, and the reasons in
[ADR-0043](decisions.md#adr-0043-weekly-drift-windows-in-event-time-scored-by-evidently).

The reference is in the MLflow run of each version, in the folder `drift_reference`:
`features.parquet` and `holdout_scores.parquet`.

## BAF drift benchmark

`make baf-benchmark` runs offline, without any service. It checks on a second dataset whether drift
detection and the promotion gate say something useful when the data really changes over time. It uses
the code of the live system, and only the
[handling of BAF's columns](data-and-features.md#baf-applications) is its own.

```mermaid
flowchart LR
    baf[BAF, months 0 to 7] -->|months 0 to 2| champion[Champion]
    baf -->|the 3 months before month m| retrained[Retrained model]
    champion --> gate[Limits of the promotion gate]
    retrained --> gate
    baf -->|month m, unseen by both| gate
    baf -->|month m against months 0 to 2| drift[Drift detection]
    gate --> table[docs/results.md]
    drift --> table
```

There is one row for each month m from 3 to 7:

| Column | Meaning |
| --- | --- |
| `drift_flag` | More than 40% of the features have drifted, the limit of the drift pipeline |
| `champion_pr_auc` | PR-AUC in month m of the model trained on months 0 to 2 |
| `retrained_pr_auc` | PR-AUC in month m of the model trained on the 3 months before |
| `gate` | `passed`, or `rejected` with the reasons of the promotion gate |

Month 3 is a control: both models have the same training months, so their scores must be equal and
the gate must reject. The champion stays the same in all rows, even after `passed`. The log has the
`drift_share`, the drifted features, the costs and the false decline rates. The reasons for this
design are in
[ADR-0052](decisions.md#adr-0052-the-baf-benchmark-shares-the-gate-and-the-drift-code).

## Label pipeline

`make labels` runs next to the scorer and follows its event time in the same way as the drift
pipeline. It runs one Prefect flow for each simulated day that has passed. After a restart, it
continues with the latest one.

```mermaid
flowchart LR
    clock[clock passes the end of a day] --> release_labels --> join_decisions --> measure --> load_capture_baseline --> export[set gauges]
```

A label is released once the event time has reached its `available_at`, 30 days after the
transaction. The metrics cover the labels released in the last 30 days, so on day 90 they describe
the transactions of days 30 to 60. Only labels with the source `chargeback` count.

| Metric | Computed from |
| --- | --- |
| `live_pr_auc` | Scores of the transactions that have a decision |
| `capture_rate` | Fraud with the decision `review` or `decline`, divided by all fraud |
| `fraud_dollars_caught` | Sum of `amt` of the fraud with the decision `review` or `decline` |

`load_capture_baseline` reads the champion's tag `capture_rate`, for the alert `CaptureDrop`. If MLflow
does not answer or the tag is missing, the pipeline logs it and goes on without the baseline.

`capture_rate_by_version` splits the capture rate by the model version that decided the fraud. For up
to 60 days after a promotion, `capture_rate` still contains decisions of the old champion; the rate
of the new version shows its effect from its first released fraud label on. The number of frauds
behind each rate is in the log entry, because a rate of a few frauds says little.

Fraud without a decision counts as missed. The number of labels without a decision is in the log
entry `measured live performance`. The settings are under `live_performance` in
`config/monitoring.yaml`, and the reasons in
[ADR-0044](decisions.md#adr-0044-live-metrics-from-chargebacks-released-in-the-last-30-days).

## Retrain trigger

`make retrain-trigger` runs next to the drift and label pipelines. It reads their gauges on ports
8003 and 8004 every second and computes no metric itself. Each new measurement is compared with the
limits once:

| Signal | Fires if | Limit |
| --- | --- | --- |
| `drift_share` | Above the limit | 0.4, `drift.share_alert_threshold` |
| `score_psi` | Above the limit | 0.2, `retrain_trigger.max_score_psi` |
| `capture_rate` | Below 80% of the champion's own | `retrain_trigger.max_capture_drop`, and the tag `capture_rate` of the champion version |

```mermaid
flowchart LR
    gauges[read gauges] --> clock[advance clock] --> compare[compare with limits] --> cooldown[check cooldown]
    cooldown --> row[store trigger row] --> retrain[run training pipeline]
```

One signal is enough. An unknown value never fires, and `capture_rate` is compared only if the window
has at least 50 frauds. After a trigger, no other one fires for 30 simulated days; the latest row in
`retrain_triggers` says when that was, so a restart does not forget it. The time of a trigger is the
event time that the gauges carry, not the time at which they were read. The settings are in
`config/monitoring.yaml`, and the reasons in
[ADR-0046](decisions.md#adr-0046-retrain-on-the-first-of-three-signals).

The trigger then runs the rollout pipeline if the new version has passed the gate. It checks no
gauges until the rollout is over. That loses nothing: a rollout takes 12 simulated days and the
cooldown 30.

## Rollout pipeline

The retrain trigger starts it after a gate pass; `make rollout` starts it by hand. It is one Prefect
flow that writes the two rollout keys in Redis and, at the end, the alias `champion`. The scorer does
the routing.

```mermaid
stateDiagram-v2
    state "Promotion gate" as gate
    state "Shadow, 3 days" as shadow
    state "Canary 10%, 3 days" as ten
    state "Canary 50%, 3 days" as fifty
    state "Canary 100%, 3 days" as hundred
    state "Promoted: alias champion moved" as promoted
    state "Rolled back: all traffic to the champion" as back
    [*] --> gate
    gate --> [*]: rejected
    gate --> shadow: passed
    shadow --> ten: healthy
    ten --> fifty: healthy
    fifty --> hundred: healthy
    hundred --> promoted: 3 days over
    shadow --> back: check failed
    ten --> back: check failed or scorer stalled
    fifty --> back: check failed or scorer stalled
    hundred --> back: scorer stalled
    promoted --> [*]
    back --> [*]
```

Days are event time: the flow reads the time of the latest decision every 5 s. Shadow mode stays on
until the end. The health check compares both models over the window of the step:

| Problem | Meaning | Limit |
| --- | --- | --- |
| `too_few_decisions` | A model decided fewer than 200 transactions in the window or, in the shadow step, the challenger scored fewer | `health_check.min_decisions` |
| `error_rate` | The challenger failed on more than 0.1% of the transactions | `health_check.max_error_rate` |
| `p99_latency` | Its p99 from sending to decision is more than 1.5 times the champion's and more than 50 ms above it. Not checked in the shadow step, where it decides nothing | `health_check.max_p99_ratio`, `health_check.min_p99_increase_seconds` |
| `decline_rate` | It declines more than 1 percentage point more than the champion | `promotion_gate.max_false_decline_increase` in `config/model.yaml`, as in the gate |

The other limits and the lengths of the steps are in `config/rollout.yaml`. The champion's decline
rate comes from `decisions`. The challenger's comes from `shadow_scores`, which has its decision on
every transaction of the window, also at a canary share of 10%. Latency and errors come from the
scorer's [metrics](#metrics) in Prometheus. A value that is needed but unknown is a problem too. At
100% the champion decides nothing, so there is nothing to compare: the metrics are recorded and the
rollout goes on.

`promote` moves the alias first and waits for 60 s, until every scorer has loaded the new champion.
Only then does it set `canary_pct` to 0. Every change is a row in
[`rollout_events`](#rollout-events-table). The reasons are in
[ADR-0049](decisions.md#adr-0049-rollout-in-event-time-with-a-health-check-between-steps).

### Rollback

Every other end of a rollout takes the same path: `canary_pct` goes to 0, shadow mode to `off`,
and both aliases stay as they are. The scorer follows within 100 transactions. The last row in
`rollout_events` then has the result `rolled_back` and a reason, and `rollbacks_total{reason}`
goes up by 1:

| Reason | Cause |
| --- | --- |
| `too_few_decisions`, `error_rate`, `p99_latency`, `decline_rate` | The health check failed. With several problems, the first in this order; the row `failed` before it lists all |
| `scorer_stalled` | In a canary step, event time stood still for 120 s of real time (`steps.stall_timeout_seconds`), for example because the challenger crashes the scorer |
| `pipeline_error` | The rollout itself failed, for example because Prometheus did not answer |
| `gate_bypassed` | A demo version passed every check. It is never promoted |

Ctrl+C and a stopped trigger take the same path with the result `stopped`. That is no rollback, so it
has no reason and is not counted.

`make force-bad-challenger` shows a rollback. It registers a copy of the champion whose odds of fraud
are 100 times too high, with the tag `decline_threshold` 0.05, and gives it the alias `challenger`
without the promotion gate. Only `config/demo.yaml` can allow that. This rollout starts at 10%,
because the shadow step would already stop such a model. The version has the tag `gate_bypassed`, and
no other rollout accepts it. The reasons are in
[ADR-0050](decisions.md#adr-0050-one-path-for-every-rollback-with-a-timeout-in-real-time).

## Scripted demo

`make demo` shows the whole loop in nine steps, from clean traffic to a rollback, and checks the
expected outcome of each. It has no pipeline code of its own:

```mermaid
flowchart LR
  table[Step table in demo-guide.md] --> demo[scripts/run_demo.py]
  overrides[config/demo.yaml] --> space[Workspace: config and data of the demo]
  demo --> space
  space --> pipelines[make drift, make labels, make retrain-trigger]
  space --> scorer[Scorer container]
  demo -->|one day at a time| topic[transactions]
  topic --> scorer
  demo -->|checks| state[Tables, gauges, Prometheus]
  pipelines --> state
  scorer --> state
```

Every pipeline reads `config/` and `data/` from its working directory. The demo gives them a workspace
in `data/processed/demo/<mode>/`: a copy of `config/` with the shorter windows from `config/demo.yaml`,
and transactions of its own. It waits after each simulated day until the scorer, the labels and the
drift checks have caught up. The reasons are in
[ADR-0053](decisions.md#adr-0053-the-demo-runs-the-normal-pipelines-in-a-workspace-of-its-own).

## Alerts

Prometheus checks the rules in `observability/prometheus/alert_rules.yml` every 15 s and sends firing
alerts to Alertmanager. That posts them to the retrain trigger on port 8005, which writes them to its
log. **An alert never starts a retraining.** Only the trigger decides that, from the gauges.

| Alert | Fires if | Limits in `config/monitoring.yaml` |
| --- | --- | --- |
| `DriftHigh` | `drift_share` is above 0.4 or `score_psi` above 0.2 | `drift.share_alert_threshold`, `retrain_trigger.max_score_psi` |
| `CaptureDrop` | `capture_rate` is more than 20% below `capture_rate_baseline`, with 50 frauds or more | `retrain_trigger.max_capture_drop`, `retrain_trigger.min_fraud` |
| `CanaryDeclineSpike` | The challenger's decline rate is more than 2 percentage points above the champion's, over 10 minutes with 200 challenger decisions or more | `alerts` |
| `ScorerErrors` | More than 5 errors of one kind in 10 minutes | `alerts` |
| `ScorerDown` | For 1 minute, a scorer does not answer or there is none | `alerts` |

The first two have the conditions of the trigger, without its cooldown. Prometheus cannot read the
config, so the rules repeat its numbers, and a unit test fails if they differ. The reasons are in
[ADR-0048](decisions.md#adr-0048-alerts-that-inform-with-limits-checked-against-the-config).

## Scoring over HTTP

`POST /score` and the scoring consumer both call `score_transaction` in
`src/fraudstream/serving/model_router.py`: compute features, pick the model, score, decide. The API
only reads Redis and the registry, so the consumer stays the one writer of decisions and card
states. The request format is on the [API](api.md#post-score) page.

## Console API

The same process serves the console below `/api`, behind a login. It reads what other components have
written and writes only analyst labels:

| Endpoint | Reads | Writes |
| --- | --- | --- |
| `/api/stream/decisions` | Topic `decisions`, with a consumer group per connection | Nothing |
| `/api/queue` | Tables `decisions` and `labels` | Nothing |
| `/api/labels` | Table `decisions` | Table `labels`, rows with the source `analyst` |
| `/api/model/status` | MLflow aliases, Redis rollout keys, Prometheus alerts | Nothing |

The requests are on the [API](api.md#endpoints) page, the reasons in
[ADR-0055](decisions.md#adr-0055-console-api-with-one-account-and-a-session-cookie).

## Analyst console

A React application in `frontend/`. In its container, nginx serves the build and forwards `/api` to
the API, so the browser sees one origin and sends the session cookie. It passes each decision of the
stream on at once. `make console-container` starts it, and `make console` serves the source with Vite
for development, with the same forwarding.

```mermaid
flowchart LR
    browser[Browser] -->|port 8081| compose[nginx in Docker Compose]
    browser -->|port 8088| ingress[Ingress, Contour] --> kind[nginx in kind]
    compose -->|/api only| api[API]
    kind -->|/api only| service[API of the cluster]
```

| Page | Reads | Behaviour |
| --- | --- | --- |
| Login | Nothing | Any answer with status 401 leads here |
| Live feed | Decision stream | The latest 200 decisions, drawn 4 times a second; Hold stops the changes |
| Review queue | Queue, page by page | A row opens the case with its reasons, word for word as the API sends them |
| Status bar, on every page after the login | Model status every 5 seconds | Says so if its values are old |

A verdict removes the case from the queue at once. If the API does not store it, that one case returns
to its place and a message says so. All requests are in `src/api/`; components reach them only through
the hooks in `src/hooks/`. The design is in
[ADR-0056](decisions.md#adr-0056-the-console-looks-like-a-bank-ledger).

A browser test follows a transaction through all of it. It has its own topics, schema, model and login:

```mermaid
flowchart LR
    browser[Playwright browser] --> preview[Built console, port 4173]
    preview -->|/api| api[API in the test process, port 4174]
    replay[Replay of one fixture day] --> scorer[Scorer container]
    scorer -->|decisions topic and table| api
    api -->|verdict| labels[labels table]
```

[ADR-0057](decisions.md#adr-0057-the-browser-test-starts-its-own-backend) has the reasons. In
`make verify-t35`, the same test runs through the Ingress of the kind cluster and uses its scorer, API
and tables, see [ADR-0058](decisions.md#adr-0058-nginx-serves-the-console-and-contour-the-ingress).

![Live feed](images/console/live-feed-paper.png)

## Metrics

Prometheus scrapes Redpanda, the drift, label and rollout pipelines and every scorer container, found
by DNS, every 15 s. Every metric of the scorer and the pipelines is defined in
`src/fraudstream/monitoring/metrics.py`.

| Metric | Type | Meaning |
| --- | --- | --- |
| `event_to_decision_seconds` | Histogram by `model_role`, 5 ms to 30 s | Wall-clock time from the header `sent_at` until the decision is stored and published |
| `fraud_score` | Histogram by `model_role` | Score behind each decision, without shadow scores |
| `decisions_total` | Counter by `decision`, `model_role`, `model_version` | Decisions |
| `scoring_errors_total` | Counter by `kind` | Errors that the scorer survived |
| `dlq_total` | Counter | Messages sent to `transactions.dlq` |
| `duplicates_skipped_total` | Counter | Transactions that were already processed |
| `canary_pct` | Gauge | Percentage of transactions for the challenger, as the scorer last read it from Redis; NaN before the first transaction |

The drift pipeline serves its own metrics on port 8003. They keep the values of the latest window:

| Metric | Type | Meaning |
| --- | --- | --- |
| `drift_share` | Gauge | Share of the features that have drifted, from 0 to 1 |
| `score_psi` | Gauge | PSI of the champion's scores against `holdout`; 0 means no change |
| `feature_drift` | Gauge by `feature` | Drift score of the feature; higher means more drift |
| `drift_measured_at_seconds` | Gauge | Event time at the end of the window, in Unix seconds |

Until a window has been compared, `drift_share` and `score_psi` are NaN and `feature_drift` is
missing. `score_psi` is also NaN if the champion made too few decisions in the window.

The label pipeline serves the values of the latest simulated day on port 8004:

| Metric | Type | Meaning |
| --- | --- | --- |
| `live_pr_auc` | Gauge | PR-AUC of the live scores; NaN without both fraud and legitimate transactions |
| `capture_rate` | Gauge | Share of the fraud that was reviewed or declined, from 0 to 1; NaN without fraud |
| `capture_rate_by_version` | Gauge by `model_version` | The same for the fraud that each version decided; missing for versions without any |
| `capture_rate_baseline` | Gauge | Share of the `holdout` fraud that the champion catches; NaN if unknown |
| `fraud_dollars_caught` | Gauge | Amount of the fraud that was reviewed or declined |
| `labels_released` | Gauge | Chargebacks released since the first transaction |
| `fraud_in_window` | Gauge | Number of frauds behind `capture_rate` |
| `live_measured_at_seconds` | Gauge | Event time of these values, in Unix seconds |

Until the first simulated day has passed, `capture_rate_by_version` is missing and the others are NaN.

The retrain trigger serves the metric of its rollouts on port 8006, and a rollout started by hand on
port 8007. Such a process exits 20 s after a rollback, so that Prometheus has read it:

| Metric | Type | Meaning |
| --- | --- | --- |
| `rollbacks_total` | Counter by `reason` | Rollouts that were rolled back since the process started; the reasons are under [Rollback](#rollback) |

The kinds of error are `shadow_scoring` (the challenger failed in shadow mode), `challenger_load` (it
could not be loaded) and `model_refresh` (the aliases or the champion could not be read). Any other
error stops the scorer, so it shows as a target that is down or missing and as growing lag.

The Grafana dashboard Scoring shows latency (p99 and p50), consumer lag, decisions by type, the error
rate, the decline rate by model role, a histogram of the scores, decisions by model version, the
canary share, `drift_share`, `score_psi` and the live capture rate, as a whole and per model version,
with its baseline. Its file is
`observability/grafana/dashboards/fraudstream.json`. The lag is the end offset of each partition
minus the offset that the group `fraudstream-scorer` has committed, both from Redpanda.

## Components

| Component | Code | Status |
| --- | --- | --- |
| Ingestion | `src/fraudstream/data/ingest.py` | Built |
| Table validation | `src/fraudstream/data/schemas.py` | Built |
| Time split | `src/fraudstream/data/time_split.py` | Built |
| Feature logic | `src/fraudstream/features/feature_engineering.py` | Built |
| Card state stores | `src/fraudstream/features/state_store.py` | Built; Redis for the scorer, memory for the batch builder |
| Batch feature builder | `src/fraudstream/features/batch_feature_builder.py` | Built |
| Baseline training | `src/fraudstream/training/train_baseline.py` | Built |
| Hyperparameter search | `src/fraudstream/training/hyperparameter_tuning.py` | Built |
| Training pipeline | `src/fraudstream/pipelines/training_pipeline.py` | Built |
| Evaluation | `src/fraudstream/training/evaluation.py` | Built; the baseline uses only `pr_auc` |
| Threshold choice | `src/fraudstream/training/thresholds.py` | Built |
| Promotion gate | `src/fraudstream/training/promotion_gate.py` | Built |
| Model aliases | `src/fraudstream/registry/model_aliases.py` | Built |
| Model loading | `src/fraudstream/registry/model_loader.py` | Built; also follows the aliases for the scorer |
| Event models | `src/fraudstream/data/event_models.py` | Built |
| Topics | `src/fraudstream/streaming/topics.py` | Built |
| Transaction replayer | `src/fraudstream/streaming/transaction_replayer.py` | Built |
| Drift injectors | `src/fraudstream/simulation/drift_injectors.py` | Built; used by the replayer with `--inject` |
| Scoring consumer | `src/fraudstream/streaming/scoring_consumer.py` | Built |
| Model routing | `src/fraudstream/serving/model_router.py` | Built |
| Reason codes | `src/fraudstream/serving/reason_codes.py`, texts in `config/reason_text.yaml` | Built |
| Metrics | `src/fraudstream/monitoring/metrics.py` | Built for the scorer and the drift, label and rollout pipelines |
| Drift detection | `src/fraudstream/monitoring/drift_detector.py` | Built |
| BAF drift benchmark | `src/fraudstream/monitoring/baf_benchmark.py` | Built; offline |
| Drift pipeline | `src/fraudstream/pipelines/drift_pipeline.py` | Built; runs on the host |
| Label join | `src/fraudstream/monitoring/label_join.py` | Built |
| Label pipeline | `src/fraudstream/pipelines/label_pipeline.py` | Built; runs on the host |
| Retrain trigger | `src/fraudstream/monitoring/retrain_trigger.py` | Built; runs on the host |
| Rollout pipeline | `src/fraudstream/pipelines/rollout_pipeline.py` | Built; runs inside the retrain trigger |
| Traffic changes and history of a rollout | `src/fraudstream/pipelines/rollout_events.py` | Built |
| Bad challenger for demos | `src/fraudstream/simulation/bad_challenger.py` | Built; runs on the host |
| Health check of a rollout | `src/fraudstream/monitoring/rollout_health.py` | Built |
| Data of a retraining | `src/fraudstream/training/recent_training_data.py` | Built |
| Event-time schedule | `src/fraudstream/pipelines/event_time_schedule.py` | Built; starts the runs of both pipelines |
| Alert receiver | `src/fraudstream/monitoring/alert_webhook.py` | Built; runs inside the retrain trigger |
| Alert rules and routing | `observability/prometheus/` | Built for the local stack, not for Kubernetes |
| Dashboard | `observability/grafana/dashboards/fraudstream.json` | Built |
| Client factories | `src/fraudstream/clients/` | Built |
| Database migrations | `migrations/`, applied by `src/fraudstream/clients/postgres.py` | Built |
| Local services | `docker-compose.yml` | Built |
| API | `src/fraudstream/serving/api/` | Built: health check, `POST /score` and the console API with a login |
| Analyst console | `frontend/`, `deploy/docker/frontend.Dockerfile` | Built; nginx in a container, or Vite on the host for development |
| Scripted demo | `scripts/run_demo.py`, `scripts/demo_*.py` | Built; runs on the host |
| Load tests | `scripts/run_load_test.py`, `load_tests/score_endpoint.js` | Built |
| Kubernetes manifests | `deploy/k8s/` | Built for kind |
| CI and image builds | `.github/workflows/` | Built |
| Event-time clock | `src/fraudstream/sim_clock.py` | Built |
| Settings | `src/fraudstream/settings.py` | Built |
| JSON logging | `src/fraudstream/logging_config.py` | Built |

## Local services

`make up` starts these containers, except the scorer, the API and the console, which
`make scorer`, `make api` and `make console-container` start. They reach each
other by service name; programs on the host use the published ports, which are open on 127.0.0.1
only.

| Service | Role | Address for containers | Data volume |
| --- | --- | --- | --- |
| Redpanda | Kafka-compatible broker, one node | `redpanda:29092` | `redpanda-data` |
| Redis | Card state and rollout controls | `redis:6379` | `redis-data` |
| Postgres | Databases `fraud` and `mlflow` | `postgres:5432` | `postgres-data` |
| MLflow | Tracking server, model registry and artifact proxy | `mlflow:5000` | `mlflow-artifacts` |
| Prefect | Pipeline scheduling and run history | `prefect:4200` | `prefect-data` |
| Scorer | Scoring consumer, metrics on port 8000 | `scorer:8000` | None |
| API | `POST /score` and the console API | `api:8000` | None |
| Frontend | The analyst console; forwards `/api` to the API | `frontend:8080` | None |
| Prometheus | Scrapes itself, Redpanda, the scorer and, on the host, the drift, label and rollout pipelines | `prometheus:9090` | `prometheus-data` |
| Alertmanager | Sends alerts to the retrain trigger on the host | `alertmanager:9093` | `alertmanager-data` |
| Grafana | Dashboards from Git, with Prometheus as the data source | `grafana:3000` | `grafana-data` |

## Kubernetes

`make kind-up` runs the same services in the namespace `fraudstream` of a local kind cluster, except
Prefect. The manifests are in `deploy/k8s/base`; `overlays/kind` sets the image tags
and adds the Ingress of the console, at `http://127.0.0.1:8088`.

```mermaid
flowchart LR
    services[Services] --> setup[Jobs: topics, migrations] --> champion[First champion, if none]
    champion --> application[Scorer, API, console]
```

| Resource | Kind | Address in the cluster | Volume |
| --- | --- | --- | --- |
| `fraudstream-redpanda` | StatefulSet | `fraudstream-redpanda:9092` | 5 GiB |
| `fraudstream-redis` | StatefulSet | `fraudstream-redis:6379` | 1 GiB |
| `fraudstream-postgres` | StatefulSet | `fraudstream-postgres:5432` | 5 GiB |
| `fraudstream-mlflow` | Deployment | `fraudstream-mlflow:5000` | 5 GiB |
| `fraudstream-prometheus` | Deployment | `fraudstream-prometheus:9090` | 5 GiB |
| `fraudstream-grafana` | Deployment | `fraudstream-grafana:3000` | None |
| `fraudstream-scorer` | Deployment with autoscaler, 1 to 6 pods | `fraudstream-scorer:8000` | None |
| `fraudstream-api` | Deployment | `fraudstream-api:8000` | None |
| `fraudstream-frontend` | Deployment and Ingress | `fraudstream-frontend:8080` | None |
| `fraudstream-create-topics`, `fraudstream-migrate` | Job | | None |

The autoscaler adds scorer pods while they use more than 70% of the CPU they request. All pods share
the consumer group `fraudstream-scorer`, so each partition, and with it each card, belongs to one pod.

## Redis keys

| Key | Value | Expiry |
| --- | --- | --- |
| `card:{card_id}` | `CardState` of the card as JSON | 8 days after its last update |
| `processed:{trans_num}` | `1` once the card state includes the transaction | 14 days |
| `rollout:canary_pct` | Whole number from 0 to 100; missing means 0 | None |
| `rollout:shadow` | `on` or `off`; missing means `off` | None |

## Topics, tables and aliases

| Name | Kind | Use |
| --- | --- | --- |
| `transactions` | Kafka topic, 6 partitions | Replayed card transactions, keyed by `card_id` |
| `decisions` | Kafka topic, 6 partitions | One message per decision, keyed by `card_id`; repeated after some crashes |
| `transactions.dlq` | Kafka topic, 1 partition | Messages that fail validation |
| `labels` | Postgres table | Fraud labels of the replayed transactions, at most one per source |
| `decisions` | Postgres table, indexed by `ts` | One decision per transaction |
| `shadow_scores` | Postgres table | What the challenger would have decided, one row per transaction in shadow mode |
| `retrain_triggers` | Postgres table | One row each time the retrain trigger fired |
| `rollout_events` | Postgres table | One row for each change and health check of a rollout |
| `schema_migrations` | Postgres table | Names of the migrations that have run |
| `fraud-scorer` | MLflow registered model | One version per training pipeline run |
| `champion`, `challenger` | MLflow aliases | Live model and rollout candidate |

## Transaction messages

A message on `transactions` is a `TransactionEvent` as JSON. It has every column that ingestion
writes, except `is_fraud`. `ts` is the event time in UTC. A message with an unknown field, such as
`is_fraud`, or a `card_id` that is not a 64-character hash is invalid. `trans_num` has 1 to 64 ASCII
letters, digits, `-` or `_`, so that Redis and Postgres can always store it.

| Part | Value |
| --- | --- |
| Key | `card_id`, so all events of a card are in one partition, in `ts` order |
| Value | `TransactionEvent` as JSON |
| Header `sent_at` | Wall-clock time of sending in nanoseconds, as text; for latency only |

With `--inject malformed`, a share of the values is broken on purpose. The key and header stay valid.
The scoring consumer sends them to `transactions.dlq`.

## Decisions table

A message on `decisions` is a `DecisionEvent` as JSON, with the same fields.

| Column | Meaning |
| --- | --- |
| `trans_num` | Primary key |
| `ts` | Event time of the transaction |
| `features` | Output of `compute_features` that the model scored, as JSONB |
| `score` | Fraud probability |
| `decision` | `approve`, `review` or `decline` |
| `model_version` | Version of `fraud-scorer` that gave the score |
| `model_role` | `champion` or `challenger` |
| `reasons` | The [reasons](#reasons) as a JSON array; empty for an approval and for rows from before migration 0009 |

### Reasons

Each review and decline has exactly 3 reasons, the one with the largest absolute SHAP value first.
The model that made the decision is the one that is explained. Shadow scores have no reasons.

| Field | Meaning |
| --- | --- |
| `feature` | Name of the feature |
| `value` | Its value, the same as in `features` |
| `shap` | How far it moved the score, in log-odds. Above 0 it raised the score, below 0 it lowered it |
| `text` | The same for a person to read, such as `7-day spend 4.2x card average` |

"Card average" is the average amount of one earlier transaction of the card. A text ends in
`(lowers the risk)` if `shap` is below 0. If the card has no earlier transaction that a feature could
describe, the text says so instead of comparing with nothing. The reasons for this design are in
[ADR-0054](decisions.md#adr-0054-three-shap-reasons-for-each-review-and-decline).

## Shadow scores table

Nothing acts on these rows. Join them with `decisions` on `trans_num` to compare both models.

| Column | Meaning |
| --- | --- |
| `trans_num` | Primary key |
| `ts` | Event time of the transaction |
| `score` | Fraud probability from the challenger |
| `decision` | What the challenger's own thresholds make of the score |
| `model_version` | Version of the challenger |

## Retrain triggers table

| Column | Meaning |
| --- | --- |
| `fired_at` | Primary key; event time of the measurement that fired |
| `signals` | Every signal that was beyond its limit then |
| `drift_share`, `score_psi`, `capture_rate` | Values at that time; null if unknown |
| `capture_baseline` | `capture_rate` of the champion on `holdout` |
| `model_version` | Champion at that time |

## Rollout events table

| Column | Meaning |
| --- | --- |
| `id` | Primary key; the order of the rows |
| `time` | Event time that the scorer had reached |
| `model_version` | Version that is rolled out |
| `step` | `shadow`, `canary`, `promote` or `stop` |
| `pct` | `canary_pct` after the change |
| `metrics` | Metrics of the step and the list `problems`, as JSONB; null for a change without a check |
| `result` | `started`; `passed`, `failed` or, at 100%, `completed` for the end of a step; `promoted`, `rolled_back` or `stopped` for the end of the rollout |
| `reason` | Why it was [rolled back](#rollback); null for every other result |

## Labels table

The primary key is `trans_num` with `source`.

| Column | Meaning |
| --- | --- |
| `trans_num` | ID of the transaction |
| `is_fraud` | True for fraud |
| `ts` | Event time of the transaction |
| `available_at` | For a chargeback, `ts` plus `labels.delay_days` from `config/monitoring.yaml`; for a verdict, the latest event time that the scorer had reached |
| `source` | `chargeback` from the replayer, or `analyst` from the console |

The replayer writes the labels before it sends the transactions. A reader must therefore compare
`available_at` with the event-time clock and skip labels that are not available yet. A replay replaces
a stored chargeback label that differs from its own, for example after a replay with drift. It never
changes an analyst label. The live metrics and the training data read only chargebacks.
