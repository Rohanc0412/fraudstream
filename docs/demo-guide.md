# Demo guide

Purpose: give a presenter the steps to show drift, retraining, rollout and rollback live.

## Before the demo

```bash
make up          # start the services
make demo-reset  # version 1 as champion, no decisions, canary share 0
make api         # start the API for the console
make console     # start the console; keep it running and continue in a second terminal
make demo-open   # open the browser tabs
make demo FAST=1 PRESENTER=1
```

`make demo-reset` and the demo delete every decision, label and card state, also those of your own
replays. `make demo` refuses to start on data of other replays; `make demo-reset` is the way to say
that it may go. The model of `make train` is never touched, because the demo has a model of its own.

`FAST=1` takes about 13 minutes plus the time you talk. It uses the test fixture and shortens the
label delay, the capture window and the cooldown. Every limit is the normal one. Without `FAST=1`,
the demo uses the real data and the normal windows, and takes about 70 minutes.

With `PRESENTER=1`, the demo prints the row of the table below before each step and waits for Enter.
To rehearse the texts without starting anything, run `make demo PRESENTER=1 DRY_RUN=1`.

In Grafana, choose a time range of 15 minutes and a refresh of 5 seconds.

## Steps

The demo reads its texts from this table. Change them here only.

| Step | Title | What happens | Where to point | Talking point |
| --- | --- | --- | --- | --- |
| 1 | Start with champion v1 | The state is cleared, version 1 becomes champion, and the scorer and the three pipelines start. | MLflow, Models: the demo model with the alias `champion` on version 1 | The scorer finds its model by alias, and the thresholds are tags of that version. A promotion moves an alias and needs no deployment. |
| 2 | Replay clean traffic | Normal transactions run through Kafka at many times real speed. Drift is measured every simulated week. | Grafana: Decisions by type, Drifted features, Score drift | Windows follow the time of the events and not the clock on the wall, so a replay gives the same result at any speed. Clean traffic fires no retraining. |
| 3 | Inject a new fraud tactic | From now on, fraud moves to three harmless categories, to the daytime and to smaller amounts. | Grafana: Decisions by type | Nothing looks wrong. Only the fraud changes, less than 1% of the traffic. A fraudster who adapts does not show up in the averages. |
| 4 | Wait for the alert | The replay goes on until the retrain trigger fires and Prometheus raises an alert. | Grafana: Live capture rate, next to Drifted features and Score drift | The two drift panels stay below their limits, because so few rows change. The alert comes from the labels. That is why the system watches three signals and not one. |
| 5 | Confirm the capture drop | The live capture rate is compared with what the champion caught on holdout. | Grafana: Live capture rate | Labels arrive as chargebacks, days after the transaction. The delay is part of the simulation, so this is the earliest moment at which anyone could know. |
| 6 | Retrain, shadow, 10% canary | The model is trained on the latest labelled data. The gate may reject the first attempt. Then come shadow mode and a canary share of 10%. | Prefect: the runs of `training-pipeline`. Grafana: Canary share | The first retraining has seen too little of the new fraud, and the gate rejects it. Automatic retraining is only safe because something may say no. |
| 7 | Promote and recover | The share goes to 50% and 100%, with a health check after each step. Then the alias moves. | Grafana: Canary share, Decisions by model version, Live capture rate | Each step compares decline rate, latency and errors of both models. The recovery is measured on labels of fraud that the new version decided itself. |
| 8 | Send broken messages | One day of traffic has 5% broken messages: missing fields, wrong types and cut-off JSON. | Grafana: Error rate | A broken message goes to the dead letter queue with its reason. It neither stops the scorer nor gets lost. |
| 9 | Roll back a bad model | A model that skipped the gate gets 10% of the traffic and declines far too much. | Grafana: Decline rate by model role, Canary share | If the gate is ever wrong, the canary limits the damage to 10% and the health check takes the traffic back. Nobody has to be awake for that. |

## If something goes wrong

| What you see | What to do |
| --- | --- |
| `FAILED the tables hold decisions or labels of other replays` | Run `make demo-reset` if you do not need them |
| `FAILED stop make drift, make labels and make retrain-trigger first` | End these processes; the demo starts its own on the same ports |
| `FAILED no alert ... within 120 s` | Open Prometheus, Targets: `labels` must be up. On Linux, containers cannot reach the pipelines on the host ([ADR-0048](decisions.md#adr-0048-alerts-that-inform-with-limits-checked-against-the-config)) |
| Another `FAILED` line | It names the expected outcome, or shows the end of the log of the process that stopped. Run `make demo-reset` and start again |
| No time to start again | Show the row of the last run in [Results](results.md#scripted-demo) |
