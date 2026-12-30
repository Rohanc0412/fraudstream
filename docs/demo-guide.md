# Demo guide

Purpose: give a presenter the steps to show drift, retraining, rollout and rollback live.

**Video:** not recorded yet. Its link belongs here. One chapter per step of the table below, with
the same number, so that a failed step has its replacement at hand.

## Before the demo

```bash
make up                      # start the services
make demo-reset              # version 1 as champion, no decisions, canary share 0
make console-container       # start the API and the console
make demo-open               # open the console, Grafana, MLflow and Prefect
make demo FAST=1 PRESENTER=1 # start, then press Enter for each step
```

**`make demo-reset` and the demo delete every decision, label and card state**, also those of your
own replays. `make demo` refuses to start on data of other replays; `make demo-reset` is the way to
say that it may go. The model of `make train` is never touched, because the demo has a model of its
own.

Checklist, 15 minutes before:

1. Other programs with a high load are closed, and the laptop is on mains power. A slow machine
   makes the demo longer.
2. `make demo-reset` has printed `The state is clean`.
3. The four tabs are open. You are logged in to the console and to Grafana.
4. Grafana shows the dashboard Scoring with a range of 15 minutes and a refresh of 5 seconds.
5. The browser zoom is 125% or more, the terminal font has 18 points or more, and notifications are
   off.
6. The fallbacks are open in another window: the video, and the pictures in `docs/images/`.
7. `make demo PRESENTER=1 DRY_RUN=1` prints the texts of all steps, for a last look.

The console container needs a champion from `make train` or `make train-fixture`, because the API
loads one at its start. Its status bar shows the versions of that model and not of the demo's model.
In the demo, point at the column Model of the live feed instead.

`FAST=1` takes 12 to 17 minutes plus the time you talk. It uses the test fixture and shortens the
label delay, the capture window and the cooldown. Every limit is the normal one. Without `FAST=1`,
the demo uses the real data and the normal windows, and takes about 70 minutes.

## Steps

The demo reads its texts from this table and prints them before each step with `PRESENTER=1`. Change
them here only. The durations are those of `FAST=1`; the
[results](results.md#duration-of-each-step) also have those of the full demo.

| Step | Title | Duration | What happens | Where to point | Talking point |
| --- | --- | --- | --- | --- | --- |
| 1 | Start with champion v1 | 20 s | The state is cleared, version 1 becomes champion, and the scorer and the three pipelines start. | MLflow, Models: the demo model with the alias `champion` on version 1 | The scorer finds its model by alias, so a promotion moves an alias and needs no deployment. |
| 2 | Replay clean traffic | 1.6 min | Normal transactions run through Kafka at many times real speed. Drift is measured every simulated week. | Console, Live feed: decisions arrive. Grafana: Decisions by type, Drifted features, Score drift | Every window follows the time of the events and not the clock on the wall, so a replay gives the same result at any speed. |
| 3 | Inject a new fraud tactic | 6 s | From now on, fraud moves to three harmless categories, to the daytime and to smaller amounts. | Grafana: Decisions by type | Nothing looks wrong, because the fraud that changes is less than 1% of the traffic. |
| 4 | Wait for the alert | 1 min | The replay goes on until the retrain trigger fires and Prometheus raises an alert. | Grafana: Live capture rate, next to Drifted features and Score drift | The two drift panels stay below their limits and only the labels show the problem, which is why the system watches three signals and not one. |
| 5 | Confirm the capture drop | 1 s | The live capture rate is compared with what the champion caught on holdout. | Grafana: Live capture rate | Labels arrive as chargebacks after a delay, so this is the earliest moment at which anyone could know. |
| 6 | Retrain, shadow, 10% canary | 3 min | The model is trained on the latest labelled data. The gate may reject the first attempt. Then come shadow mode and a canary share of 10%. | Prefect: the runs of `training-pipeline`. Grafana: Canary share | The first retraining has seen too little of the new fraud and the gate rejects it, so automatic retraining is safe only because something may say no. |
| 7 | Promote and recover | 3.8 min | The share goes to 50% and 100%, with a health check after each step. Then the alias moves. | Console, Live feed: the column Model changes. Grafana: Canary share, Decisions by model version, Live capture rate | Each step compares decline rate, latency and errors of both models before the new one gets more traffic. |
| 8 | Send broken messages | 6 s | One day of traffic has 5% broken messages: missing fields, wrong types and cut-off JSON. | Grafana: Error rate | A broken message goes to the dead letter queue with its reason, so it neither stops the scorer nor gets lost. |
| 9 | Roll back a bad model | 1.6 min | A model that skipped the gate gets 10% of the traffic and declines far too much. | Grafana: Decline rate by model role, Canary share | If the gate is ever wrong, the canary limits the damage to 10% and the health check takes the traffic back without a person. |

## 3-minute version

Shows the history of a run that is nearly over, and one rollback live.

Preparation: start `make demo FAST=1 PRESENTER=1` 20 minutes before and press Enter until the text
of step 9 appears. That takes about 10 minutes. Leave it waiting there and set Grafana to 30
minutes.

| Time | Show | Say |
| --- | --- | --- |
| 0:00 | README, the diagram | The 30-second pitch from the [interview guide](interview-guide.md#30-second-pitch) |
| 0:30 | Terminal: press Enter for step 9 | "I release a broken model now. We come back to it." |
| 0:40 | Console, Review queue: open a case | "Each flagged transaction has three reasons in plain words, from SHAP values." |
| 1:05 | Grafana: Live capture rate, the drop | "Here fraud changed its tactic. The drift panels saw nothing, the labels did." |
| 1:30 | Grafana: Canary share, the steps | "The system retrained, the gate rejected the first model, and the second one went to 10%, 50% and 100%." |
| 2:00 | Grafana: Decline rate by model role | "This is the broken model. It declines far more than the champion." |
| 2:20 | Terminal: `rolled back at 10%: decline_rate` | "The health check took the traffic back. Nobody pressed anything." |
| 2:40 | README, results table | One number, and the limit of the project: the data is simulated |

## 10-minute version

Shows the whole loop live, from the alert to the rollback.

Preparation: start `make demo FAST=1 PRESENTER=1` and run steps 1 to 3, which takes 2 minutes. Stop
at the text of step 4.

| Time | Step | While it runs |
| --- | --- | --- |
| 0:00 | 4: Wait for the alert, 1 min | The pitch, then why the drift panels stay quiet |
| 1:00 | 5: Confirm the capture drop, 1 s | Delayed labels |
| 1:10 | 6: Retrain, shadow, 10% canary, 3 min | The way of one event through the scorer, with the [sequence diagram](architecture.md#scoring-consumer) |
| 4:10 | 7: Promote and recover, 3.8 min | A case in the console, then the promotion gate and the health check |
| 8:00 | 8: Send broken messages, 6 s | The dead letter queue |
| 8:10 | 9: Roll back a bad model, 1.6 min | At-least-once delivery, or the question of the audience |

In step 7, point at the line of the new version in the panel Live capture rate. The overall line
rises later, because its window still has decisions of the old model.

## If a step fails live

Say what should have happened, show the replacement and go on. Do not repair anything in front of an
audience.

| Step | Show instead |
| --- | --- |
| Any | The chapter of the video with the number of the step |
| 1, 6 | [The gate's comparison of two models](results.md#gate-with-fdr_increase-after-tactic_shift) |
| 2, 3 | [Live feed](images/console/live-feed-paper.png), a picture with sample data |
| 4, 5 | [The trigger 34 days after the start of the new tactic](results.md#with-tactic_shift) |
| 7 | [The traffic share in each step of a rollout](results.md#rollout) |
| 8 | [Review queue](images/console/review-queue-paper.png) and [a case](images/console/case-paper.png), pictures with sample data, and the topic `transactions.dlq` in the [architecture](architecture.md#topics-tables-and-aliases) |
| 9 | [The measured rollback of a bad model](results.md#rollback) |

For Grafana, export a snapshot after a successful rehearsal: open the dashboard Scoring, set the
range to the whole run, choose Share, then Snapshot, and publish it to the local Grafana. It keeps
the data of all panels, also after `make demo-reset`. `make down VOLUMES=1` and `make verify-t26`
delete it.

## If something goes wrong

| What you see | What to do |
| --- | --- |
| `FAILED the tables hold decisions or labels of other replays` | Run `make demo-reset` if you do not need them |
| `FAILED stop make drift, make labels and make retrain-trigger first` | End these processes; the demo starts its own on the same ports |
| `FAILED no alert ... within 120 s` | Open Prometheus, Targets: `labels` must be up. On Linux, containers cannot reach the pipelines on the host ([ADR-0048](decisions.md#adr-0048-alerts-that-inform-with-limits-checked-against-the-config)) |
| The alert `CanaryDeclineSpike` during step 7 | Nothing. The new model catches more fraud and therefore declines more. The alert looks at 10 minutes, the health check at the whole step |
| Another `FAILED` line | It names the expected outcome, or shows the end of the log of the process that stopped. Run `make demo-reset` and start again |
| No time to start again | Show the row of the last run in [Results](results.md#scripted-demo) |
