# Interview guide

Purpose: prepare short, accurate answers to likely questions about the project.

The [code tour](code-tour.md#interview-concepts) has the function behind each deep dive. Every
number here is in the [results](results.md).

## 30-second pitch

FraudStream decides for each card payment on a Kafka stream whether to approve, review or decline
it, in 18 ms at the median. Fraud changes, so the system also watches itself. When it catches too
little, it retrains, and the new model must pass a gate, a shadow run and a canary before it decides
everything. If a check fails, the traffic goes back by itself. I built the pipeline, the monitoring,
the rollout and a console for analysts, and a demo shows the whole loop in about 12 minutes.

## 2-minute walkthrough

1. **The problem.** A fraud model is outdated from the day it goes live, because fraudsters adapt.
   The labels that show it arrive weeks later. Replacing the model by hand is slow, and replacing it
   automatically is dangerous.
2. **Scoring.** One consumer handles each event from start to end: validate, skip repeats, read the
   card's history, compute 15 features, pick a model, score, store the decision, update the history,
   commit. The commit is last, so a crash repeats an event and never loses one.
3. **The model.** LightGBM, trained on 2019 and tested on April to June 2020. Card history and
   tuning lift PR-AUC from 0.903 to 0.982, and most of that is the history. The threshold is the one
   with the lowest cost in dollars.
4. **Monitoring.** Two drift signals look at features and scores each week. A third one looks at the
   share of fraud that was caught, once labels arrive. A new fraud tactic showed only in the third.
5. **Release.** The new model must beat the champion on the latest labelled days. It then scores in
   shadow, decides 10%, 50% and 100%, and becomes champion.
6. **The result.** In the full demo, a new tactic pushed the caught share of fraud from 0.96 to
   0.03. The system retrained twice, rejected the first model, released the second, and reached
   0.67.
7. **The limits.** The data is simulated, everything runs on one machine, and nothing is on AWS yet.

## Deep dives

### Time-based split

- **Problem:** a random split puts payments of the same fraud burst into training and test. The
  model then knows the answers, and the score is too good.
- **What I built:** four periods in a row: 12 months to train, 3 to tune, 3 to test, 6 to replay as
  the live stream. A profile has only start dates, so periods cannot overlap or leave a gap.
- **Trade-off:** the periods have different fraud rates, 0.38% to 0.65%, so their scores are not
  directly comparable. The model is also never trained on the latest months.
- **File to open:** `src/fraudstream/data/time_split.py`, with the dates in `config/split.yaml`.

### Point-in-time features

- **Problem:** a feature such as "payments in the last hour" is wrong if it counts the payment being
  scored or a later one. Offline scores rise, and live scores do not.
- **What I built:** `compute_features` is a pure function of the event and the card's state before
  it. `update_state` adds the event only afterwards. A test recomputes random rows from earlier rows
  only.
- **Trade-off:** the batch build goes through the rows one by one, 42 s for 1.85 million rows. A
  vectorized version would be faster, but it would be a second implementation.
- **File to open:** `src/fraudstream/features/feature_engineering.py`.

### Training/serving skew and the parity test

- **Problem:** if training and serving compute a feature differently, the model gets inputs that it
  has never seen. Nothing crashes; it is just wrong.
- **What I built:** one function for both paths, and a test that sends 5,000 events through the real
  scorer container and compares 75,000 values with the batch builder. All match within 1e-9. A
  second test sets the 1-hour window to 3,500 seconds in the scorer only, and the comparison must
  fail.
- **Trade-off:** a mistake in the shared function changes both sides equally. Unit tests with fixed
  numbers cover that.
- **File to open:** `tests/parity/test_feature_parity.py`.

### Single-consumer ordering

- **Problem:** scoring reads the card's history and then changes it. If two services do that, the
  score depends on which one is faster.
- **What I built:** one consumer does both, in a fixed order. Kafka messages have `card_id` as key,
  so all events of a card are in one partition and are handled in order by one process.
- **Trade-off:** scoring waits for the state update, and the number of partitions limits the number
  of scorers. Three scorers reached 422 events per second, 2.65 times one scorer and not 3 times.
- **File to open:** `src/fraudstream/streaming/scoring_consumer.py`.

### Idempotency and at-least-once delivery

- **Problem:** one event changes Postgres, Kafka and Redis. No transaction covers all three, and the
  process can die between any two.
- **What I built:** the offset is committed last, so a crash repeats the event, and every write can
  be repeated. The decision is inserted once. The card state and the mark "processed" change in one
  Redis transaction, so a retry never counts an event twice.
- **Trade-off:** the `decisions` topic can have a message twice after a crash, so its readers must
  accept repeats. Exactly once holds for the table, not for the topic.
- **File to open:** `tests/unit/streaming/test_scoring_consumer.py`, which stops the consumer before
  and after each write.

### Cost-based threshold

- **Problem:** 0.5 is not a meaningful threshold. A missed fraud costs $531 on average, and an
  annoyed customer costs much less.
- **What I built:** every threshold from 0.01 to 0.99 is priced: the amount of the missed fraud plus
  $15 for each false decline. The cheapest one becomes a tag of the model version. The gate uses the
  same function, so training and release have one goal.
- **Trade-off:** the $15 is an assumption, and the threshold depends on it. A bank would measure it.
- **File to open:** `src/fraudstream/training/thresholds.py`, with the price in `config/model.yaml`.

### Delayed labels

- **Problem:** whether a payment was fraud is known only after a chargeback. A test that uses the
  label at once shows a system that cannot exist.
- **What I built:** each label has a time from which it may be used, 30 days after the payment in
  event time. Live metrics and retraining read only released labels.
- **Trade-off:** a new tactic was noticed 34 days after its start, and 30 of these are the delay.
  The first retraining comes too early to learn it, and the gate rejects the result.
- **File to open:** `src/fraudstream/monitoring/label_join.py`.

### Natural and adversarial drift

- **Problem:** two different things are called drift. In December, everyone buys more, so many
  features move, and the model stays good. When fraudsters adapt, less than 1% of the rows change,
  and the model becomes useless.
- **What I built:** three signals, of which one is enough: the share of drifted features, the shift
  of the scores and the caught share of fraud. December moved 60% of the features, with a caught
  share of 0.95 or more. The injected tactic had moved 7% of them when the caught share fell below
  its limit.
- **Trade-off:** the signal that sees an adversary depends on labels, so it is late. December starts
  a retraining that may not be needed; the gate decides whether its model is used.
- **File to open:** `src/fraudstream/monitoring/retrain_trigger.py`.

### Promotion gate

- **Problem:** a retrained model is newer, not better. Without a check, bad data becomes a bad model
  in production.
- **What I built:** both models score the same latest labelled days. The new one must have a higher
  PR-AUC, lose nothing much in any category or part of the day, cost less, and decline at most 1
  percentage point more legitimate payments.
- **Trade-off:** my first rule allowed no extra false declines at all. It blocked a model that
  caught 76% of the new fraud instead of 10%, so I replaced it with cost and a limited rise. Several
  promotions in a row can still add up.
- **File to open:** `src/fraudstream/training/promotion_gate.py`, and
  [ADR-0047](decisions.md#adr-0047-promotion-gate-on-cost-and-the-rise-of-false-declines).

### Shadow and canary in the scorer

- **Problem:** offline tests do not show how a model behaves on live traffic, or how fast it is.
- **What I built:** in shadow mode, the challenger scores each event and decides nothing. Then it
  decides those events whose hash of `trans_num` is below the canary share. A retry gets the same
  model, and the share changes in Redis without a restart.
- **Trade-off:** the split is by payment and not by card, so one customer can meet both models. In
  return, a few busy cards cannot distort the share. An error in shadow mode is only counted. If a
  challenger fails on an event that it must decide, scoring stops until the rollback, up to 2
  minutes.
- **File to open:** `src/fraudstream/serving/model_router.py`.

### Rollback

- **Problem:** a bad model costs money every minute, also at night.
- **What I built:** every end of a rollout except a promotion takes one path: the canary share goes
  to 0 and the reason is stored. It covers a failed health check, a scorer that no longer makes
  progress, and an error of the rollout itself. The champion is never touched before the end, so
  there is nothing to restore.
- **Trade-off:** the check comes at the end of a step. At 10%, a bad model decides a tenth of the
  traffic for 3 simulated days. A shorter step has fewer decisions and gives more false alarms.
- **File to open:** `src/fraudstream/pipelines/rollout_events.py`.

### Label selection bias

- **Problem:** analysts judge mostly what the model has flagged. A model trained on their verdicts
  learns to agree with the old one, and never sees the fraud that both missed.
- **What I built:** verdicts are stored under the source `analyst`, and chargebacks under
  `chargeback`. Metrics and training read only chargebacks. A test contradicts 20 labels in the
  console and checks that the training rows stay the same.
- **Trade-off:** the work of the analysts does not improve the model. My chargebacks also have a
  flaw: the replay knows the label of a declined payment too, which no bank would. A bank would
  approve a small random share of the suspicious payments to learn the truth about them.
- **File to open:** `tests/integration/test_console_api.py`.

### Managed or self-hosted on AWS

- **Problem:** the same design can run on managed services, for more money, or on one machine, with
  more work.
- **What I built:** the self-hosted variant, in Docker Compose and on a local Kubernetes cluster
  with probes, autoscaling and restricted pods. The images exist for arm64, so that cheaper AWS
  machines can run them. **There is no AWS deployment and no Terraform code yet.**
- **Trade-off:** by [list prices](results.md#aws-cost-estimate), one machine costs about $57 per
  month, and EKS, MSK, RDS and ElastiCache in their smallest sizes about $253. For a demo, one
  machine is enough. For real payments, I would pay for managed Kafka and Postgres first, because
  losing their data is the worst failure.
- **File to open:** `deploy/k8s/base/kustomization.yaml`.

### OIDC instead of stored keys

- **Problem:** a cloud key in the CI settings works from anywhere until someone deletes it. One
  leaked log is enough.
- **What I built:** CI has no stored key. Images go to the GitHub registry with the token of the
  job, which ends with it, and only this job may write packages. For AWS, the project's rule is
  GitHub OIDC: AWS trusts a short-lived token that names the repository and the branch. **That part
  is a rule, not code yet**, because there is no AWS deployment.
- **Trade-off:** OIDC needs a trust policy in AWS, and a policy that is too broad lets in every
  branch.
- **File to open:** `.github/workflows/build-and-push.yml`.

## Likely questions

**1. What would break at 100x traffic?** At 10,000 events per second, first the scorer: one handles
159, because each event waits for a Postgres commit and for Kafka. I would process the events of a
poll as a batch with one commit, before adding machines. Second, the 6 partitions, which allow only
6 scorers. A change of their number moves cards, so it has to happen before the growth. Third,
single-node Postgres and Redis: partition the table by day, and shard Redis by `card_id`, which
works because no feature needs two cards.

**2. How would you do this at a bank?** The loop stays, the surroundings change. A person signs off
a promotion, and an independent team validates models. A rule engine decides when the scorer does
not answer. Services run in several zones, with logins between them. The features grow by device,
merchant and account data. And a small random share of suspicious payments is approved, to get
unbiased labels.

**3. Why not SageMaker, EKS or MSK?** They solve problems that this project does not have, for about
4 times the price of one machine. A SageMaker endpoint would also not replace the scorer: the hard
part is the card state, the order of events and the routing, not the prediction. EKS and MSK become
worth it with several teams, or when an outage costs more than they do. The manifests and the Kafka
client would stay the same.

**4. What would you change with more time?** Batch the commits in the scorer. Give the console a
logout and a limit on login attempts. Deploy to AWS with OIDC. Test on real, delayed chargebacks,
which is the one thing I cannot simulate honestly.

**5. Is a PR-AUC of 0.982 realistic?** No. The data comes from a simulator, and its fraud follows
rules that a model can learn. On BAF, a second dataset that is made to be hard, the same code
reaches 0.15 to 0.21. What transfers is the system and the comparison with a baseline, not the
score.

**6. Why PR-AUC and not accuracy or ROC-AUC?** Only 0.5% of the payments are fraud, so approving
everything is 99.5% accurate. ROC-AUC looks good for the same reason. PR-AUC asks how many of the
flagged payments are fraud, which is what an analyst feels.

**7. Why LightGBM and not deep learning?** The inputs are 15 numbers and categories, where boosted
trees are strong. They score in about 4 ms on one thread and SHAP explains them exactly. A sequence
model could learn the card history itself, but it would need more data and a harder explanation.

**8. Do you have exactly-once processing?** For the decisions table and the card state, the effect
is exactly once. The delivery is at least once. I do not claim more, because no transaction covers
Kafka, Postgres and Redis together.

**9. What if Redis loses its data?** Every card looks new: counts are 0, and averages are unknown.
The scorer goes on with worse features. The state can be rebuilt by replaying the last 7 days,
except for the all-time average. Redis writes its log once per second, so a crash loses at most one
second.

**10. Why did drift detection miss the new fraud tactic?** It compares distributions over all
payments. Fraud is 0.4% of them, so even a complete change of the fraud moves no feature much. Only
labels show it, and therefore the system has a signal that uses them.

**11. Why did the gate reject the first retrained model?** At the first trigger, only a few days of
the new tactic had labels, and all of them were in the test period. The model could not have learned
it. Thirty days later, the training rows contained the new tactic (94 frauds in my measurement), and
in the demo the model of the second training passed.

**12. Why does the latency vary between runs?** At 100 events per second, the p99 was 43 ms, and
later 30 ms after Docker got more memory. One run had 8.79 s while other projects used the same
laptop. I publish all runs. A real service level needs machines of its own.

**13. How do you know that your tests can fail?** The parity test has a twin with a wrong window
that must fail. The rollback is tested with a model that is really bad, and with one that crashes
the scorer. The crash test stops the consumer at every step.

**14. Why simulated time?** A replay runs through months in minutes. Windows, label delays and
rollout steps follow the time of the events, so the results do not depend on the speed. A test
searches the code for reads of the wall clock, which only latency may use.

**15. What was your worst mistake?** The first gate forbade any rise of false declines. It sounded
safe, and it made the system unable to recover from a new tactic. I found it by running the whole
loop, not with a unit test. Now cost decides, with a limit on the rise.

## Resume bullets

- **Built a real-time fraud scoring service** on Kafka, Redis, Postgres and LightGBM with a p50 of
  18 ms and a p99 of 43 ms at 100 events per second, and 422 events per second with three scorers.
  Proof: [load test](results.md#load-test), `tests/integration/test_load_test.py`.
- **Raised PR-AUC from 0.903 to 0.982** on three unseen months of simulated payments, with
  point-in-time features from the history of each card. Proof: [training
  pipeline](results.md#training-pipeline),
  `tests/unit/features/test_batch_feature_builder.py::test_compute_feature_table_random_rows_equal_recomputation_from_prior_rows`.
- **Removed training/serving skew**: 75,000 of 75,000 feature values are equal in the running
  scorer and the batch pipeline.
  Proof: [feature parity](results.md#feature-parity),
  `tests/parity/test_feature_parity.py::test_scorer_logs_the_features_of_the_batch_builder`.
- **Made scoring safe against crashes**, with one decision per transaction after a kill at any step.
  Proof:
  `tests/unit/streaming/test_scoring_consumer.py::test_run_crash_at_any_step_then_restart_processes_every_event_once`
  and
  `tests/integration/test_scoring_consumer.py::test_killed_scorer_continues_after_restart_without_loss_or_repeat`.
- **Automated retraining on three signals**, with 0 false triggers in 152 simulated days of clean
  traffic and detection of a new fraud tactic 4 days after its first labels. Proof: [clean
  data](results.md#clean-data), [new tactic](results.md#with-tactic_shift),
  `tests/integration/test_retrain_trigger.py::test_trigger_tactic_shift_fires_on_capture_rate_and_retrains`.
- **Automated the release of models** with a gate, shadow mode and a canary. After a new tactic, the
  caught share of fraud recovered from 0.03 to 0.67 without a person. Proof: [scripted
  demo](results.md#scripted-demo),
  `tests/integration/test_rollout_pipeline.py::test_rollout_shifts_traffic_step_by_step_and_promotes`.
- **Built automatic rollback** that stopped a bad model at 10% of the traffic, 9 ms after the failed
  health check. Proof: [rollback](results.md#rollback),
  `tests/integration/test_rollout_pipeline.py::test_forced_bad_challenger_is_rolled_back_at_ten_percent`.
