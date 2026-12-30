# Decisions

Purpose: record each design choice, what else was considered, and what it costs.

## ADR-0001: One scoring consumer per event

### Context

Scoring reads a card's history and then adds the new event to it. If separate processes do these
steps, the score depends on which one runs first.

### Decision

One consumer handles each event in this order: validate, dedupe on `trans_num`, read card state,
compute features from prior events only, pick the model, score, write the decision, update card
state, advance the simulation clock, commit the offset. The decision goes to Postgres with
`ON CONFLICT DO NOTHING` and to the `decisions` topic.

### Alternatives considered

- A separate feature-updater consumer: scales on its own, but can race with scoring.
- Kafka transactions across all steps: they do not cover Postgres or Redis.

### Consequences

- An event never counts itself in its own features.
- A crash can replay an event, so every write must be safe to repeat.
- Scoring latency includes the state update.

## ADR-0002: One home for feature logic

### Context

Training builds features in batch and scoring builds them per event. Two implementations drift
apart, and the model then sees different inputs in production.

### Decision

Feature logic lives only in `src/fraudstream/features/feature_engineering.py`. The batch builder
and the stream consumer both call it.

### Alternatives considered

- SQL or pandas for batch and Python for streaming: faster batch builds, but two versions to keep
  equal.
- A feature store product: adds a service to run for one model.

### Consequences

- Parity tests can compare both paths on the same events.
- Batch builds are limited to logic that also works one event at a time.

## ADR-0003: Event time only

### Context

The stream replays historical data faster than real time, so wall-clock time says nothing about
when a transaction happened.

### Decision

`fraudstream.sim_clock.SimClock` drives windows, label delays, drift windows and rollout durations.
Wall-clock time is used only for latency metrics.

### Alternatives considered

- Wall-clock time: simple, but results change with replay speed.
- Kafka message timestamps: they record when the replayer sent the event.

### Consequences

- A replay gives the same windows at any speed.
- Time stops when no events arrive, so nothing may wait on the clock alone.

## ADR-0004: Hash-based canary routing

### Context

A canary sends a small share of traffic to the challenger. A retried event must reach the same
model, and the share must change without a restart.

### Decision

The scorer picks the challenger if and only if `int(sha256(trans_num), 16) % 100 < canary_pct`.
`canary_pct` is stored in Redis.

### Alternatives considered

- Random choice per event: a retry can switch models.
- Routing by `card_id`: keeps a card on one model, but a few busy cards can skew the split.

### Consequences

- Routing can be recomputed later from `trans_num` and the percentage.
- One card can be scored by both models during a canary.

## ADR-0005: Transactions keyed by card

### Context

Card features depend on the order of that card's events. Kafka keeps order only within a partition.

### Decision

Messages on the `transactions` topic use `card_id` as the key.

### Alternatives considered

- No key: spreads load evenly, but loses order per card.
- Keying by merchant: keeps the wrong order for card features.

### Consequences

- Each card's events arrive in order at one consumer.
- Very active cards can load one partition more than others.
- Adding partitions later moves cards, so the count should be set early.

## ADR-0006: Time-based splits and no raw card numbers

### Context

Random splits let a model train on events that happen after the ones it is tested on. Card numbers
are sensitive and the model does not need them.

### Decision

All splits are by time. Data, messages, tables and logs use `card_id`, never the raw card number.

### Alternatives considered

- Random or stratified splits: steadier fraud rates, but they leak the future.
- Masked card numbers: still partly identifying, and can collide.

### Consequences

- Test scores reflect how the model is used: trained on the past, scoring the future.
- The fraud rate can differ between splits.

## ADR-0007: Models selected by MLflow alias

### Context

Promotion and rollback must change the live model without a code change. A threshold is only valid
for the model it was tuned on.

### Decision

The scorer loads models through the MLflow aliases `champion` and `challenger`. Thresholds are tags
on the model version and are never hard-coded.

### Alternatives considered

- Fixed version numbers in config: every promotion needs a deployment.
- Thresholds in `config/`: can fall out of step with the model.

### Consequences

- Rollback moves an alias, and the matching threshold moves with it.
- A model version without a threshold tag cannot be served.

## ADR-0008: Required connection settings without defaults

### Context

A default such as `localhost` hides a missing variable until the first connection fails, or
connects a process to the wrong service.

### Decision

`Settings` requires every connection value. Factories in `fraudstream.clients` take a `Settings`
object. A test fails if other code constructs these clients.

### Alternatives considered

- Local defaults: less setup, but mistakes surface late.
- Factories that read the environment themselves: shorter calls, but harder to test.

### Consequences

- A missing variable stops the process at startup and names the variable.
- Local runs need a `.env` file.

## ADR-0009: Locked tool versions for hooks and Make

### Context

If hooks and `make lint` use different versions of a tool, one can pass while the other fails.

### Decision

Ruff and mypy hooks run through uv, so they use the versions in `uv.lock`. The Makefile pins jscpd
and markdownlint-cli2, which are Node tools run with npx.

### Alternatives considered

- The published Ruff and mypy hooks: need no uv, but keep a second version number.
- A root `package.json` for the Node tools: not part of the repository layout.

### Consequences

- Upgrading Ruff or mypy means changing one lock file.
- npx downloads the Node tools on first use. Their own dependencies are not locked.

## ADR-0010: One Compose stack for local services

### Context

The project needs a Kafka broker, Redis, Postgres, MLflow, Prefect, Prometheus and Grafana on a
developer laptop. Redis, Redpanda, MLflow and Prefect run without a login.

### Decision

One `docker-compose.yml` runs all of them with pinned tags, health checks and named volumes. Ports
are published on 127.0.0.1 only. Redpanda runs as a single node in `dev-container` mode. MLflow and
the application share one Postgres server but use separate databases, `mlflow` and `fraud`. Prefect
keeps its own SQLite file. The database init script is inline in the Compose file.

### Alternatives considered

- Apache Kafka: the reference broker, but it needs a JVM and starts more slowly.
- One Postgres server per application: better isolation, but more memory.
- Ports open on all interfaces: reachable from other devices, but so are services without a login.

### Consequences

- `make up` returns only when every service is healthy, so checks can run right after it.
- `dev-container` mode can lose Kafka data if the machine stops suddenly.
- `make down` keeps data. The init script runs again only after the volumes are deleted.

## ADR-0011: MLflow image built from the project lock file

### Context

An MLflow client and server with different versions can disagree on the API. A plain `pip install`
in the image also leaves MLflow's own dependencies unpinned.

### Decision

The `mlflow-server` dependency group lists MLflow and the Postgres driver. The image installs only
that group from `uv.lock`. The server proxies artifacts, so clients need only its URL.

### Alternatives considered

- The official MLflow image: nothing to build, but its version is a second number to keep in step.
- Installing the whole project: no extra group, but it adds packages the server never uses.
- Clients writing to a shared folder: no proxy load, but host and container paths differ.

### Consequences

- Upgrading MLflow in `uv.lock` upgrades the client; rebuild the image to upgrade the server.
- Any change to `uv.lock` or `pyproject.toml` reinstalls the packages on the next build.

## ADR-0012: One in-process clock that never moves backwards

### Context

Windows, label delays and rollouts need one meaning of "now" (ADR-0003). Events from different
partitions can arrive slightly out of order, and several threads can read the time.

### Decision

`SimClock` keeps the latest event time it has seen, in UTC, behind a lock. An earlier time changes
nothing. Reading it before the first event raises `ClockNotStartedError`, and a time without a
timezone is rejected. Each process shares one instance, `sim_clock`. A test scans the syntax tree of
`src/` and fails on wall-clock reads outside `serving/` and `monitoring/metrics.py`.

### Alternatives considered

- Returning `None` or 1970 before the first event: no exception, but wrong windows go unnoticed.
- A clock in Redis: shared by all processes, but adds a network call per event.
- A text search for `datetime.now`: shorter, but misses import aliases and flags comments.

### Consequences

- One event with a time far in the future moves the clock for good, so validation must come first.
- Other processes do not see the scorer's clock and need the time from stored data.

## ADR-0013: Synthetic test fixture kept in Git

### Context

Unit tests need Sparkov-shaped data with fraud a model can learn. The real files are large and are
not in the repository.

### Decision

A seeded generator that uses only the standard library writes `sparkov_small.csv`. Both are in Git,
and a test compares their bytes. The seed is a constant in the generator, because `config/` holds
settings for the pipeline, not for test data.

### Alternatives considered

- A sample of the real data: more realistic, but random rows break each card's history.
- Generating the file on each test run: nothing to store, but changes to the data go unseen.
- NumPy or Faker: less code, but an upgrade can change the output.

### Consequences

- The repository grows by 4.4 MB, and again by the compressed size each time the data changes.
- Fraud is easier to find than in real data, so scores on the fixture say nothing about the model.

## ADR-0014: Keyed hash for card_id

### Context

`card_id` must be the same in every run but must not reveal the card number (ADR-0006). There are
few enough possible card numbers to hash them all and look up the result.

### Decision

`card_id` is the HMAC-SHA256 of the card number, keyed with `CARD_ID_SALT`. The salt is a required
setting without a default. Ingestion reads card numbers as text and drops them with the name and
street columns.

### Alternatives considered

- Plain SHA-256: needs no secret, but anyone can test guesses against it.
- Random identifiers with a lookup table: nothing to guess, but the table holds the card numbers.
- Encryption: reversible, and nothing needs the number back.

### Consequences

- A new salt changes every `card_id`, so data ingested before no longer matches.
- Anyone with the salt can test guesses, so it must stay as private as a password.
- City, job, date of birth and coordinates remain, so the output is pseudonymous, not anonymous.

## ADR-0015: Datasets downloaded with the locked Kaggle CLI

### Context

The datasets are too large for Git. An interrupted download can leave files that look complete.

### Decision

`make data` runs the Kaggle CLI, a development dependency in `uv.lock`. Each dataset goes to a
`.partial` folder that gets its final name when the download succeeds. A folder that exists is
skipped.

### Alternatives considered

- `uvx kaggle`: keeps the project smaller, but leaves the tool's own dependencies unlocked.
- Checking for each file by name: catches a deleted file, but not one cut short.

### Consequences

- To download a dataset again, delete its folder first.
- An empty `data/raw` or `data/baf` also counts as present.

## ADR-0016: Table validation with one report per failure

### Context

A bad table should stop the pipeline early, with enough detail to find every bad row. Error messages
can end up in logs, so they should not carry data values.

### Decision

`TxnSchema` is a Pandera model, and `validate` runs all its checks before it raises. The error names
the failed checks and their counts; rows and values go to one CSV file. The file is named after the
latest event time in the table, because pipeline code may not read the wall clock (ADR-0003).

Categories are in `config/categories.yaml` and are read when the module is imported. The numeric
limits are constants next to the schema: they define valid data and are not tuned.

### Alternatives considered

- Stop at the first failed check: faster on bad data, but each run reveals only one problem.
- Wall-clock file names: show when the check ran, but need an exception to the event-time rule.
- Convert columns to the expected type: accepts more tables, but hides mistakes in earlier stages.

### Consequences

- The report name does not tell when validation ran; the file's modification time does.
- A new category fails validation until it is added to the config file.
- Reports pile up in `logs/validation` until someone deletes them.
- Importing the module fails outside the repository root, where `config/` is not found.

## ADR-0017: Split boundaries as start dates in config

### Context

ADR-0006 requires splits by time. The real data covers two years and the test fixture 60 days, so
they need different boundaries. A gap or overlap between splits would lose rows or leak the future.

### Decision

`config/split.yaml` holds one profile per dataset, with only the first day of each split. A split
ends where the next one starts, and `replay` has no end. `split_by_time` raises if a row comes
before `train` or if a split would be empty.

### Alternatives considered

- A start and an end for each split: easier to read, but the two can leave gaps or overlap.
- Fractions of the rows: fit any dataset, but the boundaries move whenever the data changes.
- Return empty splits: accepts partial data, but the wrong profile would go unnoticed.

### Consequences

- Gaps and overlaps cannot be configured.
- The caller names the profile; nothing detects it from the data.
- A table that covers only part of the period cannot be split.
- Boundaries fall on midnight UTC, so one night of activity can span two splits.

## ADR-0018: SQLite file as the offline MLflow store

### Context

Tests must log runs without a server. MLflow 3.19 refuses its old folder store (`./mlruns` with one
file per value) unless an environment variable turns it back on, because it no longer maintains it.

### Decision

`--offline` logs to `mlruns/mlflow.db`, a SQLite file, and keeps artifacts in `mlruns/artifacts`.
Git ignores the folder. Offline runs need no `.env`. The choice of store is in `clients/mlflow.py`.

### Alternatives considered

- The folder store with `MLFLOW_ALLOW_FILE_STORE=true`: plain files, but on an unmaintained path.
- A mocked MLflow client: faster tests, but they would not prove that a logged model loads.

### Consequences

- The offline store has a model registry too, so later tasks can test aliases without a server.
- Creating the SQLite tables adds a few seconds to the first offline run.
- MLflow's logging functions use one store per process, so tests must reset it.

## ADR-0019: Untuned baseline on raw features

### Context

Later models need a score to beat. The score is only useful if it is simple, repeatable and not
fitted to the data it is measured on.

### Decision

The baseline is LightGBM on six features that need no card history. Its settings and seed are in
`config/model.yaml`. The number of trees is fixed, and fraud rows get no extra weight. LightGBM runs
in deterministic mode. The model is a native `Booster`, which MLflow stores as text.

### Alternatives considered

- Early stopping on `val`: picks a good number of trees, but `val_pr_auc` would then be too high.
- Weighting fraud rows: common for rare classes, but it distorts the predicted probabilities.
- The scikit-learn wrapper `LGBMClassifier`: familiar, but it is stored as a serialized Python
  object.

### Consequences

- The gain from card history and tuning can be measured against `val_pr_auc`.
- The same data, seed and LightGBM version give the same score.
- The model stores its category list, so a new category needs retraining.

## ADR-0020: scikit-learn pinned to 1.8.0

### Context

Windows Smart App Control blocks `_pairwise_fast`, a compiled file in scikit-learn 1.10.0. Importing
`sklearn.metrics` then fails, and with it training and `make verify`. Every command must work on
Windows and in Linux CI.

### Decision

`pyproject.toml` requires exactly `scikit-learn==1.8.0`, which loads on the same machine.

### Alternatives considered

- Turning off Smart App Control: works at once, but weakens protection of the whole computer.
- Developing in WSL2: keeps 1.10.0, but moves the whole setup to Linux.
- Computing PR-AUC in this project: avoids the import, but duplicates a tested function.

### Consequences

- Windows and Linux use the same version.
- Fixes in newer versions do not arrive until someone changes the pin and tests it on Windows.
- Smart App Control can still block a file of another package.

## ADR-0021: pandas pinned to 3.0.6

### Context

pandas 3.1 removed a private function that Evidently imports, so `import evidently` failed with
pandas 3.1.2. On 2026-12-22 the newest Evidently, 0.7.23, still had the problem. Its metadata sets
no upper limit on pandas, so the lock file accepted the pair. No code imported Evidently yet, so no
test failed.

### Decision

`pyproject.toml` requires exactly `pandas==3.0.6`, the latest version before 3.1, and the latest
`pandas-stubs` for pandas 3.0. A smoke test runs an Evidently drift report on the test fixture.

### Alternatives considered

- A newer Evidently: preferred, but none supports pandas 3.1. The fix is an open pull request,
  [evidently#1978](https://github.com/evidentlyai/evidently/pull/1978).
- pandas 2.3.3: passes every check too, but gives up pandas 3 for no gain.
- Replacing the missing function at import time: keeps pandas 3.1, but patches private code of
  pandas.
- Computing drift with SciPy: needs no Evidently, but adds drift code and reports to maintain.

### Consequences

- `val_pr_auc` of the baseline is the same as with pandas 3.1.2.
- Ingestion sets the unit of `ts` to the microseconds that `TxnSchema` requires, because the default
  unit differs between pandas versions.
- Evidently does not declare support for pandas 3, so other parts of it may still fail.
- Fixes in pandas 3.1 do not arrive until an Evidently release supports it and someone changes the
  pin.
- An upgrade that breaks the pair again fails the unit tests.
- Since the drift pipeline uses Evidently, `pyproject.toml` pins it too, to 0.7.23 (ADR-0043).

## ADR-0022: Card history as a pure function over a small state

### Context

The batch builder and the scoring consumer must compute equal features (ADR-0002). The consumer
keeps one state per card in Redis and may process a message again after a crash.

### Decision

`compute_features` reads the transaction and a `CardState` and changes neither. `update_state`
returns a new state. The state keeps every transaction of the last 7 days, and each window is
computed from that list. The average amount covers the card's whole history, from a count and a sum.

Times are Unix seconds in the state. A transaction carries a timezone-aware datetime, as in
`TxnSchema`; one without a timezone raises `DataValidationError`.

### Alternatives considered

- Running totals per window: faster to read, but every total needs its own eviction, and rounding
  errors add up.
- Changing the state in place: avoids a copy, but a failed write would leave a state that already
  counts the transaction.
- Pandas rolling windows for the batch: faster, but a second implementation of the same features.

### Consequences

- Each transaction costs time in proportion to the card's transactions of the last 7 days.
- Transactions of one card must arrive in event-time order. The function does not check this.
- A longer window needs more history than the state holds, so card states must be rebuilt.
- Earlier transactions with the same time count as prior, in the order they arrive.

## ADR-0023: Card state as JSON in Redis with an 8-day expiry

### Context

The scoring consumer needs the state of a card before each transaction and must find it again after
a restart. Batch jobs need the same features without a server.

### Decision

A `StateStore` protocol has two implementations: `InMemoryStore`, a dictionary, and `RedisStore`,
one JSON value per card at `card:{card_id}`. Every write sets the expiry to 8 days, one more than
the longest window. One test compares their features over 1,000 events, with fakeredis in `make
verify` and with the real Redis in `make verify-stack`.

`process` stores the state before it returns. The scoring consumer must write its decision before
the state (ADR-0001), so it calls the separate steps instead.

### Alternatives considered

- A Redis sorted set of events per card: adds an event without rewriting the rest, but reading and
  updating a state takes several commands, and the format differs from `CardState`.
- Pickle or MessagePack: smaller, but not readable in `redis-cli`, and pickle can run code when
  loaded.
- No expiry: keeps lifetime averages, but also the states of cards that never return.

### Consequences

- Each transaction rewrites the card's events of the last 7 days.
- Redis counts the 8 days in wall-clock time, an exception to ADR-0003. A replay faster than real
  time expires states later than event time would, which changes no window.
- An expired card also loses `secs_since_last` and its lifetime average, while `InMemoryStore` keeps
  them. Features then differ from a batch build.
- Keys also expire while Redis is stopped. After a pause of more than 8 days, replay from the start.
- Two writers for one card would overwrite each other. Keying `transactions` by `card_id` prevents
  this (ADR-0005).

## ADR-0024: Feature table built row by row and cached by input hash

### Context

Training needs the card-history features of every transaction, equal to what the scoring consumer
will compute. Building them for the full data takes most of a minute, and tuning reads them many
times.

### Decision

The batch builder passes each row, in order of `ts` and then `trans_num`, through `process` with an
`InMemoryStore`. It writes one Parquet file, named after the SHA-256 of the input file, the split
profile name and its boundaries. An existing file is reused. A new file gets its final name only
when it is complete.

### Alternatives considered

- Pandas rolling windows: faster, but a second implementation of the features (ADR-0002).
- One process per group of cards: faster, but more code for a job that runs once per dataset.
- Modification time as the key: no hashing, but a new copy of the same data causes a rebuild.
- The feature code in the key: prevents stale tables, but any edit there, even to a comment, causes
  a rebuild.

### Consequences

- A test recomputes 100 random rows from prior rows only and requires exact equality.
- After a change to the feature code, old tables must be deleted by hand.
- The features do not depend on the profile, so two profiles store the same table twice.
- Tables of earlier inputs stay on disk until someone deletes them.
- `InMemoryStore` never expires a state, so a card that pauses for more than 8 days can get other
  values here than from Redis (ADR-0023).

## ADR-0025: Metrics per category and part of the day

### Context

One overall score can hide a weak spot. Later stages need to compare models per slice.

### Decision

`evaluate` reports PR-AUC and the recall at a false positive rate of at most 1%, overall, per
category and per 6-hour part of the day in UTC. It writes the same content to `slices.json`. Each
slice gets its own score threshold for the recall. If a slice has only fraud or only legitimate
transactions, its metrics are `null`, but its row counts are still reported.

### Alternatives considered

- Consecutive 6-hour periods: show changes over time, but `val` alone has over 360 of them, with
  about three fraud rows each.
- One threshold for all slices: closer to serving, but a slice with higher scores would then exceed
  1% false positives.
- Leaving out slices without fraud: shorter, but a missing category would look like an error.
- 0 instead of `null`: easier to compare, but reads as a model that catches nothing.

### Consequences

- Readers of `slices.json` must handle `null`.
- Slices with few fraud rows give unstable values, so read them together with `fraud_rows`.
- The PR-AUC of random scores equals the fraud rate, which differs per slice. Compare a slice with
  the same slice of another model, not with other slices.

## ADR-0026: Decline threshold with the lowest dollar cost

### Context

Missed fraud and false declines cost different amounts, so a fixed threshold such as 0.5 has no
business meaning.

### Decision

A missed fraud costs its amount, and a declined legitimate transaction costs `fp_cost`, 15 dollars.
`choose_thresholds` tries 0.01 to 0.99 in steps of 0.01 and keeps the cheapest value as the decline
threshold. If several cost the same, it keeps the lowest. The review threshold is `review_fraction`,
0.5, of the decline threshold. Both settings are in `config/model.yaml`. A score equal to a
threshold counts as above it.

### Alternatives considered

- The threshold with the best F1 score: needs no cost, but treats a fraud of 5 dollars like one of
  900.
- A cost in proportion to the declined amount: plausible, but needs data on lost customers.
- Every distinct score as a candidate: finds the exact minimum, but fits the noise of `val` more
  closely.

### Consequences

- The 15 dollars are an assumption, and the threshold depends on it.
- Fraud that goes to review counts as missed, and reviews cost nothing in this model.
- The scorer must also decline at a score equal to the threshold.
- The dollars are measured on the data the threshold was chosen on, so they are optimistic. Use
  `holdout` for a fair estimate.

## ADR-0027: Training pipeline that fits on train and tests on holdout

### Context

Tuning, thresholds and the final test each need rows the model has not learned from. The scorer
needs every model version to carry its own thresholds.

### Decision

One Prefect flow runs all steps. Optuna's TPE sampler tries 30 parameter sets, starting with the
baseline's values. Each trial fits on `train` and stops when PR-AUC on `val` no longer improves. The
final model uses the best parameters and number of trees, again on `train` only. The thresholds come
from `val`, and the metric tags come from `holdout`. `false_decline_rate` is the share of legitimate
transactions that the decline threshold turns away.

Version and tags are created in one call. The version gets no alias; the promotion gate sets those.
The feature cache of ADR-0024 is the only cache, so Prefect's own is off.

### Alternatives considered

- Final fit on `train` and `val`: uses newer data, but the thresholds would then be chosen on rows
  the model has learned, or belong to a different model.
- Thresholds from `holdout`: `false_decline_rate` would then be optimistic.
- Cross-validation over time: steadier scores, but several times the training time.
- Keeping the best trial's model: saves one fit, but every trial's model must be held or stored.
- Prefect's task cache: needs a hash of every table passed between tasks.

### Consequences

- The model has not seen the three months of `val`, so it is older than it could be.
- `val` picks the parameters, the number of trees and the thresholds, so its scores are optimistic.
- Comparing many versions on the same `holdout` slowly makes that score optimistic too.
- A test checks that the final model gives the same `val` score as the best trial.
- `--offline` needs neither the MLflow nor the Prefect server.

## ADR-0028: Promotion gate against the champion on the same holdout

The rule on the false decline rate was replaced by
[ADR-0047](#adr-0047-promotion-gate-on-cost-and-the-rise-of-false-declines). The rest still
applies.

### Context

A retrained model can be worse than the live one, overall or only for some transactions. Metrics
stored with an old version may come from other data, so they are not comparable.

### Decision

The training flow ends by scoring the champion and the new version on the same `holdout`. The new
version must gain at least 0.005 PR-AUC, lose at most 0.03 in any category or part of the day, and
not raise the false decline rate. Each model declines at its own threshold tag. The gate returns
every reason, not only the first, and the MLflow run stores them as tags. `champion` moves only
after a pass.

If there is no champion, the lowest version number becomes champion. The flow loads the new version
by its number and does not set `challenger`.

### Alternatives considered

- Comparing the metric tags of both versions: no scoring, but wrong as soon as `holdout` changes.
- Setting `challenger` before the gate: the scorer sends canary traffic to that alias, so a rejected
  model could receive live transactions.
- Ignoring slices with few fraud rows: fewer false alarms, but hides the loss of a rare category.
- Accepting any gain: promotes models whose gain is only noise.

### Consequences

- Retraining on unchanged data is always rejected with `pr_auc`, and since ADR-0047 also with
  `cost`.
- Slices with only fraud or only legitimate transactions are not compared.
- A slice with few fraud rows can fall by more than 0.03 by chance and block a good model. In the
  Sparkov `holdout`, `travel` has 16.
- The first champion is not compared with anything.
- `holdout` must be newer than the training data of both models, or the comparison favours the one
  that has seen it.

## ADR-0029: Replayer that sends events without labels and stores the labels first

### Context

The stream must look like live traffic, where nobody knows yet which transactions are fraud. Later
stages still need the labels, but only after a realistic delay. A replay can also be stopped and
started again.

### Decision

The replayer builds each message from `TransactionEvent`, which has no `is_fraud` field and rejects
unknown ones. The labels of the whole selection go to Postgres in one transaction before the first
message is sent. `available_at` is `ts` plus 30 days, so readers must compare it with event time.
Labels that exist are kept. (Since ADR-0045, a label that differs is replaced.)

Before anything is written, the replayer checks that the topic exists with the right number of
partitions. Pauses between events are the gaps in event time divided by `--speed`. The header
`sent_at` is the only wall-clock value.

### Alternatives considered

- Writing each label when it becomes available: realistic, but needs a second process that follows
  event time.
- Writing labels after sending: a crash in between leaves transactions on the stream without labels.
- Event time as the Kafka message timestamp: Kafka deletes old messages by that timestamp, so
  events from 2020 could be deleted soon after they arrive.
- Letting the broker create the topic: it would get one partition.

### Consequences

- A reader that ignores `available_at` sees labels from the future.
- Replaying the same days sends them again, so the scoring consumer must drop repeats.
- A changed `delay_days` affects labels that exist only once their days are replayed (ADR-0045).
- The messages carry every ingested column, including the birth date, job and city of the card
  holder.

## ADR-0030: Topics created with rpk, tables with numbered SQL files

ADR-0036 replaces rpk with the Kafka API. The rest still applies.

### Context

The topics and tables must be the same on every machine, and creating them twice must be harmless.
The host has neither rpk nor psql installed.

### Decision

`streaming/topics.py` holds every topic name and partition count. `make topics` runs rpk in the
Redpanda container with `--if-not-exists`, then fails if a topic has another number of partitions.

`make migrate` runs the files in `migrations/` that are not listed in the table `schema_migrations`,
in one database transaction and under a lock. The code is in `clients/postgres.py`.

### Alternatives considered

- Alembic or another migration tool: adds a dependency for a few SQL files.
- SQL files in the init folder of the Postgres image: they run only when the volume is empty.
- Topic names in the Makefile: a second home that could differ from the code.
- Adding partitions to a topic that has too few: moves cards to other partitions, which breaks the
  order of their events.

### Consequences

- There are no down migrations; a mistake is corrected with a new file.
- An applied file must not be edited, and nothing checks that.
- Statements that cannot run in a transaction, such as `CREATE INDEX CONCURRENTLY`, do not work.
- `make topics` works only with the Compose stack.

## ADR-0031: Commit last, with every earlier step safe to repeat

### Context

One event changes four systems: Postgres, the `decisions` topic, Redis and the Kafka offset. No
transaction covers them all, and the process can die between any two. An event must not get lost,
and it must not count twice in the state of its card.

### Decision

The scorer writes in a fixed order and commits the offset last. A crash therefore always leads to a
retry of the same event, and each write is safe to repeat:

| Crash after | State of the systems | What the retry does |
| --- | --- | --- |
| Nothing written | Unchanged | Everything |
| Decision row | Row exists, card state is old | Same features; the insert does nothing; the rest runs |
| Decision message | As above, and the message is sent | Sends the message again; the rest runs |
| Redis transaction | Everything is written | Finds `processed:{trans_num}`, only commits |

The card state and `processed:{trans_num}` change in one `MULTI`/`EXEC`. If they were separate, a
crash between them would count the event twice or not at all. They come after the decision: the
other way round, a crash would mark an event as processed that has no decision.

If the row exists, the scorer sends the stored decision, not the new one. The model may have changed
in between, and the topic must agree with the table.

The scorer waits for Kafka to accept each message, and any error ends the process. Docker restarts
it. Only an invalid event is not an error: it goes to `transactions.dlq` and its offset is
committed.

An invalid message can fit on `transactions` but not on the DLQ, because the `error` header makes it
larger, or because its sender compressed it. The scorer then sends the first 10,000 bytes and the
position of the original.

### Alternatives considered

- Raising Kafka's size limits for the DLQ: only moves the limit, as compressed messages have no
  fixed size.
- Auto-commit: can commit an event that was never scored.
- The state first, then the decision: a crash in between loses the decision.
- Kafka transactions: do not cover Postgres or Redis.
- Card state in Postgres, in the same transaction as the decision: one atomic write, but slower
  reads for every event.
- Committing in batches: faster, but repeats more events after a crash.

### Consequences

- The table has each transaction once. The topics `decisions` and `transactions.dlq` can repeat a
  message after a crash, so their readers must accept repeats.
- Each event waits for Postgres and twice for Kafka, which limits one scorer to about 145 events per
  second. More scorers can share the 6 partitions.
- A transaction repeated after more than 14 days of real time counts in the card state again. Its
  decision row stays as it was.
- If a scorer hangs for over 5 minutes, Kafka gives its partitions to another one. When it wakes
  up, it can overwrite one card state with an older one. This needs two scorers.
- This covers a crash of the scorer, not of Redis. Redis writes its file to disk once per second, so
  if Redis or the machine dies, card states can lack the last second of committed events.
  `--appendfsync always` would close the gap, at the cost of a disk write per event.
- The rest of an oversized invalid message exists only on `transactions`, until Kafka deletes it
  there.
- With a backlog, Kafka delivers one partition after another. Each card stays in order, but the
  clock can run far ahead of events that wait in other partitions.
- An event that Redis or Postgres cannot store would stop the scorer on every retry, so
  `TransactionEvent` limits `trans_num` and rejects times that have no UTC equivalent.

## ADR-0032: Aliases polled in a thread, scorer started on request

### Context

A promotion or rollback must reach the running scorer without a restart. MLflow can be slow or away,
and its client then retries for minutes. The scorer also needs a champion, which does not exist on a
new machine until `make train` has used the services from `make up`.

### Decision

A background thread reads both aliases every 30 s and loads versions that are not in memory. It
replaces champion and challenger together, and each event reads the pair once. A failed look is
logged and the current models stay. A challenger that cannot be loaded counts as absent. A champion
without its threshold tags stops the scorer at startup and is ignored later.

The scorer is in a Compose profile, so only `make scorer` starts it. Its image installs its own
dependency group from `uv.lock`, without the training and pipeline packages.

### Alternatives considered

- Polling between two events: simpler, but scoring stops while MLflow is slow or a model downloads.
- MLflow webhooks: faster, but the scorer would need an HTTP endpoint and would miss lost calls.
- The scorer in `make up`: fails on a new machine, because there is no champion.

### Consequences

- A rollback through the alias takes up to 30 s plus the download. Setting
  `rollout:canary_pct` to 0 stops the challenger within 100 events (ADR-0033).
- Changed threshold tags of a loaded version are ignored until a restart.
- The dependency group repeats version limits from the project; `uv.lock` keeps the versions equal.

## ADR-0033: Shadow scores in their own table, rollout controls cached

### Context

Before the challenger decides anything, its scores on live traffic must be comparable with the
champion's. It must not influence a decision while it is only observed. The scorer also needs the
canary percentage and the shadow switch for every event, and both must change without a restart.

### Decision

The scorer runs the challenger itself, after the decision is stored and published. The result goes
to `shadow_scores` and nowhere else. The insert comes before the card state is updated, so a crash
in between leads to a retry that still writes the row. `ON CONFLICT DO NOTHING` makes that safe.

With shadow mode on, every event gets a shadow row, also those that the canary sends to the
challenger. For those the score is reused, not computed again.

If the challenger fails to score in shadow mode, the scorer logs and counts it and goes on. A
database error still stops the scorer, as for any other write.

`rollout:canary_pct` and `rollout:shadow` are read together, once per 100 scored events. An invalid
value stops the scorer.

### Alternatives considered

- A second consumer for shadow scores: does not slow down the scorer, but needs the card states as
  they were at each event, and breaks the rule of one scoring consumer (ADR-0001).
- Shadow rows in `decisions` with another role: one table, but the primary key allows one row per
  transaction, and a reader could take a shadow row for a decision.
- Shadow row and decision in one database transaction: one commit fewer, but the decision then waits
  for the challenger.
- Reading Redis at every event: a change applies at once, but costs a round trip per event.
- Refreshing after a time instead of a number of events: also bounds the delay on a quiet stream,
  but adds a wall-clock read to the scorer (ADR-0003).

### Consequences

- Shadow mode adds a prediction and a commit per event. The decision of the event itself does not
  wait for them, but events queued behind it do.
- On a quiet stream a change can take long to apply, because it waits for up to 99 more events. This
  also holds for a rollback to 0%. A restart applies it at once.
- `shadow_scores` has fewer rows than `decisions` if the challenger failed, so a comparison must
  join on `trans_num`.
- A challenger that fails on events it must decide as canary still stops the scorer.

## ADR-0034: Feature parity measured on the running scorer

### Context

The batch builder and the scorer call the same feature code, but they can still differ: through
JSON, Kafka order, Redis, the versions in the image, or a change to one path only. A parity test
that never fails proves nothing, so it must also be shown to detect a small skew.

### Decision

`make verify-t17` sends 5,000 fixture transactions through Kafka to the scorer container and
compares the features in the `decisions` table with the batch builder's. The tolerance is an
absolute 1e-9.

A second test starts the same container with a short program that sets the 1h window to 3,500 s and
then runs the scoring consumer. The batch builder runs in the test process and keeps the right
window. The comparison must fail, and only in the three 1h features.

The test uses the first Redis database without keys, from 14 downwards, and deletes only its own
keys.

### Alternatives considered

- The scorer in a thread of the test process: pytest's `monkeypatch` would work, but both paths
  would share one Python, one NumPy and one `WINDOWS` dictionary, and the image would go untested.
- `FLUSHDB` on a fixed database: always empty, but it deletes whatever else is there.
- Evenly spaced rows over all 60 days: fewer transactions per hour, so fewer rows would show a wrong
  1h window.

### Consequences

- The test needs `make up` and takes about 1.5 minutes, so it is part of `make verify-stack` only.
- A run against an old image compares old code; `make verify-t17` builds the image first.
- An error in the shared feature code changes both sides equally and stays hidden here. The unit
  tests of `feature_engineering.py` cover that.

## ADR-0035: Consumer lag from Redpanda's offsets, only survived errors counted

### Context

The dashboard needs p99 latency, consumer lag, decisions by type and an error rate. The lag matters
most while the scorer is down. The scorer stops at any error it cannot handle and restarts, which
sets its counters back to 0 before Prometheus can read them.

### Decision

The lag is a PromQL expression over two metrics that Redpanda exports by default: the end offset of
each partition minus the committed offset of the group. A partition without a commit counts in full.

`scoring_errors_total` counts only errors that the scorer survives. A fatal error shows as a target
that is down and as growing lag.

The latency histogram has buckets from 5 ms to 30 s. Those above 1 s are for replays at full speed,
where events wait in the queue. The scorer serves its metrics on port 8000 of the
host too, so `make docs-serve` moved to 8001.

`make verify-t18` takes the queries from the dashboard file and runs them during a replay, on a
scorer and a Prometheus container of its own.

### Alternatives considered

- Lag measured by the scorer: no broker metrics needed, but it is missing while the scorer is down.
- Redpanda's own lag metric: a simpler query, but it needs a cluster setting and is updated only
  every 60 s by default.
- Counting fatal errors before the exit: the process ends before the next scrape, so the counter
  would stay at 0 and look healthy.
- A test replay through the real scorer: no extra containers, but test data would reach the real
  topics, tables and graphs.

### Consequences

- A latency above 30 s shows as 30 s. At the measured 145 events per second, a replay at full speed
  reaches that after about 4,350 waiting events.
- The lag is up to one scrape (15 s) old. It counts offsets, so messages that retention has deleted
  would still count for a partition without a commit.
- `prometheus.yml` is read at start only, so a change needs `docker compose restart prometheus`.
- `make verify-t18` needs a champion, because it also checks the real scorer.

## ADR-0036: Topics created through the Kafka API

### Context

`create_topics` ran rpk with `docker compose exec`. A Kubernetes Job has no Docker, and the scorer
image has no rpk.

### Decision

`create_topics` uses the admin client of `confluent-kafka`, built in `clients/kafka.py`. `make
topics` and the Job `fraudstream-create-topics` run the same module. Existing topics are accepted,
and a wrong number of partitions still fails.

### Alternatives considered

- rpk in the Job, from the Redpanda image: the topic names would need a second home in a manifest.
- Both ways side by side: two code paths, of which each environment tests only one.

### Consequences

- `make topics` works with any broker that `KAFKA_BOOTSTRAP_SERVERS` names, not only the Compose
  stack.
- rpk is still used by tests, to delete topics and read messages.

## ADR-0037: Own manifests on kind, deployed in labelled steps

### Context

The whole system must run on Kubernetes locally, and later on AWS with the same manifests. The
scorer stops at once without topics, tables or a champion, and Kubernetes would then restart it with
growing pauses.

### Decision

`deploy/k8s/base` has every manifest, and `overlays/kind` only sets the image tags. The label
`fraudstream/step` splits the resources into services, `setup` and `application`. `make kind-up`
applies them in that order and waits after each. Between the last two it registers a champion, if
there is none, by running the training pipeline on the test fixture from the host.

The scorer scales from 1 to 6 pods at 70% CPU, because `transactions` has 6 partitions. Prometheus
finds the pods by DNS. One patch gives every pod the settings that the `restricted` Pod Security
Standard asks for, plus a read-only root file system.

The Secrets are built from `.env` and sent to kubectl on standard input. The API has only
`/healthz`.

### Alternatives considered

- Helm charts for Redpanda, Redis and Postgres: more features, but hundreds of settings for
  single-node services, and other versions than in Docker Compose.
- Init containers that wait for each dependency: no order needed, but more code in every pod, and a
  missing champion would still need a person.
- A training image: the champion could come from a Job, but the image would exist for this only.
- Scaling on consumer lag with KEDA: closer to the real load than CPU, but one more operator.

### Consequences

- The first champion is trained on 60 days of synthetic data. It proves that the deployment works,
  not how well fraud is found.
- A plain `kubectl apply -k` starts everything at once, including the test replay. Use `make
  kind-up`.
- The databases, Redpanda and Redis run as single pods. Losing the cluster loses the data.
- `base/prometheus.yml` repeats the scrape jobs of the Compose file with other addresses.
- `make kind-up` restarts the pods that use images of this repository, because the tag never
  changes.

## ADR-0038: CI runs the Makefile targets, with the stack from Docker Compose

### Context

Every pull request needs the checks that a developer runs locally. The parity test starts the scorer
with `docker compose run`, calls rpk with `docker compose exec` and loads models from MLflow.

### Decision

`ci.yml` has seven jobs, and almost every step is a `make` target.

| Job | Runs |
| --- | --- |
| `lint` | `make lint`, `make lint-dockerfiles` (hadolint), `make lint-workflows` (actionlint) |
| `security` | `make scan-secrets`, `make audit-packages`, and `npm audit` once `frontend/` exists |
| `commit-lint` | `check_commit_message.py --commits`, the rules of the commit-msg hook, on pull requests |
| `test` | `make test` with the 80% floor; the coverage summary is on the run's page and an artifact |
| `parity` | `make verify-t08`, then `make up`, `make train-fixture` and `make verify-compose` |
| `e2e` | `make verify-t33`, then `make up` and `make verify-t34`; an artifact with traces after a failure |
| `smoke-train` | `make train-smoke` |

`make verify-compose` is `make verify-stack` without the checks that need Kubernetes or a
browser. The champion that it needs comes from the test fixture.

The parity test compares two users of one `WINDOWS` dictionary, so a wrong value there changes both
sides equally (ADR-0034). The job therefore starts with `make verify-t08`, which compares the
features with fixed numbers.

actionlint, hadolint and gitleaks have their versions in `.pre-commit-config.yaml` only. Actions are
pinned to the commit of a release, because a tag can be moved to other code.

`make audit-packages` ignores three vulnerabilities by name. None had a fixed release when it was
added, the first two on 2026-12-24 and the third on 2026-12-30:

- CVE-2026-92786 (LightGBM, high): a manipulated model file can write outside its memory while SHAP
  values are computed. The code computed none at that time. Since the reason codes it does;
  [ADR-0054](#adr-0054-three-shap-reasons-for-each-review-and-decline) has the new assessment.
- CVE-2026-137940 (Pillow, medium): a manipulated image can crash a division of its pixels. Pillow
  is installed for Matplotlib, which MLflow needs, and the project opens no images.
- GHSA-g75f-g53v-794x (bleach): `linkify` with `parse_email=True` needs seconds of CPU time for a
  long text. bleach is installed only for development, for the Kaggle command that downloads the
  data. That command calls `bleach.clean`, never `linkify`, and the project does not use bleach
  itself.

### Alternatives considered

- GitHub's `services:` for Redis, Redpanda and Postgres: starts them without a step of ours, but
  repeats their images and settings from `docker-compose.yml`, and the tests need Compose anyway.
- The kind check in CI: covers the manifests too, but takes more time and memory. `make verify-t19`
  and `make verify-t35` stay local.
- `pip-audit` as a warning only: never blocks a merge, but a new vulnerability would go unnoticed.

### Consequences

- A red job can be repeated locally with the target it names.
- A vulnerability published tomorrow turns the `security` job red without any change to the code.
- The three exceptions must be removed by hand when a fix is released.
- The `parity` job runs the stack tests one after another, so it is the slowest job.

### Verify remotely

Three checks need GitHub and are done by hand.

1. Open a pull request. All seven jobs must be green.
2. On a branch, change `"1h": SECONDS_PER_HOUR` to `"1h": 1800` in
   `src/fraudstream/features/feature_engineering.py` and open a pull request. The `parity` job must
   fail at `make verify-t08`; `test` fails too. To see the parity test itself fail, undo that and
   add these lines to `src/fraudstream/streaming/scoring_consumer.py`, below the imports. They
   change the scorer only, so `make verify-t17` lists the mismatches, unless an earlier check stops
   the job:

   ```python
   from fraudstream.features import feature_engineering

   feature_engineering.WINDOWS["1h"] = 1800
   ```

   Close the pull request without merging.
3. After a merge to main, wait for `Build and push images`, then run in Git Bash:

   ```bash
   git fetch origin
   docker manifest inspect "ghcr.io/rohanc0412/fraudstream-scorer:$(git rev-parse origin/main)"
   ```

   The list must have `amd64` and `arm64`. Entries with the architecture `unknown` are build records
   (provenance), not images. Repeat it for `fraudstream-api` and `fraudstream-mlflow`. A new
   package is private at first: make it public in its settings on GitHub, or log in as the
   [runbook](runbook.md#continuous-integration) describes.

## ADR-0039: Images for two architectures, named by commit

### Context

The images must run on amd64 and on arm64 machines, and a deployment must say exactly which code it
runs.

### Decision

On each push to main, `build-and-push.yml` builds `scorer`, `api` and `mlflow` with Buildx for
`linux/amd64` and `linux/arm64`. It pushes them to `ghcr.io/<owner>/fraudstream-<name>` with the
full commit SHA as the only tag. The arm64 build runs in the QEMU emulator. The login is the job's
own `GITHUB_TOKEN`, and only this workflow may write packages.

### Alternatives considered

- Native arm64 runners: faster than emulation, but each image needs two build jobs and one that
  joins them. The Dockerfiles compile nothing, so emulation costs little.
- An extra tag `latest`: shorter to type, but it changes its meaning with each merge.

### Consequences

- The workflow does not wait for `ci.yml`, so an image of a commit with a red check can exist.
- A new Python package without an arm64 wheel would be compiled in the emulator, which is slow.
- Layers are cached per image in the GitHub Actions cache, which GitHub limits to 10 GB per
  repository by default.

## ADR-0040: POST /score reads only and shares one function with the consumer

### Context

A single transaction must be scored over HTTP, for load tests and later for the console. It has to
give the consumer's answer, but there may be only one writer of decisions and card states
(ADR-0001).

### Decision

The steps from the card state to the decision are one function, `score_transaction` in
`serving/model_router.py`. The consumer and `POST /score` both call it. The API reads the card
state and the rollout controls from Redis and the models from MLflow, and stores nothing.

The API loads the models before it accepts requests and stops if there is no champion, like the
scorer. Its container therefore starts by name only (`make api`), and its image has the scorer's
packages without the Kafka and Postgres clients.

### Alternatives considered

- Send the request to Kafka and wait for the decision: tests the whole path, but ties an HTTP
  request to the length of the queue.
- Let the API update the card state: a client could then change later decisions, and two writers
  could overwrite each other's state.

### Consequences

- A request can be repeated, and a load test of the API leaves nothing behind.
- Two requests for the same card do not see each other, only what the stream has processed.
- The API image is about as large as the scorer's, and `/healthz` answers only once a model is
  loaded.
- There is no login yet, so the port is published on 127.0.0.1 only.

## ADR-0041: Load test with a bounded queue and new IDs

### Context

The load test must show how many events per second the scorer sustains over 10 minutes, and that
the lag is below 100 within 60 s after the replay. At full speed the replayer sends about 44,500
events per second (ADR-0029), and one scorer handles about 150. The whole `replay` split would be
sent within seconds and leave a queue of almost an hour. Repeated transactions are skipped, so a
second run would measure only the duplicate check.

### Decision

`scripts/run_load_test.py` sends without pauses, but holds back while `max_lag` (1,000) of its
events wait. The scorer is always busy, so the rate of decisions is its capacity. The split is
repeated until the time is over. Each pass gets new transaction and card IDs. At the end the script
waits until the last event is scored, then deletes everything stored for them.

Prometheus gives the rate, the p99 latency and the peak lag, for the exact time of the replay. The
queries for latency and lag come from the dashboard file. The 60 s limit after the replay is
checked with offsets from the broker, because Prometheus is up to 15 s late.

`load_tests/score_endpoint.js` uses an open model (`ramping-arrival-rate`): a slow API gets no
fewer requests.

### Alternatives considered

- Sending everything at once: the lag would then need about an hour, not 60 s, and p99 would only
  show the end of the last histogram bucket.
- A fixed rate below the capacity: a useful latency, but the capacity must be known first. Added
  later as a mode of its own (ADR-0042).
- The isolated scorer of the tests: no test data in the real tables, but Prometheus does not scrape
  it.

### Consequences

- p99 latency and peak lag follow from `max_lag`: an event waits behind up to 1,000 others. They
  show the behaviour of a full queue, not the latency at normal load, which is in the results as
  well.
- The recovery time shows that the scorer drains a queue of `max_lag`, not of any size.
- p99 is interpolated within a histogram bucket. The histogram has extra buckets from 5 to 20 s for
  this, because one bucket from 10 to 30 s gave no useful value.
- The latency at normal load needs a run of its own (ADR-0042).
- Labels are not written, because the scorer does not read them.
- The Kafka messages of a test stay on the topics.
- k6 must be installed on the host, and CI installs it for `make verify-compose`.

## ADR-0042: Separate load test modes for capacity, latency and scale-out

### Context

The capacity run (ADR-0041) keeps 1,000 events waiting, so its p99 is mostly time in the queue. It
says nothing about the latency at normal load, or about what more scorers would add.

### Decision

`make load-test` takes a `MODE`; all modes write to one table.

- `capacity` is the run of ADR-0041 and the default.
- `steady` sends `steady_rate` events per second, evenly spaced: 100, about 65% of the capacity.
  Each event has its own due time, so the sender keeps to the rate when the scorer is slow. Its p99
  is the latency to quote.
- `scale-out` repeats the capacity run with three containers of the Compose service `scorer`. They
  share a consumer group, so each gets two of the six partitions. The test starts only once all
  three have partitions and Prometheus scrapes all three.

Prometheus finds the scorers by DNS, as in Kubernetes. A fixed address would reach only one of the
three per scrape and mix their counters. The host port is a variable, because three containers
cannot share port 8000. The latency histogram has finer buckets from 10 to 100 ms for the steady
run.

### Alternatives considered

- A rate computed from the last capacity run: fits any machine, but two runs would then not have the
  same load.
- A Compose service per scorer: fixed ports and addresses, but the same definition three times.
- The queue limit times three for three scorers: the same wait per scorer, but the limit is then not
  the same in both capacity runs.

### Consequences

- On a machine that sustains less than 100 events per second, the steady run shows a growing lag.
  Lower `steady_rate` there.
- The cards are not spread evenly over the partitions, so with three scorers the queue gathers at
  the busiest one and the others can run out of work. The result is what the group sustains, not
  three times one scorer.
- While no scorer runs, Prometheus has no target for it, instead of one that is down.
- A scale-out run restarts the scorer twice, which also resets its event-time clock.

## ADR-0043: Weekly drift windows in event time, scored by Evidently

### Context

Drift must be checked every 7 days of event time, against the data that the champion was trained on.
Prefect's schedules use real time, and the event-time clock lives in the scorer's process. Evidently
picks its method by the number of rows. Up to 1,000 rows it returns p-values, where lower means more
drift, and above that distances, where higher means more. One gauge cannot show both.

### Decision

- `make drift` is a process of its own. It sets its `SimClock` to the latest decision in Postgres
  and runs the flow once for each window that has passed. Windows start at the oldest decision and
  do not overlap, so they do not depend on the speed of the replay or on restarts.
- The training pipeline saves 10,000 training rows and all holdout scores with each version.
- The methods are fixed: Wasserstein distance for numbers, Jensen-Shannon distance for `category`. A
  feature has drifted from 0.1, Evidently's default for both.
- The PSI of the fraud scores is Evidently's too, but on the log-odds. Evidently makes bins of equal
  width, and more than 90% of the scores are below 0.01, so on the scores themselves nearly all
  would be in one bin. It uses only scores of the champion version.
- A window has drifted if more than 40% of the features have. In the 26 weeks of the `replay` split,
  normal weeks reach 33% and the weeks before Christmas 53 to 60%
  ([results](results.md#drift-detection)).
- The gauges have their own registry, because the scorer imports the same module and would show them
  as 0. They are on port 8003, because `make docs-serve` uses 8001.
- Evidently is pinned to 0.7.23, the version that ADR-0021 tested.

### Alternatives considered

- A Prefect schedule: shows the next run in the UI, but follows real time.
- Checking inside the scorer: has the clock already, but would delay decisions and add Evidently and
  Prefect to the image.
- Reading the topic `decisions`: no polling, but the window would have to be kept in memory and read
  again after each restart.
- A PSI with ten bins from the quantiles of holdout: sees the same shifts, but is code of our own.
- A container for the pipeline: restarts by itself, but needs another image. The training pipeline
  runs on the host as well.

### Consequences

- Nine of the 15 features come from the same amounts and counts of a card, so they drift together. A
  change of only one feature gives a share of 1/15, far below the alert threshold; `feature_drift`
  shows it. Tripled amounts in the transactions change the sums and maxima too and exceed it.
- The scorer reads six partitions, which can be at different days during a fast replay. Decisions
  that arrive after their window was checked are not counted.
- The first replayed week shows drift, because every card starts without a history.
- Versions trained before this change have no reference and cannot be checked. The pipeline then
  stops with an error; the runbook says how to replace such a champion.
- Prometheus shows the target `drift` as down while the pipeline does not run. In kind there is no
  drift pipeline, as there is no Prefect.

## ADR-0044: Live metrics from chargebacks released in the last 30 days

### Context

Drift shows that the traffic has changed, not that the decisions got worse. Only labels show that,
and they arrive 30 days late. The `labels` table holds all of them from the start of a replay
(ADR-0029). Analysts will add labels of their own, but the table allowed one label per transaction.

### Decision

- A label is released once event time has reached its `available_at`. This is a condition in the
  query, not a stored state, so a run can be repeated and gives the same result.
- `make labels` runs once per simulated day. The schedule of the drift pipeline moved to
  `pipelines/event_time_schedule.py`, and both pipelines use it. A run uses the end of its day as
  "now", so a pipeline that is behind does not see later labels.
- The window is the 30 days before "now", by `available_at`. Over the `replay` split it holds 252 to
  429 frauds. With 7 days it would be 48 to 148, and the capture rate would move between 0.89 and
  1.00 without a change of model ([results](results.md#live-performance)).
- The metrics use chargebacks only. Analysts look mostly at transactions that the model has flagged,
  so with their labels the capture rate would look better than it is.
- The primary key of `labels` is `trans_num` with `source`, so an analyst's verdict is stored next
  to the chargeback. A check allows no other sources.
- Fraud without a decision counts as missed, because nobody stopped it.
- The gauges have their own registry and port 8004, for the reasons in ADR-0043.

### Alternatives considered

- A column `released` that the job sets: easy to query, but a second truth next to `available_at`,
  and it must be reset for every new replay.
- A window by transaction time: the same rows while every label takes 30 days, but it would miss
  labels that take longer.
- One label per transaction, replaced by the analyst: a reviewed fraud would lose its chargeback and
  drop out of the capture rate.
- An index on `available_at`: a window is about a sixth of the table, and Postgres reads the whole
  table in under 0.1 s. Not needed at one query per simulated day.

### Consequences

- The metrics describe decisions that are 30 to 60 days old. Drift detection stays the early
  warning.
- The window can mix model versions after a promotion or during a canary. `capture_rate` measures
  the system as a whole. `capture_rate_by_version` (added with ADR-0049) splits it by the version
  that made the decision, so a new champion is visible next to the old one. Alerts and the retrain
  trigger still use the overall rate.
- Declined transactions get chargeback labels too, because the data has a label for everything. In
  reality a declined payment has no chargeback, so its label would have to come from elsewhere.
- The replayer needs migration 0005, because its `ON CONFLICT` names the new key.
- As with drift, decisions of a scorer that is more than 30 days behind on one partition are missing
  at first. The next runs include them while their labels are in the window.

## ADR-0045: Drift injected by the replayer, before the stream

### Context

Drift detection, retraining and rollback need drift that starts on a known day. The Sparkov data has
no sudden change of fraud. The scoring consumer must not know that drift is simulated.

### Decision

- The replayer applies the injector, so everything behind the `transactions` topic runs as usual.
- `tactic_shift` and `volume_spike` change the table before the labels are stored and before
  `--start` and `--end` select the period. Labels and messages come from the same rows, and a replay
  in several parts gets the same drift as one in a single run.
- `malformed` changes the finished JSON, because a broken message cannot be a `TransactionEvent`.
- Rows before the start are set aside and joined again unchanged. Only the rows after it are sorted
  again, because moved transactions change their order.
- The low-fraud categories come from `train`, where the champion learned that they are safe. They do
  not depend on the start.
- `volume_spike` converts rows instead of adding them, so the number of transactions stays the same
  and only the fraud rate moves. Each converted row copies one real fraud, which keeps category,
  merchant, amount and time of day plausible together.
- `write_labels` replaces a stored label that differs. With `DO NOTHING`, labels from an earlier
  replay would contradict the injected transactions.

### Alternatives considered

- Injecting in the scorer: no second copy of the data, but test code in the live path.
- Writing drifted Parquet files: easy to inspect, but one 139 MB file per injector and start.
- New IDs for injected rows, as in the load test: no clash with earlier decisions, but the cards
  would lose their history on the first day of drift.

### Consequences

- Days that were already scored keep their old decisions, because the scorer drops repeats. Inject
  drift only into days that have not been replayed.
- `tactic_shift` changes only the fraud, 0.4% of the transactions. The features of a week hardly
  move, so the live metrics must reveal it, 30 days later.
- Broken messages have a label but no decision, so fraud among them counts as missed.
- The random choices of `malformed` follow the order of sending, so a replay in several parts breaks
  other messages than one in a single run. The share is the same.

## ADR-0046: Retrain on the first of three signals

### Context

The system measures drift every week and the live capture rate every day, but nothing acted on them.
The two measurements miss different things. With about 0.4% fraud, a new fraud tactic changes too
few rows to move the distribution of any feature, while the seasonal rush in December moves many
features and leaves the capture rate where it was.

### Decision

- One signal is enough: `drift_share` above 0.4, `score_psi` above 0.2, or `capture_rate` more than
  20% below the champion's. With `tactic_shift`, the label-based signal is expected to catch the
  change and the drift signals are not. The measurement confirms it: on the day of the trigger,
  `drift_share` was 0.07 ([results](results.md#retrain-trigger)).
- The baseline is the capture rate on `holdout` at the version's own review threshold. The training
  pipeline stores it as the tag `capture_rate`, so a new champion brings its own.
- `make retrain-trigger` is a process of its own that reads the gauges on ports 8003 and 8004. The
  pipelines stay the only place where the values are computed. They now also export the event time
  of their values, because the time of reading says nothing during a replay.
- `capture_rate` is compared only from 50 frauds on, as drift is only compared from 1,000 decisions
  on. On the first day with labels there were 3 frauds, and one missed fraud would have fired.
- The cooldown is 30 simulated days, the delay of the labels. Before that, no label exists for any
  decision of a new model, so a second trigger could not tell whether the first one helped.
- The training runs the pipeline of ADR-0027 on the last 12 months of labelled data. Days that the
  scorer has seen come from `decisions` and `labels`, because an injected change is not in the
  ingested file. `val` and `holdout` are 14 days each, instead of 3 months, so that recent fraud
  reaches `train` sooner.

### Alternatives considered

- Calling the trigger inside both pipelines: no value can be missed, but a training would stop the
  measurements for minutes, and two processes would share one cooldown.
- Asking Prometheus for the values: keeps a history, but adds up to 15 s of delay, and on Linux it
  cannot reach the pipelines on the host.
- All three signals together, or two of them: fewer triggers in December, but `tactic_shift` moves
  only one and would never fire.
- A higher drift threshold for December: no seasonal trigger, but real drift of the same size would
  be missed. A training on data that includes the season does no harm, because the gate decides.
- Triggering on `live_pr_auc`: reacts to the same labels, but does not say how much fraud gets
  through.

### Consequences

- A new tactic is noticed only after the label delay: 34 days after its start in the measured run.
- At that moment only the first days of the new tactic have labels, and all of them are in
  `holdout`. The first retraining cannot learn the tactic; a later one can, after the cooldown.
- The promotion gate allowed no rise of the false decline rate. In the measured run it therefore
  rejected a retrained model that caught 76% of the new fraud instead of 10%.
  [ADR-0047](#adr-0047-promotion-gate-on-cost-and-the-rise-of-false-declines) changes that rule.
- After a successful promotion, `capture_rate` stays low until the labels of the old decisions have
  left its 30-day window. This can take 60 days, so one unnecessary trigger is possible.
- A new champion brings its own baseline. One that is promoted while it still misses a new tactic
  has a low one, and the capture signal is then less sensitive.
- December fires on `drift_share` every year. This is reported apart from false triggers.
- `holdout` has fewer than 30 frauds in most categories, so the slice check of the gate is noisier
  than for `make train`.
- A version that passes the gate became champion at once, as with `make train`.
  [ADR-0049](#adr-0049-rollout-in-event-time-with-a-health-check-between-steps) puts a rollout in
  between.
- A replay with more than one simulated day per second can hide a value from the trigger. The next
  day's value follows, so a trigger comes late rather than never.

## ADR-0047: Promotion gate on cost and the rise of false declines

Changed on 2026-12-26: the second rule was a ceiling on the rate itself, `fdr_ceiling` at 1%. It is
now a limit on the rise above the champion, `fdr_increase`.

### Context

ADR-0028 rejected every new version that declined more legitimate transactions than the champion.
After `tactic_shift`, the new fraud looks like ordinary purchases, so a model that catches it has to
decline some of those. The gate rejected such a model for a false decline rate of 0.5% instead of
0.1%, and the system could not recover. The rule compared one kind of error and ignored what the
other one costs.

The first version of this ADR set a ceiling of 1%, whatever the champion does. The
[BAF benchmark](#adr-0052-the-baf-benchmark-shares-the-gate-and-the-drift-code) showed its weakness.
Its champion declines 9% to 13% of the legitimate applications, so the ceiling rejected every
retrained model, even one that declined fewer than the champion and cost less. A rule that keeps the
worse model in place protects nobody. The rollout already compared the two models with each other.

### Decision

- `cost` replaces `fdr`: missed fraud dollars plus `fp_cost` per false decline must be lower than
  the champion's on the same rows, each model at its own decline threshold. This is the function
  that chooses the thresholds, with the same `fp_cost`, so training and gate have one goal.
- `fdr_increase`: the false decline rate may be at most `max_false_decline_increase` above the
  champion's on the same rows, 0.01 or 1 percentage point. The gate config rejects a value of 1 or
  more, because someone who writes `1.0` for 1 point would switch the rule off.
- The health check of a rollout uses the same value for the decline rate, so a model that passes the
  gate is not stopped later by a stricter limit.
- The PR-AUC margin and the slice rule of ADR-0028 stay.
- A retraining is judged on the latest 14 days with released labels, read from `decisions` and
  `labels`, and not on the `holdout` of the split profile (April to June 2020). An integration test
  checks that the gate gets exactly these rows. On the old period, the new tactic does not exist,
  and a champion that misses it looks good.

### Alternatives considered

- A fixed ceiling on the rate, the first version: promotions in a row cannot add up, but it blocks
  every improvement of a champion that is above it.
- Both, a ceiling and a limit on the rise: has the same weakness as the ceiling alone.
- A limit on the rise without cost: says nothing about whether the caught fraud is worth it.
- Cost without a limit: one very expensive fraud could justify declining a large share of
  customers, and `fp_cost` does not cover customers who leave after repeated declines.
- Reading the latest labelled days in `make train` too: it has no event time to count back from, and
  it also has to work before the first replay. It keeps the `holdout` of its profile.

### Consequences

- The model retrained after `tactic_shift` passes: 7,935 instead of 25,759 dollars in 14 days, with
  a false decline rate of 0.46% ([results](results.md#gate-on-cost-after-tactic_shift)).
- **Nothing limits the false decline rate itself any more.** Each promotion may add up to 1 point,
  so several in a row can add up. Each of them must also cost less than the one before.
- On BAF, the retraining for month 4 now passes, with a false decline rate of 10.0% against 13.4%
  ([results](results.md#baf-drift-benchmark)).
- The result depends on `fp_cost`, which is an assumption. A higher value makes the gate stricter.
- The cost of 14 days depends on a few large frauds, so it is noisier than PR-AUC. A model must pass
  both.
- After a replay, `make train` still compares on the old period. Use the retrain trigger to replace
  a champion that has to handle new fraud.

## ADR-0048: Alerts that inform, with limits checked against the config

### Context

The retrain trigger acts on drift, but nobody saw that something was wrong without reading logs. Two
components now judge the same gauges, and they must not disagree or both start a training.

### Decision

- Alerts only inform. Alertmanager posts them to the retrain trigger, whose receiver
  (`alert_webhook.py`) writes them to the log and has no access to the trigger or the training.
- `DriftHigh` and `CaptureDrop` use the limits of the trigger, including the minimum of 50 frauds.
- The numbers are written in `alert_rules.yml`, and a unit test compares each of them with
  `config/monitoring.yaml`. A second test runs the rules in promtool with values right at and beyond
  each limit, and takes the expected alerts from the trigger's own `find_signals`.
- The label pipeline exports the champion's capture rate as `capture_rate_baseline`, because
  Prometheus cannot read MLflow. Unlike the trigger, it goes on without a baseline.
- `ScorerDown` covers a target that is down and one that is missing. An error that stops the scorer
  resets its counters, so `ScorerErrors` cannot see it, and the address of a stopped container
  leaves the DNS.
- `CanaryDeclineSpike` compares the difference of the two decline rates, not their ratio. With about
  1% declines, a ratio doubles by chance in a small sample.
- `CanaryDeclineSpike` and `ScorerErrors` count over 10 minutes of real time, as Prometheus knows no
  other. Nothing is decided from them, so the event-time rule (ADR-0003) is not affected.
- The dashboard Scoring was extended and its file renamed. Its address stays the same.

### Alternatives considered

- Generating `alert_rules.yml` from the config: no number appears twice, but generated files do not
  belong in Git, and `docker compose up` would then fail until a script has run.
- Exporting the limits as gauges: rules without numbers, but an alert would depend on one more
  series, and its rule would not say when it fires.
- Letting the alerts start the training, instead of the trigger: Alertmanager repeats its messages
  and knows no event time, so the cooldown would have to be built again.
- Counting dead letters in `ScorerErrors`: they are mistakes of the sender, not of the scorer. They
  are on the dashboard.

### Consequences

- A changed limit needs an edit in two files. The test names the alert that was forgotten.
- `ScorerDown` fires after `make up` until `make scorer` has run.
- `CanaryDeclineSpike` needs decisions of both roles, so it cannot fire at a canary share of 100%.
- Alerts reach the log only while the trigger runs. Prometheus and Alertmanager show them anyway.
- With Docker on Linux, containers cannot reach the pipelines and the trigger, which listen on
  127.0.0.1. The drift and capture alerts then have no data.
- The kind cluster has the dashboard, but neither Alertmanager nor the rules, because the pipelines
  do not run there.

## ADR-0049: Rollout in event time, with a health check between steps

### Context

The gate compares models on labelled data that is at least 30 days old. It says nothing about errors
in the scorer, about latency, or about how many customers a model turns away today. A retrained
version became champion for all traffic at once.

### Decision

- A retraining that passes the gate sets the alias `challenger`. The trigger then runs
  `rollout_pipeline`: 3 days of shadow mode, then 10%, 50% and 100% for 3 days each. `make train`
  still promotes at once, because it has no event time and must work before the first replay.
- The rollout runs inside the trigger and blocks it. It takes 12 simulated days and the cooldown is
  30, so no trigger is lost.
- Decline rates come from Postgres, not from `decisions_total`: the counter has no event time and
  leaves out shadow mode. Shadow mode stays on during the canary, so the challenger's rate covers
  every transaction of the window. At 10%, three days have about 700 decisions of its own. With
  those alone, a model whose true rate is 0.6 percentage points higher, as after `tactic_shift`,
  would be stopped by chance in about one of eight rollouts.
- Latency and errors come from the scorer's metrics in Prometheus, which adds up several scorers and
  survives their restarts. `event_to_decision_seconds` got the label `model_role` for this.
- The decline limit is the gate's `max_false_decline_increase`, so there is one number for how many
  more customers may be turned away. Labels arrive too late to tell false declines from caught
  fraud, so every additional decline counts as if it were false. Both limit how far the challenger
  is above the champion.
- Unknown values and fewer than 200 decisions per model stop the rollout. It never goes on
  unchecked.
- There is no check at 100%, because the champion decides nothing there. The metrics are stored.
- `promote` moves the alias, waits for two looks of the scorer at the aliases (60 s of real time)
  and then sets `canary_pct` to 0. In the other order, the old champion would decide everything
  until the scorer has loaded the new one.
- Every other end sets `canary_pct` to 0 and turns shadow mode off, also an error or Ctrl+C.

### Alternatives considered

- A process of its own that watches the alias: the trigger could go on, but two processes would have
  to agree on who rolls out what.
- Prefect's own schedules or pauses between the steps: they use real time (ADR-0003).
- An own limit for the decline rate in `config/rollout.yaml`: the gate could then pass a model that
  the rollout must always stop, or the other way round.
- A statistical test instead of fixed limits: says whether a difference is real, not whether it
  matters, and with 7,000 transactions per step a harmless one is soon real.
- Longer steps, until the first labels arrive: at least 30 more days in which new fraud gets
  through.

### Consequences

- A version with a clear gain in caught fraud can fail the decline check only if it declines 1
  percentage point more of all traffic. With 0.4% fraud, caught fraud explains less than half of
  that.
- The end of a step is the time of the latest decision. With a backlog, that is ahead of
  transactions on other partitions, so replay at a speed that the scorer keeps up with.
- With a long queue, the p99 of both models is the end of the last bucket, 30 s, and their ratio
  says nothing.
- A challenger that raises an error in shadow mode is counted. One that raises only while it decides
  stops the scorer: event time then stands still, and `ScorerDown` fires. The shadow step before it
  uses the same model and features, so this is unlikely. Since
  [ADR-0050](#adr-0050-one-path-for-every-rollback-with-a-timeout-in-real-time), it is rolled back.
- After a kill without a chance to clean up, the canary share stays in Redis.
- After a failed check the alias `challenger` stays on the rejected version, for a closer look. The
  next retraining replaces it.

## ADR-0050: One path for every rollback, with a timeout in real time

### Context

A failed health check already gave the traffic back to the champion (ADR-0049), but only the metrics
of the step said why, and nothing counted it. A challenger that crashes the scorer was never rolled
back: the rollout waited for an event time that could not come. There was also no way to show a
rollback, because the promotion gate keeps bad models out.

### Decision

- Every end without a promotion runs `end_without_promotion`. It writes the rollout keys first, then
  counts, then stores the row, so neither a missing Postgres nor a missing Prometheus delays it.
- The result `rolled_back` always has a reason, which a constraint of the table checks. Someone who
  stops a rollout gets the result `stopped`, which is not counted.
- One rollback has one reason, so that `rollbacks_total` counts rollouts. It is the first problem of
  the health check, which starts with those that make the others unreliable.
- In a canary step, 120 s of real time without progress in event time is a rollback with the reason
  `scorer_stalled`. **This is an exception to ADR-0003**: a clock that is driven by decisions cannot
  notice that there are none. The length of a step is still event time only.
- After the alias has moved, an error is no rollback. The row says `promoted`, because that is true.
- `make force-bad-challenger` copies the champion, multiplies its odds of fraud by 100 and sets
  the tag `decline_threshold` to 0.05. The threshold alone does nothing here: the champion's own
  is 0.07, and the copy would decline 0.04 percentage points more. It would pass every check and
  be promoted.
- That rollout has no shadow step, which would stop the model before it decides anything. A real
  rollout keeps it.
- Only `config/demo.yaml` may contain `bypass_gate`. The version gets the tag `gate_bypassed`: every
  other rollout refuses it, and the demo cannot promote it.
- The trigger and a rollout by hand serve their metrics on two ports, so both can run.

### Alternatives considered

- A health check at every look instead of at the end of a step: finds a bad model sooner, but with
  the few decisions of the first hours it would also stop good ones.
- Asking whether the scorer is up instead of a timeout: a scorer that restarts in a loop is up
  some of the time.
- The timeout in the shadow step too: the challenger decides nothing there and its errors are
  caught, so a standstill is not its doing.
- A lower threshold than 0.05 for the bad version: works as well, but the right value is near 0 and
  depends on the champion.
- Prometheus Pushgateway for the process of a rollout by hand: one more service, for a wait of 20 s.

### Consequences

- A paused replay looks like a crashed scorer, and so does a long backlog on the other partitions.
  Both end the canary. That costs a rollout, not customers.
- After a rollback, a crashed scorer reads `canary_pct` 0 when it starts again. The champion then
  decides the transaction that stopped it.
- `rollbacks_total` starts at 0 with each process. The history is in `rollout_events`.
- A demo leaves the alias `challenger` on the bad version, as after every rollback.

## ADR-0051: A slower challenger fails only above a ratio and an increase

### Context

The health check of a rollout (ADR-0049) stopped a challenger whose p99 latency was more than 1.5
times the champion's. In CI this stopped a healthy one: 27.4 ms against 14.6 ms. At a share of 10%
the challenger had 251 decisions, so its p99 depended on the slowest two or three. A brief pause of
the machine is the likely cause, which was not proven.

### Decision

- The challenger fails only if its p99 is more than 1.5 times the champion's **and** more than 50 ms
  above it (`health_check.min_p99_increase_seconds`).
- 50 ms is about the champion's whole p99 at a steady load (43 ms), and twice the widest histogram
  bucket below 100 ms. A smaller difference can come from interpolation and a few slow decisions.
- Above a champion's p99 of 100 ms, the ratio alone decides, as before.

### Alternatives considered

- A higher ratio: would hide a real slowdown when both models are slow, and small values would still
  be noise.
- More decisions before the p99 counts: three days at 10% have about 700 decisions of the
  challenger, so its p99 would still depend on about seven of them.
- A fixed limit for the challenger's p99: a backlog raises the p99 of both models, and would then
  stop a good one.
- Repeating the test in CI: a real rollout would keep the problem.

### Consequences

- A challenger that is up to 50 ms slower at p99 passes, even if that is several times the
  champion's.
- With few decisions, a pause of more than 50 ms can still stop a good challenger. That costs a
  rollout, not customers.

## ADR-0052: The BAF benchmark shares the gate and the drift code

### Context

The benchmark should show how the project's own drift detection and promotion gate behave on real
changes over time. Both read Sparkov's columns by name. BAF has other ones, and no amounts, since
its rows are applications for a bank account.

### Decision

- The two modules now separate the columns from the rules. `detect_drift` takes the columns of its
  reference. `gate` is `measure`, which reads Sparkov's columns, followed by `compare`, which
  applies the limits. The benchmark has its own version of the first step only.
- `proposed_credit_limit` stands for the amount, as the most that a fraudster can take.
  `payment_type` stands for the merchant category. There are no slices by hour.
- Every limit comes from the same config as in the live system, including `fp_cost` of $15.
- **Both models are judged on month m, and the retraining uses the 3 months before it.** With
  month m among its training months, the retrained model would be judged on rows it has seen.
- The threshold is chosen on the last training month, with a model trained on the first two. The
  final model is trained on all three and keeps that threshold.
- The champion is never replaced, so all rows compare with the same model.
- The command replaces only the text between two markers in `docs/results.md`.

### Alternatives considered

- Renaming BAF's columns to Sparkov's: needs a made-up time of day, and the gate would report slices
  that mean nothing.
- A threshold chosen on a random part of the training rows: splits are by time here.
- Training on two months and keeping the third for the threshold only: the champion would not know
  month 2, the latest one before the comparison starts.
- Replacing the champion after a pass: closer to the live system, but each row would then depend on
  the earlier ones, and drift would be measured from a moving start.
- An own `fp_cost` for BAF: it would no longer be the same gate.

### Consequences

- Turning away an applicant costs $15 here, against a credit limit of at least $190. The cheapest
  threshold is then very low: the champion declines 9% to 13% of the legitimate applications. The
  gate compares the two models, so it still tells whether a retraining is better, but no bank would
  use either of them with these settings.
- The threshold is one of 0.01, 0.02 and so on, and the best one is near 0.02. One step changes the
  false decline rate by several points, so `fdr_increase` depends much on that choice.
- The final model has seen one month more than the model that its threshold was chosen for. Its
  scores can be spread differently.
- The benchmark takes the labels of a month as known when the next one starts. In the live system
  they arrive after 30 days.
- `score_psi` is not measured. The champion is trained on every row before month 3, so there are no
  fair scores to compare with.

## ADR-0053: The demo runs the normal pipelines in a workspace of its own

### Context

The demo has to show in minutes what takes months of event time: a drift, delayed labels, two
retrainings and a rollout. It must prove something about the real system, so a copy of the logic
with easier rules is no option. It also has to run on a machine that holds the developer's own
models.

### Decision

- The demo starts `drift_pipeline`, `label_pipeline` and `retrain_trigger` unchanged, as processes
  with another working directory. That directory has a merged copy of `config/` and transactions of
  its own. The scorer container gets the same config as a mount.
- **`config/demo.yaml` changes windows, delays and dates, but no limit.** The gate, the drift limits
  and the health check are the normal ones.
- The demo has its own registered models, `fraud-scorer-demo` and `fraud-scorer-demo-fast`. It
  refuses to start when the tables hold decisions of another replay. Only `make demo-reset` deletes
  those.
- The replay is in lockstep: the next day is sent when the scorer, the labels and the drift checks
  have caught up. "10x" means 10 simulated days per minute with `FAST=1`, and 3 on the real data, as
  far as one scorer can follow. At 10 times real speed, a month would take 3 days.
- During a rollout, the replay is slower: about 50 events per second with `FAST=1` and 70 on the
  real data. The first complete run sent 75 on the fast data. In shadow mode the scorer runs both
  models and got a queue, and a good challenger was rolled back at 50% with a p99 of 207 ms against
  119 ms.
- Step 4 accepts `DriftHigh` or `CaptureDrop` and prints which one fired.
- `FAST=1` replays the fixture in several passes, and adds two copies of each legitimate
  transaction. The fixture has 1% fraud, and at that rate a good challenger comes close to the limit
  of the decline rate.
- `make verify-t30` uses a Compose project of its own. It is part of `make verify-stack`, but not of
  `make verify-compose`.

### Alternatives considered

- Lower limits in the demo, so that `DriftHigh` fires: it would show an alert that the real system
  does not raise. `tactic_shift` moves less than 1% of the rows, as
  [ADR-0046](#adr-0046-retrain-on-the-first-of-three-signals) found.
- Simulated pipelines inside the demo script: faster, but the demo would then test itself.
- A replay at a fixed speed: a slow machine gets a backlog, and the result depends on the machine.
- Deleting the developer's volumes in `make verify-t30`: it would take their trained models away.

### Consequences

- The alert is always about captured fraud, not about drift. The demo guide makes that a talking
  point.
- The demo needs the containers to reach the host, so it stops at step 4 on Linux, for the reason in
  [ADR-0048](#adr-0048-alerts-that-inform-with-limits-checked-against-the-config). CI runs its unit
  tests only.
- The dates in `config/demo.yaml` belong to the fixture. A change of the fixture or of the features
  can change which retraining passes the gate.
- The fast mode proves the mechanism. Its capture rates come from a small synthetic data set and say
  nothing about real cards.

## ADR-0054: Three SHAP reasons for each review and decline

### Context

Someone who reviews a transaction, or answers a customer whose payment was declined, needs to know
why the model was suspicious. A score alone does not say that. SHAP values split a score into one
part per feature.

### Decision

- `shap.TreeExplainer` explains the model that made the decision. The 3 features with the largest
  absolute SHAP value are stored in `decisions.reasons`, sent on the topic `decisions` and returned
  by `POST /score`.
- Only reviews and declines are explained, about 0.6% of the real transactions. Shadow scores are
  not, because nobody acts on them.
- The model watcher builds the explainer in its own thread, before it swaps the model. A challenger
  that cannot be explained counts as one that cannot be loaded, so the champion goes on.
- A reason keeps its sign. A feature that lowered the score can be among the three, and its text
  then ends in `(lowers the risk)`.
- The texts are format strings in `config/reason_text.yaml`. Each is tried at the start, so a
  mistake there stops the scorer before its first transaction, not at the first decline.
- `make verify-t31-latency` compares the latest steady run in `docs/results.md` with the first one
  on the same machine. Changed on 2026-12-29: until then, the first row of the table was the
  reference, so after Docker got more memory, new runs were ignored. The first run after such a
  change is now the reference, and nothing compares it with the runs before the change. It is run by
  hand, like the load tests, and is not part of `make verify`, `make verify-stack` or CI: the result
  depends on the machine and on what else runs there.

### The LightGBM vulnerability

`make audit-packages` still ignores CVE-2026-92786 (high): a manipulated model file can make
LightGBM write outside its memory while it computes SHAP values. Checked again on 2026-12-27:

- **There is no fixed release.** 4.7.0 is the latest version and is affected. The
  [issue](https://github.com/lightgbm-org/LightGBM/issues/7357) is open, and the
  [fix](https://github.com/lightgbm-org/LightGBM/pull/7366) is not merged.
- **The vulnerable code now runs.** For a LightGBM model, `TreeExplainer` calls LightGBM's own
  `predict(pred_contrib=True)`.
- **An attacker cannot reach it with a transaction.** The bug needs a model file with invalid node
  numbers. The scorer and the API load models only by version from our MLflow registry, and only
  this repository's pipelines write versions there. No message, request or setting names a model
  file.
- **What remains is write access to the registry.** MLflow has no login. It listens on 127.0.0.1, or
  inside the kind cluster, so any program there can register a model. Such a program could already
  change every decision with a valid model; the bug would add control over the scorer process, which
  runs in a container without root rights.

MLflow needs a login before anyone else can reach it, and a model file from elsewhere must never be
registered. Upgrade LightGBM and remove the exception as soon as a fixed release exists.

### Alternatives considered

- Explaining every transaction: the explanation takes longer than the score, for approvals that
  nobody reads.
- Explaining later in another process: keeps the scorer faster, but the row and the message would
  first exist without reasons, and that process would have to load the same model version.
- Calling `predict(pred_contrib=True)` directly: gives the same values without the package `shap`.
  `TreeExplainer` also works for other tree models.
- Only features that raised the score: some decisions would have fewer than 3 reasons.
- A fork of LightGBM with the open fix: a build of our own for each platform, for a risk that the
  registry already limits.

### Consequences

- An explained decision takes about 7 ms longer. The numbers are in
  [Results](results.md#reason-codes).
- Building an explainer takes about 0.6 s in the watcher's thread. It shares the interpreter with
  scoring, so a few decisions during a swap can be slower.
- SHAP values describe the model, not the cause of a fraud. Related features, such as the three
  over 7 days, share their weight.
- The column needs migration 0009 before the new scorer starts. An older scorer still works with it.
- Rows from before the migration have an empty list, also reviews and declines.

## ADR-0055: Console API with one account and a session cookie

### Context

An analyst needs to see decisions as they are made, judge the flagged ones and know which model is
live. The API had only `POST /score`, without a login. Verdicts must not reach the training data:
analysts judge mostly what the model has flagged, so their labels are a biased sample.

### Decision

- **Login.** One account, from three settings that only the API reads (`ConsoleSettings`), so the
  scorer and the pipelines start without them. The API stops at the start if one is missing or if
  the hash is not a bcrypt hash.
- **Session.** A JWT, signed with HS256 and valid for 8 hours, in a cookie with `HttpOnly`, `Secure`
  and `SameSite=Strict`. It ends in real time. This is an exception to the event-time rule like the
  latency metrics: the simulated clock can stand still or run 1,000 times faster.
- **One check for all routes.** The session check belongs to the console router, not to each route.
  A test compares the routes in the OpenAPI schema with the list that must answer 401.
- **`POST /score` stays outside `/api`** and without a login, for the load test. A test fails if
  Compose publishes the port anywhere but on 127.0.0.1.
- **Stream.** Server-sent events with FastAPI's own `EventSourceResponse`. Each connection has a
  consumer group with a random name that starts at the latest offset and commits nothing. The
  messages are passed on unchanged.
- **Queue pages** start after the last `trans_num` of the page before, not at a row number. New
  decisions and verdicts therefore neither repeat nor hide an entry.
- **Verdicts** are rows with the source `analyst`. The same verdict again changes nothing, another
  one replaces it. `available_at` is the latest event time in `decisions`, as the verdict is known
  at once.
- **Alerts** are null, not an empty list, if Prometheus does not answer.

### Alternatives considered

- A session table in Postgres: a session could be ended early, but each request would need a query.
- WebSockets for the stream: they also carry messages from the browser, which nothing here needs,
  and the browser does not reconnect by itself.
- One consumer in the API that serves all connections: fewer connections to Kafka, but code for slow
  and leaving clients, for a console with one account.
- Only the first verdict counts: an analyst could not correct a mistake.
- An index on the flagged decisions: the slowest page took 51 ms without and 10 ms with it, see
  [Results](results.md#review-queue).
- A connection pool for Postgres: another dependency, to save a few milliseconds per request.

### Consequences

- There is no logout and no limit on login attempts; bcrypt only slows them down. Add a limit before
  the console is reachable from the internet.
- A new `CONSOLE_JWT_SECRET` ends every session. A new password alone does not.
- `.env.example` has a public password hash and key, so that CI can start the API. They must be
  replaced, like the other passwords in that file.
- A stream ends when Kafka reports an error; the browser connects again. Decisions made meanwhile
  are missing in the stream, but not in the queue.
- A stop of the API waits at most 3 seconds for open streams.
- While MLflow does not answer, `/api/model/status` waits for the retries of its client.

## ADR-0056: The console looks like a bank ledger

### Context

The analyst console needs a design. Analysts compare many rows of numbers, and the decision of each
row matters most. A usual dashboard with cards, shadows and an accent colour wastes space and gives
everything the same weight.

### Decision

- **Direction: "Ledger".** Ruled lines and dense tables, as in a bank's case ledger. A double line
  closes a table. The light theme is paper with ink, the dark one its carbon copy.
- **Only the stamps have strong colours.** Decline is vermilion, review ochre, approve green.
  Alerts and errors use inverted ink or a frame. The stamp of an approval has a thinner line,
  because it is on nearly every row.
- **Fonts, served by the console itself.** Besley for headings: a Clarendon, the kind of letter on
  old bank forms. IBM Plex Sans for text, and IBM Plex Mono for numbers, IDs and reasons, so that
  columns line up and reasons read like typed case notes.
- **One theme file.** `src/theme.css` removes all of Tailwind's scales and defines its own. `p-4`
  or `text-red-500` is then an unknown class, which ESLint reports, as it does for values in
  brackets, `style` attributes and colours or lengths in code. A test proves each of these rules.
- **shadcn/ui as a pattern.** The components in `src/components/ui/` are built like its own, from
  Radix and class-variance-authority, and belong to this repository. They take variants, not class
  names.
- **Vite forwards `/api`**, so the session cookie needs no cross-origin rules. The target is port
  8002, where `make api` listens.
- **A failed verdict restores one case**, not a copy of the queue, which would bring back cases
  that were judged in the meantime.

### Alternatives considered

- Fraunces or Source Serif 4 for headings: good fonts, but they look like a magazine, not like a
  form.
- The generated files of the shadcn/ui command: they use Tailwind's scales and colours, so nearly
  every class would have to be replaced.
- A dark theme with `dark:` classes: each component would name two colours. `light-dark()` keeps
  both values in one line of the theme.
- ESLint 10: eslint-plugin-jsx-a11y supports only up to version 9.
- Browser tests with the real API only: they would need the services and could not run in
  `make verify`. One such test was added later, see
  [ADR-0057](#adr-0057-the-browser-test-starts-its-own-backend).

### Consequences

- axe cannot see a broken layout. A spacing step named `block` once turned `inline-block` into a
  width and cut every stamp; only the pictures showed it. Look at them after a change of the theme.
- The status bar is missing on the login page, because the API gives the status only to a session.
- There is no logout, because the API has none.
- The pictures differ slightly between operating systems, so take them on one machine.
- `make console` runs Vite on the host. The container is in
  [ADR-0058](#adr-0058-nginx-serves-the-console-and-contour-the-ingress).
- ESLint 9 gets no more updates. Change to 10 when eslint-plugin-jsx-a11y supports it.

## ADR-0057: The browser test starts its own backend

### Context

One browser test must follow a transaction from the live feed to the `labels` table, with the real
API. The containers of `make api` and `make scorer` do not fit: they use the login in `.env`, the
real topics and tables, and need a trained champion. A test there would put verdicts next to real
ones.

### Decision

- **One command.** `npx playwright test` starts `tests/fixtures/review_backend.py`, which needs only
  `make up`. It reuses the isolated scorer of the integration tests: own topics, schema, cards and a
  small model.
- **The API runs in the test process**, with the same application code and the real services. It
  gets a random password and signing key, which exist only in memory.
- **One line per request over stdin and stdout.** The test asks for the replay when the feed is
  open, and for the labels at the end.
- **The end of stdin means clean up.** This also happens when Playwright is killed. A signal would
  end a process on Windows without any clean-up.
- **The replay takes about 24 seconds**, one simulated hour per second. The stream sends only new
  decisions, so the replay must outlast the connection of the page.
- **A CI job of its own**, `e2e`. It runs beside `parity`, which is the slowest job already. It
  starts with `make verify-t33`, the only job that lints the console and runs its component tests.

### Alternatives considered

- The API container with other settings: it would test the image too, but the decisions topic is not
  a setting, and the container does not start without a champion. `make verify-t21` tests the image.
- Playwright's `webServer` for the backend: on Windows it ends the process without clean-up.
- A Postgres package for Node to read `labels`: another dependency and a second place that knows the
  connection.

### Consequences

- The tests with made-up answers stay in `console.spec.ts` and in `make verify`. `make verify-t34`
  is part of `make verify-stack`.
- Ports 4173 and 4174 must be free, so only one run at a time is possible.
- Redpanda removes the empty consumer groups of a run by itself after some minutes. MLflow keeps the
  deleted experiment in its trash, as after the other integration tests.
- A trace has the password of its run, which is worthless afterwards.

## ADR-0058: nginx serves the console, and Contour the Ingress

### Context

The console needs a container for Docker Compose and Kubernetes. The session cookie belongs to one
origin, the decision stream must not wait in a buffer, and `POST /score` has no login. kind has no
ingress controller.

### Decision

- **One origin.** nginx serves the build and forwards `/api/` to the API with `proxy_buffering off`.
  No other path is forwarded.
- **The address of the API is a variable**, `API_ADDRESS`, because Compose and Kubernetes name it
  differently. nginx looks it up every 5 seconds; otherwise, it would keep the address of a
  container that has been replaced.
- **No reused connections to the API.** uvicorn closes idle ones after 5 seconds. nginx could pick
  one at that moment, and a verdict would fail.
- **The official nginx image as user 101.** Only `/tmp` is written, so the root file system can be
  read-only. The build runs on the CPU of the builder, because its result is the same for all.
- **Contour for the Ingress**, in `overlays/kind` only. The Ingress leads to nginx, not to the API,
  so the rule about `/api` exists once. Port 80 of the node is port 8088 on 127.0.0.1.
- **The browser test of ADR-0057 also runs on kind**, against the scorer, API and tables of the
  cluster. The password behind the hash in `.env` is unknown, so the test puts a login of its own
  into the Secret and restores the old one at the end.
- **A stopped pod serves for 5 more seconds.** The browser test showed that requests got a 502 while
  a restarted API was replaced: the Service still led to the old pod, which had stopped listening.

### Alternatives considered

- The unprivileged nginx image: nothing to configure for the user, but its newest 1.30 release was
  three versions behind.
- The API serves the files: no proxy at all, but a new image of the API for each change of the
  console.
- ingress-nginx: the best known controller, but it is retired and gets no more fixes.
- `kubectl port-forward` to the console: no controller, but nothing of the Ingress would be tested.

### Consequences

- kind publishes ports only for a new cluster. `make kind-up` therefore stops at an older one and
  asks for `make kind-down`, instead of deleting it by itself.
- FastAPI also sends `X-Accel-Buffering: no`, and nginx passes chunks on even with buffering. The
  setting alone is therefore not what the stream test proves; the test fails if events are held
  back, as with gzip on the stream.
- The fixture replay on kind takes 24 seconds instead of one, so that a browser can watch it. It
  replays 2019-02-22, because 2019-02-20, its earlier day, has no fraud to review.
- Without HTTPS, the console works only on this machine, because the session cookie is secure.

## ADR-0059: Documents that repeat the code are generated or checked

### Context

The README shows numbers from `docs/results.md`, the API page shows the schema, the code tour names
functions, and the demo prints its guide. Each copy becomes wrong with the next change of its
source, and nobody notices.

### Decision

- **Generated:** `scripts/generate_api_docs.py` writes `docs/api.md` from the OpenAPI schema, and
  `scripts/results_table.py` writes the results table of the README from named cells of
  `docs/results.md`. Descriptions and examples of the API are in the code.
- **Checked:** `make verify-t36` fails if a generated page is old, a headline number is not in the
  section it links to, a function in the code tour cannot be imported, a Make target or file in the
  README does not exist, or a deep dive of the interview guide has no row in the code tour.
- **Read at run time:** `scripts/run_demo.py` reads titles, durations and talking points from
  `docs/demo-guide.md`.
- **`make demo` ingests the data if the Parquet file is missing**, so that the three commands of the
  quickstart are enough on a new machine. `FAST=1` needs no data and skips this.
- **AWS costs are list prices**, marked as an estimate, because nothing has been deployed there.

### Alternatives considered

- mkdocstrings and an OpenAPI plugin for MkDocs: less code, but the pages would exist only on the
  built site and not in the repository on GitHub.
- Numbers typed into the README: simplest, but they would differ after the next measurement.
- The README as a template that is filled in completely: more places for errors, for one table.

### Consequences

- A new measurement needs `make results-table`, and a change of the API needs `make api-docs`. The
  check says so.
- The checks prove that names and numbers match, not that a sentence is true. Text still needs a
  reader.
- Renaming a column or section in `docs/results.md` breaks the table, with a message that names the
  row.
- `docs/images/demo.gif` shows pictures of the console with sample data until a recording replaces
  it.
