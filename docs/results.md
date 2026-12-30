# Results

Purpose: record every measured number with its date and machine specs.

## Local stack

Measured on 2026-12-22. Machine: Intel Core i9-14900HX, 32 GB RAM, Windows 11, Docker Desktop
4.103.0 with 15.5 GiB for containers. Single runs, with images already downloaded.

| Measurement | Value |
| --- | --- |
| `make up` with empty volumes, until every service is healthy | 21 s |
| `make down` and `make up`, twice in a row, with existing data | 37 s in total |
| MLflow memory when idle, background jobs on | 2.28 GiB |
| MLflow memory when idle, background jobs off (current setting) | 0.62 GiB |
| TCP connection to MLflow through `localhost` | 2.04 s |
| TCP connection to MLflow through `127.0.0.1` | under 1 ms |

## Test fixture

Measured on 2026-12-22 on the same machine.

| Measurement | Value |
| --- | --- |
| Size of `sparkov_small.csv` | 4.37 MB |
| PR-AUC of LightGBM on amount, hour and category (first 15,000 rows train, last 5,000 test) | 0.98 |

Fraud makes up 1% of the test rows. The score only shows that the fixture has a pattern to learn;
it says nothing about results on real data.

## Ingestion

Measured on 2026-12-22 on the same machine, from both Sparkov files.

| Measurement | Value |
| --- | --- |
| Rows read and rows written | 1,852,394 |
| Distinct cards | 999 |
| Fraud | 9,651 rows (0.52%) |
| Period of `ts` | 2019-01-01 00:00:18 to 2020-12-31 23:59:34 |
| Size of `transactions.parquet` | 138.8 MB |

`validate` accepts the whole file and takes 0.4 s (single run, file already in memory).

Every `trans_num` is unique, rows are in time order, no value is missing, and no value equals a source
card number.

### What separates fraud

Measured on 2026-12-30 on the same machine, over all 1,852,394 rows.

| Value | Fraud | Legitimate |
| --- | --- | --- |
| Average amount | $531 | $68 |
| Median amount | $390 | $47 |
| Share between 22:00 and 03:59 UTC | 85% | 23% |
| Average distance from home to the merchant | 76 km | 76 km |

The simulator draws the merchant's position without regard to fraud, so the distance does not help the
model.

## Time split

Measured on 2026-12-22 on the same machine, with `transactions.parquet` and the `sparkov` profile.

| Split | Rows | Fraud rows | Fraud rate |
| --- | --- | --- | --- |
| `train` | 924,850 | 5,220 | 0.56% |
| `val` | 172,843 | 1,123 | 0.65% |
| `holdout` | 229,040 | 1,296 | 0.57% |
| `replay` | 525,661 | 2,012 | 0.38% |

The rows add up to the 1,852,394 in the file, and no `trans_num` is in two splits. Splitting takes
0.4 s (single run, file already in memory). Fraud is rarer in `replay` than in the splits used for
training and evaluation.

## Baseline model

Measured on 2026-12-22 on the same machine, in a Linux container (Python 3.12.16) limited to 8
threads. LightGBM on raw features with the settings in `config/model.yaml`: fitted on `train`, scored
on `val`.

| Data | `val_pr_auc` | Fraud rate in `val` |
| --- | --- | --- |
| Sparkov, `sparkov` profile | 0.9073 | 0.65% |
| Test fixture, `fixture` profile | 0.8670 | 0.90% |

Random scores would give a PR-AUC close to the fraud rate. Two runs on the Sparkov data, one with the
MLflow server and one offline, gave the same value to all digits. They took 7 s and 11 s, including
loading, validation and logging. The offline run on Windows with scikit-learn 1.8.0 gave the same value
in 13 s. With pandas 3.0.6 instead of 3.1.2 the value is also the same (0.9073395157933399).

## Feature table

Measured on 2026-12-22 on the same machine, on Windows, with `transactions.parquet` and the `sparkov`
profile. Single runs of `make features`.

| Measurement | Value |
| --- | --- |
| Rows read and rows written | 1,852,394 |
| First build, including validation and writing | 42 s |
| Second run, table reused | 1.1 s |
| Size of the feature table | 147.9 MB |

For 100 random rows, the features equal a recomputation from only the card's earlier rows, to the last
digit. The table has no missing values.

## Evaluation and thresholds

Measured on 2026-12-22 on the same machine, on Windows, with the baseline model fitted on `train` and
scored on `val` (`sparkov` profile). Single run.

| Slice | Rows | Fraud rows | PR-AUC | Recall at 1% FPR |
| --- | --- | --- | --- | --- |
| All of `val` | 172,843 | 1,123 | 0.907 | 0.960 |
| 00-06 UTC | 33,959 | 402 | 0.985 | 0.995 |
| 06-12 UTC | 33,597 | 44 | 0.864 | 0.977 |
| 12-18 UTC | 52,377 | 64 | 0.606 | 0.844 |
| 18-24 UTC | 52,910 | 613 | 0.870 | 0.894 |
| `grocery_pos`, best category | 16,614 | 267 | 0.999 | 1.000 |
| `kids_pets`, worst category by PR-AUC | 15,077 | 34 | 0.112 | 0.647 |

Four of the 14 categories have a PR-AUC below 0.4: `kids_pets`, `health_fitness`, `personal_care` and
`food_dining`. Each has 34 fraud rows or fewer, so these values are rough.

| Threshold result, with 15 dollars per false decline | Value |
| --- | --- |
| Decline threshold | 0.03 |
| Review threshold | 0.015 |
| Fraud caught | $585,837 of $600,636 (1,058 of 1,123 transactions) |
| Legitimate amount declined | $356,512 of $11,594,489 (1,098 transactions) |
| Total cost | $31,268, against $600,636 without a model |

The threshold was chosen on the same data, so the dollar values are optimistic. It is low because an
average fraud of $535 costs as much as 36 false declines. Evaluation takes 0.3 s and choosing the
thresholds 0.01 s.

## Training pipeline

Measured on 2026-12-22 on the same machine, on Windows, with `transactions.parquet`, the `sparkov`
profile, 30 trials and `OMP_NUM_THREADS=8`. Single run of `make train`, logged to the MLflow server.

| Measurement | Baseline | Tuned model |
| --- | --- | --- |
| PR-AUC on `val` | 0.907 | 0.987 |
| PR-AUC on `holdout` | 0.903 | 0.982 |
| PR-AUC on `holdout`, test fixture with 3 trials | 0.819 | 0.985 |

Most of the gain comes from the card-history features: the first trial uses the baseline's tree
settings and already reaches 0.982 on `val`. The other 29 trials add 0.005.

| Tuned model on `holdout` | Value |
| --- | --- |
| Recall at 1% FPR | 0.994 |
| Decline threshold, chosen on `val` | 0.07 |
| Review threshold | 0.035 |
| False decline rate at the decline threshold | 0.13% |
| Weakest part of the day, 12-18 UTC (62 fraud rows) | PR-AUC 0.862 |
| Weakest category, `food_dining` (27 fraud rows) | PR-AUC 0.870 |

The run took 11 min 45 s, with the test suite running next to it for part of that time. The best
trial has 1,406 trees. `make train-smoke` takes 25 s, most of it to start Prefect.

## Promotion gate

Measured on 2026-12-22 on the same machine, on Windows, with the feature table and the `sparkov`
profile. Every model uses the baseline's tree settings, is fitted on `train` or a part of it, gets its
threshold from `val` and is measured on `holdout`.

| Model | PR-AUC | PR-AUC of `gas_transport` | Decline threshold | False decline rate |
| --- | --- | --- | --- | --- |
| A: all of `train` | 0.976 | 0.997 | 0.05 | 0.17% |
| B: random 5% of `train` | 0.932 | 0.955 | 0.01 | 0.19% |
| C: `train` without fraud in `gas_transport` | 0.903 | 0.380 | 0.02 | 0.27% |

The gate still had the rule `fdr`, which rejected any rise of the false decline rate (ADR-0047):

| Champion | Challenger | Gate |
| --- | --- | --- |
| A | B | Rejected: `pr_auc`, `fdr` and 14 slices |
| A | C | Rejected: `pr_auc`, `fdr`, `slice:gas_transport`, `slice:00-06`, `slice:06-12` |
| A | A | Rejected: `pr_auc` |
| B | A | Passed |

One comparison takes 1.3 s for the 229,040 rows.

A full `make train` on the same day, with 30 trials, unchanged data and `OMP_NUM_THREADS=8`, took about
11 min 40 s. It gave the same `holdout` PR-AUC as version 1 (0.9823561080728815). Version 1 became the
first champion, and the new version 2 was rejected with `pr_auc`.

## Transaction replay

Measured on 2026-12-23 on the same machine, on Windows. Single run with July 2020 of the real data at
`--speed max`, sent to a temporary topic with 6 partitions.

| Measurement | Value |
| --- | --- |
| Transactions | 85,848 |
| Store the labels in Postgres | 2.6 s |
| Send the events and wait for every delivery | 1.9 s (about 44,500 per second) |

## Scoring consumer

Measured on 2026-12-23 on the same machine. Single runs with one scorer container, `fraud-scorer`
version 1 (1,406 trees) and transactions from July 2020. Another test container ran for part of the
time.

| Measurement | Value |
| --- | --- |
| Throughput with 2,500 waiting events | 145 per second |
| Mean time from sending to decision, at 25 events per second (500 events) | 25 ms |
| Share of those within 25 ms | 80% |
| Share of those within 50 ms | 99.6% |
| Memory of the container | 199 MiB |
| From moving the aliases to the first decision of the new model | 26 s |
| Share of events on the challenger with `canary_pct` 30 (1,000 events) | 32% |

## Canary routing

Measured on 2026-12-23 on the same machine, by calling `route` with `canary_pct` 10.

| Transactions | Share routed to the challenger |
| --- | --- |
| 100,000 random IDs, seed 42 | 9.93% |
| The 1,854 transactions of 2020-07-01 in the real data | 10.57% (196) |

`make verify-t16` runs the scorer container on simulated days made from the test fixture:

| Rollout controls | Decisions | Result |
| --- | --- | --- |
| `canary_pct` 10, shadow off | 5,000 | Share of the challenger within 8-12%; no shadow rows |
| `canary_pct` 0, shadow on | One per transaction of the day | All by the champion; one shadow row for each |

## Feature parity

Measured on 2026-12-23 on the same machine with `make verify-t17`: the first 5,000 transactions of the
test fixture (50 cards, 15 days). The batch builder ran on Windows. The scorer ran in its Linux
container and started with an empty Redis database. Two values match if they differ by at most 1e-9;
`category` must be equal.

| Features | Share matching | Largest difference |
| --- | --- | --- |
| `cnt_1h`, `cnt_24h`, `cnt_7d` | 100% | 0 |
| `sum_amt_1h`, `sum_amt_24h`, `sum_amt_7d` | 100% | 0 |
| `max_amt_1h`, `max_amt_24h`, `max_amt_7d` | 100% | 0 |
| `secs_since_last`, `amt_to_card_avg` | 100% | 0 |
| `dist_km` | 100% | 2.8e-14 (211 rows are not equal to the last digit) |
| `hour`, `category`, `amt` | 100% | 0 |
| All 75,000 values | 100% | 2.8e-14 |

With the 1h window set to 3,500 s in the scorer only, the comparison fails as it should:

| Features | Share matching | Rows that differ |
| --- | --- | --- |
| `cnt_1h`, `sum_amt_1h` | 99.02% | 49 |
| `max_amt_1h` | 99.34% | 33 |
| The other 12 | 100% | 0 |

In 49 of the 5,000 rows, the card has an earlier transaction between 3,500 and 3,600 seconds ago, so
the test finds every row that the wrong window can change. Both tests together take about 1.5 minutes.

## Metrics during a replay

Measured on 2026-12-23 on the same machine. Single run: 1,500 transactions of the test fixture sent
over 45 s, about 33 per second, to a separate scorer container with a small test model (20 trees).
The values come from the dashboard's queries over the last 30 s, with a scrape every second.

| Measurement | Value |
| --- | --- |
| p50 from sending to decision | 22 ms |
| p99 from sending to decision | 50 ms |
| Consumer lag when the last transaction was sent | 2 |

Both percentiles are interpolated within a histogram bucket (10-25 ms and 25-50 ms).

## Kubernetes on kind

Measured on 2026-12-23 on the same machine, with one kind node (Kubernetes 1.36.4). Single runs with
the small champion that `make kind-up` trains on the test fixture.

| Measurement | Value |
| --- | --- |
| `make verify-t19` without a cluster, with cached image builds, while other tests ran | 2 min 51 s |
| `make verify-t19` with a cluster, measured on 2026-12-24 | 1 min 25 s |
| Memory of the node, idle | 2.7 GiB |

To see the autoscaler work, the 10 days of the fixture's `replay` split were sent at full speed:

| Time since the start of the Job | Decisions | Scorer pods wanted | Scorer pods ready |
| --- | --- | --- | --- |
| 19 s | 2,258 | 1 | 1 |
| 25 s | 3,013 | 4 | 1 |
| 32 s | 3,271 | 4 | 4 |

All 3,271 transactions got exactly one decision. The new pods were ready only when almost everything
was scored, so this run does not show how much faster four pods are.

## Scoring over HTTP

Measured on 2026-12-24 on the same machine with `load_tests/score_endpoint.js`: one API container with
one process, `fraud-scorer` version 1, cards without stored history. Single runs of 20 s, of which the
first 5 s raise the rate.

| Target rate | Requests answered | p99 latency | Requests not sent in time |
| --- | --- | --- | --- |
| 100 per second | 88 per second on average, with the ramp | 7 ms | 0 |
| 200 per second | 166 per second | 801 ms | 99 |
| 400 per second | 167 per second | 1.35 s | 3,530 |

One process therefore answers about 165 requests per second. No request failed.

## Load test

`make load-test MODE=<mode>` appends a row here. The modes answer different questions:

- `capacity`: how many events per second does one scorer sustain? The replay keeps 1,000 events
  waiting, so the scorer is never idle.
- `steady`: how long does a decision take at normal load? Events arrive evenly at 100 per second,
  about 65% of the capacity.
- `scale-out`: how many events per second do three scorers sustain? It is the capacity run with three
  containers in one consumer group, which share the six partitions.

**The p99 of a capacity run includes the wait in the queue.** Latency runs from sending an event to
its stored and published decision. With 1,000 events ahead of it and 159 scored per second, an event
waits about 1,000 / 159 = 6.3 s before its own turn, which takes about 6 ms. The measured median is
6.25 s. The number therefore follows from the queue limit: half the limit would halve it. The p99 of
the scale-out run includes the same wait. Only the steady run shows the latency at normal load.

Percentiles are interpolated within a histogram bucket: 5 to 25 ms wide between 10 and 100 ms, and
2.5 s wide between 5 and 15 s. The sender's clock (Windows) and the scorer's (Docker's virtual
machine) differed by up to 1 ms. Peak lag is the highest value at a scrape, every 15 s, so a shorter
peak can be missed. Recovery is the time from the end of the replay until the lag is below 100.

| Date | Mode | Scorers | Load | Data | Duration | Model version | Events/s | p50 latency | p99 latency | Peak lag | Recovery | Machine |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-24 | capacity | 1 | 1000 waiting | `sparkov`, `replay` | 600 s | 1 | 159 | 6.25 s | 7.50 s | 998 | 5.4 s | Intel(R) Core(TM) i9-14900HX, 32 threads, 15.5 GiB for containers, Windows 11 |
| 2026-12-24 | steady | 1 | 100 per second | `sparkov`, `replay` | 600 s | 1 | 100 | 18 ms | 43 ms | 2 | 0.0 s | Intel(R) Core(TM) i9-14900HX, 32 threads, 15.5 GiB for containers, Windows 11 |
| 2026-12-24 | scale-out | 3 | 1000 waiting | `sparkov`, `replay` | 600 s | 1 | 422 | 392 ms | 7.42 s | 994 | 5.4 s | Intel(R) Core(TM) i9-14900HX, 32 threads, 15.5 GiB for containers, Windows 11 |
| 2026-12-27 | steady | 1 | 100 per second | `sparkov`, `replay` | 600 s | 3 | 100 | 25 ms | 8.79 s | 795 | 0.0 s | Intel(R) Core(TM) i9-14900HX, 32 threads, 15.5 GiB for containers, Windows 11 |
| 2026-12-29 | steady | 1 | 100 per second | `sparkov`, `replay` | 600 s | 3 | 100 | 26 ms | 185 ms | 24 | 0.0 s | Intel(R) Core(TM) i9-14900HX, 32 threads, 15.5 GiB for containers, Windows 11 |
| 2026-12-29 | steady | 1 | 100 per second | `sparkov`, `replay` | 600 s | 3 | 100 | 17 ms | 30 ms | 2 | 0.0 s | Intel(R) Core(TM) i9-14900HX, 32 threads, 23.5 GiB for containers, Windows 11 |
| 2026-12-29 | steady | 1 | 100 per second | `sparkov`, `replay` | 600 s | 3 | 100 | 17 ms | 30 ms | 3 | 0.0 s | Intel(R) Core(TM) i9-14900HX, 32 threads, 23.5 GiB for containers, Windows 11 |

Two other projects were running on the machine during the steady run of 2026-12-27. In the first one
of 2026-12-29, the whole machine was slower than on 2026-12-24, also with the old code; see
[Reason codes](#reason-codes). The other two came after a restart of Docker with more memory, and
after the scorer stopped [reading the categories for each event](#categories-read-once). The first of
these two is now the reference of `make verify-t31-latency`. The limit is 36 ms, 20% above its 30 ms,
and the second one is within it.

In the steady run of 2026-12-24, the median is 18 ms and the p99 is 43 ms. No scrape saw more than 2
waiting events, so almost no time is spent in the queue. The p99 of single minutes was between 30
and 49 ms.

Three scorers sustained 422 events per second, 2.65 times the 159 of one. Two things keep it below 3:

- Each scorer is a little slower: the busiest one made 147 decisions per second. All three share one
  Redis, Postgres and Redpanda on the same machine.
- The cards are not spread evenly. The scorer with partitions 0 and 1 got 35% of the events, and on
  average about 860 of the 1,000 waiting events were its own. The other two kept up with their share
  (136 and 137 per second). Hence the median of 392 ms next to a p99 of 7.42 s.

An earlier steady run on 2026-12-24 is not in the table. Another program used about 30 of the 32
threads, and the scorer handled only about 45 events per second.

## Reason codes

Measured on 2026-12-27 on the same machine, but **on battery power**, with a kind cluster and the
containers of another project running. Model with 1,406 trees, one thread, in the scorer container.

| Measurement | Value |
| --- | --- |
| Score one transaction, median and p99 of 300 | 3.6 ms, 8.0 ms |
| Explain it, median and p99 of 300 | 7.1 ms, 15.1 ms |
| Build the explainer of a model | 0.58 s |
| Peak memory of the process, before and after building it | 313 MiB, 382 MiB |
| Reviews and declines among 525,661 stored decisions | 0.57% |

Steady runs of 60 s with the scorer from before this change and the new one, in the order they ran:

| Rate | p99 before | p99 with reasons |
| --- | --- | --- |
| 50 per second | 38 ms | 40 ms |
| 100 per second | | 29.55 s |
| 100 per second | 64 ms | 201 ms |
| 100 per second | 219 ms | 90 ms |

The old scorer alone varied between 64 and 219 ms at 100 per second. In a run of 600 s it fell behind
and reached 29.81 s. CPU time per event was about equal: 6.8 ms before, 6.3 and 7.1 ms after.

The first steady run of 2026-12-29 in the [load test](#load-test) table reached a p99 of 185 ms. The
limit was 51.6 ms, 20% above the 43 ms of 2026-12-24. The reason codes are not the reason. At that
time, scorers of three commits took turns with 2,500 events of the test fixture at full speed, with
the champion of 1,406 trees, version 3:

| Scorer | Events/s | CPU time per event |
| --- | --- | --- |
| Commit `e07ed2c`, 2026-12-24, two runs | 100, 99 | 6.0 ms, 6.2 ms |
| Commit `8dff637`, before the reason codes, one run | 100 | 6.1 ms |
| With reason codes and console, two runs | 101, 98 | 6.2 ms, 6.2 ms |

On 2026-12-24, one scorer sustained 159 events per second. After a restart of Docker on 2026-12-29,
the same code sustained 159 to 163 again, so the machine was slow and not the scorer. What slowed it
down is not known.

The next two steady runs of 2026-12-29 both reached a p99 of 30 ms. They had 23.5 GiB for containers,
all earlier ones 15.5 GiB, so they are only compared with each other.

### Categories read once

Until 2026-12-29, the scorer read and parsed `config/categories.yaml` again for each transaction.
Measured that day with the champion of 1,406 trees, version 3. The old and the new scorer took turns
in capacity runs of 60 s with the test fixture, two runs each:

| Scorer | Events/s | CPU time of the run |
| --- | --- | --- |
| Reads the file for each transaction | 163, 159 | 36.6 s, 36.4 s |
| Reads it once | 178, 176 | 33.7 s, 33.7 s |

On Windows, outside the container, the mean time to score one of 300 transactions fell from 5.3 ms to
3.2 ms.

## Review queue

Measured on 2026-12-28 on the same machine with `EXPLAIN ANALYZE`, for one page of 50 decisions.

| Table | Page | Without an index on flagged decisions | With it |
| --- | --- | --- | --- |
| 555,000 synthetic decisions, 0.6% flagged, almost all judged | First; must skip 3,000 judged ones | 51 ms | 10 ms |
| 525,661 real decisions, 0.6% flagged, none judged | Last | 0.2 ms | 0.1 ms |

The index is not worth another migration, so there is none.

## Console

Measured on 2026-12-28 on the same machine: `make console` and Chromium with the real API, Kafka
and Postgres, while 100 decisions per second were sent. One run.

| Measurement | Value |
| --- | --- |
| From the login to the open decision stream | 38 ms |
| Rows in the feed, all different | 200 |
| Longest time between two frames in 3 s | 179 ms |
| Built JavaScript | 426 kB, 135 kB with gzip |

The 10 browser tests take 45 s with `npx playwright test` on that day and machine, 24 s of them for
the replay of 324 transactions.

The console container, measured on 2026-12-28 on the same machine. Single runs.

| Measurement | Value |
| --- | --- |
| Size of the image | 30.8 MB |
| Memory when idle | 4 MiB |
| 10 browser tests through the Ingress of kind, with the API restarted twice | 74 s |
| Failed requests of 347 through the Ingress while the API and the console were restarted | 0 |

Lowest contrast of each colour on the two backgrounds, computed from `frontend/src/theme.css`. WCAG
AA asks for 4.5.

| Text | Paper | Carbon copy |
| --- | --- | --- |
| Ink | 13.7 | 12.2 |
| Faded ink | 5.9 | 6.6 |
| Decline | 5.2 | 6.3 |
| Review | 5.1 | 7.4 |
| Approve | 5.2 | 7.5 |

## Drift detection

Measured on 2026-12-24 on the same machine, on Windows: the stored decisions of model version 1 for
the whole `replay` split, in 7-day windows from 2020-07-01, against its `sparkov` training data and
holdout scores.

| Weeks starting | Decisions per week | `drift_share` | `score_psi` | Drifted by the thresholds |
| --- | --- | --- | --- | --- |
| 2020-07-01, cards without history | 20,050 | 0.33 | 0.097 | No |
| 2020-07-08 to 2020-08-26 | 19,473 to 19,926 | 0.07 to 0.13 | 0.003 to 0.006 | No |
| 2020-09-02 to 2020-11-18 | 15,658 to 16,303 | 0.20 to 0.33 | 0.003 to 0.008 | No |
| 2020-11-25 | 22,199 | 0.40 | 0.011 | No, exactly at the threshold |
| 2020-12-02 to 2020-12-23 | 31,517 to 31,921 | 0.53 to 0.60 | 0.068 to 0.158 | Yes |

The December weeks have twice as many transactions as those in autumn. So the counts and sums per
card move most (`cnt_7d` up to 1.25), while `amt` itself stays at its usual distribution.

As a check, the amounts of the week from 2020-08-12 were tripled in the transactions, and all
features and scores were computed again, with one week of card history. `drift_share` rose from 0.13
to 0.60 and `score_psi` from 0.005 to 1.59.

Comparing one window takes about 1 s. The reference adds 2.7 MB to each model version.

## Live performance

Measured on 2026-12-24 on the same machine: the stored decisions of model version 1 for the `replay`
split, joined to their chargebacks at the end of a simulated day. Each row covers the labels released
in the 30 days before.

| End of day | Labels released so far | Fraud in window | `live_pr_auc` | `capture_rate` | `fraud_dollars_caught` |
| --- | --- | --- | --- | --- | --- |
| 30 (2020-07-31) | 1 | 0 | Unknown | Unknown | 0 |
| 60 (2020-08-30) | 83,557 | 309 | 0.945 | 0.948 | 149,315 |
| 90 (2020-09-29) | 167,198 | 417 | 0.974 | 0.969 | 206,349 |
| 120 (2020-10-29) | 239,601 | 334 | 0.974 | 0.976 | 196,516 |
| 150 (2020-11-28) | 308,092 | 382 | 0.977 | 0.976 | 197,831 |
| 180 (2020-12-28) | 375,111 | 304 | 0.969 | 0.970 | 155,340 |

The first full window is the lowest, because its cards started without a history. Every released
label had a decision.

The length of the window is a trade-off. The ranges leave out the days on which the 30-day window was
not full yet (14 days for the two shorter windows, which were measured every third day):

| Window | Fraud in it | `live_pr_auc` | `capture_rate` |
| --- | --- | --- | --- |
| 7 days | 48 to 148 | 0.914 to 0.993 | 0.894 to 1.000 |
| 14 days | 111 to 241 | 0.943 to 0.992 | 0.938 to 1.000 |
| 30 days (used) | 252 to 429 | 0.945 to 0.982 | 0.948 to 0.986 |

Reading and measuring one 30-day window of up to 84,000 labels takes at most 0.42 s, with three
running at once.

## Injected drift

Measured on 2026-12-24 on the same machine, on Windows. The injectors changed the `replay` split from
2020-08-01 on. Features were then computed again from 2020-07-01 and scored offline by the champion,
version 3. The quality columns cover August 2020, 88,759 transactions.

| Injector | Fraud rate from 2020-08-01 | Fraud in August | PR-AUC | Capture rate |
| --- | --- | --- | --- | --- |
| None | 0.384% (1,691 of 439,813) | 415 | 0.974 | 0.969 |
| `tactic_shift` | 0.384% (1,691 of 439,813) | 415 | 0.036 | 0.031 |
| `volume_spike` | 0.769% (3,382 of 439,813) | 768 | 0.852 | 0.786 |

`tactic_shift` moved fraud to `home`, `health_fitness` and `food_dining`. Each of the two injectors
takes 0.7 s for the whole split. `malformed` broke 4,424 of the 88,759 messages of August, 4.98% with
a configured share of 5%.

## Retrain trigger

Measured on 2026-12-25 on the same machine, on Windows. The drift and label flows ran for every week
and day of the `replay` split, and the trigger read their gauges over HTTP. The limits are 0.4 for
`drift_share`, 0.2 for `score_psi` and 0.785 for `capture_rate`: 80% of 0.981, which the champion
catches on `holdout`. The model is `fraud-scorer` version 3.

### Clean data

The decisions are those the scorer made for the unchanged split. They were made by version 1, which
is the same model as version 3: equal trees and thresholds, and equal scores for 105,937 decisions.

| Period | Days checked | Triggers | Highest `drift_share` | Highest `score_psi` | Lowest `capture_rate` |
| --- | --- | --- | --- | --- | --- |
| 2020-07-02 to 2020-11-30 | 152 | **0 false triggers** (target 0) | 0.33 | 0.097 | 0.928 |
| December 2020 | 31 | 1, natural drift | 0.60 | 0.158 | 0.953 |

The first period has 21 weeks, so more than five times the 4 clean weeks that were asked for. The
capture rate is known from 2020-08-01 on, and compared from 50 frauds in the window.

The trigger in December is reported apart, because the shopping season really changes the features.
It fired on 2020-12-09 on `drift_share` alone (0.53), at the end of the first full week of December.
The later weeks, up to 0.60, fell into the cooldown.

Without the minimum of 50 frauds there would have been one false trigger, on 2020-08-01: the window
had 3 frauds, and one was missed.

### With `tactic_shift`

The replayer's injector changed the fraud from 2020-08-01 on. Six scorer containers scored the 276,131
transactions from 2020-07-01 to 2020-10-14 from Kafka in 8 min 47 s, on topics and tables of their own.

| Trigger | Signal | Days after the start of the drift | `capture_rate` | `drift_share` | `score_psi` |
| --- | --- | --- | --- | --- | --- |
| 2020-09-04 | `capture_rate` only | **34** | 0.770 | 0.07 | 0.013 |
| 2020-10-04, after the cooldown | `capture_rate` only | 64 | 0.043 | 0.33 | 0.080 |

Of the 34 days, 30 are the delay of the labels. The other 4 pass until enough of the 348 frauds in the
30-day window are of the new kind. Without a new model, the capture rate falls to 0.029. No drift
signal fired in the whole run: its highest `drift_share` was 0.33, as in the clean run.

`make drift`, `make labels` and `make retrain-trigger` were also started as three processes on ports
8003 and 8004, with the decisions up to 2020-09-04. They gave the same trigger, with the same capture
rate, and started the training pipeline.

### What the retraining achieves

At the first trigger, the labels until 2020-08-05 are known. `holdout` then has 69 frauds of the new
kind, and `val` and `train` have none, so this training cannot learn the new tactic. The training that
the three processes started, with 30 trials, took 13 min. The gate rejected its model for `pr_auc` and
`slice:grocery_net`.

At the second one, labels until 2020-09-04 are known, and `train` has 94 frauds of the new kind among
its 415. This training was run with 10 trials and took 2 min 50 s. Both models were then compared on
the 26,496 transactions from 2020-10-04 on, which neither was trained on, with 173 frauds:

| Model | PR-AUC | Capture rate | False decline rate |
| --- | --- | --- | --- |
| Champion | 0.098 | 0.104 | 0.14% |
| Retrained at the second trigger | 0.696 | 0.757 | 0.53% |

**The promotion gate rejected the retrained model**, with `fdr` as the only reason: it declined more
legitimate transactions than the champion, and the gate then allowed no increase at all. The new
fraud looks like ordinary purchases, so a model that catches it has to decline some of those.

### Gate on cost after `tactic_shift`

Measured on 2026-12-25 on the same machine, on Windows, after the gate rule had changed (ADR-0047).
The replay with `tactic_shift` and the training at the second trigger, 2020-10-04 with 10 trials,
were repeated. The training took 2 min 5 s, with `make verify` running next to it.

**The promotion gate passed the retrained model.** It was compared with the champion on the 14 days
with the latest released labels, 2020-08-21 to 2020-09-03: 38,718 transactions, 160 of them fraud.

| Gate window | Champion | Retrained | Rule |
| --- | --- | --- | --- |
| PR-AUC | 0.060 | 0.603 | At least 0.005 higher |
| Total cost | $25,759 | $7,935 | Lower |
| Missed fraud | $25,129 | $5,265 | Part of the cost |
| False declines, $15 each | 42 | 178 | Part of the cost |
| False decline rate | 0.11% | 0.46% | At most 1%, the rule at that time |
| Capture rate | 0.063 | 0.756 | Not checked |

No slice fell by more than 0.03. The decline threshold of the retrained model is 0.01, the lowest
one that is tried.

The result holds on the 26,496 later transactions of the table above, which are unseen by both
models: the cost falls from $21,819 to $6,623, with a false decline rate of 0.53% instead of 0.14%.

### Gate with `fdr_increase` after `tactic_shift`

Measured on 2026-12-26 on the same machine, on Windows, after the limit on false declines had become
relative to the champion (ADR-0047). The rows of the replay were computed without the stream, from
the injector and the feature code. Training at 2020-10-04 with 10 trials gave the same model metrics
as the table above. The bad challenger is the one of `make force-bad-challenger`.

| 2020-08-21 to 2020-09-03 | Champion | Retrained | Bad challenger | Rule |
| --- | --- | --- | --- | --- |
| PR-AUC | 0.060 | 0.603 | 0.060 | At least 0.005 higher |
| Total cost | $25,759 | $7,935 | $27,843 | Lower |
| False declines | 42 | 178 | 947 | Part of the cost |
| False decline rate | 0.11% | 0.46% | 2.46% | |
| Above the champion | | 0.35 points | 2.35 points | At most 1 point |
| Gate | | **Passed** | **Rejected**: `pr_auc`, `cost`, `fdr_increase` | |

## Alerts

Measured on 2026-12-25 on the same machine, on Windows. Single runs.

| Situation | Result |
| --- | --- |
| Stored decisions of the clean replay until 2020-12-31, `make up`, real drift and label pipelines | `DriftHigh` fires with `drift_share` 0.53, the natural drift of December |
| The same alert, sent by Alertmanager to port 8005 | Logged by the receiver of the retrain trigger |
| `tactic_shift` on the test fixture, 8 weeks | `CaptureDrop` fires and reaches the receiver; one retraining, started by the trigger itself |
| Scorer container killed, limit 1 minute, scrape every second | `ScorerDown` fires after 62 s |

`CaptureDrop` could not be tried with the stored decisions: the local champion, version 3, was trained
before the tag `capture_rate` existed, so `capture_rate_baseline` is NaN.

## Rollout

Measured on 2026-12-26 on the same machine, on Windows. Single run of `make verify-t27`: one scorer
container with the two small test models, 100 transactions per second from the test fixture, and the
steps of `config/rollout.yaml`, 3 simulated days each. Other tests ran at the same time.

| Step | Transactions | Share of the challenger | Decline rate, champion | Decline rate, challenger | p99, champion | p99, challenger |
| --- | --- | --- | --- | --- | --- | --- |
| Shadow | 500 | 0% | 0.60% | 0.80% | 2.46 s | None |
| 10% | 2,500 | 10.2% | 0.58% | 0.56% | 2.48 s | 2.48 s |
| 50% | 3,000 | 50.1% | 0.60% | 0.47% | 0.99 s | 0.99 s |
| 100% | 3,500 | 100.0% | None | 0.57% | None | 0.14 s |

The target is a share within 2 percentage points of `canary_pct`. No errors occurred, version 2 became
champion, and all 200 transactions sent afterwards were decided by it. The IDs are chosen so that
their hashes match each share to 0.3 points, so the table shows the delay of the switch and not the
luck of the draw. The p99 is above that of the [load test](#load-test) because of the other tests.

In an earlier run without a pause between the steps, transactions were sent as fast as possible. The
shadow step then ended when only 84 of its 1,000 transactions had been scored, because the scorer had
reached the end on one partition first. The check stopped that rollout with `too_few_decisions`.

In CI, the same test once stopped its healthy challenger at 10% (run of 2026-12-26 on `main`, GitHub's
Linux runner), when the check had only the ratio of 1.5:

| Model | Decisions | p99 |
| --- | --- | --- |
| Champion | 2,249 | 14.6 ms |
| Challenger | 251 | 27.4 ms |

That is 1.9 times the champion's p99, but 13 ms more. Since
[ADR-0051](decisions.md#adr-0051-a-slower-challenger-fails-only-above-a-ratio-and-an-increase), the
difference must also be more than 50 ms.

## Rollback

Measured on 2026-12-26 on the same machine, on Windows. Single run of `make verify-t28-stack`: one
scorer container with small test models and 100 transactions per second from the test fixture.

| Measurement | Bad challenger | Challenger that crashes the scorer |
| --- | --- | --- |
| Rollout stopped at | 10% | 10% |
| Reason | `decline_rate` | `scorer_stalled` |
| From the failed check to the row `rolled_back` | 9 ms | No check |
| From the start of the step to the rollback | Not measured | 11.2 s, with a timeout of 10 s instead of 120 s |
| Champion afterwards | Unchanged | Unchanged |

In the 10% step, the bad challenger decided 243 of 2,500 transactions. It would have declined all
2,500, the champion declined 0.53% of its own. Their p99 was the same, 2.47 s. After the crash, the
restarted scorer decided every waiting transaction with the champion.

The test champion is weak, so its bad copy declines everything. The effect on the real champion was
computed from the scores of its 85,848 decisions of July 2020, without a rollout:

| Model | Decline rate | Above the champion |
| --- | --- | --- |
| Champion, threshold 0.07 | 0.51% | |
| Its copy with the threshold 0.05 only | 0.55% | 0.04 points, which passes the check |
| Its copy with 100 times the odds and the threshold 0.05 | 3.78% | 3.27 points; the limit is 1 |

## BAF drift benchmark

<!-- baf-benchmark:start -->

Measured on 2026-12-26 with `Base.csv`, 1,000,000 rows,
on Windows 11, AMD64, 32 threads.

| month | drift_flag | champion_pr_auc | retrained_pr_auc | gate |
| --- | --- | --- | --- | --- |
| 3 | yes | 0.1503 | 0.1503 | rejected: pr_auc, cost |
| 4 | yes | 0.1616 | 0.1683 | passed |
| 5 | yes | 0.1731 | 0.1741 | rejected: pr_auc |
| 6 | yes | 0.1651 | 0.1687 | rejected: pr_auc, cost, fdr_increase |
| 7 | yes | 0.2028 | 0.2054 | rejected: pr_auc, fdr_increase |

<!-- baf-benchmark:end -->

The false decline rates behind the reasons, from the log of the same run:

| Month | Champion | Retrained | Difference in points | Cost, champion | Cost, retrained |
| --- | --- | --- | --- | --- | --- |
| 3 | 12.42% | 12.42% | 0.00 | $504,930 | $504,930 |
| 4 | 13.43% | 9.95% | -3.48 | $460,380 | $457,060 |
| 5 | 9.43% | 6.86% | -2.57 | $424,435 | $420,830 |
| 6 | 11.16% | 19.61% | +8.45 | $438,450 | $450,250 |
| 7 | 8.78% | 11.39% | +2.61 | $386,250 | $368,020 |

With the earlier ceiling of 1% on the rate itself, every month was rejected with `fdr_ceiling`,
month 4 for that reason only.

## Scripted demo

`make demo` and `make demo FAST=1` replace the row of their mode. Captures are shares of fraud by count.
The capture after the rollout covers only fraud that the new model decided itself.

- **In `full`, the new model recovers to 67%, not to the 96% from before.** It has
  seen the new tactic for about a month. The check allows a drop of 20% from its own holdout rate of
  77%, so its limit is 62%. That is based on 61 frauds.
- `fast` uses the small synthetic fixture, so its 95% comes from 20 frauds. It shows the mechanism only.
- In both modes, the gate rejected the first retraining and passed the second. Most of the simulated
  days are the cooldown between them.
- On 2026-12-26, `make verify-t30` ran `fast` four times in a row, three on empty volumes and one after
  `make demo-reset`: 13.1, 13.1, 13.1 and 12.8 minutes. The reset took less than 10 seconds.
- On 2026-12-29, five runs of `fast` took 14.4, 14.7, 14.0, 16.6 and 16.8 minutes. All steps passed,
  but `make verify-t30` failed twice on its limit of 15 minutes. The clean days are sent at about 173
  events per second, more than the 100 that one scorer handled on that day
  ([Reason codes](#reason-codes)), so the demo waits for the scorer.
- Later on 2026-12-29, after the restart of Docker and with the
  [categories read once](#categories-read-once), `make verify-t30` passed. Its four runs of `fast` took
  12.0, 11.8, 12.0 and 11.5 minutes.

| Mode | Date | Alert to 100%, simulated | Alert to 100%, real | Trainings | Capture before | Lowest capture | Capture after | Rollback of the bad model | Whole demo | Machine |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `fast` | 2026-12-29 | 27.2 days | 5.2 min | 2 | 1.00 | 0.02 | 0.95 | `decline_rate` | 11.5 min | Intel(R) Core(TM) i9-14900HX, 32 threads, 23.5 GiB for containers, Windows 11 |
| `full` | 2026-12-26 | 40.3 days | 21.3 min | 2 | 0.96 | 0.03 | 0.67 | `decline_rate` | 69.8 min | Intel(R) Core(TM) i9-14900HX, 32 threads, 15.5 GiB for containers, Windows 11 |

### Duration of each step

Read from the logs of the two runs in the table above, so without the pauses of a presenter. Rounded;
the steps add up to the whole demo within half a minute.

| Step | `fast`, 2026-12-29 | `full`, 2026-12-26 |
| --- | --- | --- |
| 1: Start with champion v1 | 20 s | 4.3 min, with the training of version 1 |
| 2: Replay clean traffic | 1.6 min | 12.4 min |
| 3: Inject a new fraud tactic | 6 s | 25 s |
| 4: Wait for the alert | 1 min | 13.9 min |
| 5: Confirm the capture drop | 1 s | 1 s |
| 6: Retrain, shadow, 10% canary | 3 min | 16.6 min |
| 7: Promote and recover | 3.8 min | 17.3 min |
| 8: Send broken messages | 6 s | 25 s |
| 9: Roll back a bad model | 1.6 min | 4 min |

In the `fast` run, Prometheus also raised `CanaryDeclineSpike` for the good model, 32 s after its
canary had started. The alert only informs, and the health check, which looks at the whole step, passed
the model.

## AWS cost estimate

**An estimate from list prices, not a bill: the project has not been deployed to AWS.** Prices are the
on-demand prices in US dollars for `us-east-1`, read on 2026-12-30 from the
[AWS price lists](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/index.json) and the data
behind the EC2 pricing pages. A month has 730 hours. Traffic, requests, backups, the load balancer's
capacity units and tax are not included.

Self-hosted: all containers on one machine, as in Docker Compose. They use about 3.2 GiB of memory on
the development machine.

| Item | Price | Per month |
| --- | --- | --- |
| EC2 `t4g.large`, 2 vCPU, 8 GiB | $0.0672 per hour | $49 |
| EBS `gp3`, 50 GB | $0.08 per GB | $4 |
| One public IPv4 address | $0.005 per hour | $4 |
| **Self-hosted, total** | | **$57** |

Managed: the smallest sizes that the services offer for this design.

| Item | Price | Per month |
| --- | --- | --- |
| EKS control plane | $0.10 per hour | $73 |
| Two EC2 `t4g.medium` nodes | $0.0336 per hour each | $49 |
| EBS `gp3` for the nodes, 2 x 20 GB | $0.08 per GB | $3 |
| MSK, two `kafka.t3.small` brokers | $0.0456 per hour each | $67 |
| MSK storage, 2 x 20 GB | $0.10 per GB | $4 |
| RDS PostgreSQL `db.t4g.micro`, one zone | $0.016 per hour | $12 |
| RDS storage, 20 GB `gp3` | $0.115 per GB | $2 |
| ElastiCache Redis `cache.t4g.micro` | $0.016 per hour | $12 |
| Application Load Balancer | $0.0225 per hour | $16 |
| Four public IPv4 addresses, two of them for the load balancer | $0.005 per hour each | $15 |
| **Managed, total** | | **$253** |

A SageMaker endpoint on one `ml.m5.large` would cost $0.115 per hour, $84 per month. It is not in the
total, because the scorer would still be needed for the card state and the routing.
