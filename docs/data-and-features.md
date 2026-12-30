# Data and features

Purpose: describe the source data, the time-based splits, the labels and every feature.

## Source data

`make data` downloads two Kaggle datasets. Git ignores `data/`, so the repository contains no row of
them.

| Dataset | Content | Licence | Folder | Use |
| --- | --- | --- | --- | --- |
| [Sparkov](https://www.kaggle.com/datasets/kartik2112/fraud-detection) | 1,852,394 simulated card transactions of 999 cards, 2019 and 2020, 0.52% fraud | [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/) | `data/raw` | Training and the replayed stream |
| [BAF](https://www.kaggle.com/datasets/sgpjesus/bank-account-fraud-dataset-neurips-2022) | 1,000,000 synthetic applications for a bank account in 8 months, 0.9% to 1.5% fraud per month | [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/) | `data/baf` | [Drift benchmark](#baf-applications) |

**Both datasets are generated, not real.** Sparkov comes from a simulator, so its fraud follows
rules that a model can learn almost completely. Scores on it say how well the system works, and not
how much fraud it would find at a bank. The licences are those that Kaggle named on 2026-12-30.

### Ingestion

`uv run python -m fraudstream.data.ingest` combines `fraudTrain.csv` and `fraudTest.csv` into
`data/processed/transactions.parquet`. Every row is kept, ordered by `ts` and then `trans_num`.

| Source column | Output |
| --- | --- |
| `trans_date_trans_time` | `ts`, read as UTC because the files name no timezone |
| `cc_num` | `card_id`, the HMAC-SHA256 of the number with `CARD_ID_SALT` as key, in hexadecimal |
| `first`, `last`, `street` | Dropped |
| Unnamed row number | Dropped; it restarts in each file |
| All others | Unchanged |

Ingestion stops with `DataValidationError` if a needed column is missing, a card number is not all
digits, a time is malformed, or a `trans_num` is missing or repeated.

Some coordinates in the real files have long decimals, such as `49.159046999999994`. A search for
13 to 19 digits finds them, but they are not card numbers.

### Validation

`fraudstream.data.schemas.validate(df)` checks a table in the form that ingestion writes. Except for
`is_fraud`, every column below is required. None may hold missing values, and other columns are
allowed.

| Column | Rule |
| --- | --- |
| `trans_num` | Text, unique |
| `card_id` | Text |
| `ts` | UTC datetime in microseconds, never earlier than the row before |
| `amt` | 0.01 to 50,000 |
| `category` | Listed in `config/categories.yaml` |
| `lat`, `merch_lat` | -90 to 90 |
| `long`, `merch_long` | -180 to 180 |
| `city_pop` | Whole number, 0 or more |
| `dob` | Text in the form `YYYY-MM-DD` |
| `is_fraud` | 0 or 1; the column is optional |

All checks run before the function raises `DataValidationError`, which names each failed check and
counts its failures. The failing rows and values go to one CSV file in `logs/validation`.

### Test fixture

Unit tests read `tests/fixtures/sparkov_small.csv`, never the real files. The generator next to it
writes the same bytes for the same seed. All people and card numbers are made up; card numbers start
with 9999, a range no card network issues.

| Property | Value |
| --- | --- |
| Rows | 20,000 over 60 days, from 2019-01-01, in time order |
| Cards | 50, with uneven activity |
| Fraud | 200 rows (1%), in 20 bursts of 10, each on one card within two days |
| Fraud pattern | Mostly 22:00 to 03:59, `shopping_net` and `misc_net`, high amounts |
| Columns | The 22 named Sparkov columns, without the unnamed row index of the real files |

As in the real files, `unix_time` is 2557 days behind `trans_date_trans_time`, and every merchant
name starts with `fraud_`, whatever the label. Use `trans_date_trans_time` as event time.

### BAF applications

The [drift benchmark](architecture.md#baf-drift-benchmark) reads `data/baf/Base.csv`: 1,000,000
applications for a bank account in 8 months, 0 to 7, of which 0.9% to 1.5% per month are fraud. It
has no cards, no payments and no time within a month, so nothing here goes through the feature code
or the stream.

| BAF column | Use |
| --- | --- |
| `fraud_bool` | Label |
| `month` | Time split only, never a model input |
| `proposed_credit_limit` | Model input, and the dollars lost if the fraud is missed |
| `payment_type` | Model input, and the slices of the promotion gate |
| `device_fraud_count` | Dropped; it is 0 in every row |
| The other 27 | Model inputs |

The data was published by Feedzai (Jesus et al., "Turning the Tables", NeurIPS 2022) under
[CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). `make data` downloads it, and
the full benchmark reads it. This repository contains none of its rows.

**The committed fixture `tests/fixtures/baf_small.csv` is synthetic, not BAF data.** The generator
next to it draws every value from simple distributions and writes the same bytes for the same seed.
Only the column names, types, category codes and rough value ranges follow BAF.

| Property | Value |
| --- | --- |
| Rows | 20,000, 2,500 in each of the months 0 to 7 |
| Fraud | 200 rows (1%), 25 in each month |
| Fraud pattern | Mostly high credit limits and risk scores, housing status `BA`, names that do not match the email |
| Drift | From month 3 on, more each month: `zip_count_4w`, `velocity_24h`, `velocity_4w`, `device_os` |

Four of 29 features are below the limit of 40%, so `drift_flag` is `no` in every month of the
fixture. Its scores say nothing about the real file.

## Splits

`fraudstream.data.time_split.split_by_time(df, profile)` puts every row in exactly one split by
`ts`. The boundaries are in `config/split.yaml`, one profile per dataset. A split starts at 00:00
UTC on its first day and ends where the next one starts; `replay` has no end.

| Split | `sparkov` profile (real data) | `fixture` profile | Use |
| --- | --- | --- | --- |
| `train` | 2019-01-01 to 2019-12-31 | 2019-01-01 to 2019-01-30 | Fit models |
| `val` | 2020-01-01 to 2020-03-31 | 2019-01-31 to 2019-02-09 | Tune parameters and thresholds |
| `holdout` | 2020-04-01 to 2020-06-30 | 2019-02-10 to 2019-02-19 | Final offline evaluation |
| `replay` | From 2020-07-01 | From 2019-02-20 | Live stream |

The splits follow each other in time, because a random split would let the model learn from the days
that it is tested on. The function raises `DataValidationError` if a row has no time or one before
`train` starts, or if a split would be empty. An empty split usually means the profile belongs to
other data. Row counts and fraud rates are in [Results](results.md#time-split).

A retraining uses other splits. `split_recent` counts back from the latest released label: 14 days
of `holdout`, 14 days of `val` before it, and `train` from 12 months before the end. The lengths are
under `retraining` in `config/model.yaml`.

## Labels

`is_fraud` is 1 for fraud and 0 otherwise. Metrics are reported for all rows, per `category`, and
per part of the day in UTC: `00-06`, `06-12`, `12-18` and `18-24`, each without its end hour.

In production, nobody knows at the time of a payment whether it is fraud. The label arrives as a
chargeback, weeks after the card holder has seen the statement. A system that uses labels earlier
than that looks better in a test than it can ever be. The replayer imitates the delay:

```mermaid
flowchart LR
    payment[Day 0: transaction is scored] --> wait[Days 1 to 29: label exists, nobody may use it]
    wait --> release[Day 30: label is released] --> metrics[Live metrics]
    release --> training[Data of a retraining]
```

It leaves `is_fraud` out of the stream and writes it to the Postgres table `labels`, where
`available_at` is `ts` plus 30 days of event time (`labels.delay_days` in `config/monitoring.yaml`).
The label pipeline uses only labels that have become available. A label also has a source:
`chargeback`, or `analyst` for a verdict from the console. The live metrics and the training data
use chargebacks only: analysts judge mostly what the model has flagged, so their labels are a biased
sample. The columns are listed in [Architecture](architecture.md#labels-table).

### Injected drift

The replayer can change the stream from a chosen day on, to test how the system reacts. Everything
before that day stays as it is. The settings are under `drift_injection` in
`config/monitoring.yaml`.

| `--inject` | What changes | Label |
| --- | --- | --- |
| `tactic_shift` | Fraud gets a category from the 3 with the lowest fraud rate in `train`, an hour from 10:00 to 15:59 and 0.3 times its amount | Stays fraud |
| `volume_spike` | Random legitimate transactions of defrauded cards copy category, merchant, amount and time of day from a real fraud, until there is twice as much fraud | Becomes fraud |
| `malformed` | 5% of the messages lack a field, have a value of the wrong type or are cut off | Stays as it was |

A moved transaction stays on its day, and `unix_time` moves with `ts`. `tactic_shift` keeps the
merchant, which then does not fit the new category; no feature uses the merchant.

## Features

`fraudstream.features.feature_engineering.compute_raw_features` computes the features that need no
card history. The baseline uses only these, so
its [result](results.md#training-pipeline) shows what the card history adds.

| Feature | Source columns | Meaning |
| --- | --- | --- |
| `amt` | `amt` | Amount in dollars |
| `category` | `category` | Merchant category, as a categorical with every value in `config/categories.yaml` |
| `hour` | `ts` | Hour of the day, 0 to 23 |
| `age` | `ts`, `dob` | Age of the card holder in years when the transaction happens |
| `city_pop` | `city_pop` | Population of the card holder's city |
| `merchant_distance_km` | `lat`, `long`, `merch_lat`, `merch_long` | Haversine distance from the card holder to the merchant |

### Card history

`compute_features(txn, state)` computes the features of one transaction from the card's earlier
ones. The [feature table](#feature-table) holds them, and the training pipeline trains on them.
`FEATURE_NAMES` lists the output in this order:

| Feature | Definition | Window | Without history | Why it signals fraud |
| --- | --- | --- | --- | --- |
| `cnt_1h` | Number of earlier transactions | 1 hour | 0 | A stolen card is used many times before it is blocked |
| `sum_amt_1h` | Their total amount in dollars | 1 hour | 0 | Fast spending empties the limit of the card |
| `max_amt_1h` | Their highest amount in dollars | 1 hour | 0 | One large payment just before makes another one suspicious |
| `cnt_24h` | Number of earlier transactions | 24 hours | 0 | Shows a burst that is spread over a day |
| `sum_amt_24h` | Their total amount | 24 hours | 0 | Daily spending far above the habit of the card |
| `max_amt_24h` | Their highest amount | 24 hours | 0 | A large payment earlier on the same day |
| `cnt_7d` | Number of earlier transactions | 7 days | 0 | The usual activity, against which a burst stands out |
| `sum_amt_7d` | Their total amount | 7 days | 0 | The usual spending of the card |
| `max_amt_7d` | Their highest amount | 7 days | 0 | Whether large payments are normal for the card |
| `secs_since_last` | Seconds since the previous transaction | Latest one | -1 | Payments within minutes are typical of a script or a thief in a hurry |
| `amt_to_card_avg` | Amount divided by the average of all earlier transactions | All time | 1 | An amount that is normal for one card is extreme for another |
| `dist_km` | Haversine distance from the card holder's home to the merchant; equal to `merchant_distance_km` | None | | A merchant far from home can mean that the card was copied |
| `hour` | Hour of the day in UTC, 0 to 23 | None | | Fraud in this data happens mostly at night |
| `category` | Merchant category, as text | None | | Fraud prefers goods that are easy to sell, such as online shopping |
| `amt` | Amount in dollars | None | | Fraud is on average much larger than a normal payment |

The last column gives the idea behind each feature, not a measurement; the [reason
codes](architecture.md#reasons) show which features moved a single decision. **In the simulated
data, `dist_km` carries no signal**: the average is the same for fraud and legitimate transactions
([results](results.md#what-separates-fraud)). It stays, because it would matter for real cards and
costs nothing.

A window includes its exact start, so a transaction 3,600 seconds ago counts in `1h` and one 3,601
seconds ago does not. The transaction being scored never counts.

`CardState` holds the history of one card: the time and amount of each transaction in the last 7
days, the time of the latest one, and the number and total amount of all transactions ever.
`update_state` returns a new state with the transaction added. Call it after `compute_features`, in
event-time order for each card.

`fraudstream.features.state_store` keeps the states between transactions, in memory or in Redis.
`process(txn, store)` runs the whole sequence: load the state, compute the features, store the new
state. In Redis, a card with no transaction for 8 days of real time loses its state, so its next
transaction gets the values in the "Without history" column.

### Online and offline parity

Training reads the feature table; live decisions use what the scorer computes. `make verify-t17`
sends the same transactions through both and fails if any value differs by more than 1e-9. The
shares are in [Results](results.md#feature-parity).

### Feature table

`make features` runs `fraudstream.features.batch_feature_builder`. It validates
`data/processed/transactions.parquet`, passes every row through `process` in order of `ts` and then
`trans_num`, and writes one Parquet file to `data/processed/features`. No row is dropped.

| Columns | Content |
| --- | --- |
| `trans_num`, `ts`, `card_id` | Identify the transaction |
| The 15 `FEATURE_NAMES` | Output of `compute_features` |
| `is_fraud` | Label, unchanged; the feature code never receives it |

The file name is the cache key: the SHA-256 of the input file, the split profile name and its
boundaries. If that file exists, the build stops and reuses it. The key does not cover the feature
code, so delete `data/processed/features` after changing it. The table covers all splits, whatever
the profile.

Card history carries over from one split to the next, as it does in the live stream. The first
transactions of `val` therefore use events from `train`, which are in their past.
