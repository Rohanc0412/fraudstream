# Data and features

Purpose: describe the source data, the time-based splits, the labels and every feature.

## Source data

`make data` downloads two Kaggle datasets. Git ignores `data/`.

| Dataset | Folder | Use |
| --- | --- | --- |
| `kartik2112/fraud-detection` (Sparkov) | `data/raw` | Training and the replayed stream |
| `sgpjesus/bank-account-fraud-dataset-neurips-2022` (BAF) | `data/baf` | Drift benchmark |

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

## Splits

`fraudstream.data.time_split.split_by_time(df, profile)` puts every row in exactly one split by `ts`.
The boundaries are in `config/split.yaml`, one profile per dataset. A split starts at 00:00 UTC on its
first day and ends where the next one starts; `replay` has no end.

| Split | `sparkov` profile (real data) | `fixture` profile | Use |
| --- | --- | --- | --- |
| `train` | 2019-01-01 to 2019-12-31 | 2019-01-01 to 2019-01-30 | Fit models |
| `val` | 2020-01-01 to 2020-03-31 | 2019-01-31 to 2019-02-09 | Tune parameters and thresholds |
| `holdout` | 2020-04-01 to 2020-06-30 | 2019-02-10 to 2019-02-19 | Final offline evaluation |
| `replay` | From 2020-07-01 | From 2019-02-20 | Live stream |

The function raises `DataValidationError` if a row has no time or one before `train` starts, or if a
split would be empty. An empty split usually means the profile belongs to other data. Row counts and
fraud rates are in [Results](results.md#time-split).

## Labels

## Features

`fraudstream.features.feature_engineering.compute_raw_features` computes the features that need no
card history. The baseline uses only these.

| Feature | Source columns | Meaning |
| --- | --- | --- |
| `amt` | `amt` | Amount in dollars |
| `category` | `category` | Merchant category, as a categorical with every value in `config/categories.yaml` |
| `hour` | `ts` | Hour of the day, 0 to 23 |
| `age` | `ts`, `dob` | Age of the card holder in years when the transaction happens |
| `city_pop` | `city_pop` | Population of the card holder's city |
| `merchant_distance_km` | `lat`, `long`, `merch_lat`, `merch_long` | Haversine distance from the card holder to the merchant |
