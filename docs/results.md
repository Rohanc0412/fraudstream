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
