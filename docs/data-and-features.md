# Data and features

Purpose: describe the source data, the time-based splits, the labels and every feature.

## Source data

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

## Labels

## Features
