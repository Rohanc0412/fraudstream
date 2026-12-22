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
