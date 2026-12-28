# API

Purpose: document the HTTP endpoints, authentication and error responses.

## Authentication

There is no login yet. `make api` publishes port 8002 on 127.0.0.1 only, and nothing outside the
Kubernetes cluster can reach the API there. Add a login before exposing it.

## Health check

`GET /healthz` answers `{"status": "ok"}` while the process runs. It does not check other services.

## Scoring endpoints

`POST /score` decides one transaction as the scoring consumer would at this moment. It runs the
same code with the card state in Redis, the live models and the canary share. It only reads: no
decision, card state or shadow score is stored and nothing goes to Kafka, so a request can be
repeated.

The body has the fields of a [transaction message](architecture.md#transaction-messages):

```bash
curl http://127.0.0.1:8002/score --header 'Content-Type: application/json' --data '{
  "trans_num": "example-1", "ts": "2020-07-01T12:00:00Z", "amt": 57.96, "category": "misc_pos",
  "card_id": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "merchant": "Example", "merch_lat": 40.1, "merch_long": -74.2, "lat": 40.0, "long": -74.0,
  "city": "Example", "state": "NJ", "zip": 8701, "city_pop": 1000, "gender": "F",
  "dob": "1980-01-01", "job": "Engineer", "unix_time": 1593604800}'
```

The answer has the fields of the [decisions table](architecture.md#decisions-table): `trans_num`,
`ts`, `features`, `score`, `decision`, `model_version`, `model_role` and
[`reasons`](architecture.md#reasons). A card that Redis does not
know is scored as a card without earlier transactions.

## Console endpoints

## Errors

| Status | Cause |
| --- | --- |
| 422 | The body is not a valid transaction. `detail` lists each invalid field |
| 500 | Redis cannot be reached, or a rollout key in it is invalid |
