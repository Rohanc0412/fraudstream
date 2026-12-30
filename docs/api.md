# API

Purpose: document the HTTP endpoints, authentication and error responses.

## Authentication

The [console endpoints](#console-endpoints) below `/api` need a session. There is one analyst
account, from `CONSOLE_USERNAME` and `CONSOLE_PASSWORD_HASH` in `.env`. `POST /api/login` checks the
password and sets the cookie `fraudstream_session`, a signed JWT that is valid for 8 hours. Scripts
in a page cannot read the cookie, other sites cannot send it, and browsers send it only over HTTPS or
to this machine.

`POST /score` and `GET /healthz` have no login. `make api` therefore publishes port 8002 on 127.0.0.1
only. The [console container](architecture.md#analyst-console) forwards only `/api`, and in Kubernetes
the Ingress leads only to it, so nothing outside the cluster can reach `/score` there.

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

The [analyst console](architecture.md#analyst-console) uses all of them.

| Endpoint | Answer |
| --- | --- |
| `POST /api/login` | 204 and the session cookie |
| `GET /api/stream/decisions` | Every new decision, as server-sent events |
| `GET /api/queue` | Reviews and declines that no analyst has judged yet, newest first |
| `POST /api/labels` | The verdict that is now stored |
| `GET /api/model/status` | Live models, canary share, shadow mode and firing alerts |

To log in and read the queue with curl:

```bash
curl http://127.0.0.1:8002/api/login --cookie-jar session.txt \
  --header 'Content-Type: application/json' \
  --data '{"username": "analyst", "password": "<password>"}'
curl 'http://127.0.0.1:8002/api/queue?status=open&limit=20' --cookie session.txt
```

### Decision stream

Each event has a [decision](architecture.md#decisions-table) as JSON in `data`. The stream starts
with the first decision after the connection, and every connection gets all decisions. A comment is
sent every 15 seconds without a decision. The stream ends with the session; a browser then connects
again and gets a 401.

### Review queue

| Parameter | Meaning | Default |
| --- | --- | --- |
| `status` | Only `open` exists | `open` |
| `limit` | Decisions per page, 1 to 200 | 50 |
| `before` | `next_before` of the previous page | First page |

The answer has `items`, decisions with their [`reasons`](architecture.md#reasons), and
`next_before`, which is null on the last page. An unknown `before` gives an empty page.

### Verdicts

The body is `{"trans_num": "...", "label": "fraud"}`, or `legit` as the label. Any transaction with
a decision can be judged, also an approved one. Sending a verdict again changes nothing, and another
verdict replaces the first. The chargeback label of the transaction stays as it is.

### Model status

| Field | Meaning |
| --- | --- |
| `champion_version`, `challenger_version` | Versions behind the MLflow aliases; null if not set |
| `canary_pct` | Share of transactions that the challenger decides, 0 to 100 |
| `shadow` | Whether the challenger also scores every transaction |
| `open_alerts` | Firing [alerts](architecture.md#alerts) with `name`, `severity`, `summary` and `active_since` in real time; null if Prometheus does not answer |

## Errors

| Status | Cause |
| --- | --- |
| 401 | No valid session, or a wrong name or password at the login |
| 404 | The transaction of a verdict has no decision |
| 422 | The body or a parameter is invalid. `detail` lists each invalid field |
| 500 | A service cannot be reached, or a rollout key in Redis is invalid |
