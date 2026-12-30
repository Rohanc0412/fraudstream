# Runbook

Purpose: list the commands, configuration and known failures, with their fixes.

## Commands

Run `make help` for the full list.

| Command | Use |
| --- | --- |
| `uv sync` | Install the locked dependencies |
| `uv run pre-commit install` | Turn on the pre-commit and commit-msg hooks |
| `make lint` | Run every static check |
| `make test` | Run the tests and enforce the 80% coverage floor |
| `make verify` | Run every check that needs no running services |
| `uv run python tests/fixtures/generate_sparkov_fixture.py` | Regenerate the test fixture |
| `uv run python tests/fixtures/generate_baf_fixture.py` | Regenerate the synthetic BAF fixture |
| `make data` | Download the Kaggle datasets into `data/raw` and `data/baf` |
| `uv run python -m fraudstream.data.ingest` | Build `data/processed/transactions.parquet` |
| `make features` | Build the feature table in `data/processed/features`, or reuse it |
| `make up` | Start the local services and wait until all are healthy |
| `make topics` | Create the Kafka topics that do not exist yet |
| `make migrate` | Apply the database migrations that have not run yet |
| `uv run python -m fraudstream.streaming.transaction_replayer` | Replay the `replay` split to Kafka |
| `make scorer` | Build and start the scoring consumer in a container |
| `docker compose stop scorer` | Stop the scoring consumer; it continues where it stopped |
| `make api` | Build and start the HTTP API in a container |
| `make console-container` | Build and start the analyst console on `http://127.0.0.1:8081`, with the API; needs a champion |
| `make console` | The console from its source for development, on `http://127.0.0.1:5173` until stopped with Ctrl+C; needs `make api` |
| `make drift` | Check each week of decisions for drift until stopped with Ctrl+C |
| `curl http://127.0.0.1:8003/metrics` | Read the drift gauges while `make drift` runs |
| `make verify-t22` | Check drift detection on the test fixture |
| `make verify-t22-stack` | Check the drift pipeline with the real Postgres and MLflow |
| `make baf-benchmark` | Compare the champion with monthly retrainings on BAF, about 1 minute; needs `make data`; replaces its table in `docs/results.md` |
| `make verify-t29` | Check the BAF benchmark on the synthetic fixture |
| `make labels` | Measure the live model every simulated day until stopped with Ctrl+C |
| `curl http://127.0.0.1:8004/metrics` | Read the live metrics while `make labels` runs |
| `make verify-t23` | Check the label delay, the live metrics and their schedule; needs `make up` |
| `make verify-t24` | Check the drift injectors on the test fixture |
| `make verify-t24-stack` | Check replays with drift and their labels; needs `make up` |
| `make retrain-trigger` | Retrain and roll out when a signal is beyond its limit, until stopped with Ctrl+C |
| `make verify-t25` | Check the signals, the cooldown and the data of a retraining |
| `make verify-t25-stack` | Check 4 clean weeks and a `tactic_shift` with a retraining; needs `make up` |
| `make verify-t26` | Check the alert rules, the dashboard and an alert after drift; deletes the Grafana volume; needs `make up` |
| `make rollout` | Roll out the current challenger by hand, for example after an interrupted rollout |
| `make verify-t27` | Check the rollout: steps, health check and the traffic of a real scorer; needs `make up` |
| `make force-bad-challenger` | Demo: roll out a bad model that is rolled back at 10%; needs `make scorer` and a running replay |
| `make verify-t28` | Check the reasons for a rollback, the timeout and the bad challenger |
| `make verify-t28-stack` | Check the rollback of a bad and of a crashing challenger on a real scorer; needs `make up` |
| `make demo` | Show drift, retraining, rollout and rollback on the real data, about 70 minutes; needs `make up` and `make data`, and ingests the data if that has not happened |
| `make demo FAST=1` | The same on the test fixture in 12 to 17 minutes; needs only `make up` |
| `make demo PRESENTER=1` | The same with a pause and a talking point before each step; add `DRY_RUN=1` to only print them |
| `make demo-reset` | Clean state for the demo: version 1 as champion, canary share 0; **deletes every decision, label and card state** |
| `make demo-open` | Open the console, Grafana, MLflow and Prefect in the browser |
| `make verify-t30` | Check the demo three times on empty volumes and once after a reset, about 1 hour; stops your services meanwhile and starts them again |
| `make load-test` | Measure the capacity of one scorer for 10 minutes and append a row to `docs/results.md` |
| `make load-test MODE=steady` | The same at 100 events per second, for the latency at normal load |
| `make load-test MODE=scale-out` | The capacity of 3 scorers; one is left afterwards |
| `make load-test-api` | Load `POST /score` with k6 for 1 minute |
| `make verify-t21` | Check `POST /score`, a 1-minute load test per mode and the k6 script |
| `make verify-t31` | Check the reasons on a one-day replay; needs `make up` |
| `make verify-t32` | Check the console API: login, decision stream, queue, verdicts and model status; needs `make up` |
| `make verify-t33` | Check the console without services and take the pictures in `docs/images/console/` again |
| `make verify-t34` | Check the console in a browser, also the way from a replay to a stored label; needs `make up`, but no champion and no `make api` |
| `make verify-t35-compose` | Check the console container: pages, forwarded routes and the stream; needs `make up` and a champion |
| `make verify-t35` | The same, then `make kind-up` and the browser tests through the Ingress |
| `make verify-t31-latency` | Check that the latest steady p99 in `docs/results.md` is at most 20% above the first on the same machine; by hand only, after `make load-test MODE=steady` |
| `make train-baseline` | Train the baseline and log it to the MLflow server |
| `uv run python -m fraudstream.training.train_baseline --offline` | The same, logged to `mlruns/` |
| `make train` | Tune, train, register and gate a model; `--trials` sets the number of trials |
| `make train-smoke` | The same on the test fixture with 3 trials, logged to `mlruns/`, without services |
| `make train-fixture` | The same as `make train-smoke`, but registered in the MLflow server |
| `make down` | Stop the local services and keep their data |
| `make down VOLUMES=1` | Stop them and **delete all their data**, also the models. `make down -v` only prints the version of Make |
| `make verify-stack` | Run every check that needs running services |
| `make verify-compose` | The same without Kubernetes and the browser, as the `parity` job in CI does |
| `make verify-t17` | Compare the scorer's features with the batch builder's |
| `make verify-t18` | Check the metrics, the Prometheus targets and the dashboard |
| `make kind-up` | Create or update the local Kubernetes cluster and deploy everything to it |
| `make kind-down` | Delete that cluster and all its data |
| `make verify-t19` | Run `make kind-up`, then check the deployment with a one-day replay |
| `curl http://127.0.0.1:8000/metrics` | Read the scorer's metrics |
| `docker compose restart prometheus` | Apply a change to `prometheus.yml` or `alert_rules.yml` |
| `docker compose restart alertmanager` | Apply a change to `alertmanager.yml` |
| `uv run pytest -q -m integration` | Run the tests that need `make up`; plain `pytest` leaves them out |
| `docker compose logs <service>` | Read the logs of one service |
| `docker compose build mlflow` | Rebuild the MLflow image after `uv.lock` changes |
| `docker compose --profile scorer --profile api down --volumes` | Stop the services and delete all their data |
| `make lint-workflows` | Check the GitHub Actions workflows with actionlint |
| `make lint-dockerfiles` | Check every Dockerfile with hadolint; needs Docker |
| `make scan-secrets` | Search every commit for secrets with gitleaks |
| `make audit-packages` | Search the Python packages for known vulnerabilities |
| `make verify-t20` | Check the workflows and the commit message check |
| `make docs-check` | Build the docs and check style and links |
| `make api-docs` | Write `docs/api.md` from the OpenAPI schema; run it after a change of the API |
| `make results-table` | Write the results table of `README.md`; run it after a change of `docs/results.md` |
| `make verify-t36` | Check the docs against the code: links, results table, headline numbers, API page, code tour, demo texts |
| `make docs-serve` | Preview the docs with live reload |

`make docs-check` also needs [lychee](https://github.com/lycheeverse/lychee) on PATH. On Windows,
run `winget install lycheeverse.lychee`, then open a new terminal.

`make data` skips a folder that exists; delete the folder to download it again. If Kaggle asks for a
login, create an API token in your Kaggle account settings and save it as `~/.kaggle/access_token`.

`make train-baseline` needs `make up` and the ingested Parquet file. To browse offline runs, run
`uv run mlflow ui --backend-store-uri sqlite:///mlruns/mlflow.db --port 5001`.

`make train` needs `make up` and the ingested Parquet file. For another number of trials, run
`uv run python -m fraudstream.pipelines.training_pipeline --trials 10`. With `--offline` it logs to
`mlruns/` and starts its own Prefect server, so no service is needed. `make train-smoke` needs only
`.env`, because ingestion reads `CARD_ID_SALT`. Flow runs are at <http://127.0.0.1:4200>.

To see why a version was not promoted, open its run in MLflow and read the tags `gate_result` and
`gate_reasons`. The reasons are explained in [Architecture](architecture.md#training-pipeline).
Offline runs share one registry in `mlruns/`, so a smoke model can become the champion there.

The replayer needs `make up`, `make topics`, `make migrate` and the ingested Parquet file. Its options:

| Option | Meaning | Default |
| --- | --- | --- |
| `--speed` | Simulated seconds per real second, or `max` for no pauses | `max` |
| `--start` | First simulated day, such as `2020-07-01` | Start of the split |
| `--end` | Day after the last simulated day | End of the split |
| `--split` | `train`, `val`, `holdout` or `replay` | `replay` |
| `--input`, `--profile` | Parquet file, and the profile in `config/split.yaml` that fits it | Real data |
| `--inject` | Drift to add: `tactic_shift`, `volume_spike` or `malformed` | None |
| `--inject-start` | First simulated day with drift; needed with `--inject` | None |

For example, `--start 2020-07-01 --end 2020-07-02 --speed 600` replays one day in 2.4 minutes. Each
run sends its transactions again, and consumers drop repeats by `trans_num`. Labels
that differ from the stored ones replace them, for example after a change of `delay_days`.

To add drift, name an injector and its first day, for example
`--inject tactic_shift --inject-start 2020-08-01`. The injectors are described in
[Data and features](data-and-features.md#injected-drift). Replay only days that have not been scored
yet: the scorer skips a `trans_num` it knows, so the old decision would stay next to the new label.
If you divide a replay with `--start` and `--end`, give every part the same `--inject` options.

The scorer needs `make up`, `make topics`, `make migrate` and a champion from `make train`. Start it
before or after a replay; it begins with the oldest message that its group `fraudstream-scorer` has
not committed. `make down` stops it together with the other services.

To send part of the traffic to the challenger, here 10%, run
`docker compose exec redis redis-cli set rollout:canary_pct 10`. To let it score every transaction
without deciding any, run `docker compose exec redis redis-cli set rollout:shadow on`, and `off` to
stop. The scorer reads both keys every 100 events, so a change waits for up to 99 more events, or for
a restart. Both need a version with the alias `challenger`.

Shadow mode needs the table `shadow_scores`: run `make migrate` before `make scorer`.

`make drift` needs `make up`, `make migrate` and a champion that was trained with a drift reference.
It checks the latest 7 days that have passed, then each new week of event time while a replay runs.
Do not run a load test at the same time: its decisions would count as traffic. The gauges are on port
8003 (`metrics.drift_port` in `config/monitoring.yaml`), because `make docs-serve` uses 8001. If you
change the port, change it in `observability/prometheus/prometheus.yml` too. The port is open on
127.0.0.1 only. Docker Desktop lets the Prometheus container reach it; with Docker on Linux, read the
gauges with `curl`.

A version trained before 2026-12-24 has no drift reference. To give the champion one, run `make
train`. With unchanged data the gate rejects the new version, because it equals the champion. Then
open the new version of `fraud-scorer` at <http://127.0.0.1:5000>, compare its tags with the
champion's, and give it the alias `champion`. The scorer changes to it within 30 s.

`score_psi` covers only decisions of the champion version, so after a change of champion it stays
empty until that version has made 1,000 decisions in one window.

`make labels` needs `make up` and `make migrate`. It measures the latest simulated day that has
passed, then each new one while a replay runs. The first labels are released after 30 simulated
days, so replay more than 30 days to see values. As with `make drift`, do not run a load test at the
same time. It also reads the champion's capture rate from MLflow, and goes on without it if there is
none. The gauges are on port 8004 (`metrics.label_port` in `config/monitoring.yaml`); what is said
above about port 8003 applies to it too.

`make retrain-trigger` needs `make up`, `make migrate`, the ingested Parquet file, and `make drift`
and `make labels` in terminals of their own. If one of the two does not run, the trigger logs
`cannot read pipeline` and goes on with the other. It checks the values that the gauges show, so
start it before a replay. If the replay is so fast that a pipeline runs more than once per second,
it can miss a value. To see why and when it fired:

```bash
docker compose exec postgres sh -c \
  'psql -U "$POSTGRES_USER" -d fraud -c "SELECT * FROM retrain_triggers ORDER BY fired_at"'
```

A training takes about as long as `make train`. During it, the trigger reads no gauges and Ctrl+C
takes effect only at the end. If the training fails, the trigger stops with the error. Its row stays
and so does the cooldown: delete the row before you start it again, or it waits for 30 simulated days.
Also delete old rows before you replay the same days again.

If the training passes the promotion gate, the trigger rolls the new version out over 12 simulated
days. This needs migrations 0007 and 0008 (`make migrate`), `make scorer`, Prometheus and a replay that
goes on for that long. If event time stands still for 120 s in a canary step, the rollout is rolled
back, also if you only paused the replay. To see its steps and, in `reason`, why it was rolled back:

```bash
docker compose exec postgres sh -c \
  'psql -U "$POSTGRES_USER" -d fraud -c "SELECT * FROM rollout_events ORDER BY id"'
```

Replay at a speed that the scorer keeps up with, such as `--speed 1000`, not `max`. A scorer with a
backlog handles the partitions one after the other, so its latest decision can be days ahead of
transactions that are still waiting, and a step would end before most of its traffic is scored. Event
time then also stands still until the scorer has caught up on the other partitions. A
step must also last for at least a minute of real time, because Prometheus looks every 15 s.

Ctrl+C during a rollout gives all traffic back to the champion. The cooldown then keeps the trigger
from trying again, so continue with `make rollout`, which starts again with the shadow step. If the
process is killed instead, the canary stays as it is: set `rollout:canary_pct` to 0 and
`rollout:shadow` to `off` as described above.

To show a rollback, start a replay of days that have not been scored yet, at `--speed 1000` or
slower, and run `make force-bad-challenger` in another terminal. After about 1 minute, in which the
scorer loads the bad model, 10% of the transactions go to it. Three simulated days later the rollout
is rolled back with the reason `decline_rate`: at speed 1000, that is after 4 to 5 minutes. **The bad
model really decides those transactions**, so use it on the local stack only. It replaces the version
behind the alias `challenger`; the log entry `forced challenger without the promotion gate` names the
old one as `replaced_version`. The alias then stays on the bad version. `make rollout` refuses it, and
the next retraining that passes the gate replaces it.

`make demo` and `make demo-reset` leave a scorer container that uses the model and the settings of
the demo. Run `make scorer` to go back to the normal ones; the demo never changes the normal model.
The logs of the pipelines are in `data/processed/demo/<mode>/logs/`. What to do when a step fails
is in the [demo guide](demo-guide.md#if-something-goes-wrong).

The number of rollbacks is `rollbacks_total` at <http://127.0.0.1:9090>. It comes from port 8006 for
the retrain trigger and from port 8007 for `make rollout` and `make force-bad-challenger`
(`metrics.trigger_port` and `metrics.rollout_port` in `config/monitoring.yaml`); what is said above
about port 8003 applies to them too. The table `rollout_events` has the full history.

The trigger needs the tag `capture_rate` on the champion, which versions trained before 2026-12-25
do not have. Run `make train` and move the alias, as described above for the drift reference.

Firing alerts are at <http://127.0.0.1:9090/alerts>, at <http://127.0.0.1:9093> and, while `make
retrain-trigger` runs, in its log as `alert firing` and `alert resolved`. They do not start a
retraining. To change a limit, change it in `config/monitoring.yaml` and in
`observability/prometheus/alert_rules.yml`, run
`uv run pytest -q tests/unit/monitoring/test_alert_webhook.py`, then restart Prometheus.

`ScorerDown` also fires when the scorer was never started, so it is expected between `make up` and
`make scorer`. Alerts use real time, while a replay runs through a simulated week in minutes, so a
drift value that lasts for less than 15 s can be missed by the alert.

`make load-test` needs `make scorer` and a scorer that has caught up. `MODE=scale-out` starts two
more scorers with `docker compose up --scale scorer=3` and removes them at the end, also after an
error. If the script is killed, run `make scorer` to get back to one. While several run, each has a
random port on the host (`docker compose ps scorer`), because they cannot share 8000. For a short
run on the test fixture that leaves the docs alone, run `make fixture-table`, copy
`docs/results.md` to another file and name the copy:

```bash
uv run python -m scripts.run_load_test --mode steady --duration 60s --profile fixture \
  --input data/processed/smoke/transactions.parquet --results <copy>
```

The test uses the real topics and tables, with IDs that start with `load-`. It deletes its
decisions, shadow scores and Redis keys at the end, but its messages stay on `transactions` and
`decisions`. If the script is killed, delete its rows with `DELETE FROM decisions WHERE
starts_with(trans_num, 'load-')`; its Redis keys expire by themselves. The scorer's event-time
clock keeps the latest day of the test until `docker compose restart scorer`. The limits are under
`load_test` in `config/monitoring.yaml`.

`make load-test-api` needs `make api` and
[k6](https://grafana.com/docs/k6/latest/set-up/install-k6/) on PATH; on Windows, run `winget
install GrafanaLabs.k6`. Set another rate or length with environment variables: `TARGET_RPS=150
RAMP=10s HOLD=60s make load-test-api`. It fails if more than 1% of the checks fail or if the API is
too slow for the rate.

The dashboard is at <http://127.0.0.1:3000/d/fraudstream-scoring>; log in with the Grafana user from
`.env`. To change it, edit `observability/grafana/dashboards/fraudstream.json`, then run
`docker compose restart grafana`; on Windows, Grafana does not notice the change by itself. It does
not save changes made in the browser. The state of each scrape target is at
<http://127.0.0.1:9090/targets>.

To read why messages were rejected, run `docker compose exec redpanda rpk topic consume
transactions.dlq --offset start:end`. The header `error` has the reason. After a crash without a
clean stop, scoring pauses for up to 45 s, until Kafka gives up on the dead group member.

A dead letter with the header `source_offset` is shortened. To read the whole message, run
`docker compose exec redpanda rpk topic consume transactions -p <partition> -o <offset> -n 1`.

`make kind-up` needs Docker, kubectl, [kind](https://kind.sigs.k8s.io/) and `.env`, but not `make up`.
It makes `kind-fraudstream` the current context of kubectl. The console is at `http://127.0.0.1:8088`,
with the login in `.env`. To open another service, forward a port, for example of Grafana:

```bash
kubectl config set-context kind-fraudstream --namespace=fraudstream
kubectl get pods,hpa
kubectl logs deployment/fraudstream-scorer
kubectl port-forward service/fraudstream-grafana 13000:3000  # then open http://127.0.0.1:13000
```

After a change to the code or a manifest, run `make kind-up` again. It keeps the data and the champion.
`KIND_CLUSTER_NAME=<name> make kind-up` in Git Bash makes a second cluster beside the first. Only one
of them can run at a time, because both use port 8088. `make kind-down` takes the same variable.

The first champion there comes from the test fixture. To train on the real data instead, forward
MLflow with `kubectl port-forward service/fraudstream-mlflow 15000:5000`, then run
`MLFLOW_TRACKING_URI=http://127.0.0.1:15000 make train` in Git Bash. This needs Prefect from `make up`.

To change the database schema, add the next numbered file to `migrations/` and run `make migrate`.
Never edit a file that has been applied, because it does not run again.

Validation reports are in `logs/validation`, which Git ignores. Each is named after the latest event
time in the failed table, such as `20190301T235959Z.csv`. Repeated failures add `-2`, `-3`, and so
on. The name is `no-event-time.csv` if the table has no usable `ts`. Delete old reports by hand.

## Continuous integration

`.github/workflows/ci.yml` checks every pull request and every push to main. Its steps are `make`
targets, so run the target of a red step to repeat it. `build-and-push.yml` pushes the images on every
push to main. [ADR-0038](decisions.md#adr-0038-ci-runs-the-makefile-targets-with-the-stack-from-docker-compose)
lists the jobs and how to check them by hand.

To check the messages of a branch before pushing, run
`uv run python scripts/verify/check_commit_message.py --commits main..HEAD`.

`make train-fixture` can make a model trained on made-up data the champion of the local MLflow server.
Use it only where no real model is registered.

To read a private image package, log in once in Git Bash:

```bash
gh auth refresh --scopes read:packages
gh auth token | docker login ghcr.io --username <github user> --password-stdin
```

## Environment variables

Copy `.env.example` to `.env` and change both passwords before the first `make up`. Before the first
`make api` or `make kind-up`, replace `CONSOLE_PASSWORD_HASH` and `CONSOLE_JWT_SECRET` with the
commands in `.env.example`; its values are public. Keep the single quotes around the hash, because
Docker Compose would replace the parts after each `$`. Then run `make api` again after any change. Set
`CARD_ID_SALT` before the first ingest and keep it: a new value changes every `card_id`. Every
variable is required.

| Variable | Use |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka brokers, as comma-separated `host:port` |
| `REDIS_URL` | Redis URL with the database number |
| `POSTGRES_DSN` | Connection string for the `fraud` database |
| `MLFLOW_TRACKING_URI` | MLflow tracking server and model registry |
| `PREFECT_API_URL` | Prefect API, ending in `/api` |
| `PROMETHEUS_URL` | Prometheus server |
| `GRAFANA_URL` | Grafana server |
| `CARD_ID_SALT` | Secret key that turns card numbers into `card_id` |
| `CONSOLE_USERNAME` | Name of the one analyst account; API only |
| `CONSOLE_PASSWORD_HASH` | bcrypt hash of its password; API only |
| `CONSOLE_JWT_SECRET` | Key that signs the sessions, at least 32 characters; a new one ends every session; API only |
| `POSTGRES_USER`, `POSTGRES_PASSWORD` | Postgres superuser; Docker Compose and kind only |
| `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` | Grafana login; Docker Compose and kind only |

## Console

`make console-container`, then open `http://127.0.0.1:8081` and log in with `CONSOLE_USERNAME` and the
password behind `CONSOLE_PASSWORD_HASH`. Run it again after a change to `frontend/`.

To develop, use `make api`, then `make console`, which shows each change at once.
Every npm command also works in the Windows Command Prompt:

```bat
cd frontend
npm ci
npm run dev
```

The dev server forwards `/api` to the address in `frontend/.env.development`, which is that of
`make api`. A variable of the shell has priority, for example `set CONSOLE_API_URL=http://localhost:8080`
in the Command Prompt before `npm run dev`.

Decisions from before the reason codes have no reasons, and the console says so in the case.

### Browser tests

With `make up` running, in the Windows Command Prompt:

```bat
cd frontend
npm ci
npx playwright install chromium
npm run build
npx playwright test
```

The tests use the build in `frontend/dist`, so build again after a change. The review flow starts its
own scorer and API with a new login, and deletes its data at the end. It never uses the login in `.env`
or the decisions of the real scorer. `npx playwright test console` runs only the tests without services.

After a failure, `frontend/test-results/` has a screenshot, a trace and `review-backend.log`. Open the
trace with `npx playwright show-trace <path of trace.zip>`. In CI, they are in the artifact
`playwright-results` of the job `e2e`.

## Ports

The services listen on 127.0.0.1 only.

| Port | Use |
| --- | --- |
| 3000 | Grafana |
| 4200 | Prefect |
| 5000 | MLflow |
| 4173 | Built console, only during the browser tests |
| 4174 | API of the review flow's browser test, only while it runs |
| 5173 | Analyst console from its source, `make console` |
| 5432 | Postgres |
| 6379 | Redis |
| 8000 | Scorer metrics, at `/metrics` |
| 8001 | `make docs-serve` |
| 8002 | HTTP API |
| 8003 | Drift gauges, at `/metrics` |
| 8004 | Live performance gauges, at `/metrics` |
| 8005 | Alerts from Alertmanager to `make retrain-trigger`, at `/alerts` |
| 8006 | Rollbacks of `make retrain-trigger`, at `/metrics` |
| 8007 | Rollbacks of `make rollout` and `make force-bad-challenger`, at `/metrics` |
| 8081 | Analyst console in its container |
| 8088 | Analyst console in the kind cluster |
| 9090 | Prometheus |
| 9092 | Redpanda (Kafka API) |
| 9093 | Alertmanager |

## Failures and fixes

| Symptom | Cause | Fix |
| --- | --- | --- |
| `ValidationError` for `Settings` | A required variable is missing | Add it to `.env` |
| `make api` fails, log has a `ValidationError` for `ConsoleSettings` | A `CONSOLE_` variable is missing or invalid | Add all three to `.env`, see [Environment variables](#environment-variables) |
| `make kind-up` says `set CONSOLE_... in .env` | `.env` is older than the console | The same |
| Login works, but the next request gets a 401 | The browser drops the secure cookie, because the page is neither HTTPS nor on this machine | Open the console through 127.0.0.1 or HTTPS |
| Playwright says that `http://127.0.0.1:4173` is already used | A killed test run left its console server | End the `node` process on port 4173 |
| `Port 5173 is already in use` | Another console or Vite server runs | Stop it. The port is fixed, so that the console never starts at an unknown address |
| The console says that the API does not answer | The API is not on the address in `frontend/.env.development` | Run `make api`, or see [Console](#console) |
| The console container answers `/api` with 502 | The API has stopped or is still starting | `docker compose logs api`, then `make console-container` |
| `make kind-up` says that the cluster does not publish the port of the console | The cluster is older than the Ingress | `make kind-down`, which deletes its data, then `make kind-up` |
| `make verify-t35` says that the cluster has decisions of other replays | The browser test would judge one of them | Delete them, or use a new cluster with `KIND_CLUSTER_NAME` |
| Login in kind fails after a killed `make verify-t35` | Its temporary login is still in the Secret | Run `make kind-up` |
| `open_alerts` is null | Prometheus does not answer | Run `make up` |
| `required variable ... is missing a value` | There is no `.env` | Copy `.env.example` to `.env` |
| `port is already allocated` | Another program uses the port | Stop it, then run `make up` |
| `password authentication failed` | The password changed after the first start | See below |
| `database "mlflow" does not exist` | The first Postgres start was interrupted | See below |
| Each connection takes 2 s on Windows | `localhost` tries IPv6 first | Use `127.0.0.1` in `.env` |
| MLflow answers `Invalid Host header` | New host name | Add it to `MLFLOW_SERVER_ALLOWED_HOSTS` |
| `UnicodeEncodeError` from MLflow on Windows | Redirected output is not UTF-8 | Set `PYTHONUTF8=1` |
| Make cannot start Bash on Windows | Git is not in its default folder | `make SHELL=<path to bash.exe>` |
| `lychee: command not found` | lychee is not installed | See [Commands](#commands) |
| `FileNotFoundError` for `fraudTrain.csv` | No data, or an empty `data/raw` | Delete `data/raw`, run `make data` |
| `DataValidationError` with a report path | A table broke `TxnSchema` | Read the CSV report it names |
| `FileNotFoundError` for `categories.yaml` | Not started in the repository root | Change folder |
| `FileNotFoundError` for `split.yaml` | Not started in the repository root | Change folder |
| `ConfigurationError` naming a profile | Profile missing or invalid | Fix `config/split.yaml` |
| `DataValidationError`: profile leaves splits empty | Profile and data differ | Use the right profile |
| Training waits for minutes with idle cores | MLflow is not running, so its client retries | Run `make up` |
| Training hangs with every core busy | Several trainings compete for threads | Set `OMP_NUM_THREADS=8` |
| `Application Control policy has blocked this file` | Smart App Control blocks a package file | See below |
| `cannot import name 'infer_dtype_from_object'` | pandas 3.1 or later with Evidently | Run `uv sync` (ADR-0021) |
| `ConfigurationError` naming `fp_cost` | Invalid `thresholds` settings | Fix `config/model.yaml` |
| `DataValidationError`: needs fraud and legitimate | The split has one class only | Use a longer period |
| `ConfigurationError` naming a search range | Invalid `tuning` settings | Fix `config/model.yaml` |
| `ConfigurationError` naming `promotion_gate` | Negative limit, or a `max_false_decline_increase` of 1 (100 points) or more | Fix `config/model.yaml` |
| New version rejected with `pr_auc,cost` on unchanged data | It equals the champion | None needed (ADR-0028) |
| `ModelRegistryError`: no `decline_threshold` | Version not from the pipeline | Run `make train` |
| `ModelRegistryError`: no `review_threshold` | Version not from the pipeline | Run `make train` |
| `make scorer` fails, log says `has no champion` | No model is registered | Run `make train` |
| `ConfigurationError` naming `rollout:canary_pct` | Not a whole number from 0 to 100 | Set it again in Redis |
| `ConfigurationError` naming `rollout:shadow` | Neither `on` nor `off` | Set it again in Redis |
| `ConfigurationError` naming `controls_refresh_events` | Not a whole number from 1 | Fix `config/rollout.yaml` |
| `shadow_scores` stays empty | No challenger, or shadow mode is off | Set the alias and the key |
| Scorer logs `cannot score in shadow` | The challenger is broken | Turn shadow mode off; decisions go on |
| Target `scorer` is down | The scorer is stopped or restarts in a loop | Run `make scorer`, read its log |
| Target `scorer` is down, but the scorer is healthy | Prometheus has an old configuration | `docker compose restart prometheus` |
| `ModelRegistryError`: has no `drift_reference` | The champion was trained before references were saved | See [Commands](#commands) |
| Target `drift` is down | `make drift` is not running, or Docker runs on Linux | Run it; on Linux use `curl` |
| Alert `ScorerDown` | No scorer runs, or it restarts in a loop | Run `make scorer`, read its log |
| Alert `ScorerErrors` | See the label `kind` | Read the scorer's log |
| Alert `CanaryDeclineSpike` | The challenger declines far more than the champion | Set `rollout:canary_pct` to 0 |
| Alert `DriftHigh` or `CaptureDrop` | A signal of the retrain trigger is beyond its limit | None needed while `make retrain-trigger` runs |
| Alertmanager logs `connection refused` for port 8005 | `make retrain-trigger` is not running | None needed; it tries again |
| `CaptureDrop` never fires, `capture_rate_baseline` is NaN | The champion has no tag `capture_rate`, or MLflow is away | See [Commands](#commands) |
| `drift_share` is NaN | No window has passed, or the latest one has under 1,000 decisions | Replay 7 days or more |
| `ModelRegistryError`: has no `capture_rate` | The champion was trained before the tag was stored | See [Commands](#commands) |
| `ConfigurationError`: needs `retrain_trigger` or `retraining` values | Invalid settings | Fix `config/monitoring.yaml` or `config/model.yaml` |
| Trigger logs `suppressed trigger` | The cooldown is running | None needed; see [Commands](#commands) after a failed training |
| `DataValidationError`: the months until ... leave empty | Too few released labels for a retraining | Replay more days |
| `UndefinedTable`: `retrain_triggers` | Migration 0006 has not run | Run `make migrate` |
| `UndefinedTable`: `rollout_events` | Migration 0007 has not run | Run `make migrate` |
| `UndefinedColumn`: `reason` of `rollout_events` | Migration 0008 has not run | Run `make migrate` |
| `UndefinedColumn`: `reasons` of `decisions` | Migration 0009 has not run | Run `make migrate` |
| `ConfigurationError` naming `reason_text.yaml` | A feature without a text, or an invalid text | Fix `config/reason_text.yaml` |
| `LoadTestError`: no second steady run | The docs have no run from this machine to compare | Run `make load-test MODE=steady` |
| `the scorer has become too slow` | The latest steady p99 is more than 20% above the first | Stop other programs and measure again; else find the slow step |
| Rollout has the result `failed` | See `problems` in its `metrics` | Look the problem up in [Architecture](architecture.md#rollout-pipeline) |
| Rollout fails with `p99_latency` or `error_rate`, and the value is null | Prometheus has too few scrapes of the step | Replay more slowly, check the target `scorer` |
| Rollout fails with `p99_latency`, and both values are set | The challenger is slower than both latency limits allow | Compare the two p99s in `metrics`; if both models are slow, look at the consumer lag |
| Rollout fails with `too_few_decisions` | The scorer has a backlog, or did not load the challenger | Replay more slowly, read the scorer's log |
| Rollout does not go on in the shadow step | No new decisions: the replay has ended, or the scorer is down | Replay further days, read the scorer's log; Ctrl+C stops the rollout |
| Rollout is rolled back with `scorer_stalled` | The challenger crashes the scorer, the replay has ended or replays days that are scored already, or the scorer has a long backlog | Read the scorer's log, then `make rollout` with a replay of later days |
| Rollout is rolled back with `pipeline_error` | A service did not answer; the error follows in the output | Fix it, then `make rollout` |
| `ModelRegistryError`: bypassed the promotion gate | The challenger is from `make force-bad-challenger` | Move the alias, or wait for the next retraining |
| `ConfigurationError`: a canary or shadow mode is on | A rollout is running or was killed | Wait, or set the two keys as under [Commands](#commands) |
| `make rollout` fails because port 8007 is in use | Another rollout started by hand is running | Wait for its end |
| Target `rollout` is down | No retrain trigger or no rollout by hand is running, or Docker runs on Linux | None needed |
| `ModelRegistryError`: has no challenger that is not champion | Nothing to roll out | None needed |
| `ConfigurationError` naming `health_check` or `canary_pcts` | Invalid settings | Fix `config/rollout.yaml` |
| Target `labels` is down | `make labels` is not running, or Docker runs on Linux | Run it; on Linux use `curl` |
| `live_pr_auc` and `capture_rate` are NaN | No fraud label has been released yet | Replay more than 30 days |
| `ConfigurationError`: needs `live_performance` values | Invalid settings | Fix `config/monitoring.yaml` |
| `InvalidColumnReference`: no unique constraint matching `ON CONFLICT` | Migration 0005 has not run | Run `make migrate` |
| `ConfigurationError`: needs drift values | Invalid `drift` settings | Fix `config/monitoring.yaml` |
| p99 latency stays at 30 s | It is 30 s or more, the end of the last bucket | Look at the consumer lag |
| Latency is empty during a replay | All its transactions were processed before | Replay other days |
| Scorer logs `cannot refresh models` | MLflow is away, or the champion is broken | Fix it; old models score on |
| Scorer logs `cannot load challenger` | A tag or the model file is missing | Move the alias; the champion scores |
| `make api` fails, log says `has no champion` | No model is registered | Run `make train` |
| `LoadTestError`: cannot scrape redpanda | Prometheus has just started, or Redpanda is down | Run `make up`, try again |
| `LoadTestError`: the test needs 1 scorer(s) | None or several are running, or Prometheus has an old configuration | Run `make scorer` and `docker compose restart prometheus` |
| `LoadTestError`: still has older transactions | The scorer has not caught up | Wait, then try again |
| `LoadTestError`: lag is ... after 60 s | The scorer is stuck, or another program uses the processor | Read its log, stop the program; once the lag is 0, delete the rows of the test |
| k6 says thresholds on `dropped_iterations` have been crossed | The API is too slow for `TARGET_RPS` | Lower it |
| Prefect cannot connect to port 4200 | Prefect is not running | Run `make up`, or add `--offline` |
| `null` metrics in `slices.json` | The slice has one class only | None needed (ADR-0025) |
| `ConfigurationError`: topic has 0 partitions | The topic does not exist | Run `make topics` |
| `ConfigurationError`: topic has another number of partitions | Created by hand or by a client | See below |
| `UndefinedTable`: `labels`, `decisions` or `shadow_scores` | The migrations have not run | Run `make migrate` |
| `KafkaException` with `_TRANSPORT` | Redpanda is not running | Run `make up` |
| `EventDeliveryError` | The broker stopped during a replay | Run `make up`, then replay again |
| `the split has no transactions from` | `--start` and `--end` miss the split | Choose days inside it |
| `DataValidationError`: there is no fraud from | `--inject-start` is after the last fraud of the split | Choose an earlier day |
| `DataValidationError`: `volume_spike` needs | Too few legitimate rows after `--inject-start` | Choose an earlier day, or lower `spike_fraud_factor` |
| `ConfigurationError`: `drift_injection` values | Invalid settings | Fix `config/monitoring.yaml` |
| `ClockNotStartedError` | Event time was read before the first event | Call `advance` first |
| Features ignore a change to the feature code | The cached table is reused | Delete `data/processed/features` |
| `docs/api.md is outdated` or `the results table differs` in `make verify-t36` | The API or `docs/results.md` changed | Run `make api-docs` or `make results-table` |
| `make verify-t36` names a function that does not exist | It was renamed or moved | Correct its row in `docs/code-tour.md` |
| `FileNotFoundError` for `transactions.parquet` | Data not ingested | Run the ingest command |
| Cards lose their history in Redis | No update for 8 days, also while Redis is stopped | Replay from the start |
| `make verify-t17` lists mismatches | The scorer and the batch builder differ | Fix the listed feature |
| `no empty Redis database among` | Databases 1 to 14 all have keys | Empty one that is not needed |
| `make kind-up` says `set ... in .env` | The variable is missing or empty | Add it to `.env` |
| `make kind-up` waits at a rollout | A pod does not get ready | `kubectl describe pod <name>` |
| Autoscaler shows `cpu: <unknown>` | No CPU usage has been measured yet | Wait a minute |
| Pod in kind has `ErrImagePull` or `ImagePullBackOff` for `fraudstream-*` | Image not loaded | Run `make kind-up` |
| New password in `.env` fails in kind | Postgres keeps the first one | `make kind-down`, `make kind-up` |
| `make audit-packages` fails | A package has a new vulnerability | See below |
| CI job `commit-lint` fails | A message breaks the Git rules | Reword the commit it names |
| `docker manifest inspect` says `denied` or `unauthorized` | The package is private | Log in, see above |
| Fixture test fails | The CSV and its generator differ | Regenerate the fixture |
| Hygiene check: outside the layout | The file has no place in the AGENTS.md tree | Move it |

Postgres reads its user, password and init script only when its volume is empty. To apply a change,
run `docker compose --profile scorer --profile api down --volumes` and then `make up`. This deletes
the data of every service.

`make topics` never changes a topic that exists. To give one the right number of partitions, run
`docker compose exec redpanda rpk topic delete <topic>` and then `make topics`. This deletes its
messages.

If `make audit-packages` names a fixed version, run `uv lock --upgrade-package <package>`. If
there is none and the code cannot reach the problem, add the ID to `IGNORED_VULNERABILITIES` in the
`Makefile` and the reason to `docs/decisions.md`. CVE-2026-92786 is explained in ADR-0054.

Windows Smart App Control can block an unsigned file inside a Python package. On 2026-12-22 it
blocked `_pairwise_fast` in scikit-learn 1.10.0, so the project pins 1.8.0. If you see the error, run
`uv sync` to install the locked versions. If another package is blocked, try a different version of
it and lock that one.
