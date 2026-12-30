# Code tour

Purpose: map each concept to the file and function that implements it.

Paths without a folder prefix are under `src/fraudstream/`. `make verify-t36` fails if a file or a
function in these tables does not exist.

## Interview concepts

The concepts of the [interview guide](interview-guide.md#deep-dives), under the same names. Open these
files first.

| Concept | File | Function | How |
| --- | --- | --- | --- |
| Time-based split | `data/time_split.py` | `split_by_time` | Compares `ts` with the first day of each split; every row is in exactly one |
| Point-in-time features | `features/feature_engineering.py` | `compute_features`, `update_state` | Reads the state before the event; the event is added only afterwards |
| Training/serving skew and the parity test | `tests/parity/test_feature_parity.py` | `assert_parity` | Same events through the scorer container and the batch builder, compared to 1e-9 |
| Single-consumer ordering | `streaming/scoring_consumer.py` | `ScoringConsumer.process_message` | One process does all steps of an event; `card_id` as key keeps each card in one partition |
| Idempotency and at-least-once delivery | `streaming/scoring_consumer.py`, `features/state_store.py` | `write_decision`, `RedisStore.put_processed` | Offset last, insert once, state and dedupe key in one transaction |
| Cost-based threshold | `training/thresholds.py` | `choose_thresholds` | Lowest sum of missed fraud and 15 dollars per false decline, from 0.01 to 0.99 |
| Delayed labels | `monitoring/label_join.py` | `join_released_labels` | Joins only labels whose `available_at` has been reached in event time |
| Natural and adversarial drift | `monitoring/retrain_trigger.py`, `simulation/drift_injectors.py` | `find_signals`, `inject_rows` | Two drift signals and one from labels; an injector plays the fraudster who adapts |
| Promotion gate | `training/promotion_gate.py` | `gate`, `compare` | PR-AUC, slices, cost and rise of false declines against the champion on the same rows |
| Shadow and canary in the scorer | `serving/model_router.py` | `route`, `pick_model` | Hash of `trans_num` modulo 100 below `canary_pct` goes to the challenger |
| Rollback | `pipelines/rollout_events.py` | `end_without_promotion` | Canary share to 0, then the counter, then the row with the reason |
| Label selection bias | `serving/api/console_routes.py`, `monitoring/label_join.py` | `store_label`, `join_released_labels` | Verdicts are stored under another source, which metrics and training leave out |
| Managed or self-hosted on AWS | `deploy/k8s/base/kustomization.yaml` | `fraudstream/step` | Self-hosted services on Kubernetes, tried on kind; nothing for AWS exists yet |
| OIDC instead of stored keys | `.github/workflows/build-and-push.yml` | `GITHUB_TOKEN` | The registry login is a token of the job; no cloud login exists yet |

## All concepts

| Concept | File | Function | How |
| --- | --- | --- | --- |
| Commit after write | `clients/kafka.py` | `create_kafka_consumer` | Turns off auto-commit |
| Retry-safe publishing | `clients/kafka.py` | `create_kafka_producer` | Idempotent producer |
| Redis access | `clients/redis.py` | `create_redis_client` | Builds from a URL, returns text |
| Postgres access | `clients/postgres.py` | `create_postgres_connection` | Opens one connection |
| Model registry access | `clients/mlflow.py` | `create_mlflow_client` | One URI for tracking and registry |
| Fail-fast configuration | `settings.py` | `Settings` | Required variables, secrets masked |
| Structured logs | `logging_config.py` | `get_logger` | One JSON object per line |
| Error hierarchy | `exceptions.py` | `FraudStreamError` | One base class to catch |
| Event-time clock | `sim_clock.py` | `SimClock.advance` | Keeps the latest time, under a lock |
| Wall-clock ban | `tests/unit/test_sim_clock.py` | `find_wall_clock_reads` | Reads the syntax tree |
| Database migrations | `clients/postgres.py` | `apply_migrations` | Runs new numbered files once, all or none |
| Transaction message | `data/event_models.py` | `TransactionEvent` | Pydantic; rejects the label and raw card numbers |
| Topic definitions | `streaming/topics.py` | `TOPICS` | The only place with topic names |
| Topic creation | `streaming/topics.py` | `create_topics` | Kafka admin client; checks partitions |
| Replay in event time | `streaming/transaction_replayer.py` | `publish_events` | Divides gaps between events by the speed |
| Delayed labels | `streaming/transaction_replayer.py` | `write_labels` | `available_at` is `ts` plus 30 days |
| Injected drift in the rows | `simulation/drift_injectors.py` | `inject_rows` | Changes rows from a day on, then sorts them again |
| Injected broken messages | `simulation/drift_injectors.py` | `MessageCorrupter` | Replaces the JSON writer of the replayer |
| Decision message and row | `data/event_models.py` | `DecisionEvent` | One shape for the topic and the table |
| Order of steps per event | `streaming/scoring_consumer.py` | `ScoringConsumer.process_message` | Commits the offset last |
| Decision written once | `streaming/scoring_consumer.py` | `write_decision` | `ON CONFLICT DO NOTHING`; returns the stored row |
| State and dedupe key together | `features/state_store.py` | `RedisStore.put_processed` | One Redis `MULTI`/`EXEC` |
| Dead letters | `streaming/scoring_consumer.py` | `describe_problems` | Reason without the event's values |
| Oversized dead letters | `streaming/scoring_consumer.py` | `publish` | `MessageTooLargeError` leads to a shortened copy |
| Canary routing | `serving/model_router.py` | `route` | SHA-256 of `trans_num` modulo 100 |
| Fallback without a challenger | `serving/model_router.py` | `pick_model` | The champion scores |
| Rollout controls | `serving/model_router.py` | `RolloutControlsCache` | Reads Redis every 100 events |
| Shadow mode | `streaming/scoring_consumer.py` | `write_shadow_score` | Challenger's result, in its own table only |
| Approve, review or decline | `serving/model_router.py` | `decide` | Thresholds of the model that scored |
| Reasons for a decision | `serving/reason_codes.py` | `ReasonExplainer.explain` | Top 3 absolute SHAP values from `shap.TreeExplainer` |
| Texts of the reasons | `serving/reason_codes.py` | `load_reason_texts` | Format strings in `config/reason_text.yaml`, each tried at the start |
| One explainer per live model | `registry/model_loader.py` | `LiveModelWatcher.refresh` | Built in the watcher's thread before the swap |
| Model hot swap | `registry/model_loader.py` | `LiveModelWatcher` | Polls aliases in a thread, swaps both at once |
| Scorer metrics | `monitoring/metrics.py` | `serve_scorer_metrics` | Prometheus client over HTTP |
| Latency histogram | `monitoring/metrics.py` | `observe_decision_latency` | Now minus the header `sent_at` |
| Consumer lag | `observability/grafana/dashboards/fraudstream.json` | `Consumer lag` panel | End offset minus committed offset |
| Dashboard as code | `observability/grafana/provisioning/dashboards/fraudstream.yml` | `providers` | Grafana loads the files in Git |
| Dashboard queries tested | `tests/integration/test_prometheus_metrics.py` | `test_dashboard_queries_*` | Runs each query during a replay |
| Crash at every step | `tests/unit/streaming/test_scoring_consumer.py` | `test_run_crash_*` | Stops before and after each write |
| Killed container | `tests/integration/test_scoring_consumer.py` | `test_killed_scorer_*` | `docker kill` during a replay |
| Scorer image | `deploy/docker/scorer.Dockerfile` | `build` stage | Only the packages the scorer imports |
| Send time for latency | `monitoring/metrics.py` | `read_wall_clock_ns` | The one wall-clock read |
| Replay test | `tests/integration/test_transaction_replayer.py` | `test_main_*` | Own topic and schema on the real services |
| Ingestion | `data/ingest.py` | `ingest` | CSV files to one sorted Parquet file |
| Card pseudonyms | `data/ingest.py` | `compute_card_id` | HMAC-SHA256 with a secret salt |
| Table contract | `data/schemas.py` | `TxnSchema` | Pandera model; categories from `config/` |
| Table validation | `data/schemas.py` | `validate` | Runs all checks, then writes one report |
| Time-based splits | `data/time_split.py` | `split_by_time` | Compares `ts` with split starts |
| Split boundaries | `data/time_split.py` | `load_split_starts` | Reads and checks `config/split.yaml` |
| Raw features | `features/feature_engineering.py` | `compute_raw_features` | Pandas, any number of rows |
| Card-history features | `features/feature_engineering.py` | `compute_features` | Pure; reads prior events only |
| Card state | `features/feature_engineering.py` | `update_state` | New state, 7 days of events |
| Card state as JSON | `features/feature_engineering.py` | `CardState.to_dict` | Exact round trip |
| Card state storage | `features/state_store.py` | `RedisStore` | JSON per card, expires after 8 days |
| Features with stored state | `features/state_store.py` | `process` | Get, compute, update, put |
| Feature table | `features/batch_feature_builder.py` | `compute_feature_table` | `process` on every row, in time order |
| Feature table cache | `features/batch_feature_builder.py` | `compute_cache_key` | Hash of input file and split profile |
| Leakage test | `tests/unit/features/test_batch_feature_builder.py` | `test_compute_feature_table_*` | Recomputes from prior rows only |
| Store parity test | `tests/parity/test_state_stores.py` | `test_process_*` | 1,000 events, both stores |
| Online/offline parity | `tests/parity/test_feature_parity.py` | `assert_parity` | Logged features against the batch builder's |
| Proof that parity can fail | `tests/parity/test_feature_parity.py` | `test_scorer_with_shorter_window_*` | Wrong 1h window in the container only |
| Isolated scorer for tests | `tests/fixtures/isolated_scorer.py` | `start_scorer` | Own topics, schema, cards and model |
| Stored decisions for tests | `tests/fixtures/stored_decisions.py` | `insert_decisions` | The scorer's own insert and row, in one batch |
| Distance to merchant | `features/feature_engineering.py` | `compute_haversine_km` | Haversine formula |
| Model inputs | `features/feature_engineering.py` | `select_model_inputs` | Fixed column order and category levels, read from the config once |
| Training pipeline | `pipelines/training_pipeline.py` | `training_pipeline` | Prefect flow with one task per step |
| Hyperparameter search | `training/hyperparameter_tuning.py` | `tune` | Optuna; a child run per trial |
| Early stopping | `training/hyperparameter_tuning.py` | `fit_with_early_stopping` | Stops on PR-AUC of `val` |
| Model registration | `pipelines/training_pipeline.py` | `register` | Version and tags in one call |
| Promotion gate | `training/promotion_gate.py` | `gate` | Both models on the same latest labelled rows; dollars, not only ranking |
| Gate on any dataset | `training/promotion_gate.py` | `summarize`, `compare` | Work on labels, dollars and scores, not on columns |
| Promotion after a pass | `pipelines/training_pipeline.py` | `gate_and_promote` | Logs reasons as run tags; a retraining gets the alias `challenger` |
| Champion and challenger | `registry/model_aliases.py` | `ModelAliases` | Moves MLflow aliases |
| First champion | `registry/model_aliases.py` | `ModelAliases.bootstrap` | Lowest version number |
| Model with its thresholds | `registry/model_loader.py` | `load_alias` | Finds the version, then loads all |
| Fraud scores | `registry/model_loader.py` | `score` | LightGBM on `select_model_inputs` |
| Baseline training | `training/train_baseline.py` | `fit_baseline` | LightGBM, fixed settings and seed |
| Run logging | `training/train_baseline.py` | `log_baseline_run` | Parameters, `val_pr_auc`, model |
| Ranking metrics | `training/evaluation.py` | `pr_auc`, `recall_at_fpr` | From scikit-learn's curves |
| Metrics per slice | `training/evaluation.py` | `evaluate` | Per category and 6-hour bucket, to `slices.json` |
| Cost of a threshold | `training/thresholds.py` | `total_cost` | Missed fraud amounts plus false declines |
| Threshold choice | `training/thresholds.py` | `choose_thresholds` | Lowest cost from 0.01 to 0.99 |
| False decline rate | `training/thresholds.py` | `false_decline_rate` | Share of legitimate rows declined |
| Offline MLflow store | `clients/mlflow.py` | `select_offline_experiment` | SQLite file, no server |
| Drift scores | `monitoring/drift_detector.py` | `detect_drift` | Evidently's `DataDriftPreset` with fixed methods |
| Drift of the fraud scores | `monitoring/drift_detector.py` | `compute_score_psi` | Evidently's PSI on log-odds |
| Drift benchmark on BAF | `monitoring/baf_benchmark.py` | `run_benchmark` | Fixed champion against a retraining per month |
| Threshold without a later month | `monitoring/baf_benchmark.py` | `train_on_months` | Chosen on the last training month, then trained again on all |
| Drift reference | `pipelines/training_pipeline.py` | `save_drift_reference` | Training sample and holdout scores, saved with each version |
| Runs in event time | `pipelines/event_time_schedule.py` | `EventTimeSchedule.run_due` | One run per 7 days (drift) or 1 day (labels) of `SimClock` |
| Following the scorer's event time | `pipelines/event_time_schedule.py` | `follow_decisions` | Advances the clock to the latest decision |
| Drift gauges | `monitoring/metrics.py` | `export_drift` | Own registry, so the scorer does not show them |
| Label release | `monitoring/label_join.py` | `count_released_labels` | `available_at` is at or before the event time |
| Labels joined to decisions | `monitoring/label_join.py` | `join_released_labels` | SQL `LEFT JOIN`, chargebacks only |
| Live metrics | `monitoring/label_join.py` | `compute_live_performance` | PR-AUC, capture rate and dollars caught |
| Live gauges | `monitoring/metrics.py` | `export_live_performance` | Own registry, on port 8004 |
| Label delay on real Postgres | `tests/integration/test_label_pipeline.py` | `test_labels_are_released_*` | Compares every simulated day with the fixture |
| Retrain signals | `monitoring/retrain_trigger.py` | `find_signals` | Three values against their limits; unknown ones never fire |
| Cooldown in event time | `monitoring/retrain_trigger.py` | `RetrainTrigger.check` | Compares the `SimClock` with the latest row in Postgres |
| Gauges read by another process | `monitoring/metrics.py` | `fetch_pipeline_gauges` | HTTP and the Prometheus text parser |
| Alert rules | `observability/prometheus/alert_rules.yml` | `DriftHigh` and 4 more | PromQL on the gauges and counters |
| Limits shared by config and alerts | `tests/unit/monitoring/test_alert_webhook.py` | `test_alert_rules_have_*` | Compares every number in the rules with the config |
| Alerts agree with the trigger | `tests/integration/test_alert_rules.py` | `test_alert_rules_fire_*` | `promtool test rules` with the results of `find_signals` |
| Alerts in the trigger's log | `monitoring/alert_webhook.py` | `serve_alert_webhook` | HTTP server that only logs |
| Capture rate to compare with, as a gauge | `pipelines/label_pipeline.py` | `load_capture_baseline` | Champion's tag; unknown if MLflow is away |
| Capture rate per model version | `monitoring/label_join.py` | `compute_capture_by_version` | Groups the fraud by the version that decided it |
| Rollout | `pipelines/rollout_pipeline.py` | `rollout_pipeline` | Shadow, 10%, 50%, 100%, then the alias |
| End of a step in event time | `pipelines/rollout_pipeline.py` | `wait_for_event_time` | `SimClock` advanced to the latest decision; gives up a canary that stands still |
| Rollback | `pipelines/rollout_events.py` | `end_without_promotion` | Rollout keys first, then the counter, then the row with the reason |
| Rollback metrics | `monitoring/metrics.py` | `serve_rollout_metrics` | Counter by reason, every reason at 0 from the start |
| Bad challenger for a demo | `simulation/bad_challenger.py` | `register_bad_challenger` | Champion with inflated odds and a tag that bars it from real rollouts |
| Health check of a step | `monitoring/rollout_health.py` | `measure_step`, `find_problems` | Postgres and Prometheus against limits; unknown counts as a problem |
| Rollout after a gate pass | `monitoring/retrain_trigger.py` | `retrain_and_roll_out` | Only if the new version is `challenger` |
| Rollout of a real scorer | `tests/integration/test_rollout_pipeline.py` | `test_rollout_*` | Share of the challenger in every step |
| Rollback on a real scorer | `tests/integration/test_rollout_pipeline.py` | `test_*_rolled_back_*` | Bad model at 10%, and a model that crashes the scorer |
| Baseline capture rate | `training/thresholds.py` | `capture_rate` | Fraud at or above the review threshold, a tag of the version |
| Data of a retraining | `training/recent_training_data.py` | `collect_labelled_rows` | Decisions joined to released labels, older rows from the feature table |
| Splits of a retraining | `data/time_split.py` | `split_recent` | Latest months, counted back from the last released label |
| Drift to retraining on the stack | `tests/integration/test_retrain_trigger.py` | `test_trigger_*` | Clean weeks and `tactic_shift` through real flows and ports |
| Evidently smoke test | `tests/unit/monitoring/test_init.py` | `test_data_drift_preset_*` | Drift report on the fixture |
| Dataset download | `Makefile` | `data` | Kaggle CLI; folder renamed when complete |
| Test data | `tests/fixtures/generate_sparkov_fixture.py` | `write_fixture` | Seeded, same bytes |
| Synthetic BAF test data | `tests/fixtures/generate_baf_fixture.py` | `write_fixture` | Seeded, same bytes; four columns drift |
| Local service stack | `docker-compose.yml` | `services` | Health-gated start, named volumes |
| Deployment to kind | `scripts/kind_up.py` | `main` | Services, Jobs, champion, then the scorer |
| Secrets from `.env` | `scripts/kind_up.py` | `build_secrets` | Sent to kubectl on standard input |
| Order of deployment | `deploy/k8s/base/kustomization.yaml` | `fraudstream/step` | Selector per step |
| Pod security | `deploy/k8s/base/restricted-pods.yaml` | `readOnlyRootFilesystem` | One patch for every workload |
| Autoscaling | `deploy/k8s/base/scorer.yaml` | `HorizontalPodAutoscaler` | 70% CPU, at most one pod per partition |
| Scraping a changing number of scorers | `observability/prometheus/prometheus.yml`, `deploy/k8s/base/prometheus.yml` | `dns_sd_configs` | One DNS address per container or pod |
| Console container | `deploy/docker/frontend.Dockerfile` | `build` stage | Node builds once for both architectures, nginx serves |
| Forwarding to the API | `frontend/nginx.conf.template` | `location /api/` | Unbuffered, only `/api`; looks the API's address up again |
| Ingress of the console | `deploy/k8s/overlays/kind/ingress.yaml` | `Ingress` | Contour, on port 8088 of the host |
| Rollout without failed requests | `deploy/k8s/base/api.yaml` | `preStop` | The old pod serves until no request is sent to it |
| Unbuffered stream | `tests/integration/test_console_container.py` | `test_stream_*` | Each event must arrive before the next one is sent |
| Deployment test | `tests/e2e/test_kind_cluster.py` | `test_replayed_day_*` | Replay Job, then counts rows in Postgres |
| API application | `serving/api/app.py` | `create_app` | FastAPI; loads the models at startup |
| Scoring over HTTP | `serving/api/scoring_routes.py` | `answer_score` | Reads the card state, stores nothing |
| Login of the console | `serving/api/auth.py` | `log_in` | bcrypt hash from the settings, then a JWT in an httpOnly cookie |
| Session check | `serving/api/auth.py` | `require_analyst` | Dependency of the whole console router |
| Live decisions in the browser | `serving/api/console_routes.py` | `stream_decisions` | Server-sent events; a consumer group per connection, from the latest offset |
| Review queue | `serving/api/console_routes.py` | `read_queue` | Flagged decisions without an analyst label; pages by the last `trans_num` |
| Analyst verdicts | `serving/api/console_routes.py` | `store_label` | Upsert on `(trans_num, source)`, so chargebacks stay |
| Model status | `serving/api/console_routes.py` | `read_model_status` | MLflow aliases, Redis controls, Prometheus alerts |
| Requests of the console | `frontend/src/api/apiRequest.ts` | `getJson`, `postJson` | Sends the cookie; error answers become `ApiError` |
| Live feed in the browser | `frontend/src/hooks/useDecisionStream.ts` | `useDecisionStream` | Collects events and draws them 4 times a second |
| Optimistic verdicts | `frontend/src/hooks/useReviewQueue.ts` | `useVerdict` | Removes the case first, restores only that case on an error |
| Expired session | `frontend/src/lib/queryClient.ts` | `createQueryClient` | One place reacts to every 401 |
| Theme of the console | `frontend/src/theme.css` | `@theme` | Removes Tailwind's scales; each colour has a light and a dark value |
| No hard-coded styles | `frontend/eslint.config.js`, `frontend/src/theme.test.ts` | `no-unknown-classes` | The test shows that ESLint finds each way around the theme |
| Accessibility and pictures | `frontend/e2e/console.spec.ts` | `answerApi` | axe on every page in both themes |
| Review flow in the browser | `frontend/e2e/reviewFlow.spec.ts` | `readOpenCases` | From the live feed to the row in `labels`, with the real API |
| Backend of that test | `tests/fixtures/review_backend.py` | `run_backend` | Own login, model, topics and schema; deletes them when stdin ends |
| Its replacement on kind | `tests/fixtures/kind_review_backend.py` | `use_cluster` | Temporary login in the Secret, then the old one again |
| Verdicts kept out of training | `tests/integration/test_console_api.py` | `test_training_labels_*` | Contradicts 20 labels and compares the training rows |
| One scoring path for stream and API | `serving/model_router.py` | `score_transaction` | Features, model choice, score, decision |
| Demo steps and their checks | `scripts/demo_steps.py` | `Demo` | One method per step, `check` ends the demo on a failure |
| Demo texts | `scripts/demo_script.py` | `load_step_texts` | Reads the table in `docs/demo-guide.md` |
| Demo settings and data | `scripts/demo_workspace.py` | `create_workspace` | Merged copy of `config/`, own Parquet file |
| Clean state of the demo | `scripts/demo_stack.py` | `DemoStack.reset` | Empties tables, topics and Redis |
| Demo traffic | `scripts/demo_stream.py` | `DemoStream.send_day` | Waits for scorer, labels and drift each day |
| Demo result | `scripts/demo_results.py` | `write_result` | One row per mode in `docs/results.md` |
| Load test of the stream | `scripts/run_load_test.py` | `limit_backlog` | Pauses the replay at a fixed lag |
| Latency at a steady load | `scripts/run_load_test.py` | `pace_events` | One due time per event |
| Latency check | `scripts/verify/check_latency.py` | `compare_latency` | Latest steady run in `docs/results.md` against the first on the same machine |
| Several scorers in one group | `scripts/scorer_group.py` | `scaled_scorers` | `docker compose up --scale`, then back to one |
| Load test results | `scripts/prometheus_queries.py` | `measure` | The dashboard's queries over the whole run |
| Repeatable replays | `streaming/transaction_replayer.py` | `assign_new_ids` | New transaction and card IDs per run |
| Load test of the API | `load_tests/score_endpoint.js` | `scoreTransaction` | k6 with a ramping arrival rate |
| MLflow server image | `deploy/docker/mlflow.Dockerfile` | `build` stage | Installs from `uv.lock` |
| Tables in the docs | `scripts/markdown_tables.py` | `read_table` | Finds a table by its header line |
| Results table of the README | `scripts/results_table.py` | `build_table` | Copies named cells from `docs/results.md` |
| API page | `scripts/generate_api_docs.py` | `build_page` | OpenAPI schema and docstrings to Markdown |
| README check | `scripts/verify/check_readme.py` | `find_problems` | Make targets, links, headline numbers, results table |
| Code tour check | `scripts/verify/check_code_tour.py` | `has_name` | Imports each module and looks the name up |
| Stack health check | `scripts/verify/stack_health.py` | `main` | Probes every service in parallel |
| Commit message rules | `scripts/verify/check_commit_message.py` | `find_problems` | Commit-msg hook and CI |
| CI checks | `.github/workflows/ci.yml` | `jobs` | Runs the same `make` targets as a developer |
| Images for two architectures | `.github/workflows/build-and-push.yml` | `image` job | Buildx with QEMU, tagged by commit |
| Repository layout rules | `scripts/verify/check_repo_hygiene.py` | `find_problems` | Path patterns |
| Secret scan check | `scripts/verify/check_secret_scan.py` | `main` | Fake key in a temporary repo |
