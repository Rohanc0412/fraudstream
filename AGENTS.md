# FraudStream — agent instructions

## What this is
Real-time card-fraud scoring on a Kafka stream (Sparkov data replayed in time order), with
drift detection, automatic retraining, a promotion gate, shadow + canary rollout and automatic
rollback. Python backend, TypeScript/React frontend, no Java. The developer works on native
Windows (Command Prompt, with Git Bash used by make); CI runs on Linux.

## Read the rules for the area you touch (before editing it)
| When the task touches                                   | Read first                         |
|---------------------------------------------------------|------------------------------------|
| Python code, tests, scripts/, config/*.yaml, migrations | docs/agent-rules/python.md         |
| frontend/                                               | docs/agent-rules/frontend.md       |
| deploy/, observability/, docker-compose.yml, .github/   | docs/agent-rules/infrastructure.md |
| docs/, README.md, mkdocs.yml                            | docs/agent-rules/documentation.md  |
| End of every task: commit message and PR description    | docs/agent-rules/git.md            |
Read only the files your task needs. Never copy their rules into other files.

## Design rules (non-negotiable)
1. ONE scoring consumer per event: validate -> dedupe on trans_num -> read card state ->
   compute features (prior events only) -> pick model -> score -> write decision (Postgres
   ON CONFLICT DO NOTHING + `decisions` topic) -> update card state -> advance SimClock ->
   commit offset. Never add a separate feature-updater consumer.
2. Feature logic lives ONLY in src/fraudstream/features/feature_engineering.py, called by both
   the batch builder and the stream consumer.
3. Event time only: fraudstream.sim_clock.SimClock for windows, label delays, drift windows and
   rollout durations. Wall-clock time only for latency metrics.
4. Canary routing in the scorer: challenger iff int(sha256(trans_num), 16) % 100 < canary_pct
   (canary_pct in Redis).
5. Kafka messages on `transactions` are keyed by card_id.
6. Splits are by time, never random. No raw card numbers anywhere (use card_id).
7. Models selected via MLflow aliases `champion` / `challenger`; thresholds are model-version
   tags, never hard-coded.

## Repository structure (the only allowed layout; ask before adding a top-level folder)
```text
fraudstream/
  AGENTS.md CLAUDE.md README.md LICENSE Makefile pyproject.toml uv.lock mkdocs.yml
  docker-compose.yml .env.example .gitignore .gitattributes .editorconfig .pre-commit-config.yaml
  .github/            workflows/ (ci, build-and-push, deploy-aws, weekly-verify), pull_request_template.md
  config/             split, categories, model, rollout, monitoring, reason_text, demo (.yaml)
  src/fraudstream/
    settings.py exceptions.py logging_config.py sim_clock.py
    clients/          kafka.py redis.py postgres.py mlflow.py (the ONLY place clients are built)
    data/             ingest.py schemas.py (Pandera) event_models.py (Pydantic) time_split.py
    features/         feature_engineering.py state_store.py batch_feature_builder.py
    training/         train_baseline.py hyperparameter_tuning.py evaluation.py thresholds.py
                      promotion_gate.py
    registry/         model_aliases.py model_loader.py
    streaming/        topics.py transaction_replayer.py scoring_consumer.py
    serving/          model_router.py reason_codes.py
      api/            app.py auth.py scoring_routes.py console_routes.py schemas.py
    monitoring/       metrics.py drift_detector.py label_join.py retrain_trigger.py baf_benchmark.py
    simulation/       drift_injectors.py
    pipelines/        training_pipeline.py drift_pipeline.py label_pipeline.py rollout_pipeline.py
  migrations/         0001_create_labels.sql, 0002_create_decisions.sql, ...
  frontend/           src/{api,components,pages,hooks,lib}/, e2e/
  deploy/
    docker/           scorer, api, mlflow, frontend (<service>.Dockerfile)
    k8s/              base/, overlays/kind/, overlays/aws/, kind-cluster.yaml
    terraform/        bootstrap/, modules/{network,compute,database,registry,storage,iam,observability}/,
                      envs/aws/
  observability/      prometheus/ (prometheus.yml, alert_rules.yml), grafana/ (dashboards/, provisioning/)
  load_tests/         score_endpoint.js
  scripts/            run_demo.py run_load_test.py aws_up.py aws_down.py verify_all.py verify/
  tests/              unit/ (mirrors src/fraudstream/), integration/, parity/, e2e/, fixtures/, conftest.py
  docs/               index, architecture, data-and-features, decisions, results, runbook, api,
                      code-tour, demo-guide, interview-guide (.md), images/, agent-rules/

```

## Always-on rules
- Never run `git commit`, `git push` or `gh pr create`. Other Git commands (status, diff, log,
  creating or switching branches) are allowed. Leave all changes uncommitted.
- One home per concept; search before writing and extend instead of copying. Homes: features ->
  feature_engineering.py; event shapes -> data/event_models.py; clients -> clients/; model loading
  -> registry/model_loader.py; metrics -> monitoring/metrics.py; settings -> settings.py;
  constants and thresholds -> config/*.yaml.
- Names say what a file does. Banned: utils, helpers, common, misc, core, *_v2, *_old, *_final.
- No secrets, URLs or thresholds in code. No commented-out code, scratch files or committed
  generated files. Delete code you replace.
- Every command must work in Git Bash on Windows and in Linux CI.
- Every task updates the docs it affects (see documentation.md).

## Verification contract (every task)
- Add tests for what you build; unit tests use tests/fixtures only, never data/raw.
- Add Makefile target `verify-tNN` and append it to `verify` (or `verify-stack` if it needs
  running services).
- Before finishing run `make lint`, `uv run pytest -q` and `make verify` (plus `make
  verify-stack` if you touched services). Report the commands and a short summary; paste
  failures in full, not passing output.
- If a check cannot run here, say which one and why. Never weaken, skip or delete a test to pass.
- Record design choices in docs/decisions.md and measured numbers in docs/results.md.
- Do not modify files unrelated to the task.
- End with a suggested commit message and PR description, following docs/agent-rules/git.md.