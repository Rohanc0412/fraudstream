# Developer commands. Recipes run in Bash: Git Bash on Windows, the system Bash elsewhere.
ifeq ($(OS),Windows_NT)
SHELL := C:/Program Files/Git/bin/bash.exe
else
SHELL := /bin/bash
endif

JSCPD := npx --yes jscpd@5.4.4
MARKDOWNLINT := npx --yes markdownlint-cli2@0.25.0
LINT_CHECKS := lint-ruff lint-format lint-types lint-dead-code lint-duplication lint-hygiene
DOCS_CHECKS := docs-build docs-style docs-links
FRONTEND_CHECKS := frontend-lint frontend-format frontend-types frontend-unused frontend-test frontend-build
KAGGLE := uv run kaggle

.DEFAULT_GOAL := help
.PHONY: help lint $(LINT_CHECKS) test docs-check $(DOCS_CHECKS) docs-serve up down data features train-baseline \
	lint-workflows lint-dockerfiles scan-secrets audit-packages \
	train train-smoke train-fixture baf-benchmark topics migrate scorer api drift labels retrain-trigger rollout force-bad-challenger load-test load-test-api fixture-table kind-up kind-down \
	console console-container $(FRONTEND_CHECKS) \
	verify verify-stack verify-compose verify-t01 verify-t02 verify-t03 verify-t04 verify-t05 verify-t06 \
	verify-t07 verify-t08 verify-t09 verify-t09-stack verify-t10 verify-t11 verify-t12 verify-t13 \
	verify-t14 verify-t15 verify-t16 verify-t17 verify-t18 verify-t19 verify-t20 verify-t21 \
	verify-t22 verify-t22-stack verify-t23 verify-t24 verify-t24-stack verify-t25 verify-t25-stack verify-t26 verify-t27 \
	verify-t28 verify-t28-stack verify-t29 verify-t30 verify-t31 \
	verify-t31-latency verify-t32 verify-t33 verify-t34 verify-t35 verify-t35-compose verify-t36 \
	demo demo-reset demo-open api-docs results-table

help: ## List every target
	@awk -F ':.*## ' '/^[a-z0-9-]+:.*## / {printf "%-18s %s\n", $$1, $$2}' Makefile

lint: ## Run every static check in parallel
	@$(MAKE) --no-print-directory --jobs --keep-going --output-sync=target $(LINT_CHECKS)

lint-ruff: ## Check code style and security rules
	uv run ruff check

lint-format: ## Check code formatting
	uv run ruff format --check

lint-types: ## Type-check src in strict mode
	uv run mypy src

lint-dead-code: ## Find unused code in src
	uv run vulture src --min-confidence 80

lint-duplication: ## Fail above 1% copied code in src and frontend/src
	$(JSCPD) --threshold 1 $(wildcard src frontend/src)

lint-hygiene: ## Check file names and locations against AGENTS.md
	uv run python scripts/verify/check_repo_hygiene.py

# The tools below come from .pre-commit-config.yaml, the only place that has their versions. The files
# are named because --all-files leaves out files that Git does not track yet.
lint-workflows: ## Check the GitHub Actions workflows with actionlint
	uv run pre-commit run actionlint --files .github/workflows/*.yml

lint-dockerfiles: ## Check every Dockerfile with hadolint (needs Docker)
	uv run pre-commit run hadolint --hook-stage manual --files deploy/docker/*.Dockerfile

scan-secrets: ## Search every commit for secrets with gitleaks
	uv run pre-commit run gitleaks-history --hook-stage manual --all-files

# Without a fixed release when last checked. Remove an entry as soon as there is one.
# CVE-2026-92786: LightGBM computes SHAP values for a manipulated model file. The scorer computes SHAP
# values, but only for models from our own registry (ADR-0054, checked on 2026-12-27).
# CVE-2026-137940: Pillow, used by Matplotlib, divides the pixels of a manipulated image. This code
# opens no images (ADR-0038, checked on 2026-12-24).
# GHSA-g75f-g53v-794x: bleach, used by the Kaggle command, is slow at finding email addresses in long
# text. The Kaggle command does not use that function (ADR-0038, checked on 2026-12-30).
IGNORED_VULNERABILITIES := CVE-2026-92786 CVE-2026-137940 GHSA-g75f-g53v-794x
audit-packages: ## Search the installed Python packages for known vulnerabilities
	uv run pip-audit --skip-editable $(addprefix --ignore-vuln ,$(IGNORED_VULNERABILITIES))

test: ## Run the tests and enforce the coverage floor
	uv run pytest -q --cov

docs-check: ## Build the docs and check style and links (needs lychee on PATH)
	@$(MAKE) --no-print-directory --jobs --keep-going --output-sync=target $(DOCS_CHECKS)

docs-build: ## Build the docs site, failing on warnings
	uv run mkdocs build --strict

docs-style: ## Lint Markdown files
	$(MARKDOWNLINT) README.md ".github/*.md" "docs/**/*.md" "#docs/agent-rules"

docs-links: ## Check links in Markdown files
	lychee --no-progress --exclude-path docs/agent-rules README.md docs

api-docs: ## Write docs/api.md from the OpenAPI schema
	uv run python -m scripts.generate_api_docs

results-table: ## Write the results table of README.md from docs/results.md
	uv run python -m scripts.results_table

docs-serve: ## Serve the docs locally with live reload
	uv run mkdocs serve

up: ## Start the local services and wait until all are healthy
	docker compose up -d --wait

# `make down -v` cannot work: Make takes -v for itself and only prints its version.
VOLUMES :=
down: ## Stop the local services and keep their data; VOLUMES=1 deletes the data too
	docker compose --profile scorer --profile api down $(if $(VOLUMES),--volumes)

topics: ## Create the Kafka topics that do not exist yet (needs make up)
	uv run python -m fraudstream.streaming.topics

migrate: ## Apply the database migrations that have not run yet (needs make up)
	uv run python -m fraudstream.clients.postgres

scorer: ## Start the scoring consumer (needs make up, topics, migrate and a champion from make train)
	docker compose up -d --build --wait scorer

api: ## Start the HTTP API on port 8002 (needs make up and a champion from make train)
	docker compose up -d --build --wait api

console-container: ## Start the analyst console on port 8081, with the API (needs make up and a champion)
	docker compose up -d --build --wait frontend

# npm ci writes this file last. It is older than the lock file after a change of the packages.
frontend/node_modules/.package-lock.json: frontend/package-lock.json
	cd frontend && npm ci

console: frontend/node_modules/.package-lock.json ## Develop the analyst console on port 5173 until stopped (needs make api)
	cd frontend && npm run dev

frontend-lint: ## Check the console's code, its accessibility rules and that it uses only the theme
	cd frontend && npm run lint

frontend-format: ## Check the formatting of the console's code
	cd frontend && npm run format:check

frontend-types: ## Type-check the console
	cd frontend && npm run typecheck

frontend-unused: ## Find unused files, exports and packages of the console
	cd frontend && npm run unused

frontend-test: ## Run the component tests of the console
	cd frontend && npm test

frontend-build: ## Build the console into frontend/dist
	cd frontend && npm run build

drift: ## Check each week of decisions for drift until stopped (needs make up, migrate and a champion)
	uv run python -m fraudstream.pipelines.drift_pipeline

labels: ## Measure the live model every simulated day until stopped (needs make up and migrate)
	uv run python -m fraudstream.pipelines.label_pipeline

rollout: ## Roll out the current challenger by hand (needs make scorer and a running replay)
	uv run python -m fraudstream.pipelines.rollout_pipeline

# MLflow prints an emoji, as in the training targets below.
force-bad-challenger: export PYTHONUTF8 := 1
force-bad-challenger: ## Demo: roll out a bad model that is rolled back at 10% (needs make scorer and a running replay)
	uv run python -m fraudstream.simulation.bad_challenger --config config/demo.yaml

FAST :=
PRESENTER :=
DRY_RUN :=
# The full demo replays the real data, so it is ingested if that has not happened yet.
demo: $(if $(FAST)$(DRY_RUN),,data/processed/transactions.parquet) ## Show drift, retraining, rollout and rollback; FAST=1, PRESENTER=1 and DRY_RUN=1 (needs make up)
	uv run python -m scripts.run_demo $(if $(FAST),--fast) $(if $(PRESENTER),--presenter) \
		$(if $(DRY_RUN),--dry-run)

demo-reset: ## Restore the clean state of the demo; deletes every decision, label and card state
	uv run python -m scripts.run_demo --reset

demo-open: ## Open the console, Grafana, MLflow and Prefect in the browser
	uv run python -m scripts.run_demo --open

# MLflow prints an emoji, as in the training targets below.
retrain-trigger: export PYTHONUTF8 := 1
retrain-trigger: ## Retrain and roll out when the live system has drifted, until stopped (needs make drift and make labels)
	uv run python -m fraudstream.monitoring.retrain_trigger

MODE := capacity
load-test: ## Load the scorer for 10 minutes; MODE=capacity, steady or scale-out (needs make scorer)
	uv run python -m scripts.run_load_test --mode $(MODE)

SCORE_PAYLOADS := data/processed/smoke/score_payloads.json
load-test-api: fixture-table ## Load POST /score with k6, about 1 minute (needs make api and k6 on PATH)
	uv run python scripts/write_score_payloads.py --input $(SMOKE_INPUT) --output $(SCORE_PAYLOADS)
	k6 run --quiet load_tests/score_endpoint.js

# MLflow prints an emoji, as in the training targets below.
kind-up: export PYTHONUTF8 := 1
kind-up: ## Create or update the local Kubernetes cluster and deploy everything to it (needs .env)
	uv run python scripts/kind_up.py

kind-down: ## Delete the local Kubernetes cluster and all its data
	kind delete cluster --name $${KIND_CLUSTER_NAME:-fraudstream}

data: data/raw data/baf ## Download the Kaggle datasets, skipping folders that exist

data/raw: DATASET := kartik2112/fraud-detection
data/baf: DATASET := sgpjesus/bank-account-fraud-dataset-neurips-2022

# The folder gets its final name last, so an interrupted download is never taken for a complete one.
# One && chain, because Make on Windows runs a plain command without Bash, and rm and mv exist only
# there.
data/raw data/baf:
	rm -rf $@.partial && \
	$(KAGGLE) datasets download $(DATASET) --path $@.partial --unzip && \
	mv $@.partial $@

# Only a missing file is built. A download that is newer is no reason to read everything again.
data/processed/transactions.parquet: | data/raw
	uv run python -m fraudstream.data.ingest

features: ## Build the feature table for training (needs ingested data)
	uv run python -m fraudstream.features.batch_feature_builder

# MLflow prints an emoji with the run link, which fails on Windows when the output is redirected.
train-baseline train train-smoke train-fixture: export PYTHONUTF8 := 1
train-baseline: ## Train the baseline model and log it to MLflow (needs make up and ingested data)
	uv run python -m fraudstream.training.train_baseline

train: ## Tune, train, register and gate a model (needs make up and ingested data)
	uv run python -m fraudstream.pipelines.training_pipeline

SMOKE_INPUT := data/processed/smoke/transactions.parquet
fixture-table: ## Ingest the test fixture (needs .env)
	uv run python -m fraudstream.data.ingest --input tests/fixtures/sparkov_small.csv --output $(SMOKE_INPUT)

OFFLINE :=
train-smoke: OFFLINE := --offline
train-smoke: ## Run the training pipeline on the test fixture with 3 trials, without services (needs .env)
train-fixture: ## The same, but register the model in the MLflow server (needs make up)
train-smoke train-fixture: fixture-table
	uv run python -m fraudstream.pipelines.training_pipeline --input $(SMOKE_INPUT) --profile fixture \
		--trials 3 $(OFFLINE)

# The package may not read the wall clock (ADR-0003), so the day comes from here.
baf-benchmark: ## Compare the champion with monthly retrainings on BAF, in docs/results.md (needs make data)
	uv run python -m fraudstream.monitoring.baf_benchmark --measured-on "$$(date +%F)"

verify: verify-t01 verify-t03 verify-t04 verify-t05 verify-t06 verify-t07 verify-t08 verify-t09 verify-t10 verify-t11 verify-t12 verify-t13 verify-t20 verify-t22 verify-t24 verify-t25 verify-t28 verify-t29 verify-t33 verify-t36 ## Run every check that needs no running services

verify-stack: verify-compose verify-t34 verify-t19 verify-t35 verify-t30 ## Run every check that needs running services

verify-compose: verify-t02 verify-t09-stack verify-t14 verify-t15 verify-t16 verify-t17 verify-t18 verify-t21 verify-t22-stack verify-t23 verify-t24-stack verify-t25-stack verify-t26 verify-t27 verify-t28-stack verify-t31 verify-t32 verify-t35-compose ## Run the checks of verify-stack that need neither Kubernetes nor a browser (needs make up and a champion)

verify-t01: ## Verify the package skeleton, tooling and hooks
	uv run python -c "import fraudstream"
	$(MAKE) --no-print-directory lint
	$(MAKE) --no-print-directory test
	uv run pre-commit run --all-files
	uv run python scripts/verify/check_secret_scan.py

verify-t02: ## Verify that every local service answers (needs make up)
	uv run python scripts/verify/stack_health.py

verify-t03: ## Verify the test fixture and the event-time clock
	uv run pytest -q tests/unit/fixtures tests/unit/test_sim_clock.py

verify-t04: ## Verify ingestion on the test fixture
	uv run pytest -q tests/unit/data/test_ingest.py

verify-t05: ## Verify table validation on clean and corrupted copies of the fixture
	uv run pytest -q tests/unit/data/test_schemas.py

verify-t06: ## Verify the time-based splits on the test fixture
	uv run pytest -q tests/unit/data/test_time_split.py

verify-t07: ## Verify baseline training on the test fixture with an offline MLflow store
	uv run pytest -q tests/unit/features/test_feature_engineering.py \
		tests/unit/clients/test_mlflow.py tests/unit/training/test_train_baseline.py

verify-t08: ## Verify the card-history features and the card state
	uv run pytest -q tests/unit/features/test_feature_engineering.py

verify-t09: ## Verify that the memory and Redis state stores give the same features
	uv run pytest -q tests/unit/features/test_state_store.py tests/parity/test_state_stores.py

verify-t09-stack: ## Repeat the state store comparison with the real Redis (needs make up)
	uv run pytest -q -m integration tests/parity/test_state_stores.py

verify-t10: ## Verify the feature table on the test fixture
	uv run pytest -q tests/unit/features/test_batch_feature_builder.py

verify-t11: ## Verify the evaluation metrics and the choice of thresholds
	uv run pytest -q tests/unit/training/test_evaluation.py tests/unit/training/test_thresholds.py

verify-t12: ## Verify the training pipeline on the test fixture with an offline MLflow store
	uv run pytest -q tests/unit/training/test_hyperparameter_tuning.py \
		tests/unit/pipelines/test_training_pipeline.py

verify-t13: ## Verify the model aliases and the promotion gate on the test fixture
	uv run pytest -q tests/unit/registry tests/unit/training/test_promotion_gate.py

verify-t14: ## Verify the topics, the migrations and a one-day replay of the fixture (needs make up)
	$(MAKE) --no-print-directory topics
	$(MAKE) --no-print-directory migrate
	uv run pytest -q tests/unit/data/test_event_models.py tests/unit/streaming
	uv run pytest -q -m integration tests/integration/test_postgres_migrations.py \
		tests/integration/test_transaction_replayer.py

verify-t15: ## Verify the scoring consumer: a one-day replay, duplicates, a crash and the DLQ (needs make up)
	uv run pytest -q tests/unit/streaming/test_scoring_consumer.py \
		tests/unit/serving/test_model_router.py tests/unit/registry/test_model_loader.py
	docker compose build scorer
	uv run pytest -q -m integration tests/integration/test_scoring_consumer.py -k "not canary and not shadow"

verify-t16: ## Verify canary routing and shadow mode in the scorer (needs make up)
	uv run pytest -q tests/unit/serving/test_model_router.py \
		tests/unit/streaming/test_scoring_consumer.py
	docker compose build scorer
	uv run pytest -q -m integration tests/integration/test_scoring_consumer.py -k "canary or shadow"

verify-t17: ## Verify that the scorer logs the same features as the batch builder (needs make up)
	docker compose build scorer
	uv run pytest -q -m integration tests/parity/test_feature_parity.py

# Prometheus reads its mounted configuration only when it starts, and Compose does not see that the
# file has changed. On Windows, Grafana does not notice a changed dashboard either.
verify-t18: ## Verify the metrics, scrape targets and dashboard (needs make up and a champion from make train)
	uv run pytest -q tests/unit/monitoring/test_metrics.py
	docker compose restart prometheus grafana
	docker compose up -d --build --wait prometheus grafana scorer
	uv run pytest -q -m integration tests/integration/test_prometheus_metrics.py

verify-t19: kind-up ## Verify the Kubernetes deployment with a one-day replay as a Job (creates the cluster)
	uv run pytest -q tests/unit/scripts/test_kind_up.py tests/unit/serving/api
	uv run pytest -q -m e2e tests/e2e/test_kind_cluster.py

verify-t20: lint-workflows ## Verify the GitHub Actions workflows and the check of pull request commits
	uv run pytest -q tests/unit/scripts/verify/test_check_commit_message.py

verify-t21: ## Verify POST /score and a 1-minute load test per mode (needs make up, a champion and k6 on PATH)
	uv run pytest -q tests/unit/serving/api tests/unit/scripts/test_run_load_test.py \
		tests/unit/scripts/test_scorer_group.py tests/unit/scripts/test_prometheus_queries.py \
		tests/unit/scripts/test_write_score_payloads.py
	docker compose restart prometheus
	docker compose up -d --build --wait prometheus scorer api
	uv run pytest -q -m integration tests/integration/test_load_test.py
	$(MAKE) --no-print-directory load-test-api

verify-t22: ## Verify drift detection, its schedule in event time and its gauges on the test fixture
	uv run pytest -q tests/unit/monitoring tests/unit/pipelines/test_drift_pipeline.py \
		tests/unit/pipelines/test_event_time_schedule.py

verify-t22-stack: ## Verify the drift pipeline with the real Postgres and MLflow (needs make up)
	uv run pytest -q -m integration tests/integration/test_drift_pipeline.py

# The delay and the join are SQL, so the acceptance checks run on the real Postgres.
verify-t23: ## Verify the label delay, the live metrics and their daily schedule (needs make up)
	uv run pytest -q tests/unit/monitoring/test_label_join.py tests/unit/monitoring/test_metrics.py \
		tests/unit/pipelines/test_label_pipeline.py tests/unit/pipelines/test_event_time_schedule.py
	uv run pytest -q -m integration tests/integration/test_label_pipeline.py

verify-t24: ## Verify the drift injectors on the test fixture
	uv run pytest -q tests/unit/simulation tests/unit/streaming/test_transaction_replayer.py

verify-t24-stack: ## Verify replays with drift and their labels on the real Kafka and Postgres (needs make up)
	uv run pytest -q -m integration tests/integration/test_transaction_replayer.py

verify-t25: ## Verify the signals and the cooldown of the retrain trigger, and the data of a retraining
	uv run pytest -q tests/unit/monitoring/test_retrain_trigger.py \
		tests/unit/training/test_recent_training_data.py tests/unit/data/test_time_split.py

verify-t25-stack: ## Verify the trigger on 4 clean weeks and on tactic_shift with a retraining (needs make up)
	uv run pytest -q -m integration tests/integration/test_retrain_trigger.py -k "not alert"

# The Grafana volume holds nothing that is not in Git, apart from changes made in the browser. A new
# one shows that the dashboard comes from the files. The variable keeps Git Bash from changing the
# paths inside the container.
verify-t26: export MSYS_NO_PATHCONV := 1
verify-t26: ## Verify the alert rules and the dashboard; deletes the Grafana volume (needs make up)
	uv run pytest -q tests/unit/monitoring/test_alert_webhook.py tests/unit/monitoring/test_metrics.py \
		tests/unit/pipelines/test_label_pipeline.py tests/unit/registry/test_model_loader.py
	docker compose run --rm --no-deps --entrypoint promtool prometheus \
		check rules /etc/prometheus/alert_rules.yml
	docker compose rm --stop --force grafana
	docker volume rm --force fraudstream_grafana-data
	docker compose restart prometheus
	$(MAKE) --no-print-directory up
	docker compose build scorer
	uv run pytest -q -m integration tests/integration/test_prometheus_metrics.py -k grafana
	uv run pytest -q -m integration tests/integration/test_alert_rules.py
	uv run pytest -q -m integration tests/integration/test_retrain_trigger.py -k alert

verify-t27: ## Verify the rollout: its steps, health check and a real scorer's traffic (needs make up)
	uv run pytest -q tests/unit/pipelines/test_rollout_pipeline.py \
		tests/unit/monitoring/test_rollout_health.py tests/unit/serving/test_model_router.py \
		tests/unit/pipelines/test_label_pipeline.py tests/unit/monitoring/test_label_join.py
	docker compose build scorer
	uv run pytest -q -m integration tests/integration/test_rollout_pipeline.py -k "not rolled_back"

verify-t28: ## Verify the reasons for a rollback, the timeout of a stalled canary and the bad challenger
	uv run pytest -q tests/unit/pipelines/test_rollout_pipeline.py \
		tests/unit/simulation/test_bad_challenger.py tests/unit/monitoring/test_rollout_health.py \
		tests/unit/monitoring/test_metrics.py tests/unit/monitoring/test_retrain_trigger.py

verify-t28-stack: ## Verify the rollback of a bad and of a crashing challenger on a real scorer (needs make up)
	docker compose build scorer
	uv run pytest -q -m integration tests/integration/test_rollout_pipeline.py -k rolled_back

verify-t29: ## Verify the BAF drift benchmark on the synthetic fixture
	uv run pytest -q tests/unit/monitoring/test_baf_benchmark.py \
		tests/unit/fixtures/test_generate_baf_fixture.py

# The three starts on empty volumes happen in a Compose project of their own, so nobody loses a model.
verify-t30: ## Verify the demo: its texts, three fast runs on new services, a reset; about 1 hour
	uv run pytest -q tests/unit/scripts/test_demo_script.py tests/unit/scripts/test_demo_results.py \
		tests/unit/scripts/test_demo_workspace.py tests/unit/scripts/test_demo_stream.py \
		tests/unit/scripts/test_demo_stack.py tests/unit/scripts/test_demo_steps.py \
		tests/unit/scripts/test_run_demo.py
	$(MAKE) --no-print-directory demo PRESENTER=1 DRY_RUN=1
	uv run pytest -q -s -m e2e tests/e2e/test_demo.py

verify-t31: ## Verify the reason codes on a one-day replay (needs make up)
	uv run pytest -q tests/unit/serving/test_reason_codes.py tests/unit/serving/test_model_router.py \
		tests/unit/registry/test_model_loader.py
	docker compose build scorer
	uv run pytest -q -m integration tests/integration/test_scoring_consumer.py -k reasons

# Run by hand, like the load tests: the result depends on what else the machine is doing. It measures
# nothing itself, so run `make load-test MODE=steady` first.
verify-t31-latency: ## Compare the latest steady p99 in docs/results.md with the first on this machine (not part of verify)
	uv run pytest -q tests/unit/scripts/verify/test_check_latency.py
	uv run python -m scripts.verify.check_latency

verify-t32: ## Verify the console API: login, decision stream, queue, labels and model status (needs make up)
	uv run pytest -q tests/unit/serving/api tests/unit/test_settings.py tests/unit/clients/test_kafka.py \
		tests/unit/monitoring/test_metrics.py tests/unit/scripts/test_kind_up.py
	docker compose build scorer
	uv run pytest -q -m integration tests/integration/test_console_api.py

# These browser tests answer /api themselves. They also take the pictures in docs/images/console.
verify-t33: ## Verify the console: static checks, component tests, axe and screenshots of every page
	cd frontend && npm ci
	@$(MAKE) --no-print-directory --jobs --keep-going --output-sync=target $(FRONTEND_CHECKS)
	! grep -rn ": any" frontend/src
	cd frontend && npx playwright install chromium && npm run e2e -- console.spec.ts

# The review flow starts an API, a scorer and a login of its own, so it needs no champion.
verify-t34: frontend/node_modules/.package-lock.json ## Verify the console in a browser, also from a replay to a stored label (needs make up)
	docker compose build scorer
	$(MAKE) --no-print-directory frontend-build
	cd frontend && npx playwright install chromium && npm run e2e

verify-t35-compose: ## Verify the console container: pages, forwarded routes and an unbuffered stream (needs make up and a champion)
	$(MAKE) --no-print-directory topics
	$(MAKE) --no-print-directory migrate
	$(MAKE) --no-print-directory console-container
	curl -sf http://localhost:8081 > /dev/null
	uv run pytest -q -m integration tests/integration/test_console_container.py

# The port is that of deploy/k8s/kind-cluster.yaml.
verify-t35: export CONSOLE_URL := http://127.0.0.1:8088
verify-t35: verify-t35-compose kind-up frontend/node_modules/.package-lock.json ## Verify the console container, then the browser tests through the ingress of kind (creates the cluster)
	uv run pytest -q tests/unit/scripts/test_kind_up.py tests/unit/serving/api/test_app.py
	cd frontend && npx playwright install chromium && npm run e2e

# The demo GIF and the link to the video are the only things that are still missing in the docs.
verify-t36: docs-check ## Verify the docs: site, style, links, README, API page, code tour and demo texts (needs lychee on PATH)
	uv run pytest -q tests/unit/scripts/test_markdown_tables.py tests/unit/scripts/test_results_table.py \
		tests/unit/scripts/test_generate_api_docs.py tests/unit/scripts/test_demo_script.py \
		tests/unit/scripts/test_run_demo.py tests/unit/scripts/verify/test_check_readme.py \
		tests/unit/scripts/verify/test_check_code_tour.py
	uv run python -m scripts.generate_api_docs --check
	uv run python -m scripts.verify.check_readme
	uv run python -m scripts.verify.check_code_tour
	uv run python -m scripts.run_demo --presenter --dry-run
	! grep -rnwiE "todo|tbd|lorem" README.md docs --include=*.md --exclude-dir=agent-rules
