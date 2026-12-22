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

.DEFAULT_GOAL := help
.PHONY: help lint $(LINT_CHECKS) test docs-check $(DOCS_CHECKS) docs-serve verify verify-stack \
	verify-t01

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

docs-serve: ## Serve the docs locally with live reload
	uv run mkdocs serve

verify: verify-t01 ## Run every check that needs no running services

verify-stack: ## Run every check that needs running services (none yet)
	@echo "verify-stack: no checks yet"

verify-t01: ## Verify the package skeleton, tooling and hooks
	uv run python -c "import fraudstream"
	$(MAKE) --no-print-directory lint
	$(MAKE) --no-print-directory test
	uv run pre-commit run --all-files
	uv run python scripts/verify/check_secret_scan.py
