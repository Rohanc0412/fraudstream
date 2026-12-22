# Python rules

## Style and types
- PEP 8 via `ruff format`, line length 100. Ruff rules: E, W, F, I, N, UP, B, SIM, C4, PT, RUF,
  ERA, ARG, TD, FIX, S, D (Google docstring convention for public modules, classes, functions).
- Type hints everywhere; `uv run mypy src` passes in --strict mode. No `Any` without a comment
  saying why; no `# type: ignore` without an error code.
- Modules snake_case named for what they do; classes PascalCase; functions and variables
  snake_case verb/noun phrases; constants UPPER_SNAKE_CASE; booleans start with is_/has_/should_.

## Design
- Small single-purpose functions. Business logic pure; I/O at the edges.
- Kafka, Redis, Postgres and MLflow clients come from fraudstream.clients and are passed in
  (dependency injection), never created inside logic.
- Configuration only via settings.py (pydantic-settings) and config/*.yaml; named constants for
  anything fixed.
- Errors: custom exceptions in exceptions.py; never bare `except`; never swallow an exception;
  validate at boundaries (Pydantic for events, Pandera for DataFrames).
- Logging: logging_config.get_logger(component), JSON output, never `print` in src/. Include
  trans_num, model_version and component. Never log secrets, raw card data or full payloads.
- SQL: parameterized queries only; schema changes only via numbered files in migrations/.
- Every random process takes a seed from config.
- Keep modules under ~400 lines; split a module that mixes two concerns.

## Duplication and dead code
- Two similar blocks -> extract one function in the module that owns the concept.
- CI fails on: jscpd above 1% duplication, vulture dead code, unused imports or arguments.

## Tests
- pytest, Arrange-Act-Assert, one behaviour per test, names test_<unit>_<condition>_<expected>.
- Files at tests/unit/<same path as src>/test_<module>.py.
- Markers: unit (no network or Docker), integration (needs `make up`), e2e. Shared setup in
  conftest.py fixtures and factory functions, not copied data. Coverage floor 80% on src/.

## Cross-platform
- Paths with pathlib only; open text files with encoding="utf-8".
- Scripts in scripts/ are Python, not shell. No GNU- or macOS-only flags in commands run on the
  host.

## Security and dependencies
- gitleaks, pip-audit and ruff S rules must pass. Pin versions in uv.lock. A new dependency needs
  a one-line reason in the PR description.