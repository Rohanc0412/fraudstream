# Documentation rules

Reader: an interviewer seeing the repo for the first time. They must understand what it does in
30 seconds (top of README), how it works in 5 minutes (docs/architecture.md), and run it in
10 minutes (README quickstart).

## In code
- Every module starts with a docstring: what it does, where it sits in the pipeline, and the
  design rule it upholds. Public classes and functions have Google docstrings (Args, Returns,
  Raises). Comments explain why, never what.
- Every Makefile target has a `## description` for `make help`. Every key in config/*.yaml and
  every variable in .env.example has a one-line comment.

## Update in the same task
- docs/architecture.md: new components, data flows, topics, tables, aliases.
- docs/decisions.md: one ADR per real choice (Context, Decision, Alternatives considered,
  Consequences).
- docs/results.md: every measured number, dated, with machine specs.
- docs/runbook.md: new commands, ports, env vars, failure modes and their fixes.
- docs/code-tour.md: one row per concept implemented (concept, file, function, how in one line).
- docs/data-and-features.md: new features, labels or split changes.
- README.md: only if the quickstart or headline results change.

## Format
- Diagrams as Mermaid source inside Markdown; images only for screenshots in docs/images/.
- `make docs-check` (mkdocs build --strict, markdownlint, lychee) must pass.
- No placeholder text (TODO, TBD, lorem) except where a task says so.