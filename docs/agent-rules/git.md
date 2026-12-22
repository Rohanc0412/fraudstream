# Git rules

- Never run `git commit`, `git push` or `gh pr create`; the developer commits and pushes.
  Branching and read-only commands are fine.
- Branch per task: tNN-short-name.
- Never add Co-authored-by, Claude-Session, "Generated with" or any other AI attribution.

## Suggested commit message (print it at the end of the task)
- Subject: `type(scope): what changed` (feat, fix, test, docs, chore, refactor, ci), imperative
  mood, lowercase after the colon, no period, max 200 characters.
- Body only when the change is not obvious: 1-3 short sentences on why (the bug fixed or the
  trade-off), wrapped at 200. No list of every file touched.
- Footer: `Refs: TNN`.
- Write like an engineer on the team: plain and specific. Keep exact technical terms (Kafka,
  idempotency, PR-AUC, point-in-time, champion/challenger, OIDC).
- Never use: "This commit", "This PR", comprehensive, robust, seamless(ly), leverage, enhance,
  streamline, delve, filler "ensure", emoji, or headings and bullets in commit messages.
- Good: `fix(features): exclude current txn from 1h window`
  Body: `The online path counted the event being scored, so cnt_1h was off by one versus the
  batch builder and the parity test failed.`
- Bad: `feat: Implemented comprehensive robust feature engineering enhancements 🚀`

## Suggested PR description (print it at the end of the task)
- What changed, why, how it was verified (commands and results), docs updated, follow-ups.
- No unrelated refactors in the same PR.

The commit-msg hook (scripts/verify/check_commit_message.py) enforces these rules.