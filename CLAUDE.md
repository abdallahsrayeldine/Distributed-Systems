# BidRaft: working rules for Claude Code

Replicated auction service on our own Raft (Distributed Systems, Group 25). The approved design
plan is the specification; project records live in `docs/`.

## After any context compaction (standing instruction from the user)
**Before doing anything else, read every file in `docs/`** (DECISIONS, DEVIATIONS, ISSUES, JOURNAL,
SPECS, REFERENCES, IMPLEMENTATION_PLAN, and any other file added there) so no decision, deviation,
spec or hurdle is lost. Then check `git status` and `git log --oneline -10`.

## Rules
- Everything is pushed as the user (`abdallahsrayeldine`). No Claude attribution in commits or PRs.
- Work on a short-lived branch per slice; merge to `main` only after CI is green (D17). The repo is
  private, so the user relays the CI result.
- No code without tests in the same commit. Every bug gets an `ISSUES.md` entry and a
  `tests/regression/test_issue_NNN_*.py` test, written red before the fix.
- Update the docs (JOURNAL, SPECS, DECISIONS, DEVIATIONS) in the same commit as the change.
- Nodes use only the Python standard library and stay Python 3.10-compatible (all three svm machines run 3.10.12; D20). Node identity comes from config, never the hostname (all svm VMs say `svm-11`).
- Never write passwords, tokens or university credentials into any file, log or commit. Credentials
  stay with the user; svm access is by SSH key set up by the user.
- Ask before running anything on the course machines or touching anything outside the repo.
- Use the repo's `.venv` (`.venv/Scripts/python` on Windows); `make` is not installed on the laptop.
