# Issues and hurdles

Every bug, surprise or hurdle gets an entry. The rule is: **reproduce first, fix second.**
Each fixed issue must have a regression test named `test_issue_NNN_...` in `tests/regression/`;
a guard test (`tests/hygiene/test_issues_have_regression_tests.py`) fails CI if one is missing.

Entry template:

```
## ISSUE-NNN: short title
- Date found / by:
- Symptom:
- Root cause:
- Fix (commit):
- Regression test: tests/regression/test_issue_NNN_...py::test_name
- Status: open | fixed | wontfix (reason)
- Lesson:
```

Status values are parsed by the guard test, so keep the `- Status:` line exactly in this form.

## ISSUE-001: no Claude attribution trailer in git history
- Date found / by: 2026-12-02, assistant (conflict between a harness reminder and the brief)
- Symptom: Claude Code's automatic commit attribution would add a `Co-Authored-By: Claude` trailer, but the brief says everything is pushed as the user with no Claude attribution.
- Root cause: default attribution behaviour.
- Fix (commit): `.claude/settings.json` sets `attribution` to empty `commit` and `pr` strings (the form that works on every Claude Code version; `includeCoAuthoredBy` is deprecated and does not cover both). Scaffold commit.
- Regression test: tests/regression/test_issue_001_no_attribution_trailer.py::test_no_claude_trailer_in_history
- Status: fixed
- Lesson: instructions from the user override default tool behaviour; keep a test so it cannot creep back.

## ISSUE-002: mypy rejects `python_version = "3.8"`
- Date found / by: 2026-12-02, assistant while running `mypy` on the scaffold
- Symptom: `pyproject.toml: [mypy]: python_version: Python 3.8 is not supported (must be 3.10 or higher)`.
- Root cause: current mypy dropped 3.8 as a type-check target, while we must stay 3.8-compatible until the svm Python is known (D03).
- Fix (commit): removed `python_version` from the mypy config; ruff `target-version = "py38"` and the 3.8 CI job guard compatibility instead.
- Regression test: tests/regression/test_issue_002_mypy_config.py::test_mypy_python_version_not_pinned_below_supported
- Status: fixed
- Lesson: pinned tool targets rot; keep compatibility checks in the matrix, not in tool config.
