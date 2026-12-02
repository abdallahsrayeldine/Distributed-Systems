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

## ISSUE-003: CI jobs fail when a selected marker has no tests yet
- Date found / by: 2026-12-02, advisor review after the first two pushes (before CI was observed)
- Symptom: `pytest -m multiprocess` (and `-m ui`) exits with code 5 ("no tests collected") because every test is deselected, so the CI job and `make ci` would be red.
- Root cause: the CI jobs were written ahead of the tests they will run.
- Fix (commit): the commands tolerate exit code 5 with a comment, until S3 (multiprocess) and S10 (ui) add tests; the regression test fails if a marker has no tests AND the command does not tolerate 5, so the tolerance is checked and the job cannot silently rot.
- Regression test: tests/regression/test_issue_003_empty_marker_jobs.py::test_single_marker_commands_tolerate_no_tests
- Status: fixed
- Lesson: observe the first CI run; add jobs together with the tests they run, or make them tolerant on purpose.

## ISSUE-006: `pkill -f <name>` over SSH kills its own shell
- Date found / by: 2026-12-02, assistant during S0b cleanup
- Symptom: `ssh host 'pkill -f porttest.py; rm ...'` exited 255 and the `rm` never ran, leaving files behind.
- Root cause: the remote shell's command line contains the pattern, so `pkill -f` matched and killed the shell itself.
- Fix (commit): cleanup redone without `pkill -f`. Design consequence: the per-machine launcher must find node processes by **pidfile** (and verify the command line of that pid), never by pattern matching.
- Regression test: tests/unit/launcher/test_kill_by_pidfile.py::test_killing_one_node_leaves_an_identically_started_node_alone (plus `test_a_recycled_pid_is_never_signalled`, Linux only)
- Status: wontfix (the one-off slip itself; the guard exists in the launcher tests: pidfile-based stop, identical command lines, recycled pids. Not named test_issue_006 because it is a design guard, not a bug in shipped code)
- Lesson: never match processes by name on shared machines; also never kill by pattern when other students' processes exist on the same host.

## ISSUE-005: UTF-8 BOM written by PowerShell broke pyproject.toml
- Date found / by: 2026-12-02, assistant while raising the Python floor with scripted edits
- Symptom: `pytest` aborted with `pyproject.toml: Invalid statement (at line 1, column 1)`; CI YAML, `CLAUDE.md` and `SPECS.md` had the same hidden byte.
- Root cause: Windows PowerShell 5.1 `Set-Content -Encoding utf8` prepends a byte-order mark.
- Fix (commit): BOM stripped from the four affected files; guard test fails on any BOM in a text file. Scripted edits now use the Edit/Write tools or `[System.IO.File]::WriteAllText` with `UTF8Encoding($false)`.
- Regression test: tests/regression/test_issue_005_no_utf8_bom.py::test_no_text_file_starts_with_a_bom
- Status: fixed
- Lesson: after any scripted rewrite, run the tests; avoid `Set-Content -Encoding utf8` on Windows PowerShell 5.1.

## ISSUE-004: pre-push hook could not run on the laptop
- Date found / by: 2026-12-02, advisor review
- Symptom: the hook called `make fast`, but Git for Windows has no `make`, and the system `python` has no pytest (it is in `.venv`).
- Root cause: hook written for Linux conventions without checking the actual environment.
- Fix (commit): hook uses `.venv/Scripts/python.exe` or `.venv/bin/python`, falls back to python3/python, and calls pytest directly.
- Regression test: tests/regression/test_issue_004_precommit_hook.py::test_hook_does_not_depend_on_make
- Status: fixed
- Lesson: a guardrail that does not run on the real machine is only a claim; prove it fires (see JOURNAL).
