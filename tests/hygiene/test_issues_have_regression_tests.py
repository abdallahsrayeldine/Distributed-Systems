"""Guard: every fixed issue in docs/ISSUES.md has a regression test that really exists.

Why: the team rule is "every issue we hit gets a test so we never repeat it". The
`- Regression test:` line of each entry must point at `path::test_name`, and for any
issue whose `- Status:` is `fixed` that test must exist in the named file.
"""
import re

from tests.conftest import ROOT

ISSUES = ROOT / "docs" / "ISSUES.md"
ENTRY = re.compile(r"^## (ISSUE-\d+)", re.M)


def _entries():
    text = ISSUES.read_text(encoding="utf-8")
    parts = ENTRY.split(text)
    # parts = [preamble, id1, body1, id2, body2, ...]
    return [(parts[i], parts[i + 1]) for i in range(1, len(parts), 2)]


def _field(body: str, name: str) -> str:
    match = re.search(r"^- %s:\s*(.+)$" % re.escape(name), body, re.M)
    return match.group(1).strip() if match else ""


def test_issue_entries_are_well_formed():
    for issue_id, body in _entries():
        assert _field(body, "Status") in {"open", "fixed", "wontfix"} or \
            _field(body, "Status").startswith("wontfix"), f"{issue_id}: bad Status line"
        assert _field(body, "Regression test"), f"{issue_id}: missing Regression test line"


def test_fixed_issues_have_an_existing_regression_test():
    problems = []
    for issue_id, body in _entries():
        if _field(body, "Status") != "fixed":
            continue
        ref = _field(body, "Regression test")
        path_part, _, test_name = ref.partition("::")
        path = ROOT / path_part
        if not path.exists():
            problems.append(f"{issue_id}: {path_part} does not exist")
        elif test_name and f"def {test_name}" not in path.read_text(encoding="utf-8"):
            problems.append(f"{issue_id}: {test_name} not found in {path_part}")
        elif issue_id.lower().replace("issue-", "test_issue_") not in path.name:
            problems.append(f"{issue_id}: test file name should contain test_issue_NNN")
    assert not problems, "; ".join(problems)
