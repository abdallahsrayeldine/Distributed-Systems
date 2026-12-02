"""Regression for ISSUE-003: CI jobs that select a test marker with no tests must not fail.

pytest exits with code 5 when every test is deselected. A job such as `pytest -m multiprocess`
would therefore go red before any such test exists. Rule enforced here: for every
`pytest ... -m <marker>` command in ci.yml and the Makefile, either at least one test carries
that marker, or the command explicitly tolerates exit code 5.
"""
import re

import pytest

from tests.conftest import ROOT

COMMAND = re.compile(r"pytest[^\n|&]*?-m\s+(?P<marker>[a-z_]+)(?P<rest>[^\n]*)")


def _marker_is_used(marker: str) -> bool:
    needle = "pytest.mark.%s" % marker
    return any(needle in p.read_text(encoding="utf-8") for p in (ROOT / "tests").rglob("test_*.py"))


@pytest.mark.regression
@pytest.mark.parametrize("path", [".github/workflows/ci.yml", "Makefile"])
def test_single_marker_commands_tolerate_no_tests(path):
    text = (ROOT / path).read_text(encoding="utf-8")
    problems = []
    for match in COMMAND.finditer(text):
        marker, rest = match.group("marker"), match.group("rest")
        if marker == "not":  # `-m "not x"` style selections always collect something
            continue
        if not _marker_is_used(marker) and "-eq 5" not in rest:
            problems.append("%s: -m %s has no tests and does not tolerate exit 5" % (path, marker))
    assert not problems, "; ".join(problems)
