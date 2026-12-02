"""Regression for ISSUE-002: mypy refuses old Python targets, so its config must not pin one.

Compatibility with our Python floor (`requires-python`) is enforced elsewhere: ruff's
`target-version` must match the floor, and the CI matrix must include the floor version.
Updated when the floor moved from 3.8 to 3.10 (D20): the test now follows the declared floor
instead of hard-coding it.
"""
import re

import pytest

from tests.conftest import ROOT


def _floor(text: str) -> str:
    match = re.search(r'requires-python\s*=\s*">=3\.(\d+)"', text)
    assert match, "requires-python must be of the form >=3.N"
    return match.group(1)


@pytest.mark.regression
def test_mypy_python_version_not_pinned_below_supported():
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    mypy_section = text.split("[tool.mypy]", 1)[1].split("\n[", 1)[0]
    pinned = re.search(r'^python_version\s*=\s*"3\.[0-9]"', mypy_section, re.M)
    assert pinned is None, "mypy python_version must not pin 3.0-3.9"


@pytest.mark.regression
def test_ruff_target_and_ci_matrix_match_the_python_floor():
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    floor = _floor(text)
    assert 'target-version = "py3%s"' % floor in text, "ruff target must match requires-python"
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert '"3.%s"' % floor in ci, "CI matrix must include the Python floor version"
