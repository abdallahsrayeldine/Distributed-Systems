"""Regression for ISSUE-002: mypy refuses a Python 3.8 target, so the config must not pin one.

3.8 compatibility is enforced elsewhere (ruff target-version py38, the 3.8 job in CI).
"""
import re

import pytest

from tests.conftest import ROOT


@pytest.mark.regression
def test_mypy_python_version_not_pinned_below_supported():
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    mypy_section = text.split("[tool.mypy]", 1)[1].split("\n[", 1)[0]
    pinned = re.search(r'^python_version\s*=\s*"3\.[0-9]"', mypy_section, re.M)
    assert pinned is None, "mypy python_version must not pin 3.0-3.9"
    assert 'target-version = "py38"' in text, "ruff must keep guarding 3.8 syntax"
