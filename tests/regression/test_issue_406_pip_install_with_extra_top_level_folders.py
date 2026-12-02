"""ISSUE-406: `pip install -e ".[dev]"` failed in CI once a second top-level folder existed.

setuptools' automatic discovery refuses a flat layout with several top-level folders
("Multiple top-level packages discovered": `bidraft` plus `results/`, later `deploy/`). Every CI
job starts with that install, so every job failed from the commit that added `results/` on, while
all tests passed locally, where the package was installed long before. pyproject.toml must name
the packages explicitly, so data and tool folders can come and go.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.regression

ROOT = Path(__file__).resolve().parents[2]


def test_pyproject_lists_the_packages_explicitly() -> None:
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert "[tool.setuptools.packages.find]" in text, "automatic discovery breaks pip install"
    section = text.split("[tool.setuptools.packages.find]", 1)[1].split("\n[", 1)[0]
    assert re.search(r'include\s*=\s*\[\s*"bidraft\*?"', section), section
