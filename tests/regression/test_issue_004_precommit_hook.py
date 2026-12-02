"""Regression for ISSUE-004: the pre-push hook must work on a machine without `make`.

Git for Windows ships no make, and the system Python has no pytest (it lives in .venv).
The hook therefore must use the repo's virtualenv interpreter and call pytest directly.
"""
import pytest

from tools.install_hooks import HOOK


@pytest.mark.regression
def test_hook_does_not_depend_on_make():
    assert "make " not in HOOK


@pytest.mark.regression
def test_hook_prefers_the_repo_virtualenv():
    assert ".venv/Scripts/python.exe" in HOOK and ".venv/bin/python" in HOOK
    assert "-m pytest" in HOOK
