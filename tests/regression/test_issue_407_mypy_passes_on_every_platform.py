"""ISSUE-407: mypy passed on the Windows laptop but failed on the Linux CI runner.

`subprocess.CREATE_NEW_PROCESS_GROUP` exists only on Windows; mypy checks against the platform it
runs on, and the code guarded it with a variable (`IS_WINDOWS`) that mypy does not understand. Lint
and types failed in 8 consecutive CI runs while every local mypy run was green. The type check is
now run for both platforms here, so it cannot depend on the machine it runs on.
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.regression

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("platform", ["linux", "win32"])
def test_mypy_is_clean_for_every_platform(platform: str) -> None:
    pytest.importorskip("mypy")
    proc = subprocess.run([sys.executable, "-m", "mypy", "--platform", platform],
                          cwd=ROOT, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stdout[-1500:]
