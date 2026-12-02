"""Shared test helpers: repository paths and git access.

Used by the hygiene and regression tests. Keep this file small; component-specific
fixtures live next to the tests that use them.
"""
import subprocess
from pathlib import Path
from typing import List

import pytest

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def root() -> Path:
    """Repository root directory."""
    return ROOT


def git_output(*args: str) -> str:
    """Run a git command in the repo and return stdout ('' if git or history is unavailable)."""
    try:
        result = subprocess.run(
            ["git", *args], cwd=str(ROOT), capture_output=True, text=True, check=False
        )
    except FileNotFoundError:
        return ""
    return result.stdout if result.returncode == 0 else ""


def tracked_and_new_files() -> List[Path]:
    """Files git knows about plus untracked, non-ignored ones (so tests work before a commit)."""
    out = git_output("ls-files", "--cached", "--others", "--exclude-standard")
    return [ROOT / line for line in out.splitlines() if (ROOT / line).is_file()]
