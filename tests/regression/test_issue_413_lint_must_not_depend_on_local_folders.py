"""ISSUE-413: ruff's import sorting depended on which folders existed on the machine.

`tools/demo.py` imported `from deploy import collect_data`. Locally the generated `deploy/`
folder exists, so ruff counted `deploy` as first-party code; on the CI runner it does not exist,
so `deploy` was third-party and the import block was "un-sorted": lint failed in CI only. Imports
inside the repo must name the package path (`tools.deploy`, `bidraft.deploy`).
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.regression

ROOT = Path(__file__).resolve().parents[2]


def test_tools_import_repo_modules_by_package_path() -> None:
    bad = []
    for path in sorted((ROOT / "tools").glob("*.py")):
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if re.match(r"\s*(from|import)\s+(deploy|measure|demo)\b", line):
                bad.append("%s:%d: %s" % (path.name, n, line.strip()))
    assert not bad, "import by package path (tools.x), not by bare name:\n" + "\n".join(bad)
