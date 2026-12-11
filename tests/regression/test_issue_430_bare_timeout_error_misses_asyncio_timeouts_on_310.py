"""ISSUE-430: a test caught the builtin `TimeoutError`, which misses asyncio timeouts on 3.10.

On Python 3.11+ `asyncio.TimeoutError` is the builtin `TimeoutError`; on 3.10 (the svm machines
and one CI job, D20) it is a separate class, so `pytest.raises(TimeoutError)` around
`PeerClient.request` failed there while it passed locally on 3.12. Code and tests must name
`asyncio.TimeoutError` when they catch a timeout.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.regression

ROOT = Path(__file__).resolve().parents[2]
BARE = re.compile(r"(pytest\.raises\(|except\b[^:]*?)(?<![\w.])TimeoutError\b")


def test_timeouts_are_caught_as_asyncio_timeout_error() -> None:
    bad = []
    for folder in ("bidraft", "tests", "tools"):
        for path in sorted((ROOT / folder).rglob("*.py")):
            if path.name == Path(__file__).name:
                continue
            for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if BARE.search(line):
                    bad.append("%s:%d: %s" % (path.relative_to(ROOT), n, line.strip()))
    assert not bad, "catch asyncio.TimeoutError (3.10, D20):\n" + "\n".join(bad)
