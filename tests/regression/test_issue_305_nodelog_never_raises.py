"""Regression for ISSUE-305: NodeLog.log must never raise.

`json.dumps(default=str)` does not cover non-string dict keys or circular references, and a
disk error raises OSError. A logging failure must not take the node down. Flow: any component
-> `NodeLog.log`.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from bidraft.obs.nodelog import NodeLog, read_events


@pytest.mark.regression
def test_unserialisable_fields_do_not_raise_and_the_event_is_kept(tmp_path: Path):
    circular: list[Any] = []
    circular.append(circular)
    with NodeLog(tmp_path / "n.jsonl", "n1") as log:
        log.log("tuple_key", d={(1, 2): 3})
        log.log("circular", d=circular)
        log.log("after", ok=1)
    events = [e["event"] for e in read_events(tmp_path / "n.jsonl")]
    assert events == ["tuple_key", "circular", "after"]


@pytest.mark.regression
def test_disk_error_does_not_raise(tmp_path: Path):
    class Broken:
        def write(self, _s: str) -> int:
            raise OSError("disk full")

        def flush(self) -> None:
            raise OSError("disk full")

        def close(self) -> None:
            pass

    log = NodeLog(tmp_path / "n.jsonl", "n1")
    log._fh = Broken()  # type: ignore[assignment]
    log.log("x")  # must not raise
    log.close()
