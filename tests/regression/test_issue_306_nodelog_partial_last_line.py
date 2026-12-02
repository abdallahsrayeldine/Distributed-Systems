"""Regression for ISSUE-306: reopening a log whose last line was cut must not corrupt the next.

After kill -9 mid-write the file ends without a newline. NodeLog opened in append mode wrote
`node_start` right behind the fragment, so both formed one invalid JSON line and the restart
event was lost (the checker and demo rely on restart events). Flow: node restart -> NodeLog.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from bidraft.obs.nodelog import NodeLog, read_events


@pytest.mark.regression
def test_first_line_after_a_torn_write_is_readable(tmp_path: Path):
    path = tmp_path / "n.jsonl"
    path.write_bytes(b'{"ts":1,"node":"n1","event":"a"}\n{"ts":2,"node":"n1","eve')
    with NodeLog(path, "n1") as log:
        log.log("node_start")
    assert [e["event"] for e in read_events(path)] == ["a", "node_start"]


@pytest.mark.regression
def test_clean_file_gets_no_extra_blank_line(tmp_path: Path):
    path = tmp_path / "n.jsonl"
    path.write_bytes(b'{"ts":1,"node":"n1","event":"a"}\n')
    with NodeLog(path, "n1") as log:
        log.log("b")
    assert path.read_bytes().count(b"\n") == 2
