"""Unit tests of NodeLog and read_events: line format, flushing, context, robustness.

Module role: guards the log format the checker, dashboard and report depend on.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from bidraft.obs import NodeLog, read_events

pytestmark = pytest.mark.unit


class Clock:
    """Deterministic millisecond clock that advances by 5 per call."""

    def __init__(self) -> None:
        """Start at 1_000."""
        self.t = 1000

    def __call__(self) -> int:
        """Return the current time and advance."""
        self.t += 5
        return self.t


def test_line_format_and_field_order(tmp_path: Path):
    ctx = {"term": 3, "role": "LEADER"}
    log = NodeLog(tmp_path / "n1.log", "n1", context=lambda: dict(ctx), clock=Clock())
    log.log("commit", index=7, count=2)
    log.close()
    raw = (tmp_path / "n1.log").read_text(encoding="utf-8").splitlines()
    assert len(raw) == 1
    rec = json.loads(raw[0])
    assert rec == {"ts": 1005, "node": "n1", "term": 3, "role": "LEADER", "event": "commit",
                   "index": 7, "count": 2}
    assert list(rec) == ["ts", "node", "term", "role", "event", "index", "count"]
    assert isinstance(rec["ts"], int)


def test_context_is_read_on_every_call(tmp_path: Path):
    state = {"term": 1, "role": "FOLLOWER"}
    log = NodeLog(tmp_path / "x.log", "n1", context=lambda: state, clock=Clock())
    log.log("a")
    state.update(term=2, role="CANDIDATE")
    log.log("b")
    log.close()
    events = list(read_events(tmp_path / "x.log"))
    assert [(e["term"], e["role"]) for e in events] == [(1, "FOLLOWER"), (2, "CANDIDATE")]


def test_no_context_or_failing_context_logs_nulls(tmp_path: Path):
    def broken() -> dict[str, Any]:
        raise RuntimeError("node not ready")

    a = NodeLog(tmp_path / "a.log", "a", clock=Clock())
    b = NodeLog(tmp_path / "b.log", "b", context=broken, clock=Clock())
    for log in (a, b):
        log.log("boot")
        log.close()
    for name in ("a", "b"):
        (rec,) = read_events(tmp_path / f"{name}.log")
        assert rec["term"] is None and rec["role"] is None and rec["event"] == "boot"


def test_explicit_term_and_role_override_context(tmp_path: Path):
    log = NodeLog(tmp_path / "x.log", "n1", context=lambda: {"term": 1, "role": "FOLLOWER"})
    log.log("vote", term=9, role="CANDIDATE")
    log.close()
    (rec,) = read_events(tmp_path / "x.log")
    assert (rec["term"], rec["role"]) == (9, "CANDIDATE")


def test_reserved_field_names_cannot_corrupt_the_envelope(tmp_path: Path):
    log = NodeLog(tmp_path / "x.log", "n1", clock=Clock())
    log.log("evt", ts=1, node="evil", event="other")
    log.close()
    (rec,) = read_events(tmp_path / "x.log")
    assert rec["node"] == "n1" and rec["event"] == "evt" and rec["ts"] == 1005
    assert (rec["x_ts"], rec["x_node"], rec["x_event"]) == (1, "evil", "other")


def test_each_line_is_flushed_immediately(tmp_path: Path):
    path = tmp_path / "x.log"
    log = NodeLog(path, "n1")
    log.log("one")
    # Read through a second handle while the log is still open: nothing buffered.
    assert len(list(read_events(path))) == 1
    log.log("two")
    assert [e["event"] for e in read_events(path)] == ["one", "two"]
    log.close()


def test_round_trip_many_events_and_filter(tmp_path: Path):
    path = tmp_path / "x.log"
    with NodeLog(path, "n2", clock=Clock()) as log:
        for i in range(50):
            log.log("tick" if i % 2 else "tock", index=i, payload={"k": [i, None, "é中"]})
    events = list(read_events(path))
    assert [e["index"] for e in events] == list(range(50))
    assert events[3]["payload"] == {"k": [3, None, "é中"]}
    assert len(list(read_events(path, event="tick"))) == 25
    assert all(e["node"] == "n2" for e in events)


def test_appends_to_existing_file_and_creates_parent_dirs(tmp_path: Path):
    path = tmp_path / "deep" / "er" / "x.log"
    for name in ("first", "second"):
        log = NodeLog(path, "n1")  # a restarted node keeps the history
        log.log(name)
        log.close()
    assert [e["event"] for e in read_events(path)] == ["first", "second"]


def test_unserialisable_values_do_not_raise(tmp_path: Path):
    log = NodeLog(tmp_path / "x.log", "n1")
    log.log("odd", obj=object(), s={1, 2})
    log.close()
    (rec,) = read_events(tmp_path / "x.log")
    assert "object" in rec["obj"]


def test_log_after_close_is_ignored_and_close_is_idempotent(tmp_path: Path):
    log = NodeLog(tmp_path / "x.log", "n1")
    log.log("a")
    log.close()
    log.close()
    log.log("ignored")
    assert [e["event"] for e in read_events(tmp_path / "x.log")] == ["a"]


def test_read_events_skips_blank_partial_and_non_object_lines(tmp_path: Path):
    path = tmp_path / "x.log"
    path.write_text(
        '{"event":"ok1"}\n\n   \n[1,2]\n"str"\n{"event":"ok2"}\n{"event":"cut","ts":',
        encoding="utf-8",
    )
    assert [e["event"] for e in read_events(path)] == ["ok1", "ok2"]


def test_read_events_missing_file_raises(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        list(read_events(tmp_path / "nope.log"))


def test_log_method_is_usable_as_injected_logger(tmp_path: Path):
    """Transport and FaultLayer call logger(event, **fields); NodeLog.log must fit."""
    from bidraft.faults import FaultLayer

    log = NodeLog(tmp_path / "x.log", "n1", context=lambda: {"term": 4, "role": "LEADER"})
    layer = FaultLayer("n1", logger=log.log)
    layer.apply_rule("partition", ["n2"])
    layer.on_send("n2", {"type": "VOTE"})
    log.close()
    events = list(read_events(tmp_path / "x.log"))
    assert [e["event"] for e in events] == ["fault_rule", "fault_drop"]
    assert events[1]["peer"] == "n2" and events[1]["term"] == 4
