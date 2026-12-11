"""ISSUE-428: ReadIndex counted an answer to a heartbeat sent before the read began.

Found by the S23 scenario `test_fresh_reads_never_return_stale_data`, which failed about one run in
four on the laptop: a leader cut off from every peer still confirmed a fresh read. Flow:
`Node.read_index` -> `RaftNode.heartbeat_now(start)` -> `leadership_confirmed_since(start)`.
Log time has millisecond resolution: a heartbeat sent at ms T, answered and processed within the
same ms, has `echo_ms == T`; a read starting in that ms used `since = T`, so the old answer counted
as "sent at or after the read began" although it was sent before. The ReadIndex round must be told
apart from every earlier message, so `heartbeat_now` now stamps its round strictly after the last
message sent and returns that stamp, which the read then waits for.
"""
from __future__ import annotations

import pytest

from bidraft.raft import rpc
from tests.unit.raft.harness import Rig

pytestmark = pytest.mark.regression


def answer_all(rig: Rig, now: int) -> None:
    """Every peer answers every APPEND_ENTRIES the leader sent so far."""
    for dst, m in rig.take(rpc.APPEND_ENTRIES):
        rig.node.receive(dst, rpc.append_reply(dst, "x", m["req_id"], m["term"], True,
                                               rig.node.last_index, 0, 0, m["sent_ms"]), now)


def test_an_answer_from_the_same_millisecond_before_the_read_does_not_confirm_it():
    rig = Rig()
    rig.elect(now=1000)
    rig.node.tick(2000)            # a regular heartbeat at ms 2000 ...
    answer_all(rig, 2000)          # ... answered within the same ms
    stamp = rig.node.heartbeat_now(2000)   # a fresh read starts, still at ms 2000
    since = 2000 if stamp is None else stamp   # before the fix: the read's start time
    assert not rig.node.leadership_confirmed_since(since)   # the old answers must not count
    answer_all(rig, 2001)
    assert rig.node.leadership_confirmed_since(since)


def test_a_follower_has_no_read_round():
    rig = Rig()
    assert rig.node.heartbeat_now(5) is None
