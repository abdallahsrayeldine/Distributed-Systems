"""ISSUE-428: ReadIndex counted an answer to a heartbeat sent before the read began.

Found by the S23 scenario `test_fresh_reads_never_return_stale_data`, which failed about one run in
four on the laptop: a leader cut off from every peer still confirmed a fresh read. Flow:
`Node.read_index` -> `RaftNode.heartbeat_now` -> wait for confirmation. Rounds were told apart by
the millisecond clock: a heartbeat sent at ms T, answered and processed within the same ms, had
`echo_ms == T`, and a read starting in that ms waited for answers "sent at or after T", so the old
answer counted. Rounds are now numbered with the leader's message sequence (`<node>-<seq>`, echoed
as `reply_to`): `heartbeat_now` returns the number of its first message and only answers to that
message or later ones confirm. Log and message times stay the real clock (a first fix that pushed
the stamp past the clock drifted ahead under a burst of reads and skewed the clock-bound offsets).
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
                                               rig.node.last_index, 0, 0, m["sent_ms"], now), now)


def test_an_answer_from_the_same_millisecond_before_the_read_does_not_confirm_it():
    rig = Rig()
    rig.elect(now=1000)
    rig.node.tick(2000)            # a regular heartbeat at ms 2000 ...
    answer_all(rig, 2000)          # ... answered within the same ms
    round_id = rig.node.heartbeat_now(2000)   # a fresh read starts, still at ms 2000
    assert round_id is not None
    assert not rig.node.leadership_confirmed(round_id)   # the old answers must not count
    answer_all(rig, 2000)
    assert rig.node.leadership_confirmed(round_id)


def test_a_burst_of_reads_keeps_message_times_on_the_clock():
    """3000 rounds in one millisecond: every message still carries the real time, and the
    leader keeps its followers (no clock-bound step-down)."""
    rig = Rig()
    rig.elect(now=1000)
    rig.take()
    rounds = [rig.node.heartbeat_now(1500) for _ in range(3000)]
    sent = rig.take(rpc.APPEND_ENTRIES)
    assert len(sent) == 6000 and {m["sent_ms"] for _, m in sent} == {1500}
    assert rounds == sorted(set(rounds))                  # strictly increasing ids
    for dst, m in sent[-2:]:
        rig.node.receive(dst, rpc.append_reply(dst, "x", m["req_id"], m["term"], True,
                                               rig.node.last_index, 0, 0, m["sent_ms"], 1500),
                         1501)
    assert rig.node.leadership_confirmed(rounds[-1])
    rig.node.tick(1600)
    assert rig.node.role.value == "LEADER" and rig.node.stats["clock_step_downs"] == 0


def test_a_follower_has_no_read_round():
    rig = Rig()
    assert rig.node.heartbeat_now(5) is None
