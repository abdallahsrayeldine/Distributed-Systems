"""Regression for ISSUE-402: every entry is sent to a follower once, not once per later entry.

Found by the load sweep on the svm machines: throughput fell when going from one to two
concurrent writers and latency grew linearly with concurrency. `_send_append` always started at
`next_index = match_index + 1`, so while replies were pending each new proposal resent every
unacknowledged entry and each reply triggered yet another resend: about five AppendEntries per
proposal locally and a quadratic number of entry copies under concurrency. The leader now moves
`next_index` forward when it sends (pipelining); a lost message is repaired by the normal
rejection and `conflict_index` path. Flow: gateway -> `propose` -> `_send_append` -> reply.
"""
from __future__ import annotations

import pytest

from bidraft.raft import rpc
from tests.unit.raft.harness import Rig

pytestmark = pytest.mark.regression


def entry_copies_sent_to(rig: Rig, peer: str) -> list[int]:
    """Indexes of every entry carried by APPEND_ENTRIES to `peer`, in sending order."""
    return [e["index"] for dst, m in rig.take(rpc.APPEND_ENTRIES) if dst == peer
            for e in m["entries"]]


def test_pending_entries_are_not_resent_with_every_new_proposal() -> None:
    rig = Rig()
    rig.elect()
    rig.take()                                        # the NOOP and its first sends
    for i in range(5):
        rig.node.propose("SET", {"key": "k", "value": i}, "r%d" % i, 10 + i)
    assert entry_copies_sent_to(rig, "n2") == [2, 3, 4, 5, 6]     # once each, no duplicates


def test_a_reply_does_not_trigger_a_resend_of_entries_already_in_flight() -> None:
    rig = Rig()
    rig.elect()
    first = rig.take(rpc.APPEND_ENTRIES)              # NOOP (index 1) to both peers
    for i in range(3):
        rig.node.propose("SET", {"key": "k", "value": i}, "r%d" % i, 10 + i)
    rig.take()
    ack = next(m for d, m in first if d == "n2")
    rig.node.receive("n2", rpc.append_reply("n2", "x", ack["req_id"], rig.node.term, True,
                                            1, 0, 0.0, 0), 20)
    # (a commit-index update may follow, but no entry is carried again: 2..4 are in flight)
    assert [e for _d, m in rig.take(rpc.APPEND_ENTRIES) for e in m["entries"]] == []


def test_a_rejection_still_rewinds_so_lost_messages_are_repaired() -> None:
    rig = Rig()
    rig.elect()
    rig.take()
    rig.node.propose("SET", {"key": "k", "value": 1}, "r1", 10)
    sent = rig.take(rpc.APPEND_ENTRIES)
    m = next(m for d, m in sent if d == "n2")
    # n2 never saw index 1 (the NOOP was lost): it rejects and says its log ends at 0
    rig.node.receive("n2", rpc.append_reply("n2", "x", m["req_id"], rig.node.term, False,
                                            0, 1, 0.0, 0), 20)
    resent = [e["index"] for d, mm in rig.take(rpc.APPEND_ENTRIES) if d == "n2"
              for e in mm["entries"]]
    assert resent[:2] == [1, 2]                       # the whole gap is sent again
