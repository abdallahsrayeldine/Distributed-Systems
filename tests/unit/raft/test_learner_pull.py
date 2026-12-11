"""Edges pull (D35, S26) in the Raft core: with `push_to_learners=False` the leader sends nothing
to learners; voters hand out committed entries only; a learner installs them in order, applies
up to the voter's commit index (also entries it already held, after a restart) and drops a tail
left over from push replication."""
from __future__ import annotations

import pytest

from bidraft.entries import LogEntry
from bidraft.raft import rpc
from bidraft.raft.node import RaftConfig
from bidraft.raft.storage import MemoryStorage
from tests.unit.raft.harness import Rig, entry

pytestmark = pytest.mark.unit

PULL = RaftConfig(push_to_learners=False)


def test_the_leader_sends_nothing_to_learners_when_they_pull():
    rig = Rig(config=PULL, learners=("e1",))
    rig.elect(now=0)
    rig.node.propose("SET", {"key": "a", "value": 1}, "r1", 10)
    rig.node.heartbeat_now(20)
    rig.node.tick(500)
    dests = {d for d, m in rig.take() if m["type"] == rpc.APPEND_ENTRIES}
    assert dests == {"n2", "n3"}
    assert "e1" in rig.node.status()["learners"]     # still known (status, autoscaler)


def test_push_stays_the_default_of_the_raft_core():
    rig = Rig(learners=("e1",))
    rig.elect(now=0)
    assert "e1" in {d for d, m in rig.take() if m["type"] == rpc.APPEND_ENTRIES}


def committed_voter() -> Rig:
    """A leader with entries 1..4 of which 1..3 are committed."""
    rig = Rig()
    rig.elect(now=0)                                 # NOOP at 1
    for i in range(3):
        rig.node.propose("SET", {"key": "a", "value": i}, "r%d" % i, 1)
    rig.take()
    rig.node.receive("n2", rpc.append_reply("n2", "x", None, 1, True, 3, 0, 0, 0), 2)
    assert rig.node.commit_index == 3 and rig.node.last_index == 4
    return rig


def test_voters_hand_out_committed_entries_only():
    rig = committed_voter()
    assert [e.index for e in rig.node.committed_entries(1, 10)] == [1, 2, 3]
    assert [e.index for e in rig.node.committed_entries(2, 1)] == [2]
    assert rig.node.committed_entries(4, 10) == [] and rig.node.committed_entries(0, 10) == []
    assert rig.node.term_at(0) == 0 and rig.node.term_at(3) == 1 and rig.node.term_at(9) is None


def pulled(n: int) -> list[LogEntry]:
    return [entry(i, 1) for i in range(1, n + 1)]


def test_a_learner_installs_in_order_and_applies_up_to_the_voters_commit():
    rig = Rig("e1", learner=True)
    assert rig.node.install_committed(pulled(3), commit=3, term=1, leader="n1", now_ms=5) == 3
    assert rig.node.commit_index == 3 and [e.index for e in rig.applied] == [1, 2, 3]
    assert rig.node.leader_id == "n1" and rig.node.term == 1
    assert rig.node.install_committed([entry(5, 1)], 5, 1, "n1", 6) == 0   # a gap: ignored
    assert rig.node.install_committed(pulled(3), 3, 1, "n1", 7) == 0       # nothing new
    assert rig.node.install_committed([entry(4, 2)], 4, 2, "n2", 8) == 1
    assert rig.node.term == 2 and rig.node.leader_id == "n2" and rig.node.commit_index == 4
    assert rig.node.stats["entries_installed"] == 4


def test_after_a_restart_stored_entries_are_applied_with_the_voters_commit():
    storage = MemoryStorage()
    first = Rig("e1", learner=True, storage=storage)
    first.node.install_committed(pulled(3), 3, 1, "n1", 1)
    again = Rig("e1", learner=True, storage=storage)
    assert again.node.last_index == 3 and again.node.commit_index == 0
    assert again.node.install_committed([], commit=7, term=1, leader="n1", now_ms=2) == 0
    assert again.node.commit_index == 3 and len(again.applied) == 3


def test_a_conflicting_last_entry_is_dropped_one_at_a_time():
    storage = MemoryStorage()
    storage.append(pulled(2) + [entry(3, 5), entry(4, 5)])   # 3 and 4 never committed
    rig = Rig("e1", learner=True, storage=storage)           # after a restart: commit 0
    assert rig.node.drop_conflicting_last() and rig.node.last_index == 3
    assert rig.node.drop_conflicting_last() and rig.node.last_index == 2
    assert storage.load()[2][-1].index == 2 and rig.node.stats["entries_truncated"] == 2
    rig.node.install_committed([], commit=2, term=1, leader="n1", now_ms=1)
    assert not rig.node.drop_conflicting_last()               # 2 is committed: never dropped


def test_only_learners_install():
    """A voter ignores installs (a FETCH answer can arrive just after a promotion, S28)."""
    rig = Rig()
    assert rig.node.install_committed([entry(1, 1)], 1, 1, None, 0) == 0
    assert rig.node.last_index == 0
