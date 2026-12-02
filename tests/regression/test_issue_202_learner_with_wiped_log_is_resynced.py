"""Regression for ISSUE-202: a learner redeployed with an empty data directory must catch up.

The leader floored `next_index` at `match_index + 1` on every rejection, and `match_index` only
ever rose, so a learner that came back with a lost log was probed with `prev = old match` forever
and rejected forever. Learners are not counted for quorum, so lowering the leader's record of a
learner's progress is safe (commit never moves back). Flow: SimCluster crash -> new storage ->
restart -> leader _on_append_reply (rejection branch) -> re-send from the follower's hint.
"""
from __future__ import annotations

import pytest

from bidraft.raft.storage import MemoryStorage
from bidraft.simulation.cluster import SimCluster


@pytest.mark.regression
def test_learner_with_wiped_storage_catches_up_again():
    c = SimCluster(3, seed=5, learners=1)
    c.wait_for_leader()
    for _ in range(21):
        c.propose_via_leader()
        c.run_for(20)
    c.wait_converged()
    assert c.node("l1").last_index >= 21
    c.crash("l1")
    c.run_for(2000)  # let in-flight messages drain
    c.nodes["l1"].storage = MemoryStorage()  # fresh disk
    c.restart("l1")
    leader = c.wait_for_leader()
    target = c.node(leader).last_index
    assert c.run_until(lambda: c.node("l1").last_index == target, max_ms=10_000), c.summary()
    assert c.node("l1").commit_index > 0
