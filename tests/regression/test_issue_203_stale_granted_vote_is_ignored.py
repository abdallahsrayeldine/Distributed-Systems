"""Regression for ISSUE-203: a delayed granted VOTE from an older term must not count.

Mutation testing showed that deleting `term < self.term` from the guard in `RaftNode._on_vote`
left every test green, although a stale grant could then be counted toward a later term's
election (Raft 5.2: votes are per term). Flow: candidate -> receive(VOTE) -> _on_vote.
"""
from __future__ import annotations

import pytest

from bidraft.raft import rpc
from bidraft.raft.node import Role
from tests.unit.raft.harness import Rig


@pytest.mark.regression
def test_granted_vote_for_an_older_term_does_not_elect_candidate():
    rig = Rig()
    rig.node.campaign(1000)
    for dst, m in rig.take(rpc.REQUEST_VOTE):  # pre-vote round: grant from n2 only is enough
        if dst == "n2":
            rig.node.receive(dst, rpc.vote(dst, "x", m["req_id"], m["term"], True, True), 1001)
    assert rig.node.role is Role.CANDIDATE and rig.node.term == 1
    rig.take()
    # Now a second election at term 2: time out as candidate, pre-vote again, new term.
    rig.node.campaign(3000)
    for dst, m in rig.take(rpc.REQUEST_VOTE):
        if dst == "n2":
            rig.node.receive(dst, rpc.vote(dst, "x", m["req_id"], m["term"], True, True), 3001)
    assert rig.node.role is Role.CANDIDATE and rig.node.term == 2
    # A delayed grant for term 1 arrives (duplicated/slow network): must not make us leader.
    rig.node.receive("n3", rpc.vote("n3", "x", "old", 1, True, False), 3002)
    assert rig.node.role is Role.CANDIDATE
    # A grant for the current term still works (the guard is not over-eager).
    rig.node.receive("n3", rpc.vote("n3", "x", "new", 2, True, False), 3003)
    assert rig.node.role is Role.LEADER
