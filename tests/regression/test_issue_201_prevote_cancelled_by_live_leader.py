"""Regression for ISSUE-201: an accepted AppendEntries must cancel a pending pre-vote round.

A follower whose election timer fired sent pre-vote probes (D26). If a valid APPEND_ENTRIES of a
live leader arrived before the grants did, `_prevoting` stayed True, so a late grant from a peer
that was out of lease still reached a majority and `_start_election` bumped the term. The next
reply to the live leader then carried the higher term and the leader stepped down: exactly the
disruption pre-vote exists to prevent. Flow: RaftNode.tick -> receive(AE) -> receive(prevote VOTE).
"""
from __future__ import annotations

import pytest

from bidraft.raft import rpc
from bidraft.raft.node import Role
from tests.unit.raft.harness import Rig, append_msg


@pytest.mark.regression
def test_late_prevote_grant_after_live_leader_contact_does_not_start_election():
    rig = Rig()
    rig.node.tick(2000)  # election timer fires: pre-vote probes go out at term 1
    probes = rig.take(rpc.REQUEST_VOTE)
    assert probes and all(m["prevote"] for _, m in probes)
    rig.node.receive("n2", append_msg(0, 0, 0, [], leader="n2"), 2001)  # live leader, term 0
    assert rig.node.leader_id == "n2"
    rig.node.receive("n3", rpc.vote("n3", "x", probes[0][1]["req_id"], 1, True, True), 2002)
    assert rig.node.role is Role.FOLLOWER
    assert rig.node.term == 0
    assert rig.node.stats["elections_started"] == 0
