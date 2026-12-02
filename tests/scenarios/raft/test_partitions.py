"""Scenarios: partitions, check-quorum (D16), pre-vote (D26) and overwritten conflicting entries.

Plan Section 2 / Figure 2: the side of a partition without a majority must stop accepting work
(its leader steps down), the majority side elects a leader and keeps committing, and after the
heal everything converges with no committed entry lost (invariant 6: a minority commits nothing).
"""
import pytest

from bidraft.raft.node import RaftConfig, Role
from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario

SEEDS = range(10)
CFG = RaftConfig()


@pytest.mark.parametrize("seed", SEEDS)
def test_minority_leader_steps_down_majority_commits_and_heal_converges(seed: int):
    c = SimCluster(3, seed=seed)
    old = c.wait_for_leader()
    c.propose_via_leader()
    c.wait_converged()
    base_commit = c.node(old).commit_index
    c.isolate(old)
    # The isolated leader still believes it leads, for a moment.
    minority_idx = c.propose(old, "SET", {"key": "m", "value": 1}, "minority-0")
    assert minority_idx is not None
    cut = c.now
    # check-quorum: within one maximum election timeout it stops being leader and refuses bids
    assert c.run_until(lambda: c.node(old).role is not Role.LEADER,
                       CFG.election_timeout_max_ms + 2 * c.tick_ms)
    assert c.now - cut <= CFG.election_timeout_max_ms + 2 * c.tick_ms
    assert c.propose(old) is None
    assert c.node(old).commit_index == base_commit  # a minority committed nothing (invariant 6)
    # the majority side elects a new leader and commits
    assert c.run_until(lambda: c.leader() not in (None, old), 5000)
    new = c.leader()
    assert new is not None
    idx = c.propose_via_leader()
    assert idx is not None
    assert c.run_until(lambda: c.node(new).commit_index >= idx, 3000)
    assert c.node(old).commit_index == base_commit  # still cut off
    c.heal()
    c.wait_converged()
    assert c.leaders() == [new]  # the old leader rejoined as a follower, no flapping
    assert c.node(old).role is Role.FOLLOWER
    gone = [c.node(old).entry(i).req_id  # type: ignore[union-attr]
            for i in range(1, c.node(old).last_index + 1)]
    assert "minority-0" not in gone  # accepted by a doomed leader, never committed, overwritten
    assert c.state(old).digest() == c.state(new).digest()


@pytest.mark.parametrize("seed", SEEDS)
def test_conflicting_uncommitted_entries_of_old_leader_are_overwritten(seed: int):
    c = SimCluster(3, seed=seed)
    old = c.wait_for_leader()
    c.wait_converged()
    c.isolate(old)
    lost = [c.propose(old, "SET", {"key": "lost", "value": i}, f"lost-{i}") for i in range(3)]
    assert all(i is not None for i in lost)
    assert c.run_until(lambda: c.leader() not in (None, old), 5000)
    for i in range(3):
        c.propose_via_leader("SET", {"key": "kept", "value": i}, f"kept-{i}")
    c.run_for(500)
    c.heal()
    c.wait_converged()
    final = [c.node(old).entry(i).req_id  # type: ignore[union-attr]
             for i in range(1, c.node(old).last_index + 1)]
    assert not any(r.startswith("lost-") for r in final)  # never committed, so legitimately gone
    assert {"kept-0", "kept-1", "kept-2"} <= set(final)
    assert c.node(old).stats["entries_truncated"] >= 3
    assert "lost" not in c.state(old).data


@pytest.mark.parametrize("seed", SEEDS)
def test_prevote_stops_a_partitioned_node_from_disrupting_the_leader_after_healing(seed: int):
    c = SimCluster(3, seed=seed)
    leader = c.wait_for_leader()
    c.wait_converged()
    loner = next(n for n in c.voter_ids if n != leader)
    term = c.node(leader).term
    c.isolate(loner)
    c.run_for(20_000)  # dozens of election timeouts on the lonely node
    assert c.node(loner).term == term  # pre-vote never succeeded, so the term did not inflate
    assert c.node(loner).stats["prevotes_started"] >= 10
    assert c.leader() == leader and c.node(leader).term == term
    c.heal()
    c.run_for(5_000)
    assert c.leader() == leader and c.node(leader).term == term  # no disruption, no new election
    assert c.node(loner).role is Role.FOLLOWER and c.node(loner).leader_id == leader
    assert c.node(leader).stats["step_downs"] == 0


@pytest.mark.parametrize("seed", range(5))
def test_leader_that_cannot_hear_two_of_five_keeps_leading_and_committing(seed: int):
    c = SimCluster(5, seed=seed)
    leader = c.wait_for_leader()
    c.wait_converged()
    others = [n for n in c.voter_ids if n != leader]
    for o in others[:2]:
        c.block(o, leader)  # replies of two followers are lost: self + 2 still a majority of 5
    before = c.committed_index()
    for _ in range(10):
        c.propose_via_leader()
        c.run_for(100)
    c.run_for(3000)
    assert c.leader() == leader and c.node(leader).stats["step_downs"] == 0
    assert c.committed_index() >= before + 10
    c.heal()
    c.wait_converged()


@pytest.mark.parametrize("seed", SEEDS)
def test_two_partitions_in_a_row_converge(seed: int):
    c = SimCluster(5, seed=seed)
    c.wait_for_leader()
    for _ in range(3):
        members = list(c.voter_ids)
        c.partition(members[:2], members[2:])
        c.run_for(3000)
        c.propose_via_leader()
        c.heal()
        c.run_for(1500)
        c.partition(members[:3], members[3:])
        c.run_for(3000)
        c.propose_via_leader()
        c.heal()
        c.run_for(500)
    c.wait_converged()
    assert len(c.leaders()) == 1
