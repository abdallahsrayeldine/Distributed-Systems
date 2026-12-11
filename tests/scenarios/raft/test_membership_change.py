"""Scenarios: single-server membership changes on the simulator (D35, S28, Raft thesis 4.1).

Covers promoting a learner and removing a voter while the cluster runs, an election that needs a
just-added voter which has not stored its CONFIG yet, the published counterexample to
single-server changes (Ongaro, raft-dev, 2015) with and without the rule that a leader changes the
membership only after the NOOP of its term is committed, and a fuzz run with random changes.
"""
from __future__ import annotations

import random
from typing import Any

import pytest

from bidraft.raft.node import Role
from bidraft.simulation import SimCluster
from bidraft.simulation.invariants import InvariantViolation

pytestmark = pytest.mark.scenario


def has_config(c: SimCluster, nid: str, voters: list[str]) -> bool:
    """True if ``nid`` is alive and uses exactly ``voters``."""
    return c.nodes[nid].alive and sorted(c.node(nid).voters) == sorted(voters)


def change(c: SimCluster, voters: list[str]) -> int:
    """Run a change through the leader and wait until it is committed everywhere it is known."""
    c.wait_converged()
    code, index = c.propose_config(voters)
    assert code == "OK" and index is not None, code
    assert c.run_until(lambda: c.committed_index() >= index, 5000), c.summary()
    return index


@pytest.mark.parametrize("seed", range(4))
def test_promote_a_learner_then_survive_the_loss_of_an_old_voter(seed: int) -> None:
    c = SimCluster(3, seed=seed, learners=1)
    leader = c.wait_for_leader()
    change(c, c.voter_ids + ["l1"])
    c.wait_converged()
    assert c.node("l1").role is Role.FOLLOWER and c.node(leader).quorum == 3
    victim = next(v for v in c.voter_ids if v != leader)
    c.crash(victim)                                     # 3 of 4 voters left: still a majority
    index = c.propose_via_leader()
    assert index is not None
    assert c.run_until(lambda: c.committed_index() >= index, 3000), c.summary()
    c.crash(c.leader() or leader)                       # now 2 of 4: no majority, no commits
    c.run_for(3000)
    assert c.leader() is None
    c.restart(victim)
    new = c.wait_for_leader(10_000)
    assert new != leader
    c.check_all()


@pytest.mark.parametrize("seed", range(4))
def test_a_removed_voter_becomes_a_learner_and_never_disturbs_the_cluster(seed: int) -> None:
    c = SimCluster(3, seed=seed)
    leader = c.wait_for_leader()
    gone = next(v for v in c.voter_ids if v != leader)
    change(c, [v for v in c.voter_ids if v != gone])
    assert c.run_until(lambda: c.node(gone).role is Role.LEARNER, 3000)
    started = c.node(gone).stats["prevotes_started"]
    term = c.node(leader).term
    c.isolate(gone)                                      # silence would make a voter campaign
    c.run_for(5000)
    assert c.node(gone).stats["prevotes_started"] == started
    c.heal()
    assert c.leader() == leader and c.node(leader).term == term
    assert c.node(leader).quorum == 2


def test_an_election_can_need_a_new_voter_that_has_not_stored_its_config() -> None:
    """The CONFIG adding l1 commits on the three old voters but never reaches l1; then the
    leader dies. A new leader needs 3 of 4 votes, so l1 (still a learner in its own eyes) must
    vote (thesis 4.1: RPCs are handled without consulting one's own configuration)."""
    c = SimCluster(3, seed=11, learners=1)
    leader = c.wait_for_leader()
    c.wait_converged()

    def drop_config_to_l1(src: str, dst: str, msg: dict[str, Any]) -> bool:
        return dst == "l1" and msg["type"] == "APPEND_ENTRIES"

    c.message_filter = drop_config_to_l1
    code, index = c.propose_config(c.voter_ids + ["l1"])
    assert code == "OK" and index is not None
    assert c.run_until(lambda: c.committed_index() >= index, 3000), c.summary()
    assert c.node("l1").is_learner                       # it never received the change
    c.crash(leader)
    new = c.wait_for_leader(10_000)
    assert new != leader and c.node(new).quorum == 3
    c.message_filter = None
    assert c.run_until(lambda: has_config(c, "l1", c.voter_ids + ["l1"]), 5000)


def counterexample(guard: bool, seed: int = 3) -> SimCluster:
    """Ongaro's 2015 counterexample. Four voters S1..S4 and S5 (``l1``). S1 adds S5; only S5
    stores it. S1 dies; S2 wins the next term with S3 and S4, and removes S1; the removal reaches
    only S3 (S4 gets no entries of the new term). S1 comes back and, counting S5 and S4, can win
    with a log that lacks S2's committed entries. With ``guard`` S2 must first commit the NOOP of
    its term on a majority of the old set, which needs S4, so the removal is refused."""
    c = SimCluster(4, seed=seed, learners=1)
    s1 = c.wait_for_leader()
    c.wait_converged()
    for sn in c.nodes.values():
        assert sn.node is not None
        sn.node.require_term_commit_for_config = guard
    s2, s3, s4 = [v for v in c.voter_ids if v != s1]
    for o in (s2, s3, s4):
        c.block(s1, o)                                   # the addition reaches only S5
    code, _ = c.propose_config(c.voter_ids + ["l1"])
    assert code == "OK"
    assert c.run_until(lambda: "l1" in c.node("l1").voters, 2000)
    c.crash(s1)

    def adversary(src: str, dst: str, msg: dict[str, Any]) -> bool:
        if dst == s4 and msg["type"] == "APPEND_ENTRIES" and src in (s2, s3):
            return True                                  # S4 never gets the new term's entries
        if src == s4 and msg["type"] == "REQUEST_VOTE":
            return True                                  # S4 itself does not win
        if dst == "l1" and src in (s2, s3):
            return True                                  # S5 is not in S2's configuration
        return False

    c.message_filter = adversary
    c.heal()
    for a, b in ((s2, s1), (s3, s1)):
        c.block(a, b)
        c.block(b, a)
    assert c.run_until(lambda: c.leader() in (s2, s3), 10_000), c.summary()
    winner = c.leader()
    assert winner is not None
    c.run_for(200)
    code, _ = c.node(winner).propose_config([s2, s3, s4], c.now)
    if guard:
        assert code == "TERM_NOT_READY"
    else:
        assert code == "OK"
        c.run_for(500)
    c.restart(s1)
    c.nodes[s1].node.require_term_commit_for_config = guard  # type: ignore[union-attr]
    c.run_for(8000)                                     # S1 campaigns with S4 and S5
    return c


def test_without_the_noop_rule_the_counterexample_loses_a_committed_entry() -> None:
    with pytest.raises(InvariantViolation):
        counterexample(guard=False)


def test_with_the_noop_rule_the_counterexample_stays_safe() -> None:
    c = counterexample(guard=True)
    c.message_filter = None
    c.heal()
    c.wait_for_leader(20_000)
    c.propose_via_leader()
    c.wait_converged(30_000)
    c.check_all()


@pytest.mark.parametrize("seed", range(20))
def test_fuzz_with_random_membership_changes(seed: int) -> None:
    """Crashes, partitions, loss and random single-server changes; the simulator checks the
    safety invariants all the time, and the cluster converges after healing."""
    chaos = random.Random(seed * 104729 + 7)
    c = SimCluster(3, seed=seed, learners=2, latency=(1, 30), drop=chaos.choice([0.0, 0.05]))
    ids = c.voter_ids + c.learner_ids
    end = c.now + 20_000
    while c.now < end:
        action = chaos.random()
        lead = c.leader()
        if action < 0.35:
            c.propose_via_leader()
        elif action < 0.55 and lead is not None:
            voters = list(c.node(lead).voters)
            others = [i for i in ids if i not in voters]
            if others and (len(voters) < 4 or chaos.random() < 0.5):
                c.propose_config(voters + [chaos.choice(others)])
            elif len(voters) > 2:
                removable = [v for v in voters if v != lead]
                c.propose_config([v for v in voters if v != chaos.choice(removable)])
        elif action < 0.65:
            victim = chaos.choice(ids)
            if c.nodes[victim].alive:
                c.crash(victim)
        elif action < 0.8:
            down = [i for i in ids if not c.nodes[i].alive]
            if down:
                c.restart(chaos.choice(down))
        elif action < 0.88:
            members = ids[:]
            chaos.shuffle(members)
            c.partition(members[:2], members[2:])
        else:
            c.heal()
        c.run_for(chaos.randint(10, 400))
    c.heal()
    c.drop = 0.0
    for nid in ids:
        if not c.nodes[nid].alive:
            c.restart(nid)
    c.wait_for_leader(30_000)
    c.propose_via_leader()
    c.wait_converged(30_000)
    voters = c.node(c.leader() or "").voters
    assert all(sorted(c.node(i).voters) == sorted(voters) for i in ids)
