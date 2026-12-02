"""Scenarios: 4- and 5-voter clusters and learners (non-voting edge nodes).

Quorum is floor(n/2)+1 (plan Section 1/8: 4 and 5 voters for the scaling runs). Learners receive
APPEND_ENTRIES and reply, but never vote, never campaign and are excluded from every quorum
count (election, commit and check-quorum), and can be added or removed while the cluster runs.
"""
import pytest

from bidraft.raft.node import Role
from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario


@pytest.mark.parametrize("n,quorum", [(3, 2), (4, 3), (5, 3)])
@pytest.mark.parametrize("seed", range(4))
def test_cluster_sizes_elect_and_commit_with_the_right_quorum(n: int, quorum: int, seed: int):
    c = SimCluster(n, seed=seed)
    assert c.quorum() == quorum
    c.wait_for_leader()
    for _ in range(5):
        c.propose_via_leader()
    c.wait_converged()
    # crash as many voters as the cluster tolerates: still commits
    tolerated = n - quorum
    victims = [v for v in c.voter_ids if v != c.leader()][:tolerated]
    for v in victims:
        c.crash(v)
    idx = c.propose_via_leader()
    assert idx is not None
    assert c.run_until(lambda: c.node(c.leader()).commit_index >= idx, 3000)  # type: ignore[arg-type]


@pytest.mark.parametrize("n", [4, 5])
def test_one_more_failure_than_tolerated_blocks_commit(n: int):
    c = SimCluster(n, seed=2)
    c.wait_for_leader()
    c.wait_converged()
    leader = c.leader()
    assert leader is not None
    quorum = c.quorum()
    victims = [v for v in c.voter_ids if v != leader][: n - quorum + 1]
    for v in victims:
        c.crash(v)
    before = c.node(leader).commit_index
    idx = c.propose(leader)
    c.run_for(3000)
    assert c.node(leader).commit_index == before  # no majority, nothing committed
    assert idx is not None and c.node(leader).role is not Role.LEADER  # and it stepped down


def test_four_voters_split_two_two_has_no_leader_and_no_commits():
    c = SimCluster(4, seed=6)
    c.wait_for_leader()
    c.wait_converged()
    committed = c.committed_index()
    c.partition(["n1", "n2"], ["n3", "n4"])
    c.run_for(8000)
    assert c.leaders() == []  # 2 of 4 is not a majority anywhere
    assert c.committed_index() == committed
    c.heal()
    c.wait_converged()


@pytest.mark.parametrize("seed", range(4))
def test_learners_replicate_but_never_vote_or_lead(seed: int):
    c = SimCluster(3, seed=seed, learners=2)
    c.wait_for_leader()
    for _ in range(8):
        c.propose_via_leader()
    c.wait_converged()
    for lid in c.learner_ids:
        node = c.node(lid)
        assert node.role is Role.LEARNER and node.last_applied == c.node(c.leader()).last_index  # type: ignore[arg-type]
        assert c.state(lid).digest() == c.state(c.leader()).digest()  # type: ignore[arg-type]
        assert node.stats["votes_granted"] == 0 and node.stats["prevotes_started"] == 0
        assert node.voted_for is None
    c.run_for(20_000)
    assert all(r != "LEADER" for _, nid, r, _ in c.role_history if nid.startswith("l"))


def test_learners_do_not_count_for_quorum():
    c = SimCluster(3, seed=3, learners=2)
    leader = c.wait_for_leader()
    c.wait_converged()
    for v in c.voter_ids:
        if v != leader:
            c.crash(v)  # one voter + two live learners
    before = c.node(leader).commit_index
    c.propose(leader)
    c.run_for(3000)
    assert c.node(leader).commit_index == before
    assert c.node(leader).role is not Role.LEADER  # check-quorum ignores learners too
    for lid in c.learner_ids:
        assert c.node(lid).commit_index <= before


def test_learner_added_and_removed_at_runtime():
    c = SimCluster(3, seed=7)
    leader = c.wait_for_leader()
    for _ in range(6):
        c.propose_via_leader()
    c.wait_converged()
    c.add_learner("l9")
    assert c.run_until(lambda: c.node("l9").last_applied == c.node(leader).last_index, 5000)
    assert c.state("l9").digest() == c.state(leader).digest()
    assert "l9" in c.node(leader).status()["peers"]
    c.remove_learner("l9")
    c.propose_via_leader()
    c.run_for(1000)
    assert "l9" not in c.node(leader).status()["peers"]
    assert c.node("l9").last_index < c.node(leader).last_index  # no longer replicated to
    c.wait_converged()  # convergence is judged on the remaining nodes


def test_learner_survives_leader_change_and_keeps_following():
    c = SimCluster(3, seed=9, learners=1)
    old = c.wait_for_leader()
    c.wait_converged()
    c.crash(old)
    assert c.run_until(lambda: c.leader() not in (None, old), 5000)
    c.propose_via_leader()
    c.restart(old)
    c.wait_converged()
    assert c.node("l1").leader_id == c.leader()
