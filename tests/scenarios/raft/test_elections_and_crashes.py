"""Scenarios: initial election, leader crash and re-election, follower crash and catch-up.

All run on the deterministic simulator over several seeds; the simulator's invariant checkers
(one leader per term, log matching, committed entries never lost, state-machine safety) run
continuously, so a test that merely finishes already proves them for that run.
"""
import pytest

from bidraft.raft.node import RaftConfig, Role
from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario

SEEDS = range(12)


@pytest.mark.parametrize("seed", SEEDS)
def test_initial_election_gives_exactly_one_leader(seed: int):
    c = SimCluster(3, seed=seed)
    leader = c.wait_for_leader(5000)
    c.wait_converged(5000)
    assert c.leaders() == [leader]
    term = c.node(leader).term
    for nid in c.voter_ids:
        n = c.node(nid)
        assert n.term == term and n.leader_id == leader
        assert n.role is (Role.LEADER if nid == leader else Role.FOLLOWER)
    assert c.node(leader).entry(1).type == "NOOP"  # type: ignore[union-attr]
    assert c.committed_index() == 1


@pytest.mark.parametrize("seed", SEEDS)
def test_leader_crash_triggers_reelection_and_old_leader_rejoins_as_follower(seed: int):
    c = SimCluster(3, seed=seed)
    old = c.wait_for_leader()
    for _ in range(5):
        c.propose_via_leader()
    c.wait_converged()
    old_term = c.node(old).term
    c.crash(old)
    assert c.run_until(lambda: c.leader() not in (None, old), 5000)
    new = c.leader()
    assert new is not None and c.node(new).term > old_term
    for _ in range(3):
        c.propose_via_leader()
    c.restart(old)
    c.wait_converged()
    assert c.node(old).role is Role.FOLLOWER and c.node(old).leader_id == new
    assert len({c.state(n).digest() for n in c.voter_ids}) == 1
    assert c.state(old).applied == c.node(new).last_index  # replayed everything after restart


@pytest.mark.parametrize("seed", SEEDS)
def test_follower_crash_and_catch_up(seed: int):
    c = SimCluster(3, seed=seed)
    leader = c.wait_for_leader()
    follower = next(n for n in c.voter_ids if n != leader)
    c.crash(follower)
    for _ in range(40):
        c.propose_via_leader()
        c.run_for(15)
    c.wait_for_leader()
    assert c.committed_index() >= 40  # two of three are enough
    c.restart(follower)
    c.wait_converged()
    assert c.node(follower).last_index == c.node(c.leader()).last_index  # type: ignore[arg-type]
    assert c.state(follower).digest() == c.state(leader).digest()
    assert c.leader() == leader  # the rejoining follower did not disturb the leader (pre-vote)


def test_restarted_node_replays_committed_entries_through_a_fresh_state_machine():
    c = SimCluster(3, seed=3)
    c.wait_for_leader()
    for _ in range(10):
        c.propose_via_leader()
    c.wait_converged()
    victim = next(n for n in c.voter_ids if n != c.leader())
    before = c.state(victim).digest()
    c.crash(victim)
    c.restart(victim)
    assert c.state(victim).applied == 0  # volatile state was lost
    c.wait_converged()
    assert c.state(victim).digest() == before


def test_only_the_leader_accepts_proposals():
    c = SimCluster(3, seed=1)
    leader = c.wait_for_leader()
    other = next(n for n in c.voter_ids if n != leader)
    assert c.propose(other) is None
    assert c.propose(leader) is not None
    c.crash(other)
    assert c.propose(other) is None


def test_split_vote_resolves_with_randomised_timeouts():
    """Many seeds with high latency (votes overlap): an election always completes."""
    for seed in range(20):
        c = SimCluster(5, seed=seed, latency=(20, 120))
        c.wait_for_leader(10_000)
        assert len(c.leaders()) == 1


def test_leader_time_never_goes_backwards_across_failover():
    """D25: entries keep a non-decreasing ts even if the new leader's clock is behind.

    The clock bound (S21) is switched off here so the fast leader keeps leading; with the bound
    it would step down (tests/scenarios/raft/test_clock_bound.py)."""
    c = SimCluster(3, seed=5, config=RaftConfig(max_clock_skew_ms=0))
    old = c.wait_for_leader()
    c.set_clock_offset(old, 50_000)  # the first leader's clock runs 50 s fast
    for _ in range(5):
        c.propose_via_leader()
        c.run_for(30)
    c.wait_converged()
    c.crash(old)
    c.wait_for_leader()
    new = c.leader()
    assert new is not None
    for _ in range(5):
        c.propose_via_leader()
        c.run_for(30)
    c.wait_for_leader()
    c.run_for(2000)
    node = c.node(new)
    stamps = [node.entry(i).ts for i in range(1, node.last_index + 1)]  # type: ignore[union-attr]
    assert stamps == sorted(stamps)
    assert stamps[-1] >= 50_000  # the slow clock did not drag log time back


def test_role_change_callback_reports_election_in_order():
    c = SimCluster(3, seed=2)
    leader = c.wait_for_leader()
    history = [(n, role) for _, n, role, _ in c.role_history if n == leader]
    assert history[0][1] == "FOLLOWER"
    assert history[-1][1] == "LEADER"
    assert "CANDIDATE" in [role for _, role in history]
