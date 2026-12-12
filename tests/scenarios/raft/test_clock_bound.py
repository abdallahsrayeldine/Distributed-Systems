"""Clock bound (D35, slice S21): only a node whose clock agrees with a majority may lead.

Log time is `max(now, last ts)` of the leader (D25), so one leader with a fast clock would push
every deadline forward for good. With the bound, voters refuse a candidate whose clock is more than
`max_clock_skew_ms` ahead of their own (only ahead: delay makes a reading look behind, ISSUE-435),
and a leader steps down once it cannot count a majority of voters within the bound in either
direction (offsets from APPEND_REPLY, Cristian's method, allowing for its error). Runs on the
deterministic simulator; its safety checkers run all the time.
"""
import pytest

from bidraft.raft.node import RaftConfig
from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario

SEEDS = range(6)


def _drift(c: SimCluster, node_id: str, total_ms: int, step_ms: int = 100,
           every_ms: int = 300) -> None:
    """Let a node's clock run ahead gradually (never a jump big enough for check-quorum)."""
    offset = 0
    while offset < total_ms:
        offset += step_ms
        c.set_clock_offset(node_id, offset)
        c.run_for(every_ms)


@pytest.mark.parametrize("seed", SEEDS)
def test_a_leader_whose_clock_drifts_away_steps_down_because_of_the_clock(seed: int):
    c = SimCluster(3, seed=seed)
    old = c.wait_for_leader()
    _drift(c, old, 2_000)
    assert c.run_until(lambda: c.leader() not in (None, old), 5_000)
    assert c.node(old).stats["clock_step_downs"] >= 1


@pytest.mark.parametrize("seed", SEEDS)
def test_a_node_with_a_fast_clock_is_never_elected_again(seed: int):
    c = SimCluster(3, seed=seed)
    old = c.wait_for_leader()
    c.set_clock_offset(old, 5_000)
    assert c.run_until(lambda: c.leader() not in (None, old), 5_000)
    asked = c.node(old).stats["prevotes_started"]
    for _ in range(20):
        c.run_for(500)
        assert c.leader() != old
    asked = c.node(old).stats["prevotes_started"] - asked
    denials = sum(c.node(n).stats["clock_denials"] for n in c.voter_ids if n != old)
    assert denials >= asked          # every probe the fast node sent was refused for its clock


@pytest.mark.parametrize("seed", SEEDS)
def test_entries_of_the_new_leader_are_stamped_with_the_majority_time(seed: int):
    c = SimCluster(3, seed=seed)
    old = c.wait_for_leader()
    c.set_clock_offset(old, 60_000)          # one minute fast
    assert c.run_until(lambda: c.leader() not in (None, old), 5_000)
    for _ in range(3):
        c.propose_via_leader()
        c.run_for(50)
    c.wait_converged()
    node = c.node(c.leader())                # type: ignore[arg-type]
    last = node.entry(node.last_index)
    assert last is not None and last.ts < c.now + 60_000 - 1_000   # not dragged a minute ahead


def test_skew_inside_the_bound_changes_nothing():
    c = SimCluster(3, seed=1)
    leader = c.wait_for_leader()
    term = c.node(leader).term
    c.set_clock_offset(leader, 300)
    c.run_for(10_000)
    assert c.leader() == leader and c.node(leader).term == term


def test_a_slow_follower_does_not_disturb_the_leader_and_cannot_keep_leading():
    """A slow clock may win a vote (votes refuse only fast clocks, ISSUE-435), but its own
    check-quorum sees the majority 5 s ahead, so it steps down within one timeout; log time
    never goes backwards meanwhile (D25)."""
    c = SimCluster(3, seed=2)
    leader = c.wait_for_leader()
    bad = next(n for n in c.voter_ids if n != leader)
    c.set_clock_offset(bad, -5_000)
    c.run_for(5_000)
    assert c.leader() == leader
    c.crash(leader)
    longest = run = 0                 # longest time (ms) the slow node led without a break
    for _ in range(200):              # 10 s with 1 good and 1 slow voter
        c.run_for(50)
        run = run + 50 if c.leader() == bad else 0
        longest = max(longest, run)
    assert longest <= 1_500           # election timeout max (1000) plus one heartbeat round
    c.restart(leader)
    c.run_for(10_000)
    now_leader = c.leader()
    assert now_leader not in (None, bad)
    node = c.node(now_leader)         # type: ignore[arg-type]
    stamps = [e.ts for e in node.entries_from(1, node.last_index)]
    assert stamps == sorted(stamps)


def test_without_a_majority_of_agreeing_clocks_nobody_leads():
    """The price of the bound (CP): pairwise far-apart clocks leave the cluster without a leader."""
    c = SimCluster(3, seed=3, autostart=False)
    for i, nid in enumerate(c.voter_ids):
        c.set_clock_offset(nid, 2_500 * i)
    c.start()
    c.run_for(10_000)
    assert c.leaders() == []


def test_the_bound_can_be_switched_off():
    c = SimCluster(3, seed=4, config=RaftConfig(max_clock_skew_ms=0))
    leader = c.wait_for_leader()
    _drift(c, leader, 2_000)
    c.run_for(5_000)
    assert c.leader() == leader and c.node(leader).stats["clock_step_downs"] == 0


def test_a_negative_bound_is_refused():
    with pytest.raises(ValueError):
        SimCluster(1, config=RaftConfig(max_clock_skew_ms=-1))
