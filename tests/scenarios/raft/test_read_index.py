"""ReadIndex support in the Raft core (D35, slice S23).

`leadership_confirmed_since(t)` must be true only when a majority answered a message the leader sent
at or after `t`, so a read at the commit index noted at `t` cannot miss a write committed by a newer
leader. Runs on the deterministic simulator.
"""
import pytest

from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario


def _since(c: SimCluster, leader: str) -> int:
    return c.now + c.nodes[leader].clock_offset


@pytest.mark.parametrize("seed", range(5))
def test_a_healthy_leader_confirms_after_one_heartbeat_round(seed: int):
    c = SimCluster(3, seed=seed)
    leader = c.wait_for_leader()
    t = _since(c, leader)
    node = c.node(leader)
    assert not node.leadership_confirmed_since(t)      # nothing answered yet for time t
    node.heartbeat_now(t)
    assert c.run_until(lambda: node.leadership_confirmed_since(t), 200)


def test_answers_to_older_heartbeats_do_not_count():
    c = SimCluster(3, seed=1)
    leader = c.wait_for_leader()
    c.run_for(500)
    node = c.node(leader)
    assert not node.leadership_confirmed_since(_since(c, leader) + 1)


@pytest.mark.parametrize("seed", range(5))
def test_a_cut_off_leader_cannot_confirm(seed: int):
    c = SimCluster(3, seed=seed)
    leader = c.wait_for_leader()
    c.isolate(leader)
    t = _since(c, leader)
    node = c.node(leader)
    node.heartbeat_now(t)
    c.run_for(300)
    assert not node.leadership_confirmed_since(t)


def test_a_single_voter_confirms_at_once_and_followers_never_do():
    c = SimCluster(1, seed=0)
    leader = c.wait_for_leader()
    assert c.node(leader).leadership_confirmed_since(_since(c, leader))
    c3 = SimCluster(3, seed=0)
    lead3 = c3.wait_for_leader()
    follower = next(n for n in c3.voter_ids if n != lead3)
    assert not c3.node(follower).leadership_confirmed_since(0)
