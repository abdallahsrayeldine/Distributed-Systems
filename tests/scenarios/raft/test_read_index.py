"""ReadIndex support in the Raft core (D35, slice S23).

`heartbeat_now` starts a round and returns its id (the number of its first message);
`leadership_confirmed(round_id)` must be true only when a majority answered a message of that round
or a later one, so a read at the commit index noted before the round cannot miss a write committed
by a newer leader (ISSUE-428: rounds are numbered, not timed). Runs on the deterministic simulator.
"""
import pytest

from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario


def _now(c: SimCluster, node: str) -> int:
    return c.now + c.nodes[node].clock_offset


@pytest.mark.parametrize("seed", range(5))
def test_a_healthy_leader_confirms_after_one_heartbeat_round(seed: int):
    c = SimCluster(3, seed=seed)
    leader = c.wait_for_leader()
    node = c.node(leader)
    round_id = node.heartbeat_now(_now(c, leader))
    assert round_id is not None
    assert not node.leadership_confirmed(round_id)          # nothing answered yet
    assert c.run_until(lambda: node.leadership_confirmed(round_id), 200)


def test_answers_to_older_heartbeats_do_not_count():
    c = SimCluster(3, seed=1)
    leader = c.wait_for_leader()
    c.run_for(500)
    node = c.node(leader)
    round_id = node.heartbeat_now(_now(c, leader))
    assert round_id is not None and not node.leadership_confirmed(round_id)


@pytest.mark.parametrize("seed", range(5))
def test_a_cut_off_leader_cannot_confirm(seed: int):
    c = SimCluster(3, seed=seed)
    leader = c.wait_for_leader()
    c.isolate(leader)
    node = c.node(leader)
    round_id = node.heartbeat_now(_now(c, leader))
    assert round_id is not None
    c.run_for(300)
    assert not node.leadership_confirmed(round_id)


def test_a_single_voter_confirms_at_once_and_followers_never_do():
    c = SimCluster(1, seed=0)
    leader = c.wait_for_leader()
    round_id = c.node(leader).heartbeat_now(_now(c, leader))
    assert round_id is not None and c.node(leader).leadership_confirmed(round_id)
    c3 = SimCluster(3, seed=0)
    lead3 = c3.wait_for_leader()
    follower = next(n for n in c3.voter_ids if n != lead3)
    assert c3.node(follower).heartbeat_now(0) is None
    assert not c3.node(follower).leadership_confirmed(0)
