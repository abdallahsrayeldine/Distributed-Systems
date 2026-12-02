"""Scenarios: durability of term, vote and log across crashes, in memory and on disk.

Raft Figure 2 lists currentTerm, votedFor and log[] as persistent state. A node that forgets its
vote could vote twice in one term and produce two leaders; a node that forgets its log could
acknowledge entries it no longer holds. These tests crash and restart nodes repeatedly (also
with ``FileStorage``) and rely on the simulator's invariant checkers to flag any violation.
"""
import random

import pytest

from bidraft.raft.storage import FileStorage
from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario


@pytest.mark.parametrize("seed", range(8))
def test_terms_never_decrease_and_votes_persist_over_rolling_restarts(seed: int):
    c = SimCluster(3, seed=seed)
    chaos = random.Random(seed)
    c.wait_for_leader()
    last_terms = dict.fromkeys(c.voter_ids, 0)
    for _ in range(12):
        victim = chaos.choice(c.voter_ids)
        c.propose_via_leader()
        c.crash(victim)
        c.run_for(chaos.randint(50, 1500))
        stored_term, stored_vote, _ = c.storage(victim).load()
        c.restart(victim)
        node = c.node(victim)
        assert (node.term, node.voted_for) == (stored_term, stored_vote)
        assert node.term >= last_terms[victim]
        last_terms[victim] = node.term
        c.run_for(chaos.randint(100, 1500))
    c.wait_for_leader(15_000)
    c.wait_converged(20_000)
    # one leader per term over the whole run (also enforced continuously by the checker)
    terms = [t for _, _, role, t in c.role_history if role == "LEADER"]
    assert len(terms) == len(set(terms))


def test_whole_cluster_power_loss_keeps_committed_entries():
    c = SimCluster(3, seed=11)
    c.wait_for_leader()
    for _ in range(10):
        c.propose_via_leader()
    c.wait_converged()
    committed = c.committed_index()
    digest = c.state("n1").digest()
    for nid in c.voter_ids:
        c.crash(nid)
    c.run_for(1000)
    for nid in c.voter_ids:
        c.restart(nid)
    c.wait_converged(15_000)
    assert c.node(c.leader()).last_index >= committed  # type: ignore[arg-type]
    for nid in c.voter_ids:
        assert c.state(nid).data == c.state("n1").data
    assert digest != ""


@pytest.mark.parametrize("seed", range(4))
def test_cluster_on_file_storage_survives_restarts(tmp_path, seed: int):
    c = SimCluster(3, seed=seed, storage_factory=lambda nid: FileStorage(tmp_path / nid))
    chaos = random.Random(seed)
    c.wait_for_leader()
    for _ in range(6):
        for _ in range(4):
            c.propose_via_leader()
        victim = chaos.choice(c.voter_ids)
        c.crash(victim)
        c.run_for(chaos.randint(100, 1200))
        c.restart(victim)
        c.run_for(500)
    c.wait_converged(15_000)
    assert (tmp_path / "n1" / "meta.json").exists() and (tmp_path / "n1" / "log.jsonl").exists()
    reloaded = FileStorage(tmp_path / "n1").load()
    assert reloaded[2] == c.storage("n1").load()[2]
    assert len({c.state(n).digest() for n in c.voter_ids}) == 1
