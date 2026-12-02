"""Raft paper Figure 8: an entry stored on a majority from an older term must not be committed.

The five logs of Figure 8(c) are pre-loaded into the simulator's storage (S1 .. S5 are n1 .. n5):

    n1: [1:t1, 2:t2]   n2: [1:t1, 2:t2]   n3: [1:t1]   n4: [1:t1]   n5: [1:t1, 2:t3]

n1 is elected leader of term 4 while n5 is cut off. A message filter strips n1's term-4 entries
(its NOOP) from AppendEntries, which is exactly "S1 crashed before replicating a term-4 entry":
index 2 (term 2) reaches a majority but must stay uncommitted (5.4.2). Then:

* (d1) n1 dies and n5 wins: it overwrites index 2 on the others with its term-3 entry. If the old
  rule "commit when a majority holds it" were used, a committed entry would have been lost; the
  simulator's invariant checker would raise.
* (d2) n1 survives and replicates its term-4 entry: index 2 (term 2) becomes committed everywhere
  and n5's divergent entry is overwritten.
"""
import pytest

from bidraft.entries import LogEntry
from bidraft.raft.node import RaftConfig
from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario

E1 = LogEntry(1, 1, "SET", 10, "e1", {"key": "a", "value": 1})
E2_T2 = LogEntry(2, 2, "SET", 20, "e2-term2", {"key": "b", "value": 2})
E2_T3 = LogEntry(2, 3, "SET", 30, "e2-term3", {"key": "c", "value": 3})


def build(seed: int) -> SimCluster:
    """Cluster in the state of Figure 8(c) with n5 unreachable and n1 about to campaign."""
    c = SimCluster(5, seed=seed, config=RaftConfig(max_entries_per_append=1), autostart=False)
    prefill = {
        "n1": (3, None, [E1, E2_T2]), "n2": (3, "n5", [E1, E2_T2]), "n3": (3, "n5", [E1]),
        "n4": (3, "n5", [E1]), "n5": (3, "n5", [E1, E2_T3]),
    }
    for nid, (term, voted, log) in prefill.items():
        c.storage(nid).save_meta(term, voted)
        c.storage(nid).append(list(log))
    c.start()
    c.isolate("n5")

    def stop_rivals(src: str, dst: str, msg: dict) -> bool:
        """n2..n4 never start elections themselves, so only n1 and later n5 can win."""
        return msg["type"] == "REQUEST_VOTE" and src in ("n2", "n3", "n4")

    c.message_filter = stop_rivals
    return c


def make_n1_leader_without_term4_entries(c: SimCluster) -> None:
    """n1 wins term 4 but its term-4 entries never leave the node (S1 'crashes' before that)."""
    def strip_term4(src: str, dst: str, msg: dict) -> bool:
        if msg["type"] == "APPEND_ENTRIES" and src == "n1":
            msg["entries"] = [e for e in msg["entries"] if e["term"] != 4]
        return msg["type"] == "REQUEST_VOTE" and src in ("n2", "n3", "n4")

    c.message_filter = strip_term4
    c.node("n1").campaign(c.now)
    assert c.run_until(lambda: c.node("n1").role.value == "LEADER", 2000)
    assert c.node("n1").term == 4


@pytest.mark.parametrize("seed", range(5))
def test_old_term_entry_on_a_majority_is_not_committed(seed: int):
    c = build(seed)
    make_n1_leader_without_term4_entries(c)
    c.run_for(400)
    holders = [nid for nid in ("n1", "n2", "n3", "n4")
               if c.node(nid).entry(2) == E2_T2]
    assert len(holders) >= 3  # a majority of the five holds index 2 (term 2) ...
    assert c.node("n1").commit_index == 0  # ... and still the leader refuses to commit it
    assert c.committed_index() == 0
    assert c.node("n1").stats["commit_advances"] == 0


@pytest.mark.parametrize("seed", range(5))
def test_d1_new_leader_overwrites_the_uncommitted_entry_safely(seed: int):
    c = build(seed)
    make_n1_leader_without_term4_entries(c)
    c.run_for(400)
    c.crash("n1")
    c.heal()
    c.message_filter = lambda src, dst, msg: (
        msg["type"] == "REQUEST_VOTE" and src in ("n2", "n3", "n4"))
    leader = c.wait_for_leader(15_000)
    assert leader == "n5"  # the only node allowed to campaign, and its log is most up to date
    c.wait_converged(10_000)
    for nid in ("n2", "n3", "n4", "n5"):
        assert c.node(nid).entry(2) == E2_T3  # the term-2 entry was legitimately discarded
    c.restart("n1")
    c.wait_converged(10_000)
    assert c.node("n1").entry(2) == E2_T3
    assert c.committed_index() >= 3


@pytest.mark.parametrize("seed", range(5))
def test_d2_leader_commits_term2_entry_indirectly_via_its_own_term_entry(seed: int):
    c = build(seed)
    make_n1_leader_without_term4_entries(c)
    c.run_for(300)
    assert c.committed_index() == 0
    c.message_filter = lambda src, dst, msg: (
        msg["type"] == "REQUEST_VOTE" and src in ("n2", "n3", "n4"))
    assert c.run_until(lambda: c.node("n1").commit_index >= 3, 2000)
    c.heal()
    c.wait_converged(15_000)
    for nid in c.voter_ids:
        assert c.node(nid).entry(2) == E2_T2  # index 2 is now committed on every node
    assert c.checker.committed[2] == E2_T2
