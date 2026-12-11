"""Unit tests of ``RaftNode`` replication: AppendEntries rules, commit rule, apply, learners.

Follower side: consistency check, ``conflict_index``, truncation only on real conflicts, commit
never moving backwards. Leader side: commit only current-term entries (5.4.2), monotone ``ts``
(D25), learners excluded from the quorum.
"""
import pytest

from bidraft.raft import rpc
from bidraft.raft.node import Role
from bidraft.raft.storage import MemoryStorage
from tests.unit.raft.harness import Rig, append_msg, entry

pytestmark = pytest.mark.unit


def reply(rig: Rig) -> dict:
    """The single APPEND_REPLY the node just produced."""
    out = rig.take(rpc.APPEND_REPLY)
    assert len(out) == 1
    return out[0][1]


def test_stale_leader_term_is_rejected_with_our_term():
    rig = Rig()
    rig.node.receive("n2", append_msg(3, 0, 0, []), 0)
    reply(rig)
    rig.node.receive("n3", append_msg(2, 0, 0, [entry(1, 2)], leader="n3"), 1)
    r = reply(rig)
    assert r["success"] is False and r["term"] == 3
    assert rig.node.last_index == 0


def test_missing_prev_entry_reports_conflict_at_end_of_log():
    rig = Rig()
    rig.node.receive("n2", append_msg(1, 0, 0, [entry(1, 1), entry(2, 1)]), 0)
    reply(rig)
    rig.node.receive("n2", append_msg(1, 5, 1, [entry(6, 1)]), 1)
    r = reply(rig)
    assert r["success"] is False and r["conflict_index"] == 3


def test_term_mismatch_reports_first_index_of_conflicting_term():
    rig = Rig()
    log = [entry(1, 1), entry(2, 2), entry(3, 2), entry(4, 2)]
    rig.node.receive("n2", append_msg(2, 0, 0, log), 0)
    reply(rig)
    rig.node.receive("n3", append_msg(3, 4, 3, [entry(5, 3)], leader="n3"), 1)
    r = reply(rig)
    assert r["success"] is False and r["conflict_index"] == 2  # skips the whole term-2 run


def test_conflicting_uncommitted_suffix_is_overwritten_and_persisted():
    storage = MemoryStorage()
    rig = Rig(storage=storage)
    rig.node.receive("n2", append_msg(1, 0, 0, [entry(1, 1), entry(2, 1), entry(3, 1)]), 0)
    reply(rig)
    new = [entry(2, 2), entry(3, 2)]
    rig.node.receive("n3", append_msg(2, 1, 1, new, leader="n3"), 1)
    assert reply(rig)["success"] is True
    assert [e.term for e in storage.load()[2]] == [1, 2, 2]
    assert rig.node.stats["entries_truncated"] == 2


def test_matching_entries_are_never_truncated_by_old_or_duplicate_messages():
    storage = MemoryStorage()
    rig = Rig(storage=storage)
    full = [entry(i, 1) for i in range(1, 6)]
    rig.node.receive("n2", append_msg(1, 0, 0, full), 0)
    reply(rig)
    # an older, shorter, reordered copy arrives afterwards
    rig.node.receive("n2", append_msg(1, 0, 0, full[:2]), 1)
    r = reply(rig)
    assert r["success"] is True and r["match_index"] == 2
    assert rig.node.last_index == 5 and rig.node.stats["entries_truncated"] == 0


def test_append_is_durable_before_the_reply():
    storage = MemoryStorage()
    rig = Rig(storage=storage)
    stored_at_send: list[int] = []
    rig.node._send_fn = lambda d, m: stored_at_send.append(len(storage.load()[2]))  # type: ignore[assignment]
    rig.node.receive("n2", append_msg(1, 0, 0, [entry(1, 1), entry(2, 1)]), 0)
    assert stored_at_send == [2]


def test_commit_follows_leader_commit_bounded_by_verified_prefix():
    rig = Rig()
    entries = [entry(i, 1) for i in range(1, 4)]
    rig.node.receive("n2", append_msg(1, 0, 0, entries, commit=10), 0)
    reply(rig)
    assert rig.node.commit_index == 3  # not 10: we only hold three verified entries
    assert [e.index for e in rig.applied] == [1, 2, 3]


def test_commit_index_never_decreases_on_reordered_heartbeats():
    rig = Rig()
    entries = [entry(i, 1) for i in range(1, 4)]
    rig.node.receive("n2", append_msg(1, 0, 0, entries, commit=3), 0)
    reply(rig)
    rig.node.receive("n2", append_msg(1, 3, 1, [], commit=1), 1)  # older heartbeat
    reply(rig)
    assert rig.node.commit_index == 3 and rig.node.last_applied == 3


def test_every_entry_is_applied_exactly_once_in_order_with_listeners():
    rig = Rig()
    heard = []
    rig.node.add_listener(lambda e, result: heard.append((e.index, result)))
    entries = [entry(i, 1) for i in range(1, 5)]
    for commit in (2, 2, 4, 4, 3):
        rig.node.receive("n2", append_msg(1, 0, 0, entries, commit=commit), 0)
    assert [e.index for e in rig.applied] == [1, 2, 3, 4]
    assert [i for i, _ in heard] == [1, 2, 3, 4]
    assert rig.node.stats["entries_applied"] == 4


def test_restarted_node_replays_log_as_commit_advances():
    storage = MemoryStorage()
    rig = Rig(storage=storage)
    rig.node.receive("n2", append_msg(1, 0, 0, [entry(1, 1), entry(2, 1)], commit=2), 0)
    reborn = Rig(storage=storage, now=5)
    assert reborn.applied == [] and reborn.node.last_index == 2
    reborn.node.receive("n2", append_msg(1, 2, 1, [], commit=2), 6)
    assert [e.index for e in reborn.applied] == [1, 2]


def test_malformed_batch_is_ignored():
    rig = Rig()
    msg = append_msg(1, 0, 0, [entry(1, 1), entry(5, 1)])
    rig.node.receive("n2", msg, 0)
    assert rig.take(rpc.APPEND_REPLY) == []


def test_reply_echoes_sent_time_and_carries_load():
    rig = Rig()
    rig.node.load_fn = lambda: 42
    rig.node.receive("n2", append_msg(1, 0, 0, [], sent=1234), 0)
    r = reply(rig)
    assert r["echo_ms"] == 1234 and r["load"] == 42 and r["reply_to"] == "ae"


# ----------------------------------------------------------------------------- leader side
def ack(rig: Rig, peer: str, match: int, term: int | None = None) -> None:
    """Deliver a success reply from ``peer`` claiming ``match``."""
    rig.node.receive(peer, rpc.append_reply(peer, "x", None, term or rig.node.term, True, match,
                                            0, 0, 0), 1)


def test_leader_commits_by_majority_and_tells_followers():
    rig = Rig()
    rig.elect()
    rig.take()
    ack(rig, "n2", 1)
    assert rig.node.commit_index == 1
    heartbeat = rig.take(rpc.APPEND_ENTRIES)
    assert heartbeat and all(m["leader_commit"] == 1 for _, m in heartbeat)


def test_leader_does_not_commit_old_term_entries_by_counting_replicas():
    """Raft 5.4.2 / Figure 8: a majority holding an old-term entry is not enough."""
    storage = MemoryStorage()
    storage.save_meta(1, None)
    storage.append([entry(1, 1), entry(2, 1)])  # left over from a previous leader
    rig = Rig(storage=storage)
    rig.elect()  # term 2, NOOP appended at index 3
    rig.take()
    ack(rig, "n2", 2)  # a majority (n1, n2) now holds index 2, but it is a term-1 entry
    assert rig.node.commit_index == 0
    ack(rig, "n3", 3)  # now the term-2 NOOP is on n1 and n3: commits 3 and with it 1 and 2
    assert rig.node.commit_index == 3
    assert [e.index for e in rig.applied] == [1, 2, 3]


def test_commit_never_counts_learners():
    rig = Rig(learners=("e1", "e2"))
    rig.elect()
    rig.take()
    ack(rig, "e1", 1)
    ack(rig, "e2", 1)
    assert rig.node.commit_index == 0  # two learners are not a quorum of three voters
    ack(rig, "n3", 1)
    assert rig.node.commit_index == 1


def test_one_voter_plus_two_learners_cannot_commit():
    rig = Rig(voters=["n1", "n2", "n3"], learners=("e1", "e2"))
    rig.elect()
    assert rig.node.stats["commit_advances"] == 0
    for t in range(100, 900, 100):
        rig.node.tick(t)
        ack(rig, "e1", rig.node.last_index)
        ack(rig, "e2", rig.node.last_index)
    assert rig.node.commit_index == 0


def test_leader_replicates_to_learners_and_heartbeats_them():
    rig = Rig(learners=("e1",))
    rig.elect()
    out = rig.take(rpc.APPEND_ENTRIES)
    assert {d for d, _ in out} == {"n2", "n3", "e1"}
    rig.node.tick(100)
    assert {d for d, _ in rig.take(rpc.APPEND_ENTRIES)} == {"n2", "n3", "e1"}


def test_add_and_remove_learner_at_runtime():
    rig = Rig()
    rig.elect()
    rig.take()
    rig.node.add_learner("e9")
    assert rig.node.learners == ["e9"]
    rig.node.tick(100)
    assert "e9" in {d for d, _ in rig.take(rpc.APPEND_ENTRIES)}
    assert "e9" in rig.node.status()["peers"]
    rig.node.remove_learner("e9")
    rig.node.tick(300)
    assert "e9" not in {d for d, _ in rig.take(rpc.APPEND_ENTRIES)}
    with pytest.raises(ValueError):
        rig.node.add_learner("n2")


def test_conflict_index_moves_next_index_back_and_resends_at_once():
    storage = MemoryStorage()
    storage.save_meta(1, None)
    storage.append([entry(1, 1), entry(2, 1)])
    rig = Rig(storage=storage)
    rig.elect()  # next_index of every peer starts at 3 (just after the old log)
    first = [m for d, m in rig.take(rpc.APPEND_ENTRIES) if d == "n2"][0]
    assert first["prev_log_index"] == 2
    rig.node.receive("n2", rpc.append_reply("n2", "x", None, 2, False, 0, 1, 0, 0), 6)
    resend = [m for d, m in rig.take(rpc.APPEND_ENTRIES) if d == "n2"]
    assert len(resend) == 1 and resend[0]["prev_log_index"] == 0
    assert [e["index"] for e in resend[0]["entries"]] == [1, 2, 3]


def test_stale_failure_reply_does_not_move_next_index_below_match():
    rig = Rig()
    rig.elect()
    rig.take()
    ack(rig, "n2", 1)
    rig.take()
    rig.node.receive("n2", rpc.append_reply("n2", "x", None, 1, False, 0, 1, 0, 0), 6)
    assert rig.node.status()["peers"]["n2"]["match_index"] == 1
    assert rig.node._next_index["n2"] == 2


def test_batch_size_is_limited_by_config():
    from bidraft.raft.node import RaftConfig
    rig = Rig(config=RaftConfig(max_entries_per_append=2))
    rig.elect()
    rig.take()
    for i in range(5):
        rig.node.propose("SET", {"key": "a", "value": i}, f"r{i}", 1)
    rig.take()
    rig.node.tick(1000 - 1)  # heartbeat round (n2/n3 acked nothing)
    for _, m in rig.take(rpc.APPEND_ENTRIES):
        assert len(m["entries"]) <= 2


def test_propose_is_leader_only_and_ts_is_monotone():
    follower = Rig()
    assert follower.node.propose("SET", {}, "r", 5) is None
    rig = Rig()
    rig.elect(now=5000)
    first = rig.node.propose("SET", {"key": "a", "value": 1}, "r1", 6000)
    second = rig.node.propose("SET", {"key": "a", "value": 2}, "r2", 1000)  # clock went back
    assert (first, second) == (2, 3)
    ts = [rig.node.entry(i).ts for i in (1, 2, 3)]  # type: ignore[union-attr]
    assert ts == [5000, 6000, 6000]


def test_new_leader_ts_is_not_below_previous_leaders_entries():
    storage = MemoryStorage()
    storage.save_meta(1, None)
    storage.append([entry(1, 1, ts=9000)])
    rig = Rig(storage=storage)
    rig.elect(now=100)  # this node's clock is far behind the old leader's
    assert rig.node.entry(2).ts == 9000  # type: ignore[union-attr]


def test_status_reports_peers_and_stats():
    rig = Rig()
    rig.elect(now=0)
    rig.take()
    rig.node.receive("n2", rpc.append_reply("n2", "x", None, 1, True, 1, 0, 0, 0), 50)
    st = rig.node.status()
    assert st["role"] == "LEADER" and st["leader"] == "n1" and st["commit"] == 1
    assert st["match_index"]["n2"] == 1 and st["last_heard_ms"]["n2"] == 50
    assert st["peers"]["n3"]["match_index"] == 0
    assert st["stats"]["leaders_elected"] == 1
    assert Rig().node.status()["peers"] == {}


def test_on_role_change_fires_with_new_role_and_term():
    seen = []
    rig = Rig()
    rig.node.on_role_change = lambda role, term: seen.append((role, term))
    rig.elect()
    assert seen == [(Role.CANDIDATE, 1), (Role.LEADER, 1)]


def test_propose_many_writes_one_batch_with_one_storage_append():
    """Group commit (D35, S24): one durable write and one APPEND_ENTRIES per peer for the batch."""
    storage = MemoryStorage()
    calls: list[int] = []
    real_append = storage.append
    storage.append = lambda entries: (calls.append(len(entries)), real_append(entries))[1]  # type: ignore[method-assign]
    rig = Rig(storage=storage)
    rig.elect(now=5000)
    rig.take()
    calls.clear()
    items = [("SET", {"key": "a", "value": i}, f"r{i}") for i in range(3)]
    assert rig.node.propose_many(items, 4000) == [2, 3, 4]   # clock behind: ts stays monotone
    assert calls == [3]
    assert [rig.node.entry(i).ts for i in (2, 3, 4)] == [5000] * 3  # type: ignore[union-attr]
    sent = rig.take(rpc.APPEND_ENTRIES)
    assert sorted(d for d, _ in sent) == ["n2", "n3"]
    assert all([e["index"] for e in m["entries"]] == [2, 3, 4] for _, m in sent)  # pipelined
    st = rig.node.status()["stats"]
    assert st["group_commits"] == 1 and st["proposals"] == 3   # the NOOP is not a proposal


def test_propose_many_on_a_follower_or_with_nothing():
    follower = Rig()
    assert follower.node.propose_many([("SET", {}, "r")], 5) is None
    rig = Rig()
    rig.elect()
    assert rig.node.propose_many([], 1) == []
