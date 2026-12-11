"""Unit tests of single-server membership changes in the Raft core (D35, S28, thesis 4.1).

A CONFIG entry holds the whole voter set and takes effect when appended (committed or not); a
truncated CONFIG falls back to the previous set; the leader accepts one change at a time, only
after the NOOP of its term is committed; nodes outside the set are learners that still vote.
"""
from __future__ import annotations

import pytest

from bidraft.entries import LogEntry
from bidraft.raft import rpc
from bidraft.raft.node import CONFIG, RaftConfig, Role
from bidraft.raft.storage import MemoryStorage
from tests.unit.raft.harness import VOTERS3, Rig, append_msg, entry, vote_req

pytestmark = pytest.mark.unit


def config(index: int, term: int, voters: list[str]) -> LogEntry:
    """A CONFIG entry."""
    return LogEntry(index, term, CONFIG, 0, f"config:{term}:{index}", {"voters": voters})


def ack(rig: Rig, src: str, match: int, now: int = 5) -> None:
    """Answer the leader's newest APPEND_ENTRIES to ``src`` with success up to ``match``."""
    sent = [m for d, m in rig.take(rpc.APPEND_ENTRIES) if d == src]
    rid = sent[-1]["req_id"] if sent else None
    rig.node.receive(src, rpc.append_reply(src, "a", rid, rig.node.term, True, match, 0, 0, 1),
                     now)


def leader_with_committed_noop(push_to_learners: bool = True) -> Rig:
    """n1 leads {n1, n2, n3} and its NOOP is committed (acknowledged by n2)."""
    r = Rig("n1", config=RaftConfig(push_to_learners=push_to_learners))
    r.elect(0)
    ack(r, "n2", r.node.last_index)
    assert r.node.commit_index == r.node.last_index
    return r


def test_the_voter_set_is_the_newest_config_in_the_log_and_falls_back_on_truncation() -> None:
    r = Rig("n2")
    four = ["n1", "n2", "n3", "n4"]
    r.node.receive("n1", append_msg(1, 0, 0, [entry(1, 1), config(2, 1, four)], leader="n1"), 0)
    assert r.node.voters == four and r.node.quorum == 3          # in force before commit
    assert r.node.status()["config_index"] == 2
    # a new leader of term 2 never had that entry: ours is overwritten, the old set returns
    r.node.receive("n3", append_msg(2, 1, 1, [entry(2, 2)], leader="n3"), 10)
    assert r.node.voters == VOTERS3 and r.node.quorum == 2
    assert r.node.status()["config_index"] == 0


def test_a_learner_in_a_new_config_becomes_a_follower_and_a_removed_voter_a_learner() -> None:
    e1 = Rig("e1", learner=True)
    assert e1.node.role is Role.LEARNER
    e1.node.receive("n1", append_msg(1, 0, 0, [config(1, 1, ["e1", "n1", "n2", "n3"])],
                                     leader="n1"), 0)
    assert e1.node.role is Role.FOLLOWER and not e1.node.is_learner

    n3 = Rig("n3")
    n3.node.receive("n1", append_msg(1, 0, 0, [config(1, 1, ["n1", "n2"])], leader="n1"), 0)
    assert n3.node.role is Role.LEARNER and n3.node.is_learner
    n3.take()
    n3.node.tick(60_000)                                         # far past any timeout
    assert n3.take(rpc.REQUEST_VOTE) == []                       # it never campaigns


def test_after_a_restart_the_config_comes_from_the_log() -> None:
    storage = MemoryStorage()
    storage.append([entry(1, 1), config(2, 1, ["e1", "n1", "n2", "n3"])])
    r = Rig("e1", learner=True, storage=storage)                 # configured as an edge
    assert r.node.role is Role.FOLLOWER and "e1" in r.node.voters


def test_a_learner_answers_vote_requests() -> None:
    """A just-added voter that has not stored its CONFIG yet must help elect a leader."""
    r = Rig("e1", learner=True)
    r.node.receive("n2", vote_req("n2", 2, 0, 0, prevote=True), 0)
    r.node.receive("n2", vote_req("n2", 2, 0, 0), 0)
    votes = [m for _d, m in r.take(rpc.VOTE)]
    assert [v["granted"] for v in votes] == [True, True]
    assert r.node.role is Role.LEARNER                          # answering changes nothing else


def test_a_change_waits_for_the_noop_of_the_term() -> None:
    r = Rig("n1")
    r.elect(0)
    assert r.node.propose_config(VOTERS3 + ["n4"], 1) == ("TERM_NOT_READY", None)
    ack(r, "n2", r.node.last_index)
    code, index = r.node.propose_config(VOTERS3 + ["n4"], 2)
    assert code == "OK" and index == r.node.last_index
    assert r.node.entry(index).type == CONFIG                    # type: ignore[union-attr]


def test_one_change_at_a_time_and_only_valid_ones() -> None:
    r = leader_with_committed_noop()
    n = r.node
    assert n.propose_config(VOTERS3 + ["n4", "n5"], 1)[0] == "INVALID"   # two at once
    assert n.propose_config(VOTERS3, 1)[0] == "INVALID"                  # no change
    assert n.propose_config([], 1)[0] == "INVALID"
    assert n.propose_config(["n2", "n3"], 1)[0] == "CANNOT_REMOVE_LEADER"
    code, index = n.propose_config(VOTERS3 + ["n4"], 1)
    assert code == "OK" and index is not None
    assert n.propose_config(VOTERS3, 2)[0] == "CHANGE_IN_PROGRESS"
    ack(r, "n2", index)
    ack(r, "n3", index)                                          # 3 of the 4 voters
    assert n.commit_index == index
    assert n.propose_config(VOTERS3, 3)[0] == "OK"               # the next change may start
    follower = Rig("n2")
    assert follower.node.propose_config(["n1", "n2"], 0) == ("NOT_LEADER", None)


def test_the_leader_counts_an_added_voter_at_once() -> None:
    r = leader_with_committed_noop()
    code, index = r.node.propose_config(VOTERS3 + ["n4"], 1)
    assert code == "OK" and index is not None
    assert "n4" in {d for d, _m in r.take(rpc.APPEND_ENTRIES)}     # replicated to the new voter
    ack(r, "n2", index)
    assert r.node.commit_index < index                           # 2 of 4 is not a majority
    ack(r, "n4", index)
    assert r.node.commit_index == index


@pytest.mark.parametrize("push", [True, False])
def test_a_removed_voter_gets_the_change_and_then_stays_a_learner(push: bool) -> None:
    r = leader_with_committed_noop(push_to_learners=push)
    code, index = r.node.propose_config(["n1", "n2"], 1)
    assert code == "OK" and index is not None
    assert "n3" in {d for d, _m in r.take(rpc.APPEND_ENTRIES)}     # it must learn its removal
    r.node.tick(r.node.config.heartbeat_ms + 1)
    assert "n3" in {d for d, _m in r.take(rpc.APPEND_ENTRIES)}     # also when learners pull
    ack(r, "n2", index)                                          # quorum of {n1, n2}
    assert r.node.commit_index == index and "n3" in r.node.learners
    r.take()
    r.node.tick(10 * r.node.config.heartbeat_ms)
    # afterwards it is an ordinary learner: pushed to, or left to pull (edges, S26)
    expected = {"n2", "n3"} if push else {"n2"}
    assert {d for d, _m in r.take(rpc.APPEND_ENTRIES)} == expected


def test_a_late_fetch_answer_after_promotion_is_ignored() -> None:
    r = Rig("e1", learner=True)
    r.node.receive("n1", append_msg(1, 0, 0, [config(1, 1, ["e1", "n1", "n2", "n3"])],
                                     leader="n1"), 0)
    assert r.node.install_committed([entry(2, 1)], 2, 1, "n1", 5) == 0
    assert r.node.last_index == 1
