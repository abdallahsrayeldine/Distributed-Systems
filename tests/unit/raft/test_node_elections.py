"""Unit tests of ``RaftNode`` election rules: votes, pre-vote, persistence, learners, check-quorum.

Each test drives one node by hand (see ``harness.Rig``) and checks one rule from the Raft paper
or from decisions D16/D26.
"""
import pytest

from bidraft.raft import rpc
from bidraft.raft.node import RaftConfig, RaftNode, Role
from bidraft.raft.storage import MemoryStorage
from tests.unit.raft.harness import Rig, append_msg, entry, vote_req

pytestmark = pytest.mark.unit


def test_one_vote_per_term():
    rig = Rig()
    rig.node.receive("n2", vote_req("n2", 1), 0)
    rig.node.receive("n3", vote_req("n3", 1), 0)
    replies = [m for _, m in rig.take(rpc.VOTE)]
    assert [r["granted"] for r in replies] == [True, False]
    assert rig.node.voted_for == "n2"


def test_same_candidate_may_ask_again_in_same_term():
    rig = Rig()
    rig.node.receive("n2", vote_req("n2", 1), 0)
    rig.node.receive("n2", vote_req("n2", 1), 0)  # duplicated request
    assert [m["granted"] for _, m in rig.take(rpc.VOTE)] == [True, True]


def test_vote_denied_to_out_of_date_log():
    rig = Rig()
    rig.node.receive("n2", append_msg(1, 0, 0, [entry(1, 1), entry(2, 1)]), 0)
    rig.take()
    rig.node.receive("n3", vote_req("n3", 2, last_index=1, last_term=1), 1000)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is False
    assert rig.node.term == 2  # but the higher term is still adopted


def test_vote_and_term_survive_restart():
    """A node that voted must not vote for someone else in that term after a crash (Figure 2)."""
    storage = MemoryStorage()
    rig = Rig(storage=storage)
    rig.node.receive("n2", vote_req("n2", 5), 0)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is True
    reborn = Rig(storage=storage, now=10)
    assert (reborn.node.term, reborn.node.voted_for) == (5, "n2")
    reborn.node.receive("n3", vote_req("n3", 5), 20)
    assert reborn.take(rpc.VOTE)[0][1]["granted"] is False
    reborn.node.receive("n2", vote_req("n2", 5), 30)
    assert reborn.take(rpc.VOTE)[0][1]["granted"] is True


def test_vote_is_persisted_before_the_reply_is_sent():
    storage = MemoryStorage()
    seen: list[tuple[int, str | None]] = []
    rig = Rig(storage=storage)
    rig.node._send_fn = lambda dst, msg: seen.append(storage.load()[:2])  # type: ignore[assignment]
    rig.node.receive("n2", vote_req("n2", 3), 0)
    assert seen == [(3, "n2")]


def test_stale_term_request_is_denied():
    rig = Rig()
    rig.node.receive("n2", append_msg(4, 0, 0, []), 0)
    rig.take()
    rig.node.receive("n3", vote_req("n3", 3), 1)
    reply = rig.take(rpc.VOTE)[0][1]
    assert reply["granted"] is False and reply["term"] == 4


def test_request_from_unknown_node_is_denied():
    rig = Rig()
    rig.node.receive("zz", vote_req("zz", 1), 0)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is False


def test_prevote_changes_no_state_on_the_voter():
    storage = MemoryStorage()
    rig = Rig(storage=storage)
    deadline = rig.node._election_deadline
    rig.node.receive("n2", vote_req("n2", 7, prevote=True), 100)
    reply = rig.take(rpc.VOTE)[0][1]
    assert reply["granted"] is True and reply["prevote"] is True and reply["term"] == 7
    assert (rig.node.term, rig.node.voted_for) == (0, None)
    assert storage.load()[:2] == (0, None)
    assert rig.node._election_deadline == deadline  # a pre-vote does not reset our timer


def test_prevote_denied_while_a_leader_is_alive():
    rig = Rig()
    rig.node.receive("n2", append_msg(1, 0, 0, []), 100)
    rig.take()
    rig.node.receive("n3", vote_req("n3", 2, prevote=True), 100 + 499)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is False
    rig.node.receive("n3", vote_req("n3", 2, prevote=True), 100 + 500)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is True


def test_real_vote_with_higher_term_is_ignored_while_leader_alive():
    """Thesis 4.2.3: a disruptive higher-term request must not even raise our term."""
    rig = Rig()
    rig.node.receive("n2", append_msg(1, 0, 0, []), 100)
    rig.take()
    rig.node.receive("n3", vote_req("n3", 9), 200)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is False
    assert rig.node.term == 1


def test_prevote_denied_to_stale_log_and_old_term():
    rig = Rig()
    rig.node.receive("n2", append_msg(2, 0, 0, [entry(1, 2)]), 0)
    rig.take()
    rig.node.receive("n3", vote_req("n3", 3, last_index=0, last_term=0, prevote=True), 5000)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is False
    rig.node.receive("n3", vote_req("n3", 2, last_index=1, last_term=2, prevote=True), 5000)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is False  # term not above ours


def test_candidate_needs_prevote_majority_before_incrementing_term():
    rig = Rig()
    rig.node.campaign(0)
    assert rig.node.term == 0 and rig.node.role is Role.FOLLOWER
    probes = rig.take(rpc.REQUEST_VOTE)
    assert {d for d, _ in probes} == {"n2", "n3"} and all(m["prevote"] for _, m in probes)
    assert all(m["term"] == 1 for _, m in probes)
    d, m = probes[0]
    rig.node.receive(d, rpc.vote(d, "x", m["req_id"], 1, True, True), 1)
    assert rig.node.term == 1 and rig.node.role is Role.CANDIDATE
    assert rig.node.voted_for == "n1"
    real = rig.take(rpc.REQUEST_VOTE)
    assert len(real) == 2 and not any(m["prevote"] for _, m in real)


def test_denied_prevotes_never_raise_the_term():
    rig = Rig()
    for t in range(0, 5000, 600):
        rig.node.tick(t)
        for d, m in rig.take(rpc.REQUEST_VOTE):
            rig.node.receive(d, rpc.vote(d, "x", m["req_id"], 0, False, True), t + 1)
    assert rig.node.term == 0 and rig.node.role is Role.FOLLOWER


def test_winning_makes_leader_with_noop_and_persisted_term():
    rig = Rig()
    term = rig.elect()
    assert rig.node.role is Role.LEADER and rig.node.leader_id == "n1"
    assert rig.storage.load()[0] == term == 1
    noop = rig.node.entry(1)
    assert noop is not None and noop.type == "NOOP" and noop.term == term
    sends = rig.take(rpc.APPEND_ENTRIES)
    assert {d for d, _ in sends} == {"n2", "n3"}
    assert all(m["entries"][0]["type"] == "NOOP" for _, m in sends)


def test_candidate_steps_down_on_append_entries_of_same_term():
    rig = Rig()
    rig.node.campaign(0)
    rig.node.receive("n2", rpc.vote("n2", "x", None, 1, True, True), 1)
    assert rig.node.role is Role.CANDIDATE
    rig.node.receive("n3", append_msg(1, 0, 0, [], leader="n3"), 2)
    assert rig.node.role is Role.FOLLOWER and rig.node.leader_id == "n3"


def test_leader_steps_down_on_higher_term_reply():
    rig = Rig()
    rig.elect()
    seen = []
    rig.node.on_role_change = lambda role, term: seen.append((role, term))
    rig.node.receive("n2", rpc.append_reply("n2", "x", None, 5, False, 0, 0, 0, 0), 10)
    assert rig.node.role is Role.FOLLOWER and rig.node.term == 5
    assert seen == [(Role.FOLLOWER, 5)]
    assert rig.storage.load()[:2] == (5, None)


def test_check_quorum_steps_leader_down_after_max_timeout():
    cfg = RaftConfig()
    rig = Rig(config=cfg)
    rig.elect(now=0)
    rig.take()
    rig.node.tick(cfg.election_timeout_max_ms)  # exactly at the limit: still fine
    assert rig.node.role is Role.LEADER
    rig.node.tick(cfg.election_timeout_max_ms + 1)
    assert rig.node.role is Role.FOLLOWER
    assert rig.node.stats["check_quorum_step_downs"] == 1
    assert rig.node.propose("SET", {}, "r", 2000) is None  # refuses client work
    assert rig.node.term == 1  # stepping down does not touch the term


def test_check_quorum_is_kept_alive_by_one_follower_in_three():
    cfg = RaftConfig()
    rig = Rig(config=cfg)
    rig.elect(now=0)
    for t in range(100, 5000, 100):
        rig.node.tick(t)
        for d, m in rig.take(rpc.APPEND_ENTRIES):
            if d == "n2":
                rig.node.receive("n2", rpc.append_reply(
                    "n2", "x", m["req_id"], 1, True, m["prev_log_index"] + len(m["entries"]),
                    0, 0, m["sent_ms"]), t + 1)
    assert rig.node.role is Role.LEADER  # self + n2 is a majority of 3


def test_after_check_quorum_node_grants_votes_again():
    rig = Rig(config=RaftConfig(), seed=3)
    rig.elect(now=0)
    rig.node.tick(1500)
    assert rig.node.role is Role.FOLLOWER
    rig.take()
    # No lease is held any more, so the vote request is processed normally (and granted).
    rig.node.receive("n3", vote_req("n3", 2, last_index=1, last_term=1), 1501)
    assert rig.take(rpc.VOTE)[0][1]["granted"] is True


def test_learner_never_campaigns_answers_votes_and_adopts_leader_term():
    """A learner answers vote requests since S28 (a just-added voter may not have stored its
    CONFIG yet; thesis 4.1); only candidates that count it as a voter ask. It never campaigns."""
    rig = Rig(node_id="e1", learner=True)
    assert rig.node.role is Role.LEARNER
    rig.node.receive("n2", vote_req("n2", 1), 0)
    rig.node.receive("n2", vote_req("n2", 2, prevote=True), 0)
    assert [m["granted"] for _d, m in rig.take(rpc.VOTE)] == [True, True]
    rig.node.tick(10_000)
    rig.node.tick(20_000)
    assert rig.take() == []                                  # no pre-vote, no vote request
    rig.node.receive("n2", append_msg(3, 0, 0, [entry(1, 3)]), 30_000)
    assert rig.node.role is Role.LEARNER and rig.node.term == 3
    reply = rig.take(rpc.APPEND_REPLY)[0][1]
    assert reply["success"] is True and reply["match_index"] == 1


def test_learner_cannot_be_in_voter_set_and_voter_must_be():
    with pytest.raises(ValueError):
        RaftNode("n1", ["n1", "n2"], MemoryStorage(), lambda d, m: None, lambda e: None,
                 __import__("random").Random(0), learner=True)
    with pytest.raises(ValueError):
        RaftNode("n9", ["n1", "n2"], MemoryStorage(), lambda d, m: None, lambda e: None,
                 __import__("random").Random(0))


def test_config_validation():
    with pytest.raises(ValueError):
        Rig(config=RaftConfig(heartbeat_ms=600))
    with pytest.raises(ValueError):
        Rig(config=RaftConfig(election_timeout_min_ms=900, election_timeout_max_ms=800))


@pytest.mark.parametrize("n,quorum", [(1, 1), (2, 2), (3, 2), (4, 3), (5, 3), (7, 4)])
def test_quorum_is_floor_half_plus_one(n: int, quorum: int):
    voters = [f"n{i}" for i in range(1, n + 1)]
    assert Rig(voters=voters).node.quorum == quorum


def test_single_voter_elects_itself_and_commits_alone():
    rig = Rig(voters=["n1"])
    rig.node.tick(2000)
    assert rig.node.role is Role.LEADER
    assert rig.node.commit_index == 1  # its own NOOP
    assert rig.node.propose("SET", {"key": "a", "value": 1}, "r1", 2001) == 2
    assert rig.node.commit_index == 2
    assert [e.type for e in rig.applied] == ["NOOP", "SET"]


def test_four_voters_need_three_votes():
    voters = ["n1", "n2", "n3", "n4"]
    rig = Rig(voters=voters)
    rig.node.campaign(0)
    for d, m in rig.take(rpc.REQUEST_VOTE)[:1]:  # self + 1 pre-vote = 2 < 3
        rig.node.receive(d, rpc.vote(d, "x", m["req_id"], 1, True, True), 1)
    assert rig.node.term == 0
    rig.node.receive("n3", rpc.vote("n3", "x", None, 1, True, True), 1)
    assert rig.node.term == 1 and rig.node.role is Role.CANDIDATE
    rig.node.receive("n2", rpc.vote("n2", "x", None, 1, True, False), 2)
    assert rig.node.role is Role.CANDIDATE  # 2 of 4 is not a majority
    rig.node.receive("n3", rpc.vote("n3", "x", None, 1, True, False), 2)
    assert rig.node.role is Role.LEADER


def test_election_timer_is_drawn_from_configured_range():
    cfg = RaftConfig(election_timeout_min_ms=500, election_timeout_max_ms=1000)
    deadlines = set()
    for seed in range(60):
        rig = Rig(seed=seed, config=cfg, now=1000)
        deadlines.add(rig.node._election_deadline - 1000)
    assert min(deadlines) >= 500 and max(deadlines) <= 1000
    assert len(deadlines) > 20  # genuinely randomised, not constant
