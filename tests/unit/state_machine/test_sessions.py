"""Client sessions (D35, ISSUE-427): exactly-once per `<client>#<seq>` with bounded memory."""
from __future__ import annotations

import pytest

from bidraft.state_machine import AuctionState, results, sessions
from tests.unit.state_machine.helpers import T0, Harness

pytestmark = pytest.mark.unit

C = "alice.0123456789abcdef"


def _deposit(h: Harness, seq: int, amount: int = 5, acked: int | None = None, **kw):
    data = {"user": "alice", "amount": amount}
    if acked is not None:
        data["acked"] = acked
    return h.apply("DEPOSIT", data, req_id=sessions.make_id(C, seq), **kw)


def test_parse_accepts_only_client_hash_positive_number():
    assert sessions.parse("alice.ab#3") == ("alice.ab", 3)
    assert sessions.parse("a#b#12") == ("a#b", 12)
    for bad in ("alice-123-1", "#3", "alice#", "alice#0", "alice#-1", "alice#1x", "alice#٣",
                "close:a1", "alice#" + "9" * 19):
        assert sessions.parse(bad) is None, bad


def test_a_resend_in_the_same_session_is_a_duplicate_and_changes_nothing():
    h = Harness()
    first = _deposit(h, 1)
    again = _deposit(h, 1)
    assert first.ok and again.duplicate and again.data == first.data
    assert h.state.balances["alice"] == 5


def test_the_same_number_in_another_session_is_a_new_request():
    h = Harness()
    _deposit(h, 1)
    h.apply("DEPOSIT", {"user": "alice", "amount": 5}, req_id="alice.ffffffffffffffff#1")
    assert h.state.balances["alice"] == 10


def test_acked_drops_answers_and_an_old_copy_is_refused_not_applied():
    h = Harness()
    _deposit(h, 1)
    _deposit(h, 2, acked=2)              # the client has the answer to 1
    session = h.state.sessions[C]
    assert session.low == 2 and set(session.answers) == {2}
    late = _deposit(h, 1)                # a delayed copy of the first retry
    assert not late.ok and late.code == results.STALE_REQUEST
    assert h.state.balances["alice"] == 10


def test_acked_never_drops_the_answer_to_the_entry_itself():
    h = Harness()
    _deposit(h, 1, acked=99)
    assert h.state.sessions[C].answers.keys() == {1}
    assert _deposit(h, 1).duplicate


def test_acked_that_is_not_an_integer_is_ignored():
    h = Harness()
    _deposit(h, 1)
    _deposit(h, 2, acked=True)    # type: ignore[arg-type]
    h.apply("DEPOSIT", {"user": "alice", "amount": 5, "acked": "2"}, req_id=sessions.make_id(C, 3))
    assert h.state.sessions[C].low == 1


def test_idle_sessions_expire_after_the_ttl_of_log_time():
    h = Harness()
    _deposit(h, 1)
    h.apply("DEPOSIT", {"user": "bob", "amount": 1}, req_id="bob.1#1",
            ts=T0 + sessions.SESSION_TTL_MS)
    assert C in h.state.sessions                     # exactly the TTL: still kept
    h.apply("NOOP", {}, ts=T0 + sessions.SESSION_TTL_MS + 1)
    assert C not in h.state.sessions and "bob.1" in h.state.sessions


def test_using_a_session_keeps_it_alive():
    h = Harness()
    _deposit(h, 1)
    h.apply("DEPOSIT", {"user": "bob", "amount": 1}, req_id="bob.1#1", ts=T0 + 10)
    _deposit(h, 2, ts=T0 + sessions.SESSION_TTL_MS)
    h.apply("NOOP", {}, ts=T0 + sessions.SESSION_TTL_MS + 11)
    assert list(h.state.sessions) == [C]


def test_a_retryable_rejection_is_not_remembered():
    h = Harness()
    h.create()
    req = sessions.make_id(C, 1)
    assert h.apply("SETTLE", {"auction_id": "a1", "attempt": 0, "payment_id": "pay-a1-0"},
                   req_id=req).code == results.NOT_CLOSED
    assert h.state.stored_result(req) is None


def test_stored_result_finds_both_kinds_of_id():
    h = Harness()
    _deposit(h, 1)
    h.deposit("bob", 3, req_id="plain-id")
    assert h.state.stored_result(sessions.make_id(C, 1)) is not None
    assert h.state.stored_result("plain-id") is not None
    assert h.state.stored_result(sessions.make_id(C, 2)) is None
    assert h.state.stored_result("nobody#1") is None


def test_a_state_without_sessions_dumps_as_before():
    h = Harness()
    h.deposit("bob", 3, req_id="plain-id")
    assert "sessions" not in h.state.to_dict()
    _deposit(h, 1)
    assert h.state.to_dict()["sessions"][C]["answers"]["1"]["ok"] is True


def test_two_replicas_applying_the_same_log_agree_on_sessions():
    h = Harness()
    _deposit(h, 1)
    _deposit(h, 2, acked=2)
    _deposit(h, 1)
    h.apply("NOOP", {}, ts=T0 + sessions.SESSION_TTL_MS + 5)
    _deposit(h, 3)
    other = AuctionState()
    for e in h.entries:
        other.apply(e)
    assert other.digest() == h.state.digest()
