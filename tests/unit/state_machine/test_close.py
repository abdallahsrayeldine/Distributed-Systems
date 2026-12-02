"""CLOSE (CONTRACTS.md 3.4): deadline re-check, no-bid unsold, candidate order, double CLOSE."""
from __future__ import annotations

import pytest

from bidraft.state_machine import results
from tests.unit.state_machine.helpers import DURATION, T0, Harness

pytestmark = pytest.mark.unit

D = T0 + DURATION


def test_close_with_no_bids_marks_unsold_with_closed_and_unsold_events():
    h = Harness().started()
    r = h.close(ts=D)
    assert r.ok and r.code == results.OK
    assert [e["type"] for e in r.events] == ["CLOSED", "UNSOLD"]
    assert all(e["index"] == h.index and e["auction_id"] == "a1" for e in r.events)
    view = h.auction()
    assert view["status"] == "unsold" and view["outcome"] is None and view["leader"] is None
    assert h.state.pending_settlements() == []
    assert h.state.auctions_due(D + 10**6) == []


def test_close_exactly_at_deadline_is_valid_and_one_ms_early_is_too_early():
    h = Harness().started()
    assert h.close(ts=D - 1).code == results.TOO_EARLY
    assert h.auction()["status"] == "open"
    r = h.close(ts=D)  # the same deterministic req_id may be retried (TOO_EARLY not stored)
    assert r.ok and h.auction()["status"] == "unsold"


def test_close_after_extension_is_too_early_until_the_new_deadline():
    h = Harness().started()
    h.maxbid("alice", 20, ts=D - 1_000)
    new = h.deadline()
    assert new == D - 1_000 + 60_000
    assert h.close(ts=D).code == results.TOO_EARLY
    assert h.close(ts=new - 1).code == results.TOO_EARLY
    r = h.close(ts=new)
    assert r.ok and h.auction()["status"] == "closed"


def test_close_with_bids_moves_to_closed_with_attempt_zero_and_leader_first():
    h = Harness().started(start_price=10)
    h.maxbid("alice", 100)
    h.maxbid("bob", 60)
    r = h.close(ts=D)
    assert r.ok and r.data == {
        "auction_id": "a1", "status": "closed", "leader": "alice", "price": 61, "attempt": 0}
    assert [e["type"] for e in r.events] == ["CLOSED"]
    a = h.state.auctions["a1"]
    assert a.candidates == ["alice", "bob"] and a.attempt == 0 and a.outcome is None
    assert h.state.pending_settlements() == [("a1", 0)]


def test_double_close_same_req_id_is_duplicate_and_changes_nothing():
    h = Harness().started()
    h.maxbid("alice", 100)
    first = h.close(ts=D)
    digest = h.state.digest()
    again = h.close(ts=D + 5)
    assert again.duplicate and again.ok and again.code == first.code and again.events == []
    assert again.data == first.data
    assert h.state.digest() == digest


def test_double_close_with_new_req_id_is_auction_closed():
    h = Harness().started()
    h.maxbid("alice", 100)
    h.close(ts=D)
    r = h.close(req_id="other", ts=D + 5)
    assert (r.ok, r.code, r.duplicate) == (False, results.AUCTION_CLOSED, False)


def test_candidates_order_by_max_desc_then_earliest_first_bid():
    h = Harness().started(start_price=10)
    h.maxbid("dan", 30)    # first bid, index 2
    h.maxbid("gus", 30)    # index 3: ties dan's max, dan was first
    h.maxbid("erin", 40)   # index 4
    h.maxbid("fay", 40)    # index 5: ties erin's max, erin was first
    h.maxbid("hal", 80)    # index 6 leader
    h.close(ts=D)
    a = h.state.auctions["a1"]
    assert a.candidates == ["hal", "erin", "fay", "dan", "gus"]


def test_candidate_zero_is_the_leader_even_when_a_tied_rival_bid_first():
    h = Harness().started(start_price=10)
    h.maxbid("early", 20)       # first bidder, low max
    h.maxbid("late", 50)        # overtakes
    h.maxbid("early", 50)       # ties: late keeps the lead although early bid first
    assert h.auction()["leader"] == "late"
    h.close(ts=D)
    assert h.state.auctions["a1"].candidates == ["late", "early"]


def test_close_uses_each_bidders_highest_standing_amount():
    h = Harness().started(start_price=10)
    h.maxbid("alice", 100)
    h.bid("bob", 20)
    h.maxbid("bob", 70)
    h.close(ts=D)
    a = h.state.auctions["a1"]
    assert a.max == {"alice": 100, "bob": 70}


def test_close_emits_closed_event_with_leader_and_price():
    h = Harness().started(start_price=10)
    h.maxbid("alice", 50)
    ev = h.close(ts=D).events[0]
    assert ev == {"type": "CLOSED", "index": h.index, "ts": D, "auction_id": "a1",
                  "status": "closed", "leader": "alice", "price": 10}


def test_closing_one_auction_leaves_others_open():
    h = Harness()
    h.create()
    h.create(duration_ms=3 * DURATION)
    h.close("a1", ts=D)
    assert h.auction("a1")["status"] == "unsold" and h.auction("a2")["status"] == "open"
    assert h.state.auctions_due(D) == []
