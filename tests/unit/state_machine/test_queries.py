"""Query helpers the leader and gateway use: ``auctions_due``, ``pending_settlements``,
``get_auction``, ``list_auctions``, ``balance`` (CONTRACTS.md section 3), plus a full lifecycle."""
from __future__ import annotations

import pytest

from tests.unit.state_machine.helpers import DURATION, T0, Harness

pytestmark = pytest.mark.unit

D = T0 + DURATION


def test_auctions_due_is_open_and_deadline_reached_in_creation_order():
    h = Harness()
    h.create(duration_ms=300)   # a1: T0+300
    h.create(duration_ms=100)   # a2: T0+100
    h.create(duration_ms=300)   # a3: T0+300
    assert h.state.auctions_due(T0 + 99) == []
    assert h.state.auctions_due(T0 + 100) == ["a2"]            # deadline <= now is due
    assert h.state.auctions_due(T0 + 300) == ["a1", "a2", "a3"]
    h.close("a2", ts=T0 + 300)
    assert h.state.auctions_due(T0 + 300) == ["a1", "a3"]      # closed ones are no longer due


def test_auction_with_an_extended_deadline_is_not_due_at_the_old_one():
    h = Harness().started()
    h.bid("alice", 20, ts=D - 10)
    assert h.state.auctions_due(D) == []
    assert h.state.auctions_due(h.deadline()) == ["a1"]


def test_pending_settlements_lists_closed_auctions_with_current_attempt():
    h = Harness()
    for _ in range(3):
        h.create()
    h.deposit("bob", 100)
    h.maxbid("alice", 50, auction_id="a1")
    h.maxbid("bob", 30, auction_id="a2")
    assert h.state.pending_settlements() == []
    for aid in ("a1", "a2", "a3"):
        h.close(aid, ts=D)
    assert h.state.pending_settlements() == [("a1", 0), ("a2", 0)]  # a3 had no bids: unsold
    h.settle("a1")  # alice has no money: chain of one -> unsold
    assert h.state.pending_settlements() == [("a2", 0)]
    h.settle("a2")
    assert h.state.pending_settlements() == []


def test_get_auction_unknown_is_none_and_views_are_copies():
    h = Harness().started()
    assert h.state.get_auction("a2") is None
    view = h.auction()
    view["bids"].append("junk")
    view["status"] = "hacked"
    assert h.auction()["status"] == "open" and h.auction()["bids"] == []


def test_list_auctions_in_creation_order_with_all_statuses():
    h = Harness()
    for _ in range(11):
        h.create()
    ids = [a["id"] for a in h.state.list_auctions()]
    assert ids == [f"a{i}" for i in range(1, 12)]  # numeric order, not "a10" < "a2"
    assert {a["status"] for a in h.state.list_auctions()} == {"open"}


def test_new_auction_before_any_bid_shows_start_price_and_no_leader():
    h = Harness().started(start_price=25)
    v = h.auction()
    assert (v["price"], v["leader"], v["bids"], v["outcome"], v["status"]) == (
        25, None, [], None, "open")
    assert v["deadline"] == D and v["increment"] == 1 and v["seller"] == "seller"


def test_create_auction_event_and_data():
    h = Harness()
    r = h.create(start_price=7, increment=3, item="lamp")
    assert r.data == {"auction_id": "a1", "deadline": D}
    assert r.events == [{"type": "AUCTION_CREATED", "index": 1, "ts": T0, "auction_id": "a1",
                         "seller": "seller", "item": "lamp", "start_price": 7, "increment": 3,
                         "deadline": D}]


def test_full_lifecycle_with_anti_sniping_close_and_fallback_settlement():
    h = Harness()
    h.create(seller="sue", item="clock", start_price=10, duration_ms=120_000)
    h.deposit("amy", 30)
    h.deposit("ben", 500)
    assert h.maxbid("amy", 100, ts=T0 + 10_000).data["price"] == 10
    assert h.maxbid("ben", 40, ts=T0 + 20_000).data["price"] == 41
    snipe = h.bid("ben", 90, ts=T0 + 119_000)           # inside the last minute
    assert snipe.data["extended"] and snipe.data["leader"] == "amy" and snipe.data["price"] == 91
    new_deadline = T0 + 119_000 + 60_000
    assert h.state.auctions_due(T0 + 120_000) == []
    assert h.close(ts=T0 + 120_000).code == "TOO_EARLY"
    assert h.bid("ben", 200, ts=new_deadline).code == "AUCTION_CLOSED"
    assert h.close(ts=new_deadline).ok
    assert h.state.pending_settlements() == [("a1", 0)]
    assert h.settle().code == "SETTLE_RETRY"             # amy owes 91 but has 30
    final = h.settle(attempt=1)                          # ben pays his own highest amount: 90
    assert final.data["winner"] == "ben" and final.data["price"] == 90
    assert (h.state.balance("amy"), h.state.balance("ben"), h.state.balance("sue")) == (30, 410, 90)
    assert h.auction()["outcome"] == {"winner": "ben", "price": 90, "attempt": 1}
