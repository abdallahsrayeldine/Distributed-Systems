"""Bid acceptance and proxy pricing (CONTRACTS.md 3.2): first bid, proxy outbid, ties, leader
raising their maximum, manual vs proxy pricing, price caps and the pure ``evaluate_bid``."""
from __future__ import annotations

import pytest

from bidraft.state_machine import results
from bidraft.state_machine.model import KIND_BID, KIND_MAX_BID, Auction
from bidraft.state_machine.proxy import BidDecision, Rejection, evaluate_bid, min_next_bid
from tests.unit.state_machine.helpers import Harness

pytestmark = pytest.mark.unit

# (kind, user, value) -> expected (code, leader, price) ; start_price 10, increment 1
SCRIPT = [
    ("MAX", "alice", 50, "OK", "alice", 10),       # first proxy bid: price stays at the reserve
    ("MAX", "bob", 30, "OK", "alice", 31),         # outbid by proxy: second max + inc
    ("MAX", "carol", 50, "OK", "alice", 50),       # tie: earlier bidder keeps the lead, price = M
    ("BID", "dave", 50, "BID_TOO_LOW", "alice", 50),   # needs price + inc = 51
    ("MAX", "bob", 80, "OK", "bob", 51),           # overtakes: min(80, M + inc)
    ("BID", "alice", 52, "OK", "bob", 53),         # manual bid below leader's max lifts the price
    ("MAX", "bob", 90, "OK", "bob", 53),           # leader raises own max: price unchanged
    ("MAX", "bob", 90, "NOT_HIGHER", "bob", 53),
    ("BID", "dave", 90, "OK", "bob", 90),          # tie at 90: leader stays, price = 90
    ("BID", "erin", 91, "OK", "erin", 91),         # manual overtake pays exactly what it bid
    ("MAX", "frank", 200, "OK", "frank", 92),      # proxy overtake: min(200, 91 + 1)
]


def test_scripted_auction_prices_and_leaders():
    h = Harness().started(start_price=10)
    for kind, user, value, code, leader, price in SCRIPT:
        r = h.maxbid(user, value) if kind == "MAX" else h.bid(user, value)
        assert r.code == code, (kind, user, value, r)
        view = h.auction()
        assert (view["leader"], view["price"]) == (leader, price), (kind, user, value, view)


def test_result_data_fields():
    h = Harness().started(start_price=10)
    r = h.maxbid("alice", 40)
    assert r.ok and r.code == "OK"
    assert r.data == {
        "auction_id": "a1", "price": 10, "leader": "alice", "leading": True,
        "deadline": h.deadline(), "extended": False,
    }
    r = h.maxbid("bob", 20)
    assert r.data["leading"] is False and r.data["leader"] == "alice" and r.data["price"] == 21


@pytest.mark.parametrize("kind,expected_price", [("BID", 30), ("MAX_BID", 10)])
def test_first_bid_manual_pays_amount_proxy_pays_reserve(kind: str, expected_price: int):
    h = Harness().started(start_price=10)
    r = h.bid("alice", 30) if kind == "BID" else h.maxbid("alice", 30)
    assert r.ok and r.data["price"] == expected_price
    assert h.auction()["price"] == expected_price


@pytest.mark.parametrize("first", [9, 1])
def test_first_bid_below_reserve_rejected(first: int):
    h = Harness().started(start_price=10)
    assert h.bid("alice", first).code == results.BID_TOO_LOW
    assert h.auction()["leader"] is None


def test_first_bid_exactly_reserve_accepted():
    h = Harness().started(start_price=10)
    r = h.bid("alice", 10)
    assert r.ok and h.auction()["price"] == 10


@pytest.mark.parametrize(
    "second_kind,expected_price",
    [("BID", 100), ("MAX_BID", 21)],
)
def test_manual_vs_proxy_pricing_when_overtaking(second_kind: str, expected_price: int):
    h = Harness().started(start_price=10)
    h.bid("alice", 20)
    r = h.bid("bob", 100) if second_kind == "BID" else h.maxbid("bob", 100)
    assert r.ok and r.data["leader"] == "bob"
    assert r.data["price"] == expected_price


@pytest.mark.parametrize("kind", ["BID", "MAX_BID"])
def test_below_leader_max_price_is_value_plus_increment_capped_at_max(kind: str):
    h = Harness().started(start_price=10, increment=5)
    h.maxbid("alice", 100)
    h.apply(kind, {"auction_id": "a1", "user": "bob",
                   **({"amount": 50} if kind == "BID" else {"max": 50})})
    assert h.auction()["price"] == 55 and h.auction()["leader"] == "alice"
    # 98 < 100 but 98 + 5 would exceed the leader's maximum: price is capped at 100.
    h.apply(kind, {"auction_id": "a1", "user": "carol",
                   **({"amount": 98} if kind == "BID" else {"max": 98})})
    assert h.auction()["price"] == 100 and h.auction()["leader"] == "alice"


def test_tie_goes_to_the_earlier_bidder_even_if_the_other_bid_first_originally():
    h = Harness().started(start_price=10)
    h.maxbid("bob", 30)           # bob bids first...
    h.maxbid("alice", 60)         # ...alice overtakes
    r = h.maxbid("bob", 60)       # bob ties alice's max: alice reached it first
    assert r.ok and r.data["leader"] == "alice" and r.data["price"] == 60
    assert r.data["leading"] is False


def test_leader_raising_own_max_keeps_price_and_records_the_bid():
    h = Harness().started(start_price=10)
    h.maxbid("alice", 40)
    h.maxbid("bob", 20)  # price 21
    r = h.maxbid("alice", 70)
    assert r.ok and r.data["price"] == 21 and r.data["leader"] == "alice"
    view = h.auction()
    assert [b["user"] for b in view["bids"]] == ["alice", "bob", "alice"]
    assert view["bids"][-1]["price_after"] == 21
    # the new ceiling is effective: bob needs more than 70 to overtake
    assert h.maxbid("bob", 70).data["leader"] == "alice"
    assert h.maxbid("bob", 71).data["leader"] == "bob"


def test_leader_manual_rebid_above_max_raises_max_without_price_change():
    h = Harness().started(start_price=10)
    h.bid("alice", 30)
    r = h.bid("alice", 45)
    assert r.ok and r.data["price"] == 30 and r.data["leading"] is True


def test_non_leader_below_min_bid_is_too_low_even_if_above_own_old_bid():
    h = Harness().started(start_price=10, increment=3)
    h.maxbid("alice", 100)
    h.maxbid("bob", 20)       # price 23
    r = h.maxbid("bob", 25)   # needs >= 26
    assert r.code == results.BID_TOO_LOW and r.data["min_bid"] == 26
    assert h.maxbid("bob", 26).ok


def test_price_never_above_winners_max_across_many_pairs():
    for inc in (1, 2, 7):
        for m1 in (20, 21, 33):
            for m2 in (20, 21, 33, 40):
                h = Harness().started(start_price=10, increment=inc)
                h.maxbid("a", m1)
                r = h.maxbid("b", m2)
                a = h.auction()
                if r.ok:
                    leader_max = max(m1, m2)
                    assert a["price"] <= leader_max
                    if m1 != m2 and min(m1, m2) + inc <= leader_max:
                        assert a["price"] == min(m1, m2) + inc  # second max + inc


def test_increment_defaults_to_one_and_is_per_auction():
    h = Harness()
    h.create()
    h.create(increment=25)
    assert h.auction("a1")["increment"] == 1 and h.auction("a2")["increment"] == 25
    h.bid("alice", 10, auction_id="a2")
    assert h.bid("bob", 34, auction_id="a2").code == results.BID_TOO_LOW  # needs 35
    assert h.bid("bob", 35, auction_id="a2").ok


def test_bid_history_records_kind_value_ts_and_price_after():
    h = Harness().started(start_price=10)
    h.maxbid("alice", 40, ts=h.ts + 5)
    h.bid("bob", 12, ts=h.ts + 5)
    bids = h.auction()["bids"]
    assert [(b["user"], b["kind"], b["value"], b["price_after"]) for b in bids] == [
        ("alice", "MAX_BID", None, 10),   # the maximum is secret (ISSUE-103)
        ("bob", "BID", 12, 13)]
    assert all(set(b) == {"index", "user", "kind", "value", "ts", "price_after"} for b in bids)


def test_public_view_has_exactly_the_contract_fields():
    h = Harness().started(start_price=10)
    h.maxbid("alice", 4242)
    assert set(h.auction()) == {
        "id", "seller", "item", "start_price", "increment", "status", "price", "leader",
        "deadline", "bids", "outcome",
    }


# ---- pure evaluate_bid ---------------------------------------------------------------------

def _auction(**kw) -> Auction:
    base = dict(id="a1", seller="s", item="i", start_price=10, increment=2, deadline=10**9,
                created_index=1, price=10)
    base.update(kw)
    return Auction(**base)  # type: ignore[arg-type]


def test_min_next_bid():
    a = _auction()
    assert min_next_bid(a) == 10
    a.leader, a.price, a.max = "x", 14, {"x": 30}
    assert min_next_bid(a) == 16


def test_evaluate_bid_below_max_keeps_leader_and_returns_a_decision():
    a = _auction()
    a.leader, a.price, a.max = "x", 14, {"x": 30}
    d = evaluate_bid(a, "y", KIND_BID, 16)
    assert isinstance(d, BidDecision) and d.leader == "x" and d.price == 18  # min(30, 16 + 2)
    assert d.standing == 16


def test_evaluate_bid_rejection_carries_data_and_does_not_mutate():
    a = _auction()
    a.leader, a.price, a.max = "x", 14, {"x": 30}
    snapshot = a.to_dict()
    r = evaluate_bid(a, "y", KIND_MAX_BID, 15)
    assert isinstance(r, Rejection) and r.code == results.BID_TOO_LOW
    assert r.data == {"price": 14, "min_bid": 16}
    evaluate_bid(a, "y", KIND_MAX_BID, 99)
    assert a.to_dict() == snapshot
