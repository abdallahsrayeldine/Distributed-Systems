"""Regression for ISSUE-102: tests that pin behaviour a mutation run showed was unguarded.

Four mutants survived the first test suite: overwriting `first_bid` on a repeat bid, ordering
fallback candidates by username instead of first-bid index, treating `"increment": null` as
INVALID, and dropping `payments` / `candidates` / `first_bid` from the canonical dump. They change
who is charged when the winner cannot pay, or hide a replica divergence from the checker. Flow:
CLOSE builds the candidate order, SETTLE falls through it, the digest lets the checker compare
nodes. These tests pass on the correct code and fail on each mutant.
"""
from __future__ import annotations

import pytest

from bidraft.state_machine import results
from tests.unit.state_machine.helpers import DURATION, T0, Harness

DEADLINE = T0 + DURATION


def _tied_history() -> Harness:
    """zed bids 20 first, bob MAX 60 leads, zed MAX 60 ties, amy MAX 100 overtakes."""
    h = Harness().started(start_price=10)
    h.bid("zed", 20)
    h.maxbid("bob", 60)
    h.maxbid("zed", 60)  # repeat bidder: first_bid must stay at the index of the first BID
    h.maxbid("amy", 100)
    return h


@pytest.mark.regression
def test_tied_fallback_candidates_ordered_by_earliest_first_bid():
    h = _tied_history()
    assert h.state.auctions["a1"].first_bid["zed"] < h.state.auctions["a1"].first_bid["bob"]
    h.close(ts=DEADLINE)
    # amy leads; zed and bob tie at 60 and zed bid first, even though "bob" sorts before "zed".
    assert h.state.auctions["a1"].candidates == ["amy", "zed", "bob"]


@pytest.mark.regression
def test_repeat_bid_keeps_original_first_bid_index():
    h = Harness().started(start_price=10)
    first = h.bid("zed", 20)
    assert first.ok
    index_of_first = h.index
    h.maxbid("bob", 60)
    h.maxbid("zed", 70)
    assert h.state.auctions["a1"].first_bid["zed"] == index_of_first


@pytest.mark.regression
def test_fallback_charges_the_earliest_tied_bidder_when_winner_cannot_pay():
    h = _tied_history()
    h.deposit("zed", 500)
    h.deposit("bob", 500)
    h.close(ts=DEADLINE)
    assert h.settle(attempt=0).code == results.SETTLE_RETRY  # amy has no credits
    r = h.settle(attempt=1)
    assert r.ok and r.data["winner"] == "zed" and r.data["price"] == 60
    assert h.state.balance("bob") == 500


@pytest.mark.regression
def test_create_auction_with_null_increment_uses_default():
    h = Harness()
    r = h.apply(
        "CREATE_AUCTION",
        {"seller": "s", "item": "i", "start_price": 5, "duration_ms": 1000, "increment": None},
    )
    assert r.ok
    assert h.auction()["increment"] == 1


@pytest.mark.regression
@pytest.mark.parametrize("field", ["candidates", "first_bid", "payments"])
def test_digest_covers_fallback_order_and_payment_table(field: str):
    """Two states that differ only in this field must not share a digest."""
    a, b = _tied_history(), _tied_history()
    for h in (a, b):
        h.deposit("zed", 500)
        h.close(ts=DEADLINE)
        h.settle(attempt=0)  # amy cannot pay: records a payment and advances the attempt
    assert a.state.digest() == b.state.digest()
    if field == "candidates":
        b.state.auctions["a1"].candidates.reverse()
    elif field == "first_bid":
        b.state.auctions["a1"].first_bid["zed"] += 1
    else:
        b.state.payments.pop("pay-a1-0")
    assert a.state.digest() != b.state.digest()
