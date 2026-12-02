"""SETTLE (CONTRACTS.md 3.5, decisions D09/D15): payment, fallback to the next candidate,
unsold outcomes, stale attempts, duplicate payment ids and money conservation."""
from __future__ import annotations

import pytest

from bidraft.state_machine import results
from tests.unit.state_machine.helpers import DURATION, T0, Harness, total_credits

pytestmark = pytest.mark.unit

D = T0 + DURATION


def _closed(prices: dict[str, int], funds: dict[str, int]) -> Harness:
    """Auction a1 (seller 'seller', start 10) with proxy bids ``prices``, funded, then closed."""
    h = Harness().started(start_price=10)
    for user, amount in funds.items():
        h.deposit(user, amount)
    for user, m in prices.items():
        assert h.maxbid(user, m).ok, (user, m)
    assert h.close(ts=D).ok
    return h


def test_settle_success_charges_winner_and_credits_seller():
    h = _closed({"alice": 100, "bob": 60}, {"alice": 200, "bob": 200})
    total = total_credits(h.state)
    r = h.settle()
    assert r.ok and r.code == results.OK
    assert r.data == {"auction_id": "a1", "status": "settled", "winner": "alice",
                      "price": 61, "attempt": 0}
    assert h.state.balance("alice") == 139 and h.state.balance("seller") == 61
    assert h.state.balance("bob") == 200  # runner-up pays nothing
    assert total_credits(h.state) == total
    view = h.auction()
    assert view["status"] == "settled"
    assert view["outcome"] == {"winner": "alice", "price": 61, "attempt": 0}
    assert [e["type"] for e in r.events] == ["SETTLED"]
    ev = r.events[0]
    assert (ev["winner"], ev["price"], ev["auction_id"]) == ("alice", 61, "a1")
    assert ev["index"] == h.index
    assert h.state.pending_settlements() == []


def test_settle_with_exactly_enough_balance():
    h = _closed({"alice": 100, "bob": 60}, {"alice": 61})
    assert h.settle().ok
    assert h.state.balance("alice") == 0 and h.state.balance("seller") == 61


def test_insufficient_funds_falls_back_to_next_candidate_paying_their_own_max():
    h = _closed({"carol": 40, "bob": 60, "alice": 100}, {"alice": 50, "bob": 70, "carol": 500})
    total = total_credits(h.state)
    r0 = h.settle()  # alice owes 61 but has 50
    assert (r0.ok, r0.code, r0.events) == (True, results.SETTLE_RETRY, [])
    assert r0.data["attempt"] == 1
    assert h.state.pending_settlements() == [("a1", 1)]
    assert h.state.balance("alice") == 50  # nothing taken
    r1 = h.settle(attempt=1)  # bob pays his own max (60), not the old price of 61
    assert r1.ok and r1.code == results.OK
    assert r1.data["winner"] == "bob" and r1.data["price"] == 60 and r1.data["attempt"] == 1
    assert h.state.balance("bob") == 10 and h.state.balance("seller") == 60
    assert h.auction()["outcome"] == {"winner": "bob", "price": 60, "attempt": 1}
    assert h.state.balance("carol") == 500
    assert total_credits(h.state) == total


def test_fallback_skips_candidates_who_also_cannot_pay():
    h = _closed({"carol": 40, "bob": 60, "alice": 100}, {"carol": 40})
    assert h.settle(attempt=0).code == results.SETTLE_RETRY
    assert h.settle(attempt=1).code == results.SETTLE_RETRY
    r = h.settle(attempt=2)
    assert r.ok and r.data["winner"] == "carol" and r.data["price"] == 40
    assert h.state.balance("carol") == 0 and h.state.balance("seller") == 40


def test_chain_exhausted_makes_the_auction_unsold_and_moves_no_money():
    h = _closed({"alice": 100, "bob": 60}, {"alice": 5, "bob": 5})
    before = dict(h.state.balances)
    assert h.settle(attempt=0).code == results.SETTLE_RETRY
    r = h.settle(attempt=1)
    assert r.ok and r.data["status"] == "unsold"
    assert [e["type"] for e in r.events] == ["UNSOLD"]
    assert h.auction()["status"] == "unsold" and h.auction()["outcome"] is None
    assert h.state.balances == before
    assert h.state.pending_settlements() == []


def test_single_bidder_who_cannot_pay_leaves_the_auction_unsold():
    h = _closed({"alice": 100}, {})
    r = h.settle()
    assert r.ok and r.data["status"] == "unsold" and r.events[0]["type"] == "UNSOLD"
    assert h.state.balance("seller") == 0


def test_stale_attempt_is_rejected_and_changes_nothing():
    h = _closed({"alice": 100, "bob": 60}, {"bob": 100})
    h.settle(attempt=0)  # alice cannot pay -> attempt 1
    before = h.state.to_dict()
    r = h.settle(attempt=2, payment_id="pay-a1-2")
    assert (r.ok, r.code, r.events) == (False, results.STALE_ATTEMPT, [])
    assert r.data["ahead"] is True
    assert h.state.to_dict() == before  # an attempt that is still ahead is not even remembered


def test_attempt_that_was_ahead_succeeds_once_it_is_current_with_the_same_req_id():
    h = _closed({"carol": 40, "bob": 60, "alice": 100}, {"carol": 500})
    assert h.settle(attempt=2).code == results.STALE_ATTEMPT  # too early: attempt is 0
    assert h.settle(attempt=0).code == results.SETTLE_RETRY
    assert h.settle(attempt=1).code == results.SETTLE_RETRY
    r = h.settle(attempt=2)  # same req_id "settle:a1:2" as the rejected one
    assert r.ok and not r.duplicate and r.data["winner"] == "carol"


def test_stale_behind_attempt_is_remembered():
    h = _closed({"bob": 60, "alice": 100}, {"bob": 500})
    h.settle(attempt=0)
    r = h.settle(attempt=0, payment_id="pay-a1-0", req_id="old")
    assert r.duplicate  # payment id already applied


def test_duplicate_payment_id_with_a_new_req_id_returns_stored_result():
    h = _closed({"alice": 100, "bob": 60}, {"alice": 500})
    first = h.settle()
    balances = dict(h.state.balances)
    again = h.settle(req_id="another-request")  # same payment id pay-a1-0
    assert again.duplicate and again.ok and again.events == []
    assert again.data == first.data and again.code == first.code
    assert h.state.balances == balances


def test_duplicate_payment_after_retry_returns_the_retry_answer():
    h = _closed({"alice": 100, "bob": 60}, {"bob": 500})
    first = h.settle()
    assert first.code == results.SETTLE_RETRY
    again = h.settle(req_id="x")
    assert again.duplicate and again.code == results.SETTLE_RETRY
    assert h.auction()["status"] == "closed"  # not advanced a second time
    assert h.state.auctions["a1"].attempt == 1


def test_same_settle_req_id_twice_is_idempotent():
    h = _closed({"alice": 100}, {"alice": 500})
    h.settle()
    digest = h.state.digest()
    again = h.settle()
    assert again.duplicate and h.state.digest() == digest


def test_settling_twice_never_charges_twice():
    h = _closed({"alice": 100}, {"alice": 500})
    h.settle()
    h.settle(req_id="r-again")
    h.settle(attempt=0, payment_id="pay-a1-0", req_id="r-third")
    assert h.state.balance("alice") == 500 - 10 and h.state.balance("seller") == 10


def test_payment_id_must_match_auction_and_attempt():
    h = _closed({"alice": 100}, {"alice": 500})
    r = h.settle(payment_id="pay-a2-0")
    assert r.code == results.INVALID
    assert h.auction()["status"] == "closed"


def test_settle_before_close_is_not_closed_and_after_unsold_close_is_stale():
    h = Harness().started()
    assert h.settle().code == results.NOT_CLOSED
    h.close(ts=D)  # no bids -> unsold
    assert h.settle(req_id="s2").code == results.STALE_ATTEMPT


def test_price_for_attempt_zero_is_the_visible_price_not_the_max():
    h = _closed({"alice": 100}, {"alice": 500})
    assert h.auction()["price"] == 10
    h.settle()
    assert h.state.balance("seller") == 10


def test_seller_balance_accumulates_over_several_auctions():
    h = Harness()
    h.deposit("alice", 1_000)
    h.create()
    h.create()
    h.bid("alice", 30, auction_id="a1")
    h.bid("alice", 50, auction_id="a2")
    h.close("a1", ts=D)
    h.close("a2", ts=D)
    h.settle("a1")
    h.settle("a2")
    assert h.state.balance("seller") == 80 and h.state.balance("alice") == 920


def test_unfunded_deposit_event_and_balance_query():
    h = Harness()
    r = h.deposit("zed", 25)
    assert r.data == {"user": "zed", "balance": 25}
    assert r.events == [{"type": "DEPOSIT", "index": 1, "ts": T0, "user": "zed", "amount": 25,
                         "balance": 25}]
    h.deposit("zed", 5)
    assert h.state.balance("zed") == 30 and h.state.balance("nobody") == 0
