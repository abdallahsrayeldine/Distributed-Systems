"""Every error code of CONTRACTS.md 3.2-3.5, table-driven.

Checks the code, ``ok=False``, empty events, the data the contract promises, and that the state
(apart from the idempotency table) is untouched by a rejection.
"""
from __future__ import annotations

from typing import Any

import pytest

from bidraft.state_machine import results
from tests.unit.state_machine.helpers import DURATION, T0, Harness, core

pytestmark = pytest.mark.unit


def _with_bid() -> Harness:
    h = Harness().started(start_price=10, increment=2)
    assert h.maxbid("alice", 50).ok
    return h


@pytest.mark.parametrize(
    "etype,data",
    [
        ("DEPOSIT", {}),
        ("DEPOSIT", {"user": "a"}),
        ("DEPOSIT", {"user": "a", "amount": 0}),
        ("DEPOSIT", {"user": "a", "amount": -5}),
        ("DEPOSIT", {"user": "a", "amount": 1.5}),
        ("DEPOSIT", {"user": "a", "amount": "5"}),
        ("DEPOSIT", {"user": "a", "amount": True}),
        ("DEPOSIT", {"user": "", "amount": 5}),
        ("DEPOSIT", {"user": 7, "amount": 5}),
        ("CREATE_AUCTION", {}),
        ("CREATE_AUCTION", {"seller": "s", "item": "i", "start_price": 0, "duration_ms": 10}),
        ("CREATE_AUCTION", {"seller": "s", "item": "i", "start_price": 5, "duration_ms": 0}),
        ("CREATE_AUCTION", {"seller": "s", "item": "i", "start_price": 5, "duration_ms": 1.0}),
        ("CREATE_AUCTION", {"seller": "s", "item": "", "start_price": 5, "duration_ms": 10}),
        ("CREATE_AUCTION", {"seller": "", "item": "i", "start_price": 5, "duration_ms": 10}),
        ("CREATE_AUCTION", {"item": "i", "start_price": 5, "duration_ms": 10}),
        ("CREATE_AUCTION",
         {"seller": "s", "item": "i", "start_price": 5, "duration_ms": 10, "increment": 0}),
        ("CREATE_AUCTION",
         {"seller": "s", "item": "i", "start_price": 5, "duration_ms": 10, "increment": "1"}),
        ("BID", {}),
        ("BID", {"auction_id": "a1", "user": "u"}),
        ("BID", {"auction_id": "a1", "user": "u", "amount": 0}),
        ("BID", {"auction_id": "a1", "user": "u", "amount": -3}),
        ("BID", {"auction_id": "a1", "user": "u", "amount": 2.5}),
        ("BID", {"auction_id": "a1", "user": "u", "amount": False}),
        ("BID", {"auction_id": "a1", "user": "", "amount": 12}),
        ("BID", {"user": "u", "amount": 12}),
        ("BID", {"auction_id": "a1", "user": "u", "max": 12}),  # wrong field for the type
        ("MAX_BID", {"auction_id": "a1", "user": "u", "amount": 12}),  # wrong field for the type
        ("MAX_BID", {"auction_id": "a1", "user": "u", "max": 0}),
        ("MAX_BID", {"auction_id": "a1", "user": "u", "max": "12"}),
        ("CLOSE", {}),
        ("CLOSE", {"auction_id": ""}),
        ("CLOSE", {"auction_id": 3}),
        ("SETTLE", {}),
        ("SETTLE", {"auction_id": "a1", "attempt": 0}),
        ("SETTLE", {"auction_id": "a1", "attempt": -1, "payment_id": "pay-a1--1"}),
        ("SETTLE", {"auction_id": "a1", "attempt": "0", "payment_id": "pay-a1-0"}),
        ("SETTLE", {"auction_id": "a1", "attempt": 0, "payment_id": "wrong"}),
        ("SETTLE", {"auction_id": "a1", "attempt": 1, "payment_id": "pay-a1-0"}),
        ("EXTEND", {"auction_id": "a1"}),  # reserved, unused (V07)
        ("NO_SUCH_TYPE", {}),
    ],
)
def test_invalid_payload_is_rejected_without_state_change(etype: str, data: dict[str, Any]):
    h = _with_bid()
    before = core(h.state)
    r = h.apply(etype, data)
    assert (r.ok, r.code, r.events) == (False, results.INVALID, [])
    assert core(h.state) == before


@pytest.mark.parametrize("etype,data", [
    ("BID", {"auction_id": "a9", "user": "u", "amount": 5}),
    ("MAX_BID", {"auction_id": "a9", "user": "u", "max": 5}),
    ("CLOSE", {"auction_id": "a9"}),
    ("SETTLE", {"auction_id": "a9", "attempt": 0, "payment_id": "pay-a9-0"}),
])
def test_auction_not_found(etype: str, data: dict[str, Any]):
    h = _with_bid()
    before = core(h.state)
    r = h.apply(etype, data)
    assert (r.ok, r.code, r.events) == (False, results.AUCTION_NOT_FOUND, [])
    assert core(h.state) == before


def test_auction_closed_because_status_is_not_open():
    h = _with_bid()
    h.close(ts=T0 + DURATION)
    before = core(h.state)
    r = h.bid("bob", 99)
    assert (r.ok, r.code, r.events) == (False, results.AUCTION_CLOSED, [])
    r = h.maxbid("bob", 99)
    assert r.code == results.AUCTION_CLOSED
    assert core(h.state) == before


def test_auction_closed_because_ts_reached_deadline_before_close_entry():
    h = _with_bid()
    before = core(h.state)
    r = h.bid("bob", 60, ts=T0 + DURATION)  # exactly at the deadline, no CLOSE in the log yet
    assert (r.ok, r.code) == (False, results.AUCTION_CLOSED)
    assert core(h.state) == before


def test_bid_too_low_before_first_bid_reports_start_price():
    h = Harness().started(start_price=10)
    before = core(h.state)
    r = h.bid("bob", 9)
    assert (r.ok, r.code, r.events) == (False, results.BID_TOO_LOW, [])
    assert r.data["price"] == 10 and r.data["min_bid"] == 10
    assert core(h.state) == before


def test_bid_too_low_after_first_bid_reports_price_and_min_bid():
    h = _with_bid()  # price 10, increment 2
    before = core(h.state)
    r = h.bid("bob", 11)  # needs >= 12
    assert (r.ok, r.code, r.events) == (False, results.BID_TOO_LOW, [])
    assert r.data["price"] == 10 and r.data["min_bid"] == 12
    assert core(h.state) == before


def test_not_higher_when_leader_rebids_at_or_below_own_max():
    h = _with_bid()
    before = core(h.state)
    for amount in (50, 49, 10):
        r = h.maxbid("alice", amount)
        assert (r.ok, r.code, r.events) == (False, results.NOT_HIGHER, [])
    assert h.bid("alice", 50).code == results.NOT_HIGHER
    assert core(h.state) == before


def test_seller_cannot_bid():
    h = _with_bid()
    before = core(h.state)
    r = h.bid("seller", 70)
    assert (r.ok, r.code, r.events) == (False, results.SELLER_CANNOT_BID, [])
    assert h.maxbid("seller", 70).code == results.SELLER_CANNOT_BID
    assert core(h.state) == before


def test_too_early_when_deadline_was_extended_after_the_leader_decided_to_close():
    h = _with_bid()
    h.bid("bob", 60, ts=T0 + DURATION - 1_000)  # within the window: deadline moves later
    new_deadline = h.deadline()
    assert new_deadline > T0 + DURATION
    before = core(h.state)
    r = h.close(ts=T0 + DURATION)  # the old deadline
    assert (r.ok, r.code, r.events) == (False, results.TOO_EARLY, [])
    assert core(h.state) == before


def test_close_on_closed_auction_is_auction_closed():
    h = _with_bid()
    assert h.close(ts=T0 + DURATION).ok
    r = h.close(req_id="close:a1:again", ts=T0 + DURATION + 5)
    assert (r.ok, r.code) == (False, results.AUCTION_CLOSED)


def test_settle_on_open_auction_is_not_closed():
    h = _with_bid()
    before = core(h.state)
    r = h.settle()
    assert (r.ok, r.code, r.events) == (False, results.NOT_CLOSED, [])
    assert core(h.state) == before


def test_stale_attempt_changes_nothing():
    h = _with_bid()
    h.deposit("alice", 1)  # alice cannot pay 10, bob is not a candidate: chain of one
    h.close(ts=T0 + DURATION)
    before = core(h.state)
    r = h.settle(attempt=3, payment_id="pay-a1-3")
    assert (r.ok, r.code, r.events) == (False, results.STALE_ATTEMPT, [])
    assert core(h.state) == before


def test_settle_on_finished_auction_with_new_payment_id_is_stale():
    h = _with_bid()
    h.deposit("alice", 100)
    h.close(ts=T0 + DURATION)
    assert h.settle().ok
    r = h.settle(attempt=1, payment_id="pay-a1-1")
    assert (r.ok, r.code) == (False, results.STALE_ATTEMPT)


def test_rejection_is_remembered_for_idempotency_except_retryable_ones():
    h = _with_bid()
    first = h.bid("bob", 11, req_id="same")
    assert first.code == results.BID_TOO_LOW
    again = h.bid("bob", 500, req_id="same")  # would be valid, but the id was already answered
    assert (again.code, again.duplicate) == (results.BID_TOO_LOW, True)
    h.bid("bob", 60, req_id="x", ts=T0 + DURATION - 1)  # extend
    assert h.close(ts=T0 + DURATION).code == results.TOO_EARLY
    assert "close:a1" not in h.state.requests  # TOO_EARLY must not poison the deterministic id
    assert h.close(ts=h.deadline()).ok  # the retry at the new deadline succeeds
