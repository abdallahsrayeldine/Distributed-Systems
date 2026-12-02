"""Regression for ISSUE-101: a client req_id must not poison the leader's internal ids.

The idempotency table is keyed by req_id (CONTRACTS.md 3.1) and the leader's own entries use
`close:<aid>` and `settle:<aid>:<attempt>`. A client request that reused such an id (any type,
accepted or rejected) was stored first, so the leader's real CLOSE/SETTLE came back as a stored
duplicate, changed nothing, and `auctions_due()` listed the auction forever. Flow: gateway ->
propose -> AuctionState.apply. The state machine now refuses reserved ids on foreign entry types
(INVALID, not stored), so the leader's entries always reach their handler.
"""
from __future__ import annotations

import pytest

from bidraft.state_machine import results
from tests.unit.state_machine.helpers import DURATION, T0, Harness

DEADLINE = T0 + DURATION


def _open_auction() -> Harness:
    h = Harness().started(start_price=10)
    h.deposit("alice", 500)
    return h


@pytest.mark.regression
def test_rejected_bid_with_close_req_id_does_not_block_close():
    h = _open_auction()
    r = h.bid("alice", 1, req_id="close:a1")  # below start_price: would be stored as BID_TOO_LOW
    assert not r.ok
    closed = h.close(ts=DEADLINE)
    assert closed.ok and not closed.duplicate
    assert h.auction()["status"] == "unsold"
    assert h.state.auctions_due(DEADLINE) == []


@pytest.mark.regression
def test_accepted_deposit_with_close_req_id_does_not_block_close():
    h = _open_auction()
    h.bid("alice", 20)
    assert h.deposit("bob", 5, req_id="close:a1").code == results.INVALID
    assert h.state.balance("bob") == 0
    closed = h.close(ts=DEADLINE)
    assert closed.ok and not closed.duplicate
    assert h.auction()["status"] == "closed"
    assert h.state.auctions_due(DEADLINE) == []


@pytest.mark.regression
def test_client_request_with_settle_req_id_does_not_block_settle():
    h = _open_auction()
    h.bid("alice", 20)
    h.close(ts=DEADLINE)
    r = h.deposit("bob", 5, req_id="settle:a1:0")
    assert not r.ok and r.code == results.INVALID
    settled = h.settle()
    assert settled.ok and not settled.duplicate
    assert h.auction()["status"] == "settled"
    assert h.state.pending_settlements() == []


@pytest.mark.regression
def test_reserved_ids_are_not_stored_and_leader_ids_still_idempotent():
    h = _open_auction()
    h.bid("alice", 20)
    h.deposit("bob", 5, req_id="close:a1")
    assert "close:a1" not in h.state.requests
    first = h.close(ts=DEADLINE)
    again = h.close(ts=DEADLINE)
    assert first.ok and again.duplicate and again.code == first.code
    assert "close:a1" in h.state.requests


@pytest.mark.regression
def test_ordinary_client_ids_are_unaffected():
    h = _open_auction()
    r1 = h.deposit("bob", 5, req_id="closet")  # shares only a prefix of letters, no colon
    r2 = h.deposit("bob", 5, req_id="closet")
    assert r1.ok and r2.duplicate
    assert h.state.balance("bob") == 5
