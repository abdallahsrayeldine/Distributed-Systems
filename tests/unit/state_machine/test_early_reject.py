"""``AuctionState.early_reject`` (D35, S24): the gateway refuses a bid that can never succeed
before it reaches the log, with the code applying it would give, and never refuses one that
could succeed, even when judged on an older (lagging) copy of the state.
"""
from __future__ import annotations

import copy
import random
from typing import Any

import pytest

from bidraft.state_machine import AuctionState
from tests.unit.state_machine.helpers import DURATION, Harness, core

pytestmark = pytest.mark.unit


def bid_msg(user: str, value: Any, kind: str = "amount", auction_id: str = "a1") -> dict[str, Any]:
    return {"type": "PLACE_BID", "req_id": "x", "auction_id": auction_id, "user": user,
            kind: value}


def code(state: AuctionState, msg: dict[str, Any]) -> str | None:
    r = state.early_reject(str(msg["type"]), msg)
    return None if r is None else r.code


def test_below_the_start_price_and_below_price_plus_increment():
    h = Harness().started(start_price=10, increment=5)
    assert code(h.state, bid_msg("alice", 9)) == "BID_TOO_LOW"
    assert code(h.state, bid_msg("alice", 10)) is None
    assert h.bid("alice", 10).ok
    r = h.state.early_reject("PLACE_BID", bid_msg("bob", 14, "max"))
    assert r is not None and r.code == "BID_TOO_LOW" and r.data["min_bid"] == 15
    assert code(h.state, bid_msg("bob", 15, "max")) is None


def test_the_leader_and_unusual_requests_go_to_the_log():
    h = Harness().started(start_price=10)
    h.maxbid("alice", 50)
    assert code(h.state, bid_msg("alice", 3)) is None        # leader: NOT_HIGHER is the log's job
    for value in (0, -4, True, "12", None):
        assert code(h.state, bid_msg("bob", value)) is None  # INVALID comes from the log
    assert code(h.state, bid_msg("bob", 1, auction_id="a9")) is None   # AUCTION_NOT_FOUND
    assert code(h.state, {"type": "PLACE_BID", "auction_id": "a1", "amount": 1}) is None
    assert code(h.state, {"type": "DEPOSIT", "user": "bob", "amount": 1}) is None


def test_closed_auction_and_seller():
    h = Harness().started(start_price=10)
    assert code(h.state, bid_msg("seller", 999)) == "SELLER_CANNOT_BID"
    h.close(ts=h.ts + DURATION)
    assert code(h.state, bid_msg("bob", 999)) == "AUCTION_CLOSED"


def test_early_reject_reads_and_changes_nothing():
    h = Harness().started(start_price=10)
    before = core(h.state)
    assert code(h.state, bid_msg("bob", 1)) == "BID_TOO_LOW"
    assert core(h.state) == before


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5])
def test_agrees_with_apply_now_and_is_safe_on_a_lagging_copy(seed: int):
    """Random bids before the deadline: an early rejection always matches what applying gives
    (same code), and a rejection judged on any older copy is still a rejection now."""
    rng = random.Random(seed)
    h = Harness().started(start_price=rng.randint(1, 20), increment=rng.randint(1, 5))
    copies: list[AuctionState] = [copy.deepcopy(h.state)]
    users = ["alice", "bob", "carol", "seller"]
    checked = 0
    for _ in range(300):
        msg = bid_msg(rng.choice(users), rng.randint(1, 400), rng.choice(["amount", "max"]))
        stale = rng.choice(copies)
        now, old = code(h.state, msg), code(stale, msg)
        if msg.get("max") is not None:
            r = h.maxbid(msg["user"], msg["max"], ts=h.ts + 1)
        else:
            r = h.bid(msg["user"], msg["amount"], ts=h.ts + 1)
        if now is not None:
            assert not r.ok and r.code == now, (msg, r)
            checked += 1
        if old is not None:
            assert not r.ok, (msg, old, r)
        copies.append(copy.deepcopy(h.state))
    assert checked > 20
