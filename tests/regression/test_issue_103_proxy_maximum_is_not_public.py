"""Regression for ISSUE-103: the hidden maximum of a proxy bid must not be public.

The first state-machine build listed `value` for every bid in `get_auction` and put it in the BID
feed event, so a MAX_BID of 40 showed "40" to every watcher and the next bidder could always
outbid it by one: proxy bidding (plan Section 6) would be pointless. Flow: MAX_BID -> `apply` ->
public view (QUERY / dashboard) and `Result.events` (feed). The replicated state keeps the real
maximum (settlement needs it); only what leaves the state machine is masked.
"""
from __future__ import annotations

import json

import pytest

from tests.unit.state_machine.helpers import Harness

pytestmark = pytest.mark.regression


def started() -> Harness:
    h = Harness().started(start_price=10)
    assert h.deposit("alice", 100).ok and h.deposit("bob", 100).ok
    return h


def test_max_bid_value_is_hidden_in_the_public_view_and_the_event() -> None:
    h = started()
    r = h.maxbid("alice", 4321)
    assert r.ok
    bid_event = next(e for e in r.events if e["type"] == "BID")
    assert bid_event["value"] is None and bid_event["kind"] == "MAX_BID"
    assert "4321" not in json.dumps(r.events) and "4321" not in json.dumps(r.data)
    view = h.auction()
    assert view["bids"][0]["value"] is None and view["bids"][0]["kind"] == "MAX_BID"
    assert "4321" not in json.dumps(view)


def test_manual_bid_amounts_stay_public() -> None:
    h = started()
    r = h.bid("bob", 25)
    assert next(e for e in r.events if e["type"] == "BID")["value"] == 25
    assert h.auction()["bids"][0]["value"] == 25


def test_the_real_maximum_is_still_used_and_kept_in_the_replicated_state() -> None:
    h = started()
    h.maxbid("alice", 40)
    h.bid("bob", 30)                                  # alice's hidden 40 defends: price 31
    assert h.auction()["leader"] == "alice" and h.auction()["price"] == 31
    assert h.state.to_dict()["auctions"]["a1"]["max"]["alice"] == 40
