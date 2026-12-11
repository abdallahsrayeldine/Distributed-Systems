"""Failover extension (D35, slice S22): a new leader's NOOP gives open auctions the window again.

Nobody can bid between the old leader's last entry and the new leader's NOOP, so an auction that
ends inside the anti-sniping window after the NOOP (or that is already overdue because the old
leader died before closing it) is extended to `NOOP.ts + window`, with an `EXTENDED` event whose
`reason` is `failover`.
"""
from __future__ import annotations

import pytest

from bidraft.state_machine import AuctionState, results
from bidraft.state_machine.model import ANTI_SNIPE_WINDOW_MS as W
from tests.unit.state_machine.helpers import DURATION, T0, Harness

pytestmark = pytest.mark.unit

END = T0 + DURATION


def _noop(h: Harness, ts: int):
    return h.apply("NOOP", {}, req_id="n2-noop-2", ts=ts)


def test_an_auction_ending_inside_the_window_is_extended():
    h = Harness().started()
    r = _noop(h, END - 20_000)
    assert h.deadline() == END - 20_000 + W
    assert r.data == {"extended": ["a1"]}
    assert r.events == [{"type": "EXTENDED", "index": 2, "ts": END - 20_000, "auction_id": "a1",
                         "deadline": END - 20_000 + W, "reason": "failover"}]


def test_an_auction_ending_later_is_left_alone():
    h = Harness().started()
    r = _noop(h, END - W - 1)
    assert h.deadline() == END and r.events == [] and r.data == {}


def test_an_overdue_auction_the_old_leader_never_closed_is_reopened_for_the_window():
    h = Harness().started()
    h.deposit("alice", 100)
    _noop(h, END + 5_000)
    assert h.deadline() == END + 5_000 + W
    assert h.bid("alice", 10, ts=END + 6_000).ok
    assert h.close(ts=END + 6_000).code == results.TOO_EARLY


def test_closed_and_settled_auctions_are_not_touched():
    h = Harness().started()
    h.close(ts=END)
    r = _noop(h, END + 1_000)
    assert r.events == [] and h.auction()["status"] == "unsold"


def test_only_open_auctions_inside_the_window_change_and_order_is_creation_order():
    h = Harness()
    h.create(duration_ms=10_000)            # a1 ends soon
    h.create(duration_ms=10 * W)            # a2 ends much later
    h.create(duration_ms=20_000)            # a3 ends soon
    r = _noop(h, T0 + 5_000)
    assert r.data == {"extended": ["a1", "a3"]}
    assert h.deadline("a2") == T0 + 10 * W


def test_a_noop_without_auctions_changes_nothing():
    h = Harness()
    before = h.state.digest()
    r = _noop(h, T0)
    assert r.ok and r.events == [] and h.state.digest() == before


def test_replicas_applying_the_same_log_agree():
    h = Harness().started()
    _noop(h, END - 1_000)
    h.deposit("bob", 9)
    other = AuctionState()
    for e in h.entries:
        other.apply(e)
    assert other.digest() == h.state.digest()
