"""Anti-sniping (V07, CONTRACTS.md 3.2/3.3): the 60000 ms window, boundaries, repeats, and the
rejection of bids at or after the deadline. Uses only ``entry.ts``."""
from __future__ import annotations

import pytest

from bidraft.state_machine import results
from tests.unit.state_machine.helpers import DURATION, T0, Harness

pytestmark = pytest.mark.unit

W = 60_000
D = T0 + DURATION  # initial deadline of a1 for Harness().started()


def _h() -> Harness:
    h = Harness().started(start_price=10)
    assert h.deadline() == D
    return h


@pytest.mark.parametrize(
    "offset,extended,new_deadline",
    [
        (-W - 1_000, False, D),        # well before the window
        (-W - 1, False, D),            # 1 ms before the window opens
        (-W, True, D),                 # exactly 60000 ms before: rule fires; ts + W == deadline
        (-W + 1, True, D + 1),         # 1 ms inside the window
        (-30_000, True, D + 30_000),
        (-1, True, D + W - 1),         # last millisecond before the deadline
    ],
)
def test_window_boundaries(offset: int, extended: bool, new_deadline: int):
    h = _h()
    r = h.maxbid("alice", 40, ts=D + offset)
    assert r.ok
    assert r.data["extended"] is extended
    assert r.data["deadline"] == new_deadline == h.deadline()
    assert [e["type"] for e in r.events] == (["BID", "EXTENDED"] if extended else ["BID"])
    if extended:
        assert r.events[1]["deadline"] == new_deadline
        assert r.events[1]["auction_id"] == "a1" and r.events[1]["index"] == h.index


@pytest.mark.parametrize("offset", [0, 1, 5_000, W])
def test_bid_at_or_after_the_deadline_is_rejected_and_does_not_extend(offset: int):
    h = _h()
    h.maxbid("alice", 40)
    r = h.bid("bob", 80, ts=D + offset)
    assert (r.ok, r.code, r.events) == (False, results.AUCTION_CLOSED, [])
    assert h.deadline() == D and h.auction()["leader"] == "alice"
    assert len(h.auction()["bids"]) == 1


def test_one_ms_before_deadline_still_accepted_and_after_extension_new_deadline_applies():
    h = _h()
    assert h.maxbid("alice", 40, ts=D - 1).ok
    new = h.deadline()
    assert new == D - 1 + W
    # the old deadline no longer closes anything: bids between old and new deadline are fine
    assert h.bid("bob", 41, ts=D + 10).ok
    assert h.deadline() == D + 10 + W
    assert new < h.deadline()


def test_repeated_extensions_are_unlimited_and_deadline_never_decreases():
    h = _h()
    h.maxbid("alice", 20)
    last = h.deadline()
    price = 21
    for i in range(200):
        who = "bob" if i % 2 == 0 else "carol"
        r = h.bid(who, price + 10 + i * 10, ts=h.deadline() - 1_000)
        assert r.ok and r.data["extended"], (i, r)
        assert h.deadline() >= last
        last = h.deadline()
    assert last == D + 200 * (W - 1_000) + 0  # each bid at deadline-1000 adds W-1000


def test_extension_triggered_by_leader_raising_own_max():
    h = _h()
    h.maxbid("alice", 20)
    r = h.maxbid("alice", 30, ts=D - 10)
    assert r.ok and r.data["extended"] and h.deadline() == D - 10 + W


def test_rejected_bid_inside_window_does_not_extend():
    h = _h()
    h.maxbid("alice", 50)
    assert h.bid("bob", 5, ts=D - 100).code == results.BID_TOO_LOW  # inside window, too low
    assert h.maxbid("alice", 50, ts=D - 100).code == results.NOT_HIGHER
    assert h.bid("seller", 90, ts=D - 100).code == results.SELLER_CANNOT_BID
    assert h.deadline() == D


def test_extension_is_per_auction():
    h = Harness()
    h.create()
    h.create(duration_ms=2 * DURATION)
    h.bid("alice", 20, auction_id="a1", ts=D - 5)
    assert h.deadline("a1") == D - 5 + W
    assert h.deadline("a2") == T0 + 2 * DURATION


def test_short_auction_shorter_than_window_extends_on_first_bid():
    h = Harness()
    h.create(duration_ms=10_000)  # the whole auction is inside the window
    r = h.bid("alice", 20, ts=T0 + 1)
    assert r.data["extended"] and h.deadline() == T0 + 1 + W


def test_window_depends_only_on_entry_ts_not_on_application_order():
    """Two states fed the same entries end with the same deadline (no hidden clock)."""
    a, b = _h(), _h()
    for h in (a, b):
        h.maxbid("alice", 40, ts=D - 100)
        h.bid("bob", 60, ts=D + 20_000)
    assert a.deadline() == b.deadline() == D + 20_000 + W
