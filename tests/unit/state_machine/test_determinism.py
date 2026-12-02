"""Determinism and canonical form (CONTRACTS.md section 3): identical histories give identical
``to_dict()``/``digest()`` regardless of dict insertion order; different histories differ."""
from __future__ import annotations

import hashlib
import json
import random
from typing import Any

import pytest

from bidraft.entries import LogEntry
from bidraft.state_machine import AuctionState
from tests.unit.state_machine.fuzz import EntryFuzzer
from tests.unit.state_machine.helpers import DURATION, T0, Harness

pytestmark = pytest.mark.unit


def _history(seed: int, steps: int) -> list[LogEntry]:
    state, fuzz = AuctionState(), EntryFuzzer(seed)
    for _ in range(steps):
        state.apply(fuzz.next_entry(state))
    return fuzz.log


def _shuffle(obj: Any, rng: random.Random) -> Any:
    """Rebuild nested dicts with a random key insertion order (content unchanged)."""
    if isinstance(obj, dict):
        keys = list(obj)
        rng.shuffle(keys)
        return {k: _shuffle(obj[k], rng) for k in keys}
    if isinstance(obj, list):
        return [_shuffle(v, rng) for v in obj]
    return obj


@pytest.mark.parametrize("seed", [1, 2, 3, 4])
def test_same_history_gives_identical_state_and_results(seed: int):
    log = _history(seed, 600)
    a, b = AuctionState(), AuctionState()
    for n, e in enumerate(log):
        ra = a.apply(e)
        # b receives its payload with a different key order and as a deep-ish copy
        reordered = LogEntry(e.index, e.term, e.type, e.ts, e.req_id,
                             dict(reversed(list(e.data.items()))))
        rb = b.apply(reordered)
        assert ra == rb
        if n % 50 == 0:  # digest is O(state): sample it, results are compared every step
            assert a.digest() == b.digest()
    assert a.to_dict() == b.to_dict()
    assert a.digest() == b.digest()


def test_digest_is_independent_of_dict_insertion_order():
    state = AuctionState()
    for e in _history(5, 400):
        state.apply(e)
    d = state.to_dict()
    text = json.dumps(d, sort_keys=True, separators=(",", ":"))
    expected = hashlib.sha256(text.encode()).hexdigest()
    assert state.digest() == expected
    for seed in range(5):
        shuffled = _shuffle(d, random.Random(seed))
        again = hashlib.sha256(
            json.dumps(shuffled, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        assert again == expected


def test_to_dict_is_key_sorted_at_every_level_whatever_the_insertion_order():
    h = Harness()
    for user in ("zed", "mia", "abe"):  # reverse alphabetical deposits
        h.deposit(user, 5)
    h.create()
    h.maxbid("zed", 20)
    h.maxbid("mia", 30)
    h.maxbid("abe", 40)
    d = h.state.to_dict()
    assert list(d["balances"]) == ["abe", "mia", "zed"]
    assert list(d["auctions"]["a1"]["max"]) == ["abe", "mia", "zed"]
    assert list(d) == sorted(d)
    assert json.dumps(d) == json.dumps(d, sort_keys=True)
    # ordered histories keep their order
    assert [b["user"] for b in d["auctions"]["a1"]["bids"]] == ["zed", "mia", "abe"]


def test_to_dict_is_pure_json_and_roundtrips():
    state = AuctionState()
    for e in _history(6, 500):
        state.apply(e)
    d = state.to_dict()
    assert json.loads(json.dumps(d)) == d  # only plain JSON types, no tuples/floats/objects
    assert state.digest() == state.digest()  # no side effects


def test_to_dict_does_not_alias_internal_state():
    h = Harness().started()
    h.maxbid("alice", 20)
    d = h.state.to_dict()
    d["balances"]["hacker"] = 10**9
    d["auctions"]["a1"]["bids"].clear()
    d["auctions"]["a1"]["max"]["alice"] = 1
    assert h.state.balance("hacker") == 0 and len(h.auction()["bids"]) == 1
    assert h.state.auctions["a1"].max["alice"] == 20


def test_different_histories_have_different_digests():
    base = Harness().started()
    other = Harness().started()
    base.maxbid("alice", 20)
    other.maxbid("alice", 21)
    assert base.state.digest() != other.state.digest()
    assert Harness().state.digest() == AuctionState().digest()
    # Even an extra accepted-but-no-op-looking deposit changes the digest.
    a, b = Harness().started(), Harness().started()
    b.deposit("x", 1)
    assert a.state.digest() != b.state.digest()


def test_state_after_a_rejected_entry_differs_only_by_the_idempotency_record():
    a, b = Harness().started(), Harness().started()
    b.bid("alice", 1)  # BID_TOO_LOW
    da, db = a.state.to_dict(), b.state.to_dict()
    assert len(db["requests"]) == len(da["requests"]) + 1
    db["requests"] = da["requests"]
    assert da == db


def test_entry_application_depends_only_on_state_and_entry_not_on_wall_clock(monkeypatch):
    import time

    log = _history(7, 300)
    a = AuctionState()
    for e in log:
        a.apply(e)
    monkeypatch.setattr(time, "time", lambda: 0.0)
    monkeypatch.setattr(time, "monotonic", lambda: 0.0)
    b = AuctionState()
    for e in log:
        b.apply(e)
    assert a.digest() == b.digest()


def test_id_counter_is_part_of_the_state_and_deterministic():
    h = Harness()
    for i in range(1, 6):
        r = h.create()
        assert r.data["auction_id"] == f"a{i}"
    h.create(start_price=0)  # rejected: must not consume an id
    assert h.create().data["auction_id"] == "a6"
    assert h.state.next_auction == 7


def test_deadline_is_entry_ts_plus_duration():
    h = Harness(ts=T0 + 123)
    r = h.create(duration_ms=DURATION)
    assert r.data["deadline"] == T0 + 123 + DURATION
