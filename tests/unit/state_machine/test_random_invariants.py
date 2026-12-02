"""Property-style test: thousands of seeded random valid/invalid entries, invariants checked
after every single step (CONTRACTS.md 3.1-3.5, SPECS.md safety invariants 2-4).

Checked after each entry: money conserved (sum of balances moves only by accepted DEPOSITs);
at most one outcome per auction and it never changes; status only moves forward; price <= leader's
max and never decreases; deadline never decreases; no accepted bid with ts >= deadline; a
rejection or duplicate changes nothing; a payment id is applied once.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter
from typing import Any

import pytest

from bidraft.state_machine import AuctionState
from tests.unit.state_machine.fuzz import EntryFuzzer

pytestmark = pytest.mark.unit

ORDER = {"open": 0, "closed": 1, "settled": 2, "unsold": 2}


def _core_fingerprint(state: AuctionState) -> str:
    """Hash of balances + auctions (everything except the idempotency tables)."""
    d = {"b": state.balances, "a": {k: a.to_dict() for k, a in state.auctions.items()},
         "n": state.next_auction}
    return hashlib.sha256(json.dumps(d, sort_keys=True).encode()).hexdigest()


def _snapshot(state: AuctionState) -> dict[str, dict[str, Any]]:
    return {aid: {"status": a.status, "price": a.price, "deadline": a.deadline,
                  "outcome": a.outcome, "attempt": a.attempt, "nbids": len(a.bids)}
            for aid, a in state.auctions.items()}


@pytest.mark.parametrize("seed", [11, 22, 33, 44, 55, 66])
def test_invariants_hold_after_every_step(seed: int):
    state, fuzz = AuctionState(), EntryFuzzer(seed)
    deposited = 0
    seen_payments: set[str] = set()
    settled_events: Counter[str] = Counter()
    codes: Counter[str] = Counter()
    frozen: dict[str, tuple[str, Any]] = {}  # terminal auctions: (status, outcome) at first sight
    prev = _snapshot(state)

    for _ in range(1_500):
        e = fuzz.next_entry(state)
        before_fp = _core_fingerprint(state)
        pre_deadline = {k: a.deadline for k, a in state.auctions.items()}
        result = state.apply(e)
        codes[result.code + ("/dup" if result.duplicate else "")] += 1

        # Rejections and duplicates change nothing (apart from the idempotency tables).
        if not result.ok or result.duplicate:
            assert _core_fingerprint(state) == before_fp, (e, result)
            assert result.events == []
        if result.duplicate:
            assert result.events == []
        # Rejection codes that are not retryable are remembered, accepted ones too.
        retryable = result.code in ("TOO_EARLY", "NOT_CLOSED") or bool(result.data.get("ahead"))
        if e.type != "NOOP" and not retryable:
            assert e.req_id in state.requests

        # Money: only DEPOSIT creates credits.
        if e.type == "DEPOSIT" and result.ok and not result.duplicate:
            deposited += e.data["amount"]
        assert sum(state.balances.values()) == deposited
        assert all(v >= 0 for v in state.balances.values())

        # No accepted bid at or after the deadline that was in force when it arrived.
        if e.type in ("BID", "MAX_BID") and result.ok and not result.duplicate:
            assert e.ts < pre_deadline[e.data["auction_id"]], (e, pre_deadline)
        if e.type == "CLOSE" and result.ok and not result.duplicate:
            assert e.ts >= pre_deadline[e.data["auction_id"]]

        for ev in result.events:
            assert ev["index"] == e.index
            if ev["type"] == "SETTLED":
                settled_events[ev["auction_id"]] += 1

        snap = _snapshot(state)
        for aid, a in state.auctions.items():
            p = prev.get(aid)
            assert a.price >= a.start_price
            if a.leader is not None:
                assert a.price <= a.max[a.leader], (aid, a.price, a.max)
                assert a.max[a.leader] == max(a.max.values())
            if p is not None:
                assert a.price >= p["price"], (aid, p, snap[aid])
                assert a.deadline >= p["deadline"]
                assert ORDER[a.status] >= ORDER[p["status"]]
                if a.status in ("settled", "unsold") and p["status"] in ("settled", "unsold"):
                    assert a.status == p["status"]
                if p["status"] != "open":
                    assert len(a.bids) == p["nbids"]  # no bid accepted after CLOSE
            # one outcome per auction, and a settled one never changes
            assert (a.outcome is not None) == (a.status == "settled")
            if a.status in ("settled", "unsold"):
                assert frozen.setdefault(aid, (a.status, a.outcome)) == (a.status, a.outcome)
            if a.status == "closed":
                assert a.candidates and a.candidates[0] == a.leader
                assert 0 <= a.attempt < len(a.candidates)
            bid_ts = [b.ts for b in a.bids]
            assert bid_ts == sorted(bid_ts)
        prev = snap

        for pid in state.payments:
            seen_payments.add(pid)
        assert len(seen_payments) == len(state.payments)

    assert all(n == 1 for n in settled_events.values())  # charged at most once per auction
    # The generator must actually exercise the interesting paths (guards against a vacuous test).
    for needed in ("OK", "BID_TOO_LOW", "AUCTION_CLOSED", "INVALID", "NOT_HIGHER",
                   "AUCTION_NOT_FOUND", "OK/dup"):
        assert codes[needed] > 0, (needed, dict(codes))
    assert any(a.status == "settled" for a in state.auctions.values())


def test_generator_reaches_fallbacks_extensions_and_unsold_across_seeds():
    """Across seeds the fuzzer should hit extension, fallback retry, TOO_EARLY and unsold."""
    seen: Counter[str] = Counter()
    for seed in range(100, 108):
        state, fuzz = AuctionState(), EntryFuzzer(seed)
        for _ in range(2_000):
            r = state.apply(fuzz.next_entry(state))
            seen[r.code] += 1
            seen["extended"] += bool(r.data.get("extended"))
            seen["unsold_event"] += any(ev["type"] == "UNSOLD" for ev in r.events)
    for needed in ("extended", "SETTLE_RETRY", "TOO_EARLY", "unsold_event", "STALE_ATTEMPT"):
        assert seen[needed] > 0, (needed, dict(seen))
