"""Seeded generator of valid and invalid log entries for property-style tests.

Role in the tests: ``EntryFuzzer.next_entry(state)`` looks at the current state (like the real
leader does for CLOSE/SETTLE) and returns the next entry, mixing valid traffic, malformed
payloads, unknown auctions, resends of old request ids and leader-style CLOSE/SETTLE entries,
including deliberately wrong ones. Entry times never decrease. Deterministic for a given seed.
"""
from __future__ import annotations

import random
from typing import Any

from bidraft.entries import LogEntry
from bidraft.state_machine import AuctionState

USERS = ["u1", "u2", "u3", "u4", "u5", "u6"]
SELLERS = ["s1", "s2"]


class EntryFuzzer:
    """Produces a reproducible stream of entries; call ``next_entry`` once per step."""

    def __init__(self, seed: int) -> None:
        """Seed the generator; ``self.log`` collects every entry produced."""
        self.rng = random.Random(seed)
        self.index = 0
        self.ts = 1_700_000_000_000
        self.log: list[LogEntry] = []
        self.n = 0

    def _entry(self, etype: str, data: dict[str, Any], req_id: str | None = None) -> LogEntry:
        self.index += 1
        self.n += 1
        e = LogEntry(self.index, 1, etype, self.ts, req_id or f"q{self.n}", data)
        self.log.append(e)
        return e

    def _pick_auction(self, state: AuctionState) -> str:
        r = self.rng
        if not state.auctions or r.random() < 0.05:
            return r.choice(["a99", "zzz", ""])  # unknown / malformed id
        open_ids = [k for k, a in state.auctions.items() if a.status == "open"]
        if open_ids and r.random() < 0.8:
            return r.choice(open_ids)  # most traffic targets live auctions
        return r.choice(list(state.auctions))

    def next_entry(self, state: AuctionState) -> LogEntry:
        """Next entry given the state so far (time first moves forward by a random amount)."""
        r = self.rng
        self.ts += r.choice([0, 0, 1, 7, 50, 500, 2_000, 5_000, 20_000, 61_000])
        roll = r.random()
        if not state.auctions:
            roll = 0.0 if roll < 0.5 else 0.15  # bootstrap: deposit or create

        if roll < 0.12:
            return self._entry("DEPOSIT", {"user": r.choice(USERS + SELLERS),
                                           "amount": r.choice([1, 5, 50, 200, 1_000])})
        n_open = sum(1 for a in state.auctions.values() if a.status == "open")
        if roll < 0.18 and (n_open < 3 or r.random() < 0.1):
            return self._entry("CREATE_AUCTION", {
                "seller": r.choice(SELLERS), "item": f"item{self.n}",
                "start_price": r.choice([1, 10, 25]),
                "duration_ms": r.choice([120_000, 300_000, 900_000]),
                "increment": r.choice([1, 1, 2, 5]),
            })
        if roll < 0.62:
            return self._bid_entry(state)
        if roll < 0.72:
            due = state.auctions_due(self.ts)
            if due and r.random() < 0.85:
                aid = r.choice(due)
                return self._entry("CLOSE", {"auction_id": aid}, req_id=f"close:{aid}")
            aid = self._pick_auction(state)  # often too early / already closed / unknown
            rid = r.choice([f"close:{aid}", None])
            return self._entry("CLOSE", {"auction_id": aid}, req_id=rid)
        if roll < 0.84:
            pending = state.pending_settlements()
            if pending and r.random() < 0.8:
                aid, attempt = r.choice(pending)
                if r.random() < 0.15:
                    attempt += r.choice([-1, 1, 2])  # stale / ahead
                return self._entry("SETTLE", {"auction_id": aid, "attempt": attempt,
                                              "payment_id": f"pay-{aid}-{attempt}"},
                                   req_id=r.choice([f"settle:{aid}:{attempt}", None]))
            aid = self._pick_auction(state)
            a = r.choice([0, 1])
            return self._entry("SETTLE", {"auction_id": aid, "attempt": a,
                                          "payment_id": r.choice([f"pay-{aid}-{a}", "bad"])})
        if roll < 0.94 and self.log:
            old = r.choice(self.log)  # a resend: same req_id, maybe altered payload
            data = dict(old.data)
            if r.random() < 0.3:
                data = dict(reversed(list(data.items())))  # same content, other key order
            return self._entry(old.type, data, req_id=old.req_id)
        return self._entry(r.choice(["NOOP", "EXTEND", "NOPE"]), {})

    def _bid_entry(self, state: AuctionState) -> LogEntry:
        r = self.rng
        aid = self._pick_auction(state)
        a = state.auctions.get(aid)
        user = r.choice(USERS + SELLERS[:1])
        if a is None:
            base, inc = 10, 1
        else:
            base, inc = a.price, a.increment
        value = max(1, base + r.choice([-6, -1, 0, inc - 1, inc, inc, inc * 2, inc * 5, 40]))
        if a is not None and a.leader and r.random() < 0.25:
            if r.random() < 0.5:
                user = a.leader  # the leader re-bids: NOT_HIGHER or a raise
            value = max(1, a.max[a.leader] + r.choice([-1, 0, 1, 10]))  # ties and raises
        kind = r.choice(["BID", "MAX_BID"])
        data: dict[str, Any] = {"auction_id": aid, "user": user,
                                "amount" if kind == "BID" else "max": value}
        if r.random() < 0.04:
            data[next(k for k in data if k not in ("auction_id", "user"))] = r.choice(
                [0, -3, 2.5, "7", None, True])
        return self._entry(kind, data)

