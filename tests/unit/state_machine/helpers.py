"""Test harness for the state machine: builds log entries with increasing indexes.

Role in the tests: every test file drives ``AuctionState`` through a ``Harness`` so entries get
consecutive indexes and caller-controlled timestamps without repeating boilerplate. Not a test
module itself (pytest does not collect it).
"""
from __future__ import annotations

from typing import Any

from bidraft.entries import LogEntry
from bidraft.state_machine import AuctionState, Result

T0 = 1_000_000  # arbitrary start time (ms)
DURATION = 600_000  # default auction length used by the helpers (10 min)


class Harness:
    """Wraps an ``AuctionState``; ``ts`` is the current log time and only moves when told to."""

    def __init__(self, ts: int = T0) -> None:
        """Start with an empty state at log time ``ts``."""
        self.state = AuctionState()
        self.ts = ts
        self.index = 0
        self.seq = 0
        self.entries: list[LogEntry] = []

    def entry(
        self,
        etype: str,
        data: dict[str, Any],
        req_id: str | None = None,
        ts: int | None = None,
    ) -> LogEntry:
        """Build (without applying) the next log entry; ``ts`` defaults to the current time."""
        self.index += 1
        self.seq += 1
        if ts is not None:
            self.ts = ts
        e = LogEntry(
            index=self.index,
            term=1,
            type=etype,
            ts=self.ts,
            req_id=req_id if req_id is not None else f"r{self.seq}",
            data=data,
        )
        self.entries.append(e)
        return e

    def apply(
        self,
        etype: str,
        data: dict[str, Any],
        req_id: str | None = None,
        ts: int | None = None,
    ) -> Result:
        """Build and apply the next entry; returns its result."""
        return self.state.apply(self.entry(etype, data, req_id, ts))

    # Convenience wrappers --------------------------------------------------------------

    def deposit(self, user: str, amount: int, **kw: Any) -> Result:
        """Apply a DEPOSIT."""
        return self.apply("DEPOSIT", {"user": user, "amount": amount}, **kw)

    def create(
        self,
        seller: str = "seller",
        item: str = "vase",
        start_price: int = 10,
        duration_ms: int = DURATION,
        increment: int | None = None,
        **kw: Any,
    ) -> Result:
        """Apply a CREATE_AUCTION (increment omitted from the payload when None)."""
        data: dict[str, Any] = {
            "seller": seller,
            "item": item,
            "start_price": start_price,
            "duration_ms": duration_ms,
        }
        if increment is not None:
            data["increment"] = increment
        return self.apply("CREATE_AUCTION", data, **kw)

    def bid(self, user: str, amount: int, auction_id: str = "a1", **kw: Any) -> Result:
        """Apply a manual BID."""
        return self.apply("BID", {"auction_id": auction_id, "user": user, "amount": amount}, **kw)

    def maxbid(self, user: str, maximum: int, auction_id: str = "a1", **kw: Any) -> Result:
        """Apply a proxy MAX_BID."""
        return self.apply("MAX_BID", {"auction_id": auction_id, "user": user, "max": maximum}, **kw)

    def close(self, auction_id: str = "a1", req_id: str | None = None, **kw: Any) -> Result:
        """Apply a CLOSE with the leader's deterministic request id."""
        rid = req_id if req_id is not None else f"close:{auction_id}"
        return self.apply("CLOSE", {"auction_id": auction_id}, req_id=rid, **kw)

    def settle(
        self, auction_id: str = "a1", attempt: int = 0, payment_id: str | None = None, **kw: Any
    ) -> Result:
        """Apply a SETTLE with the leader's deterministic ids."""
        pid = payment_id if payment_id is not None else f"pay-{auction_id}-{attempt}"
        data = {"auction_id": auction_id, "attempt": attempt, "payment_id": pid}
        kw.setdefault("req_id", f"settle:{auction_id}:{attempt}")
        return self.apply("SETTLE", data, **kw)

    def auction(self, auction_id: str = "a1") -> dict[str, Any]:
        """Public view of an auction (asserts it exists)."""
        view = self.state.get_auction(auction_id)
        assert view is not None
        return view

    def deadline(self, auction_id: str = "a1") -> int:
        """Current deadline of an auction."""
        return int(self.auction(auction_id)["deadline"])

    def started(self, **create_kw: Any) -> Harness:
        """Create auction a1 right away (returns self for chaining)."""
        r = self.create(**create_kw)
        assert r.ok, r
        return self


def core(state: AuctionState) -> dict[str, Any]:
    """State without the idempotency bookkeeping: what a rejection must leave untouched."""
    d = state.to_dict()
    d.pop("requests")
    return d


def total_credits(state: AuctionState) -> int:
    """Sum of all balances (changes only by DEPOSIT)."""
    return sum(state.balances.values())
