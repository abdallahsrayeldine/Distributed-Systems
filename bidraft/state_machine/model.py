"""Data model of the auction state machine (docs/CONTRACTS.md 3.2, 3.6).

Flow: ``state.py`` owns one ``Auction`` per auction id and mutates it in place while applying
committed entries; ``proxy.py`` and ``settle.py`` read it to decide prices and settlement.
``Auction.to_dict`` is the canonical form that feeds the state digest; ``Auction.public_view`` is
the shape served to clients (CONTRACTS.md 3.6).
"""
from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any

# Auction status values (3.6).
OPEN = "open"
CLOSED = "closed"
SETTLED = "settled"
UNSOLD = "unsold"

# Bid kinds.
KIND_BID = "BID"
KIND_MAX_BID = "MAX_BID"

#: Anti-sniping window (V07, plan 5.3): a bid inside the last 60 s resets the remaining time.
ANTI_SNIPE_WINDOW_MS = 60_000

DEFAULT_INCREMENT = 1


@dataclass
class Bid:
    """One accepted bid in an auction's history."""

    index: int  # log index of the entry that carried the bid
    user: str
    kind: str  # KIND_BID or KIND_MAX_BID
    value: int  # the amount (BID) or the maximum (MAX_BID)
    ts: int
    price_after: int  # visible price right after this bid

    def public(self) -> dict[str, Any]:
        """What clients may see: a proxy bid's maximum is hidden (`value` is None), ISSUE-103."""
        out = self.to_dict()
        if self.kind == KIND_MAX_BID:
            out["value"] = None
        return out

    def to_dict(self) -> dict[str, Any]:
        """Full JSON form including the proxy maximum (replicated state and digest only)."""
        return {
            "index": self.index,
            "user": self.user,
            "kind": self.kind,
            "value": self.value,
            "ts": self.ts,
            "price_after": self.price_after,
        }


@dataclass
class Auction:
    """Mutable state of one auction.

    ``max`` maps each bidder to their highest standing amount (highest maximum or manual amount).
    ``first_bid`` maps each bidder to the log index of their first accepted bid; it breaks ties
    between equal maxima when the candidate order is built at CLOSE.
    """

    id: str
    seller: str
    item: str
    start_price: int
    increment: int
    deadline: int
    created_index: int
    status: str = OPEN
    price: int = 0
    leader: str | None = None
    max: dict[str, int] = field(default_factory=dict)
    first_bid: dict[str, int] = field(default_factory=dict)
    bids: list[Bid] = field(default_factory=list)
    candidates: list[str] = field(default_factory=list)
    attempt: int = 0
    outcome: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        """Full canonical form (includes private maxima); used only for digests and tests."""
        return {
            "id": self.id,
            "seller": self.seller,
            "item": self.item,
            "start_price": self.start_price,
            "increment": self.increment,
            "deadline": self.deadline,
            "created_index": self.created_index,
            "status": self.status,
            "price": self.price,
            "leader": self.leader,
            "max": dict(self.max),
            "first_bid": dict(self.first_bid),
            "bids": [b.to_dict() for b in self.bids],
            "candidates": list(self.candidates),
            "attempt": self.attempt,
            "outcome": copy.deepcopy(self.outcome),
        }

    def public_view(self) -> dict[str, Any]:
        """Client-facing view (CONTRACTS.md 3.6), fresh copies only.

        There is no ``max`` field and ``bids[].value`` of a ``MAX_BID`` is None: the proxy
        maximum stays secret (ISSUE-103); settlement still uses the real one.
        """
        return {
            "id": self.id,
            "seller": self.seller,
            "item": self.item,
            "start_price": self.start_price,
            "increment": self.increment,
            "status": self.status,
            "price": self.price,
            "leader": self.leader,
            "deadline": self.deadline,
            "bids": [b.public() for b in self.bids],
            "outcome": copy.deepcopy(self.outcome),
        }
