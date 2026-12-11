"""Result of applying one log entry, and the error codes (docs/CONTRACTS.md sections 3 and 3.2).

Flow: ``AuctionState.apply(entry)`` returns a ``Result``. The gateway turns it into the RESULT
reply for the client, the feed turns ``Result.events`` into EVENT messages, and the leader looks at
``code`` to decide follow-up entries (``SETTLE_RETRY`` means "append the next SETTLE").
The same object is kept in the replicated idempotency table, so everything in it must be plain
JSON data.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any

# Success codes.
OK = "OK"
SETTLE_RETRY = "SETTLE_RETRY"  # payer could not pay, next candidate is up (ok=True)

# Rejection codes (ok=False). The first eight are fixed by CONTRACTS.md 3.2-3.5.
AUCTION_NOT_FOUND = "AUCTION_NOT_FOUND"
AUCTION_CLOSED = "AUCTION_CLOSED"
BID_TOO_LOW = "BID_TOO_LOW"
NOT_HIGHER = "NOT_HIGHER"
SELLER_CANNOT_BID = "SELLER_CANNOT_BID"
INVALID = "INVALID"
TOO_EARLY = "TOO_EARLY"
STALE_ATTEMPT = "STALE_ATTEMPT"
# Added by this implementation (see README): SETTLE before the auction was closed.
NOT_CLOSED = "NOT_CLOSED"
# Client sessions (D35): the client already acknowledged this request's answer, so the entry can
# only be an old copy of a retry; it is not applied.
STALE_REQUEST = "STALE_REQUEST"

#: Rejections that depend on state which can still change, so they are NOT remembered in the
#: idempotency table (``AuctionState`` also exempts a SETTLE for an attempt that is still
#: ahead): a later retry with the same deterministic req_id (``close:a3``) must be judged
#: again. Without this a CLOSE rejected as TOO_EARLY (the deadline was extended) would
#: poison ``close:a3`` forever and the auction would never close.
RETRYABLE_REJECTIONS = frozenset({TOO_EARLY, NOT_CLOSED})


@dataclass(frozen=True)
class Result:
    """Outcome of applying one entry.

    ``ok`` is False exactly for rejections (state unchanged, ``events`` empty). ``duplicate`` is
    True when the entry's req_id (or a payment id) had been applied before and this is the stored
    answer; a duplicate never carries events, so the feed does not announce things twice.
    """

    ok: bool
    code: str
    data: dict[str, Any] = field(default_factory=dict)
    events: list[dict[str, Any]] = field(default_factory=list)
    duplicate: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Plain JSON-serialisable (deep) copy, used for the canonical state dump."""
        return {
            "ok": self.ok,
            "code": self.code,
            "data": copy.deepcopy(self.data),
            "events": copy.deepcopy(self.events),
            "duplicate": self.duplicate,
        }

    def clone(self, *, duplicate: bool | None = None, drop_events: bool = False) -> Result:
        """Deep copy (so callers cannot mutate stored state), optionally flagged as duplicate."""
        return Result(
            ok=self.ok,
            code=self.code,
            data=copy.deepcopy(self.data),
            events=[] if drop_events else copy.deepcopy(self.events),
            duplicate=self.duplicate if duplicate is None else duplicate,
        )


def reject(code: str, **data: Any) -> Result:
    """Build a rejection result (``ok=False``, no events)."""
    return Result(ok=False, code=code, data=dict(data), events=[])
