"""The replicated log entry shared by Raft and the state machine (docs/CONTRACTS.md section 1).

Flow: the Raft leader builds a ``LogEntry`` (assigning ``index``, ``term`` and ``ts``) in
``propose``, replicates it as a dict inside APPEND_ENTRIES, stores it as one JSON line in
``log.jsonl``, and on commit hands it to ``AuctionState.apply``. Raft never interprets ``type``,
``req_id`` or ``data``; only the state machine does. This module is deliberately tiny and has no
imports from other bidraft packages so both sides can depend on it.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class LogEntry:
    """One entry of the replicated log.

    Fields are exactly those of CONTRACTS.md section 1:

    * ``index``: 1-based position, assigned by the leader.
    * ``term``: leader term in which the entry was appended.
    * ``type``: entry type (``NOOP``, ``DEPOSIT``, ``BID``, ...); Raft only knows ``NOOP``.
    * ``ts``: leader time in ms when appended; never decreases along the log. It is the only
      clock the state machine ever sees.
    * ``req_id``: client request id or a deterministic internal id such as ``close:a3``.
    * ``data``: JSON-serialisable payload whose schema depends on ``type``.
    """

    index: int
    term: int
    type: str
    ts: int
    req_id: str
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Return the JSON form used on the wire and in ``log.jsonl`` (a shallow copy of data)."""
        return {
            "index": self.index,
            "term": self.term,
            "type": self.type,
            "ts": self.ts,
            "req_id": self.req_id,
            "data": dict(self.data),
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> LogEntry:
        """Build an entry from its JSON form; raises ``KeyError`` if a field is missing."""
        return cls(
            index=int(d["index"]),
            term=int(d["term"]),
            type=str(d["type"]),
            ts=int(d["ts"]),
            req_id=str(d["req_id"]),
            data=dict(d["data"]),
        )
