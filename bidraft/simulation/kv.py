"""A trivial deterministic state machine used by Raft tests (a key-value store with counters).

Flow: the simulator gives each simulated node one ``KVState`` as its ``apply`` callback, so the
invariant checkers can compare what every node did with the committed log without involving the
auction rules. Like the real ``AuctionState`` it uses only the entry as input.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any

from bidraft.entries import LogEntry


class KVState:
    """Key-value map: ``SET {key,value}``, ``INCR {key,by}`` and ``NOOP`` (ignored)."""

    def __init__(self) -> None:
        """Create an empty store."""
        self.data: dict[str, Any] = {}
        self.applied = 0  # number of entries applied (equals the last index applied)

    def apply(self, entry: LogEntry) -> Any:
        """Apply one committed entry and return its result (the new value, or None for NOOP)."""
        self.applied += 1
        if entry.type == "SET":
            self.data[entry.data["key"]] = entry.data["value"]
            return entry.data["value"]
        if entry.type == "INCR":
            key = entry.data["key"]
            self.data[key] = self.data.get(key, 0) + entry.data.get("by", 1)
            return self.data[key]
        return None

    def to_dict(self) -> dict[str, Any]:
        """Canonical JSON-serialisable form."""
        return {"applied": self.applied, "data": dict(sorted(self.data.items()))}

    def digest(self) -> str:
        """SHA-256 of the canonical JSON; equal digests mean equal state."""
        blob = json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(blob.encode("utf-8")).hexdigest()
