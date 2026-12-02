"""Pure registry of running nodes with heartbeat expiry (plan Section 4).

Role: the data structure behind the name server. It has no sockets and no clock of its own:
every call passes `now_ms`, so tests control time exactly. `NameServer` (server.py) wraps it.

A record mimics a DNS SRV record (decision D07): target host, port, priority, weight and a
time to live of at most 60 seconds. A node that misses three heartbeats is removed.
"""
from dataclasses import dataclass
from typing import Any

MAX_TTL_S = 60          # plan Section 4: "a time to live of at most 60 seconds"
MISSED_HEARTBEATS = 3   # plan Section 4: "a node that misses three heartbeats is removed"
ROLES = ("voter", "edge")


@dataclass
class _Entry:
    """One registered node."""

    node_id: str
    role: str
    host: str
    port: int
    ttl_s: int
    last_seen_ms: int


class Registry:
    """Registered nodes; thread-unsafe by design (used from one asyncio loop)."""

    def __init__(self, heartbeat_interval_s: float = 5.0) -> None:
        """`heartbeat_interval_s` is how often nodes are expected to heartbeat."""
        self.heartbeat_interval_ms = int(heartbeat_interval_s * 1000)
        self._entries: dict[str, _Entry] = {}

    @property
    def expiry_ms(self) -> int:
        """A node unseen for longer than this has missed three heartbeats."""
        return MISSED_HEARTBEATS * self.heartbeat_interval_ms

    def register(self, node_id: str, role: str, host: str, port: int, now_ms: int,
                 ttl_s: int = 30) -> dict[str, Any]:
        """Add or refresh a node (re-registering updates its address). Raises ValueError."""
        if role not in ROLES:
            raise ValueError("role must be one of %s" % (ROLES,))
        if not node_id or not host or not (0 < int(port) < 65536):
            raise ValueError("node_id, host and a valid port are required")
        entry = _Entry(node_id, role, host, int(port), max(1, min(int(ttl_s), MAX_TTL_S)), now_ms)
        self._entries[node_id] = entry
        return self._record(entry)

    def heartbeat(self, node_id: str, now_ms: int) -> bool:
        """Refresh a node's liveness; False if it is unknown (expired or never registered)."""
        entry = self._entries.get(node_id)
        if entry is None:
            return False
        entry.last_seen_ms = now_ms
        return True

    def expire(self, now_ms: int) -> list[str]:
        """Remove nodes that missed three heartbeats; return their ids (sorted)."""
        dead = sorted(n for n, e in self._entries.items()
                      if now_ms - e.last_seen_ms > self.expiry_ms)
        for node_id in dead:
            del self._entries[node_id]
        return dead

    def remove(self, node_id: str) -> bool:
        """Explicit removal (graceful shutdown)."""
        return self._entries.pop(node_id, None) is not None

    def lookup(self, now_ms: int, role: str | None = None,
               node_id: str | None = None) -> list[dict[str, Any]]:
        """Live records, optionally filtered, sorted by node id (expired nodes never appear)."""
        self.expire(now_ms)
        return [self._record(e) for _, e in sorted(self._entries.items())
                if (role is None or e.role == role) and (node_id is None or e.node_id == node_id)]

    @staticmethod
    def _record(entry: _Entry) -> dict[str, Any]:
        """SRV-style view of an entry: priority 0 and weight 100 for every node."""
        return {"node_id": entry.node_id, "role": entry.role, "host": entry.host,
                "port": entry.port, "priority": 0, "weight": 100, "ttl_s": entry.ttl_s}
