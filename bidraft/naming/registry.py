"""Pure registry of running nodes with heartbeat expiry (plan Section 4).

Role: the data structure behind the name server. It has no sockets and no clock of its own:
every call passes `now_ms`, so tests control time exactly. `NameServer` (server.py) wraps it.

A record mimics a DNS SRV record (decision D07): target host, port, priority, weight and a
time to live of at most 60 seconds. A node that misses three heartbeats is removed.

Local load balancing (D35, S25): a node registers with its `zone` and reports its `load` (watchers
plus writes in flight) in every heartbeat. A `LOOKUP` that names the client's zone gets
`priority` 0 for nodes in that zone and 1 for the others (no zone given: 0 for all), and every
record's `weight` falls as the node's load rises (`weight_for`). Clients order the records by the
SRV rules (RFC 2782, `bidraft/cli/srv.py`): lowest priority first, weighted random inside it.
"""
import math
from dataclasses import dataclass
from typing import Any

MAX_TTL_S = 60          # plan Section 4: "a time to live of at most 60 seconds"
MISSED_HEARTBEATS = 3   # plan Section 4: "a node that misses three heartbeats is removed"
ROLES = ("voter", "edge")
FULL_WEIGHT = 100       # weight of an idle node
LOAD_HALF = 10.0        # load at which a node gets half the weight of an idle one


def weight_for(load: float) -> int:
    """SRV weight of a node with this load: 100 when idle, 50 at load 10, never below 1."""
    return max(1, round(FULL_WEIGHT * LOAD_HALF / (LOAD_HALF + max(0.0, load))))


def valid_zone(zone: Any) -> str:
    """A zone name (a string, may be empty = unknown). Raises ValueError."""
    if not isinstance(zone, str) or len(zone) > 64:
        raise ValueError("zone must be a string of at most 64 characters")
    return zone


def valid_load(load: Any) -> float:
    """A load figure: a finite number >= 0. Raises ValueError."""
    if isinstance(load, bool) or not isinstance(load, (int, float)) or not math.isfinite(load) \
            or load < 0:
        raise ValueError("load must be a finite number >= 0")
    return float(load)


@dataclass
class _Entry:
    """One registered node."""

    node_id: str
    role: str
    host: str
    port: int
    ttl_s: int
    last_seen_ms: int
    zone: str = ""
    load: float = 0.0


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
                 ttl_s: int = 30, zone: str = "") -> dict[str, Any]:
        """Add or refresh a node (re-registering updates its address and zone). Raises
        ValueError."""
        if role not in ROLES:
            raise ValueError("role must be one of %s" % (ROLES,))
        if not node_id or not host or not (0 < int(port) < 65536):
            raise ValueError("node_id, host and a valid port are required")
        entry = _Entry(node_id, role, host, int(port), max(1, min(int(ttl_s), MAX_TTL_S)), now_ms,
                       valid_zone(zone))
        self._entries[node_id] = entry
        return self._record(entry)

    def heartbeat(self, node_id: str, now_ms: int, load: float | None = None) -> bool:
        """Refresh a node's liveness (and its load, if given); False if it is unknown (expired
        or never registered). Raises ValueError for a bad load."""
        checked = None if load is None else valid_load(load)
        entry = self._entries.get(node_id)
        if entry is None:
            return False
        entry.last_seen_ms = now_ms
        if checked is not None:
            entry.load = checked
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

    def lookup(self, now_ms: int, role: str | None = None, node_id: str | None = None,
               zone: str | None = None) -> list[dict[str, Any]]:
        """Live records, optionally filtered, sorted by node id (expired nodes never appear).

        `zone` is the client's zone: nodes in it get priority 0, the others 1."""
        self.expire(now_ms)
        client_zone = None if zone is None else valid_zone(zone)
        return [self._record(e, client_zone) for _, e in sorted(self._entries.items())
                if (role is None or e.role == role) and (node_id is None or e.node_id == node_id)]

    @staticmethod
    def _record(entry: _Entry, client_zone: str | None = None) -> dict[str, Any]:
        """SRV-style view of an entry, as seen by a client in `client_zone`."""
        priority = 0 if not client_zone or entry.zone == client_zone else 1
        return {"node_id": entry.node_id, "role": entry.role, "host": entry.host,
                "port": entry.port, "priority": priority, "weight": weight_for(entry.load),
                "ttl_s": entry.ttl_s, "zone": entry.zone, "load": entry.load}
