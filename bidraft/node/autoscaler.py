"""Autoscaler: the leader starts edge nodes under sustained load and stops them when it is low.

Role (plan Section 5.5, Table "Edge node"): edge nodes are non-voting replicas that serve reads
and the live feed, so they take watcher load off the voters. Followers and edge nodes report their
load in every APPEND_REPLY; the leader sees it as `RaftNode.peer_load`. The load figure of a node
is its number of watchers plus writes in flight (`Node.load`).

Policy (`Autoscaler.decide`, pure and clock-injected so it is testable): when the busiest voter
is at or above `high` for `sustain_s` seconds in a row, start one edge node; when every edge node
is at or below `low` (and no voter is above `high`) for `sustain_s` seconds, stop the newest edge
node. After any action nothing happens for `cooldown_s`. At most `max_edges` edge nodes run. A
blip shorter than `sustain_s` never triggers anything.

Actions go to the per-machine launchers (messages START_EDGE and STOP_EDGE, docs/PROTOCOL.md).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any


@dataclass
class AutoscaleConfig:
    """Thresholds and where edge nodes may be started."""

    enabled: bool = False
    high: float = 50.0
    low: float = 5.0
    sustain_s: float = 20.0
    cooldown_s: float = 20.0
    max_edges: int = 3
    launchers: list[dict[str, Any]] = field(default_factory=list)   # [{"host","port"}]
    edge_port_base: int = 47010      # edge eN listens on edge_port_base + N

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> AutoscaleConfig:
        """Build from the `autoscale` object of a node config (unknown keys are an error)."""
        unknown = set(raw) - set(cls.__dataclass_fields__)
        if unknown:
            raise ValueError("unknown autoscale keys: %s" % ", ".join(sorted(unknown)))
        cfg = cls(**raw)
        if cfg.enabled and not cfg.launchers:
            raise ValueError("autoscale needs at least one launcher")
        if cfg.low >= cfg.high:
            raise ValueError("autoscale.low must be below autoscale.high")
        return cfg


def edge_number(node_id: str) -> int:
    """The number in an edge id like `e3` (0 if it has none)."""
    m = re.search(r"(\d+)$", node_id)
    return int(m.group(1)) if m else 0


def is_edge_id(node_id: str) -> bool:
    """True for an edge id `eN`: the only nodes the autoscaler starts or stops. A voter removed
    by a membership change (S28) is a learner too, but never an autoscaled edge."""
    return re.fullmatch(r"e\d+", node_id) is not None


class Autoscaler:
    """Decides when to add or remove an edge node."""

    def __init__(self, cfg: AutoscaleConfig) -> None:
        """Create with no pending condition."""
        self.cfg = cfg
        self._high_since: int | None = None
        self._low_since: int | None = None
        self._last_action: int | None = None

    def decide(self, voter_loads: dict[str, float], edge_loads: dict[str, float],
               now_ms: int) -> tuple[str, str | None] | None:
        """`("start", None)`, `("stop", edge_id)` or None for the loads seen at `now_ms`."""
        cfg = self.cfg
        busiest = max(voter_loads.values(), default=0.0)
        high = busiest >= cfg.high
        low = bool(edge_loads) and max(edge_loads.values()) <= cfg.low and busiest < cfg.high
        self._high_since = (self._high_since if self._high_since is not None else now_ms) \
            if high else None
        self._low_since = (self._low_since if self._low_since is not None else now_ms) \
            if low else None
        if self._last_action is not None and now_ms - self._last_action < cfg.cooldown_s * 1000:
            return None
        sustain_ms = cfg.sustain_s * 1000
        if self._high_since is not None and now_ms - self._high_since >= sustain_ms:
            if len(edge_loads) < cfg.max_edges:
                return self._acted(now_ms, ("start", None))
        if self._low_since is not None and now_ms - self._low_since >= sustain_ms:
            newest = max(edge_loads, key=edge_number)
            return self._acted(now_ms, ("stop", newest))
        return None

    def reset(self) -> None:
        """Forget pending conditions (this node stopped being the ready leader)."""
        self._high_since = None
        self._low_since = None

    def _acted(self, now_ms: int, action: tuple[str, str | None]) -> tuple[str, str | None]:
        """Remember that we acted: restart both timers and the cooldown."""
        self._last_action = now_ms
        self._high_since = None
        self._low_since = None
        return action

    def next_edge_id(self, existing: list[str]) -> str:
        """The lowest unused `eN` id (`existing` may hold any ids; only `eN` ones count)."""
        used = {edge_number(e) for e in existing if is_edge_id(e)}
        n = 1
        while n in used:
            n += 1
        return "e%d" % n
