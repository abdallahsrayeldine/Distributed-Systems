"""FaultLayer: per-node drop/delay/partition rules applied at the transport hook points.

Role: decides, for every message a node sends or receives, whether it is dropped or delayed.
Rules are changed at runtime by `FAULT` messages (`handle`) or directly from Python
(`apply_rule`), live in memory only (a restarted node is healed, contract section 5), and
every injection is logged and counted.

Where it sits in the flow: `PeerClient.send` calls `on_send(dst, msg)` before queueing and
`MessageServer` / `PeerClient` call `on_recv(src, msg)` for each incoming message. The node
must give the *same* FaultLayer instance to both, otherwise `drop_from` and the inbound half
of `partition` would not apply to Raft traffic (which arrives on the server side).

Safety property: `FAULT` messages and their `FAULT_REPLY` are never dropped or delayed,
otherwise a node that was partitioned could never receive the `heal` that repairs it.
"""
from __future__ import annotations

import random
from collections.abc import Callable, Iterable
from typing import Any

Logger = Callable[..., None]  # logger(event, **fields), the signature of NodeLog.log

ACTIONS = ("drop_to", "drop_from", "delay_to", "partition", "heal", "status")
FAULT_TYPE = "FAULT"
FAULT_REPLY_TYPE = "FAULT_REPLY"
# Control traffic that is never faulted: the request and its reply (a partitioned operator
# must still get the answer to its own `heal`).
_EXEMPT_TYPES = (FAULT_TYPE, FAULT_REPLY_TYPE)
# Upper bound for `ms` and `jitter_ms` (one hour). FAULT is unauthenticated: an absurd value
# (10**400) made `on_send` raise OverflowError into every later send, and a merely huge one
# would block the head of the destination queue for ever.
MAX_DELAY_MS = 3_600_000


class FaultLayer:
    """Holds the active fault rules of one node and answers the transport hooks."""

    def __init__(
        self,
        node_id: str | None = None,
        logger: Logger | None = None,
        rng: random.Random | None = None,
    ) -> None:
        """Create a healed layer.

        `node_id` is only used in replies; `logger(event, **fields)` receives every injected
        fault (pass `NodeLog.log`); `rng` draws the delay jitter (seed it in tests).
        """
        self.node_id = node_id or ""
        self._logger = logger
        self._rng = rng if rng is not None else random.Random()
        self._drop_to: set[str] = set()
        self._drop_from: set[str] = set()
        self._partition: set[str] = set()
        self._delay_to: dict[str, tuple[int, int]] = {}  # target -> (ms, jitter_ms)
        self._dropped_by_rule = {"drop_to": 0, "drop_from": 0, "partition": 0}
        self._dropped_by_type: dict[str, int] = {}
        self._delayed = 0
        self._delayed_by_type: dict[str, int] = {}

    # ------------------------------------------------------------------ hooks

    def on_send(self, dst: str, msg: dict[str, Any]) -> float | None:
        """Hook for an outgoing message: None = drop it, else delay in seconds (0.0 = now)."""
        if msg.get("type") in _EXEMPT_TYPES:
            return 0.0  # control traffic is never faulted
        mtype = str(msg.get("type"))
        if dst in self._partition:
            self._count_drop("partition", mtype)
            self._emit("fault_drop", direction="send", peer=dst, msg_type=mtype, rule="partition")
            return None
        if dst in self._drop_to:
            self._count_drop("drop_to", mtype)
            self._emit("fault_drop", direction="send", peer=dst, msg_type=mtype, rule="drop_to")
            return None
        rule = self._delay_to.get(dst)
        if rule is None:
            return 0.0
        ms, jitter = rule
        # Delay is ms plus a uniform extra in [0, jitter_ms].
        total_ms = ms + (self._rng.uniform(0, jitter) if jitter else 0)
        self._delayed += 1
        self._delayed_by_type[mtype] = self._delayed_by_type.get(mtype, 0) + 1
        self._emit("fault_delay", peer=dst, msg_type=mtype, delay_ms=round(total_ms, 1))
        return total_ms / 1000.0

    def on_recv(self, src: str, msg: dict[str, Any]) -> bool:
        """Hook for an incoming message: False = drop it."""
        if msg.get("type") in _EXEMPT_TYPES:
            return True
        mtype = str(msg.get("type"))
        if src in self._partition:
            self._count_drop("partition", mtype)
            self._emit("fault_drop", direction="recv", peer=src, msg_type=mtype, rule="partition")
            return False
        if src in self._drop_from:
            self._count_drop("drop_from", mtype)
            self._emit("fault_drop", direction="recv", peer=src, msg_type=mtype, rule="drop_from")
            return False
        return True

    # ------------------------------------------------------------------ rules

    def apply_rule(
        self,
        action: str,
        targets: Iterable[str] = (),
        ms: int = 0,
        jitter_ms: int = 0,
    ) -> None:
        """Apply one rule change; raises ValueError for invalid input (state unchanged).

        Rules accumulate: `partition` adds to the partitioned set (it does not replace it).
        `delay_to` with ms == 0 and jitter_ms == 0 removes the delay of those targets.
        `heal` with targets removes every rule for those targets; without targets it clears
        all rules (counters are kept). `status` changes nothing.
        """
        if action not in ACTIONS:
            raise ValueError(f"unknown action {action!r}; expected one of {ACTIONS}")
        names = list(targets)
        if any(not isinstance(t, str) or not t for t in names):
            raise ValueError("targets must be non-empty strings")
        if action in ("drop_to", "drop_from", "delay_to", "partition") and not names:
            raise ValueError(f"{action} needs target or targets")
        if action == "delay_to":
            for value in (ms, jitter_ms):
                if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                    raise ValueError("ms and jitter_ms must be non-negative integers")
                if value > MAX_DELAY_MS:
                    raise ValueError(f"ms and jitter_ms must be <= {MAX_DELAY_MS}")
        if action == "drop_to":
            self._drop_to.update(names)
        elif action == "drop_from":
            self._drop_from.update(names)
        elif action == "partition":
            self._partition.update(names)
        elif action == "delay_to":
            for t in names:
                if ms == 0 and jitter_ms == 0:
                    self._delay_to.pop(t, None)
                else:
                    self._delay_to[t] = (ms, jitter_ms)
        elif action == "heal":
            if names:
                for t in names:
                    self._drop_to.discard(t)
                    self._drop_from.discard(t)
                    self._partition.discard(t)
                    self._delay_to.pop(t, None)
            else:
                self._drop_to.clear()
                self._drop_from.clear()
                self._partition.clear()
                self._delay_to.clear()
        self._emit("fault_rule", action=action, targets=sorted(names), ms=ms, jitter_ms=jitter_ms)

    def handle(self, msg: dict[str, Any]) -> dict[str, Any]:
        """Process a `FAULT` message and return the reply dict (never raises).

        Request: `{"type":"FAULT","action":...,"target"|"targets":[...],"ms":int,"jitter_ms":int}`.
        Reply: `{"type":"FAULT_REPLY","from":node,"reply_to":req_id,"ok":bool,"action":...,
        "state":describe()}` or, on invalid input, `ok: false` plus `error` and no change.
        """
        action = msg.get("action")
        reply: dict[str, Any] = {"type": FAULT_REPLY_TYPE, "from": self.node_id, "action": action}
        if msg.get("req_id") is not None:
            reply["reply_to"] = msg["req_id"]
        try:
            targets = self._targets_of(msg)
            ms = msg.get("ms", 0)
            jitter = msg.get("jitter_ms", 0)
            if not isinstance(action, str):
                raise ValueError("action must be a string")
            self.apply_rule(action, targets, ms, jitter)
            reply["ok"] = True
        except ValueError as exc:
            reply["ok"] = False
            reply["error"] = str(exc)
            self._emit("fault_rejected", error=str(exc), action=str(action))
        reply["state"] = self.describe()
        return reply

    @staticmethod
    def _targets_of(msg: dict[str, Any]) -> list[str]:
        """Read `targets` (list) or `target` (single string) from a FAULT message."""
        if "targets" in msg and msg["targets"] is not None:
            targets = msg["targets"]
            if not isinstance(targets, (list, tuple)):
                raise ValueError("targets must be a list")
            return list(targets)
        if msg.get("target") is not None:
            return [msg["target"]]
        return []

    # ------------------------------------------------------------------ introspection

    def describe(self) -> dict[str, Any]:
        """JSON-ready view of the active rules and the drop/delay counters (for STATUS)."""
        return {
            "drop_to": sorted(self._drop_to),
            "drop_from": sorted(self._drop_from),
            "partition": sorted(self._partition),
            "delay_to": {
                t: {"ms": ms, "jitter_ms": j} for t, (ms, j) in sorted(self._delay_to.items())
            },
            "counters": {
                "dropped": sum(self._dropped_by_rule.values()),
                "delayed": self._delayed,
                "dropped_by_rule": dict(self._dropped_by_rule),
                "dropped_by_type": dict(self._dropped_by_type),
                "delayed_by_type": dict(self._delayed_by_type),
            },
        }

    @property
    def active(self) -> bool:
        """True when at least one rule is installed."""
        return bool(self._drop_to or self._drop_from or self._partition or self._delay_to)

    def _count_drop(self, rule: str, mtype: str) -> None:
        """Bump the drop counters."""
        self._dropped_by_rule[rule] += 1
        self._dropped_by_type[mtype] = self._dropped_by_type.get(mtype, 0) + 1

    def _emit(self, event: str, **fields: Any) -> None:
        """Send an event to the injected logger; logging errors never reach the caller."""
        if self._logger is None:
            return
        try:
            self._logger(event, **fields)
        except Exception:  # a broken logger must not change message delivery
            pass
