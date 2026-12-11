"""Fake cluster for dashboard tests: scripted nodes and a scripted launcher on real sockets.

Role: `FakeNode` (tests/unit/cli/fakes.py) runs a real `MessageServer` on a thread. Here each
node answers STATUS, METRICS, QUERY, LOG_TAIL, FAULT and PLACE_BID like a node would, with
state the test can change (`FakeState`), and records every message it receives.
"""
from __future__ import annotations

from typing import Any

from bidraft.transport.server import Reply
from tests.unit.cli.fakes import FakeNode, result

AUCTION = {"id": "a1", "seller": "sam", "item": "lamp", "start_price": 10, "increment": 1,
           "status": "open", "price": 10, "leader": None, "deadline": 4_000_000_000_000,
           "bids": [], "outcome": None}


class FakeState:
    """What one fake node reports; tests mutate the fields."""

    def __init__(self, node_id: str, role: str = "FOLLOWER", leader: str | None = "n1") -> None:
        """A healthy follower of `leader` by default."""
        self.node_id = node_id
        self.role = role
        self.leader = leader
        self.term = 3
        self.applied = 10
        self.ready = True
        self.auctions: list[dict[str, Any]] = [dict(AUCTION)]
        self.balances: dict[str, int] = {"alice": 100}
        self.entries: list[dict[str, Any]] = [
            {"index": i, "term": 1, "type": "NOOP", "ts": 1, "req_id": "r%d" % i, "data": {}}
            for i in range(1, 6)]
        self.faults: dict[str, Any] = {"drop_to": [], "drop_from": [], "partition": [],
                                       "delay_to": {}, "counters": {"dropped": 0, "delayed": 0}}
        self.write_reply: dict[str, Any] | None = None
        self.voters: list[str] = ["n1", "n2", "n3"]
        self.config_index = 0

    def status(self) -> dict[str, Any]:
        """STATUS data."""
        return {"node_id": self.node_id, "role": self.role, "term": self.term,
                "leader": self.leader, "commit": self.applied, "applied": self.applied,
                "last_index": self.applied, "load": 0.0, "ready": self.ready,
                "voters": list(self.voters), "config_index": self.config_index,
                "learners": [], "peers": {},
                "uptime_s": 12.5, "name_server": "ok", "faults": self.faults, "watchers": 0}


def make_handler(state: FakeState) -> Any:
    """A FakeNode handler answering like a node (STATUS, METRICS, QUERY, LOG_TAIL, FAULT, ...)."""

    async def handler(msg: dict[str, Any], reply: Reply) -> None:
        kind = msg["type"]
        if kind == "STATUS":
            await reply(result(data=state.status()))
        elif kind == "METRICS":
            await reply(result(data={"bid_latency_ms": {"p50": 4.0, "p95": 9.0, "max": 12.0,
                                                        "count": 3},
                                     "commits_per_s": 1.5, "bids_per_s": 0.5,
                                     "failover_ms": 350.0 if state.role == "LEADER" else None,
                                     "bids_total": 3}))
        elif kind == "QUERY":
            what = msg.get("what")
            if what == "auctions":
                await reply(result(data={"auctions": state.auctions, "applied": state.applied}))
            elif what == "balances":
                await reply(result(data={"balances": state.balances, "applied": state.applied}))
            else:
                await reply(result(False, "INVALID"))
        elif kind == "LOG_TAIL":
            n = int(msg.get("n", 20))
            await reply(result(data={"entries": state.entries[-n:], "commit": state.applied}))
        elif kind == "FAULT":
            action = msg.get("action")
            targets = list(msg.get("targets") or [])
            if action == "partition":
                state.faults["partition"] = sorted(set(state.faults["partition"]) | set(targets))
            elif action == "heal":
                state.faults["partition"] = []
            await reply({"type": "FAULT_REPLY", "from": state.node_id, "ok": True,
                         "action": action, "state": state.faults})
        elif kind in ("CREATE_AUCTION", "DEPOSIT", "PLACE_BID"):
            if state.role != "LEADER":
                lead = state.leader
                await reply({"type": "NOT_LEADER", "from": state.node_id, "req_id": "nl",
                             "leader": None if lead is None else {"id": lead, "host": "x",
                                                                  "port": 1}})
            else:
                await reply(state.write_reply or result(
                    data={"auction_id": "a1", "price": 11, "leader": msg.get("user"),
                          "leading": True, "deadline": 4_000_000_000_000, "extended": False},
                    index=11))
        else:
            await reply(result(False, "UNSUPPORTED"))

    return handler


class FakeCluster:
    """Three fake nodes n1 (leader), n2, n3 and, optionally, a fake launcher."""

    def __init__(self, with_launcher: bool = False) -> None:
        """Create states, nodes and (optionally) a launcher; use as a context manager."""
        self.states = {"n1": FakeState("n1", "LEADER", "n1"), "n2": FakeState("n2"),
                       "n3": FakeState("n3")}
        self.nodes = {i: FakeNode(make_handler(s)) for i, s in self.states.items()}
        self.launcher: FakeNode | None = None
        self._stopped: set[str] = set()
        if with_launcher:
            self.launcher = FakeNode(self._launcher_handler)

    @staticmethod
    async def _launcher_handler(msg: dict[str, Any], reply: Reply) -> None:
        """LIST / KILL / RESTART / SPAWN answers."""
        if msg["type"] == "LIST":
            await reply(result(data={"nodes": [{"node_id": "n1", "running": True, "pid": 1}]}))
        else:
            await reply(result(data={"node_id": msg.get("node_id"), "pid": 42}))

    def __enter__(self) -> FakeCluster:
        """Start every fake."""
        for n in self.nodes.values():
            n.__enter__()
        if self.launcher is not None:
            self.launcher.__enter__()
        return self

    def stop_node(self, node_id: str) -> None:
        """Stop one fake node for good (its port then refuses connections)."""
        if node_id not in self._stopped:
            self._stopped.add(node_id)
            self.nodes[node_id].__exit__(None, None, None)

    def __exit__(self, *exc: object) -> None:
        """Stop every fake that is still running."""
        for node_id in self.nodes:
            self.stop_node(node_id)
        if self.launcher is not None:
            self.launcher.__exit__(*exc)

    def cluster_dict(self) -> dict[str, Any]:
        """Content of a cluster.json describing the fakes."""
        out: dict[str, Any] = {"nodes": {i: n.addr for i, n in self.nodes.items()}}
        if self.launcher is not None:
            out["launchers"] = {"box": self.launcher.addr}
        return out
