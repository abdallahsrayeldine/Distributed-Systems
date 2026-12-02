"""Test harness: a real cluster of `Node` objects on localhost TCP inside one event loop.

Role: scenario tests for the integration layer (gateway, feed, leader duties, failover) run the
same code as the production processes, over real sockets, with short Raft timers so a test takes
seconds. Crashes are simulated by stopping a node and starting a fresh `Node` on the same data
directory, which is what a restart after `kill -9` looks like to Raft (everything in memory is
gone, the files remain). Real process kills are covered by the multiprocess tests.
"""
from __future__ import annotations

import asyncio
import socket
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.node import Node, NodeConfig

FAST_RAFT = {"heartbeat_ms": 40, "election_timeout_min_ms": 200, "election_timeout_max_ms": 400}


def free_ports(n: int) -> list[int]:
    """`n` currently free TCP ports on 127.0.0.1."""
    socks = [socket.socket() for _ in range(n)]
    try:
        for s in socks:
            s.bind(("127.0.0.1", 0))
        return [int(s.getsockname()[1]) for s in socks]
    finally:
        for s in socks:
            s.close()


class LocalCluster:
    """`voters` voters n1..nK plus `edges` edge nodes e1..eM with a static peer list."""

    def __init__(self, tmp: Path, voters: int = 3, edges: int = 0,
                 raft: dict[str, int] | None = None, **extra: Any) -> None:
        """Pick ports and write nothing yet; call `start()`."""
        self.tmp = tmp
        ids = ["n%d" % (i + 1) for i in range(voters)] + ["e%d" % (i + 1) for i in range(edges)]
        ports = free_ports(len(ids))
        self.ports = dict(zip(ids, ports, strict=True))
        self.voter_ids = ids[:voters]
        self.edge_ids = ids[voters:]
        self.raft = raft or FAST_RAFT
        self.extra = extra
        self.nodes: dict[str, Node] = {}
        self._clients: list[UserClient] = []

    @property
    def data_root(self) -> Path:
        """Folder holding one data directory per node (input of the checker)."""
        return self.tmp / "data"

    def config(self, node_id: str) -> NodeConfig:
        """Config of one node: everyone is listed as a peer, with its role."""
        peers = {i: {"host": "127.0.0.1", "port": p,
                     "role": "edge" if i in self.edge_ids else "voter"}
                 for i, p in self.ports.items()}
        return NodeConfig(
            id=node_id, role="edge" if node_id in self.edge_ids else "voter", host="127.0.0.1",
            port=self.ports[node_id], bind_host="127.0.0.1",
            data_dir=str(self.data_root / node_id), peers=peers,
            expected_voters=len(self.voter_ids), raft=dict(self.raft), tick_ms=5,
            seed=hash(node_id) & 0xFFFF, **self.extra)

    async def start(self, only: list[str] | None = None) -> None:
        """Start the given nodes (default all) concurrently."""
        ids = only if only is not None else list(self.ports)
        new = {i: Node(self.config(i)) for i in ids}
        self.nodes.update(new)
        await asyncio.gather(*(n.start() for n in new.values()))

    async def stop_node(self, node_id: str) -> None:
        """Stop one node (its files stay)."""
        await self.nodes.pop(node_id).stop()

    async def restart(self, node_id: str) -> None:
        """Stop (if running) and start the node again from its data directory."""
        if node_id in self.nodes:
            await self.stop_node(node_id)
        await self.start([node_id])

    async def stop(self) -> None:
        """Stop every node and client."""
        for c in self._clients:
            await c.close()
        await asyncio.gather(*(n.stop() for n in self.nodes.values()))
        self.nodes.clear()

    def cluster(self, nodes: list[str] | None = None) -> Cluster:
        """A `Cluster` description for clients (voters only by default)."""
        ids = nodes or self.voter_ids
        return Cluster({i: {"host": "127.0.0.1", "port": self.ports[i]} for i in ids})

    def client(self, user: str, nodes: list[str] | None = None,
               entry: list[str] | None = None) -> UserClient:
        """A user client; it is closed by `stop()`."""
        c = UserClient(user, self.cluster(nodes), entry, request_timeout_s=3.0)
        self._clients.append(c)
        return c

    def leader(self) -> Node | None:
        """The running voter that currently believes it is the ready leader, if any."""
        for n in self.nodes.values():
            if n.gateway is not None and n.gateway.ready():
                return n
        return None

    async def wait_for(self, cond: Callable[[], bool], timeout_s: float = 10.0,
                       what: str = "condition") -> None:
        """Poll until `cond()` is true or fail."""
        end = time.monotonic() + timeout_s
        while time.monotonic() < end:
            if cond():
                return
            await asyncio.sleep(0.02)
        raise AssertionError("timed out waiting for %s" % what)

    async def wait_leader(self, timeout_s: float = 10.0) -> Node:
        """Wait until some voter is a ready leader and return it."""
        await self.wait_for(lambda: self.leader() is not None, timeout_s, "a ready leader")
        leader = self.leader()
        assert leader is not None
        return leader

    async def wait_converged(self, timeout_s: float = 10.0) -> None:
        """Wait until every running node has applied the leader's whole log."""
        leader = await self.wait_leader(timeout_s)

        def done() -> bool:
            assert leader.raft is not None
            target = leader.raft.last_index
            return all(n.raft is not None and n.raft.last_applied >= target
                       for n in self.nodes.values())

        await self.wait_for(done, timeout_s, "all nodes to apply the log")
