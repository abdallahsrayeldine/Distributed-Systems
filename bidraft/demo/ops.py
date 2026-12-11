"""Operator hooks of a real cluster: launcher messages and the checker over copied data.

Role: `tools/demo.py` builds a `DemoEnv` from these. Killing and starting nodes goes through the
per-machine launcher named in `cluster.json` (`launchers`, and `machine` of every node); the
name server is a process of the first launcher. The checker hook is supplied by the caller
because it needs the data directories of the three machines (copied with ssh by the tool).
"""
from __future__ import annotations

from typing import Any

from bidraft.cli.cluster import Cluster
from bidraft.demo.env import Hook, NodeHook
from bidraft.transport.client import PeerClient

NS_NODE = "ns"


class LauncherOps:
    """KILL / SPAWN messages to the launcher that manages a node."""

    def __init__(self, cluster: Cluster, ns_machine: str | None = None) -> None:
        """`ns_machine` names the launcher that runs the name server (default: the first)."""
        self.cluster = cluster
        self.ns_machine = ns_machine or next(iter(cluster.launchers), "")
        self._client = PeerClient(lambda name: cluster.launcher_addr(name), "demo",
                                  auth=cluster.authenticator())

    async def _call(self, machine: str, message: dict[str, Any]) -> dict[str, Any]:
        """One launcher request; raises AssertionError when the launcher refuses."""
        if self.cluster.launcher_addr(machine) is None:
            raise AssertionError("no launcher %r in the cluster file" % machine)
        reply = await self._client.request(
            machine, {"from": "demo", "req_id": "demo-%s-%s" % (message["type"], id(message)),
                      **message}, 15.0)
        return reply

    def _machine_of(self, node: str) -> str:
        entry = self.cluster.nodes.get(node)
        if entry is None or not entry.get("machine"):
            raise AssertionError("node %r has no machine in the cluster file" % node)
        return str(entry["machine"])

    async def kill(self, node: str) -> None:
        """Hard-kill a node process (SIGKILL, like a crash)."""
        r = await self._call(self._machine_of(node),
                             {"type": "KILL", "node_id": node, "hard": True})
        assert r.get("ok"), "kill %s failed: %r" % (node, r)

    async def spawn(self, node: str) -> None:
        """Start a configured node process."""
        r = await self._call(self._machine_of(node), {"type": "SPAWN", "node_id": node})
        assert r.get("ok"), "spawn %s failed: %r" % (node, r)

    async def stop_ns(self) -> None:
        """Stop the name server."""
        r = await self._call(self.ns_machine, {"type": "KILL", "node_id": NS_NODE, "hard": True})
        assert r.get("ok"), "stopping the name server failed: %r" % (r,)

    async def start_ns(self) -> None:
        """Start the name server."""
        r = await self._call(self.ns_machine, {"type": "SPAWN", "node_id": NS_NODE})
        assert r.get("ok"), "starting the name server failed: %r" % (r,)

    async def close(self) -> None:
        """Close the launcher connections."""
        await self._client.close()

    def hooks(self) -> tuple[NodeHook, NodeHook, Hook, Hook]:
        """(kill, spawn, stop_ns, start_ns) for a `DemoEnv`."""
        return self.kill, self.spawn, self.stop_ns, self.start_ns
