"""A real cluster plus the dashboard server, in one event loop on a background thread.

Role: the dashboard scenario tests and the browser tests need nodes (real `Node` objects on
localhost TCP, tests/scenarios/node/harness.py), a launcher that can kill and restart them, and
the dashboard on top. `LiveStack` runs all of that on its own thread and event loop so that a
synchronous client (Playwright's sync API, urllib) can use the dashboard from the main thread;
`run()` lets the main thread run a coroutine inside that loop (to read node state, stop a node).
"""
from __future__ import annotations

import asyncio
import threading
from collections.abc import Coroutine
from pathlib import Path
from typing import Any, TypeVar

from bidraft.cli.cluster import Cluster
from bidraft.dashboard import Dashboard
from bidraft.transport.server import MessageServer, Reply
from tests.scenarios.node.harness import LocalCluster

T = TypeVar("T")


class InProcLauncher:
    """Speaks the launcher messages (KILL, RESTART, SPAWN, LIST) for a `LocalCluster`."""

    def __init__(self, cluster: LocalCluster) -> None:
        """Serve on an ephemeral port after `start()`."""
        self.cluster = cluster
        self.server = MessageServer("127.0.0.1", 0, self._handle)
        self.log: list[tuple[str, str | None]] = []

    async def start(self) -> None:
        """Listen."""
        await self.server.start()

    async def stop(self) -> None:
        """Stop listening."""
        await self.server.stop()

    async def _handle(self, msg: dict[str, Any], reply: Reply) -> None:
        """Answer one launcher message."""
        kind, node = str(msg["type"]), msg.get("node_id")
        self.log.append((kind, node))
        running = set(self.cluster.nodes)
        ok, code, data = True, "OK", {"node_id": node}
        if kind == "LIST":
            data = {"nodes": [{"node_id": n, "running": n in running, "pid": None}
                              for n in sorted(self.cluster.ports)]}
        elif node not in self.cluster.ports:
            ok, code = False, "UNKNOWN_NODE"
        elif kind == "KILL":
            if node in running:
                await self.cluster.stop_node(node)
            else:
                ok, code = False, "NOT_RUNNING"
        elif kind == "RESTART":
            await self.cluster.restart(node)
        elif kind == "SPAWN":
            if node in running:
                code = "ALREADY_RUNNING"
            else:
                await self.cluster.start([node])
        else:
            ok, code = False, "UNSUPPORTED"
        await reply({"type": "RESULT", "from": "launcher", "req_id": "launcher-1", "ok": ok,
                     "code": code, "data": data})


class LiveStack:
    """LocalCluster + InProcLauncher + Dashboard on a private thread and event loop."""

    def __init__(self, tmp: Path, voters: int = 3, poll_interval_s: float = 0.3) -> None:
        """Nothing runs until `start()`."""
        self.tmp = tmp
        self.voters = voters
        self.poll_interval_s = poll_interval_s
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._run, name="live-stack", daemon=True)
        self.cluster: LocalCluster | None = None
        self.launcher: InProcLauncher | None = None
        self.dashboard: Dashboard | None = None

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def run(self, coro: Coroutine[Any, Any, T], timeout: float = 60.0) -> T:
        """Run a coroutine in the stack's loop and wait for its result."""
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout)

    @property
    def url(self) -> str:
        """Base URL of the dashboard."""
        assert self.dashboard is not None
        return self.dashboard.url

    @property
    def port(self) -> int:
        """Port of the dashboard."""
        assert self.dashboard is not None
        return self.dashboard.port

    async def _start(self) -> None:
        cluster = LocalCluster(self.tmp, voters=self.voters)
        await cluster.start()
        await cluster.wait_leader()
        launcher = InProcLauncher(cluster)
        await launcher.start()
        described = cluster.cluster()
        described.launchers = {"inproc": {"host": "127.0.0.1",
                                          "port": launcher.server.bound_port}}
        dash = Dashboard(Cluster(described.nodes, None, described.launchers), "127.0.0.1", 0,
                         data_dir=cluster.data_root, poll_interval_s=self.poll_interval_s,
                         confirmed_file=self.tmp / "confirmed.jsonl")
        await dash.start()
        self.cluster, self.launcher, self.dashboard = cluster, launcher, dash

    async def _stop(self) -> None:
        if self.dashboard is not None:
            await self.dashboard.stop()
        if self.launcher is not None:
            await self.launcher.stop()
        if self.cluster is not None:
            await self.cluster.stop()

    def start(self) -> LiveStack:
        """Start the thread, the cluster and the dashboard."""
        self.thread.start()
        self.run(self._start(), 90)
        return self

    def stop(self) -> None:
        """Stop everything and the thread."""
        try:
            self.run(self._stop(), 60)
        finally:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self.thread.join(10)
