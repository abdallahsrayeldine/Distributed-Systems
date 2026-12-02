"""Autoscaler end to end: watcher load makes the leader start an edge node through a launcher.

Real processes: 3 voters + name server (as in test_processes), an in-process launcher that spawns
the edge node as another OS process, 4 live watchers on the leader. After the sustain time the
leader asks the launcher for an edge node; the edge registers, catches up as a learner and serves
reads; when the watchers leave, the leader stops it again.
"""
from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from bidraft.launcher.launcher import Launcher, LauncherServer
from tests.multiprocess.procs import ProcCluster
from tests.scenarios.node.harness import free_ports

pytestmark = pytest.mark.multiprocess


async def open_watchers(port: int, n: int) -> list[asyncio.StreamWriter]:
    """Open `n` raw connections that subscribe to every auction (each one counts as load)."""
    writers = []
    for i in range(n):
        _reader, writer = await asyncio.open_connection("127.0.0.1", port)
        msg = {"type": "SUBSCRIBE", "from": "w%d" % i, "req_id": "w%d-1" % i,
               "auction_id": "*", "since": 0}
        writer.write((json.dumps(msg) + "\n").encode())
        await writer.drain()
        writers.append(writer)
    return writers


async def until(cond: Any, timeout_s: float, what: str) -> None:
    """Await an async predicate becoming true."""
    end = time.monotonic() + timeout_s
    while time.monotonic() < end:
        if await cond():
            return
        await asyncio.sleep(0.25)
    raise AssertionError("timed out waiting for " + what)


def test_sustained_watcher_load_starts_and_later_stops_an_edge(tmp_path: Path) -> None:
    async def scenario() -> None:
        launcher_port, edge_base = free_ports(2)[0], free_ports(1)[0] - 1
        pc = ProcCluster(tmp_path, extra={"autoscale": {
            "enabled": True, "high": 3, "low": 1, "sustain_s": 1.5, "cooldown_s": 2,
            "max_edges": 1, "launchers": [{"host": "127.0.0.1", "port": launcher_port}],
            "edge_port_base": edge_base}})
        template = pc.edge_template()
        edge_argv = [sys.executable, "-I", "-m", "bidraft.node", "--config", str(template),
                     "--id", "{node_id}", "--port", "{port}",
                     "--data-dir", str(pc.data_root / "{node_id}")]
        launcher = Launcher(tmp_path / "run", {}, edge_argv)
        server = LauncherServer(launcher, "127.0.0.1", launcher_port)
        await server.start()
        pc.start_all()
        watchers: list[asyncio.StreamWriter] = []
        try:
            leader = await pc.wait_ready_leader()
            watchers = await open_watchers(pc.ports[leader], 4)

            async def edge_is_learner() -> bool:
                s = await pc.status(leader)
                return bool(s and "e1" in s["learners"])

            await until(edge_is_learner, 40, "the leader to add edge e1 as a learner")
            edge = await _edge_status(edge_base + 1)
            assert edge["role"] == "LEARNER" and edge["node_role"] == "edge"
            s = await pc.status(leader)
            assert s is not None and s["autoscale"]["recent"][0]["action"] == "start"

            for w in watchers:                       # the crowd leaves
                w.close()
            watchers = []

            async def edge_is_gone() -> bool:
                return launcher.list() == [] or not launcher.list()[0]["running"]

            await until(edge_is_gone, 40, "the leader to stop the idle edge")
        finally:
            for w in watchers:
                w.close()
            for item in launcher.list():
                launcher.stop_edge(item["node_id"])
            await server.stop()
            pc.stop_all()

    asyncio.run(asyncio.wait_for(scenario(), 150))


async def _edge_status(port: int) -> dict[str, Any]:
    """STATUS of the edge node on `port` (retried: it may still be starting)."""
    from bidraft.cli.client import UserClient
    from bidraft.cli.cluster import Cluster

    client = UserClient("probe", Cluster({"e1": {"host": "127.0.0.1", "port": port}}),
                        request_timeout_s=2.0)
    try:
        for _ in range(60):
            try:
                reply = await client.read("STATUS", node="e1")
                data = dict(reply["data"])
                if data.get("ready"):
                    return data
            except (ConnectionError, KeyError):
                pass
            await asyncio.sleep(0.5)
        raise AssertionError("edge never became ready")
    finally:
        await client.close()
