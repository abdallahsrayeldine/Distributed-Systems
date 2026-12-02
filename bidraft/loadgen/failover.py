"""Failover time: how long are writes unavailable after the leader dies?

Role: measures plan goal "failover time". A probe writes a tiny deposit every `interval_s`; at a
chosen moment the current leader is killed (by the caller-supplied `kill` coroutine: a launcher
KILL on the svm machines, a process kill or a node stop in tests); the client-visible outage is the
time from the kill until the first probe that was started after it and was acknowledged. The new
leader's own measurement (METRICS `failover_ms`: leader lost to leader known) is reported as well.
"""
from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster


async def current_leader(client: UserClient, cluster: Cluster, timeout_s: float = 20.0) -> str:
    """Id of a node that reports itself the ready leader."""
    end = time.monotonic() + timeout_s
    while time.monotonic() < end:
        for node_id in cluster.node_ids():
            try:
                data = (await client.read("STATUS", node=node_id)).get("data", {})
            except ConnectionError:
                continue
            if data.get("role") == "LEADER" and data.get("ready"):
                return node_id
        await asyncio.sleep(0.2)
    raise RuntimeError("no ready leader found")


async def measure_failover(cluster: Cluster, kill: Callable[[str], Awaitable[None]],
                           warmup_s: float = 2.0, interval_s: float = 0.05,
                           timeout_s: float = 60.0) -> dict[str, Any]:
    """Kill the leader once and report the outage seen by a writing client."""
    client = UserClient("fo-probe", cluster, request_timeout_s=1.0)
    stop = asyncio.Event()
    probes: list[tuple[float, float, bool]] = []     # (started, finished, acknowledged)

    async def probe() -> None:
        while not stop.is_set():
            t0 = time.monotonic()
            reply = await client.write("DEPOSIT", deadline_s=1.5, user="fo-probe", amount=1)
            probes.append((t0, time.monotonic(), bool(reply.get("ok"))))
            await asyncio.sleep(interval_s)

    leader = await current_leader(client, cluster)
    task = asyncio.ensure_future(probe())
    try:
        await asyncio.sleep(warmup_s)
        t_kill = time.monotonic()                # the outage is counted from here...
        await kill(leader)
        t_killed = time.monotonic()              # ...but only a probe sent after the kill returned
        end = t_kill + timeout_s                 # can have been served by a new leader (ISSUE-423)
        recovered: float | None = None
        while time.monotonic() < end and recovered is None:
            await asyncio.sleep(0.05)
            for t0, t1, ok in probes:
                if ok and t0 > t_killed:
                    recovered = t1
                    break
        new_leader = None
        server_ms = None
        if recovered is not None:
            alive = [n for n in cluster.node_ids() if n != leader]
            sub = Cluster({n: cluster.nodes[n] for n in alive}, None, {})
            new_leader = await current_leader(client, sub)
            m = (await client.read("METRICS", node=new_leader)).get("data", {})
            server_ms = m.get("failover_ms")
    finally:
        stop.set()
        await asyncio.gather(task, return_exceptions=True)
        await client.close()
    failed = sum(1 for _t0, _t1, ok in probes if not ok)
    return {"kind": "failover", "killed": leader, "new_leader": new_leader,
            "outage_ms": None if recovered is None else round((recovered - t_kill) * 1000),
            "server_failover_ms": server_ms, "probes": len(probes), "failed_probes": failed}
