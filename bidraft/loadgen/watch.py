"""Watcher fan-out: how fast does a committed bid reach many live watchers?

Role: measures plan goal "live feed scales with edge nodes". `run_watchers` opens `count`
watchers spread over the given nodes (for example only the voters, or the voters plus edge nodes),
runs a steady bid load, and records for each bid the time from sending it to a watcher receiving
its BID event. Sender and watchers run in this one process, so the clocks are the same and no
clock synchronisation between machines is involved.

Placement: round robin over `nodes` (default), or with `srv=True` the client-side load balancer
of D35/S25: one LOOKUP at the name server (with the watchers' `zone`), then each watcher takes the
first node of an RFC 2782 order (seeded), restricted to `nodes` when given. `per_node` reports
where the watchers went.
"""
from __future__ import annotations

import asyncio
import random
import time
from collections import Counter
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.cli.srv import learn, lookup, srv_order
from bidraft.loadgen.runner import create_auctions, run_bids
from bidraft.loadgen.stats import summarize


async def place_watchers(cluster: Cluster, count: int, nodes: list[str], srv: bool = False,
                         zone: str | None = None, seed: int = 0) -> list[str]:
    """The node each of `count` watchers uses: round robin over `nodes`, or SRV order."""
    if srv:
        records = await lookup(cluster, zone, user="wt")
        learn(cluster, records)
        if nodes:
            records = [r for r in records if r["node_id"] in nodes]
        if records:
            rng = random.Random(seed)
            return [str(srv_order(records, rng)[0]["node_id"]) for _ in range(count)]
    if not nodes:
        raise ValueError("need at least one node to watch")
    return [nodes[i % len(nodes)] for i in range(count)]


async def run_watchers(cluster: Cluster, count: int, nodes: list[str], bid_workers: int,
                       duration_s: float, entry: list[str] | None = None, *, srv: bool = False,
                       zone: str | None = None, seed: int = 0) -> dict[str, Any]:
    """Run `count` watchers on `nodes` (round robin, or SRV with `srv`) while `bid_workers`
    bidders run."""
    placement = await place_watchers(cluster, count, nodes, srv, zone, seed)
    created: list[int] = []
    auctions = await create_auctions(cluster, max(1, bid_workers), "wt", entry, created)
    since = max(created, default=0)       # watch from now on; the old history is not the load
    sent: dict[tuple[str, str, int], float] = {}
    latencies: list[float] = []
    seen_per_watcher = [0] * count
    ready = 0

    def on_sent(auction: str, user: str, amount: int, t: float) -> None:
        sent[(auction, user, amount)] = t

    async def watcher(i: int, client: UserClient) -> None:
        nonlocal ready
        node = placement[i]
        first = True
        async for msg in client.watch("*", node, since=since):
            if first:
                first = False
                ready += 1
            ev = msg["event"]
            if ev.get("type") != "BID" or ev.get("kind") != "BID":
                continue
            t0 = sent.get((str(ev["auction_id"]), str(ev["user"]), int(ev["value"])))
            if t0 is not None:
                latencies.append((time.monotonic() - t0) * 1000)
                seen_per_watcher[i] += 1

    clients = [UserClient("wt-w%d" % i, cluster) for i in range(count)]
    tasks = [asyncio.ensure_future(watcher(i, c)) for i, c in enumerate(clients)]
    await asyncio.sleep(min(2.0, 0.5 + count / 500))     # let the subscriptions settle
    try:
        bids = await run_bids(cluster, bid_workers, duration_s, auctions, entry, "wt",
                              on_sent=on_sent)
        await asyncio.sleep(1.0)                          # the last events are still on the way
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for c in clients:
            await c.close()
    accepted = bids["codes"].get("OK", 0)
    return {"kind": "watchers", "watchers": count, "nodes": nodes, "bid_workers": bid_workers,
            "placement": "srv" if srv else "round_robin", "per_node": dict(Counter(placement)),
            "bids": bids, "event_latency_ms": summarize(latencies),
            "events_delivered": len(latencies),
            "complete_watchers": sum(1 for n in seen_per_watcher if n >= accepted > 0)}
