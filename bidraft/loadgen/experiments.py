"""Experiments of the improvement plan (S29, `docs/IMPROVEMENT_PLAN.md` section 5).

Regions are simulated, and every result says so: a distant user is a client with `sim_rtt_ms`
(each request waits half of it before sending and half after the reply), and voters "in other
regions" get FAULT `delay_to` rules between them (the fault layer delays node-to-node sends).

- E1 `deadline_probe`: bids sent `margin` ms before an auction's deadline (by the leader's clock,
  estimated with Cristian's method from STATUS `now_ms`); how many arrive too late.
- E2 `set_delays` / `heal`: delay between voters, then the usual sweep and failover.
- E3 `edge_reads`: fast and fresh reads at an edge right after a write through the leader:
  latency and how often a fast read misses the write (a fresh read must never miss it).
- E5 `deadline_failover`: the leader is killed just before a deadline; bids sent during the
  outage are judged after the new leader's NOOP extends the auction (D35, S22).
"""
from __future__ import annotations

import asyncio
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.loadgen.failover import current_leader
from bidraft.loadgen.stats import summarize
from bidraft.state_machine.model import OPEN
from bidraft.transport.client import PeerClient

SIMULATED = "regions simulated with injected delay (client sim_rtt_ms, FAULT delay_to)"


def wall_ms() -> float:
    """The local wall clock in milliseconds."""
    return time.time() * 1000


async def server_offset(client: UserClient, node: str, samples: int = 5) -> float:
    """Milliseconds to add to the local wall clock to get `node`'s clock (Cristian: the sample
    with the shortest round trip, server time taken at its middle)."""
    best: tuple[float, float] | None = None
    for _ in range(samples):
        t0 = wall_ms()
        data = (await client.read("STATUS", node=node)).get("data", {})
        t1 = wall_ms()
        if isinstance(data.get("now_ms"), (int, float)):
            cand = (t1 - t0, float(data["now_ms"]) - (t0 + t1) / 2)
            if best is None or cand[0] < best[0]:
                best = cand
    if best is None:
        raise RuntimeError("%s reports no now_ms in STATUS" % node)
    return best[1]


async def _sleep_until_server(at_server_ms: float, offset_ms: float) -> None:
    """Sleep until the local wall clock reaches `at_server_ms` on the server's clock."""
    wait = (at_server_ms - offset_ms - wall_ms()) / 1000
    if wait > 0:
        await asyncio.sleep(wait)


async def deadline_probe(cluster: Cluster, margins_ms: list[int], per_margin: int,
                         sim_rtt_ms: float = 0.0, duration_ms: int = 1500,
                         entry: list[str] | None = None) -> dict[str, Any]:
    """E1: one short auction per probe; the bidder (with the simulated round trip) sends one bid
    `margin` ms before the deadline by the leader's clock. A bid is late when its log entry's
    time is at or after the deadline (`AUCTION_CLOSED`, CONTRACTS 3.3)."""
    seller = UserClient("e1-seller", cluster, entry, request_timeout_s=3.0)
    bidder = UserClient("e1-bidder", cluster, entry, request_timeout_s=3.0,
                        sim_rtt_ms=sim_rtt_ms)
    rows: list[dict[str, Any]] = []
    latencies: list[float] = []
    try:
        leader = await current_leader(seller, cluster)
        offset = await server_offset(bidder, leader)
        for margin in margins_ms:
            codes: Counter[str] = Counter()
            for k in range(per_margin):
                r = await seller.write("CREATE_AUCTION", seller="e1-seller",
                                       item="e1-%d-%d" % (margin, k), start_price=1,
                                       duration_ms=duration_ms)
                if not r.get("ok"):
                    codes["create_failed"] += 1
                    continue
                aid, deadline = str(r["data"]["auction_id"]), float(r["data"]["deadline"])
                await _sleep_until_server(deadline - margin, offset)
                t0 = time.monotonic()
                reply = await bidder.write("PLACE_BID", deadline_s=5.0, auction_id=aid,
                                           user="e1-bidder", amount=2)
                latencies.append((time.monotonic() - t0) * 1000)
                codes["accepted" if reply.get("ok") else str(reply.get("code"))] += 1
            sent = sum(v for c, v in codes.items() if c != "create_failed")
            rows.append({"margin_ms": margin, "sent": sent, "codes": dict(codes),
                         "late": codes.get("AUCTION_CLOSED", 0),
                         "late_rate": round(codes.get("AUCTION_CLOSED", 0) / sent, 3)
                         if sent else None})
    finally:
        await seller.close()
        await bidder.close()
    return {"kind": "deadline_probe", "simulated": SIMULATED, "sim_rtt_ms": sim_rtt_ms,
            "duration_ms": duration_ms, "offset_ms": round(offset, 1), "leader": leader,
            "rows": rows, "bid_latency_ms": summarize(latencies)}


async def _fault(client: PeerClient, node: str, seq: int, **fields: Any) -> dict[str, Any]:
    """One FAULT request (signed when the cluster has a key)."""
    msg = {"type": "FAULT", "from": "loadgen", "req_id": "lg-fault-%d" % seq, **fields}
    reply = await client.request(node, msg, 5.0)
    if not reply.get("ok"):
        raise RuntimeError("FAULT %r on %s failed: %r" % (fields, node, reply))
    return reply


async def set_delays(cluster: Cluster, nodes: list[str], ms: int,
                     to: list[str] | None = None) -> dict[str, Any]:
    """E2/E3: every node in `nodes` delays its sends to every other node in `to` (default: the
    other `nodes`) by `ms`. Raft messages go both ways, so between two delayed voters a round
    trip costs 2 * ms; a request from a delayed node waits `ms` once (replies are not delayed)."""
    client = PeerClient(cluster.resolve, "loadgen", auth=cluster.authenticator())
    done: dict[str, list[str]] = {}
    try:
        for i, node in enumerate(nodes):
            targets = [t for t in (to if to is not None else nodes) if t != node]
            if targets:
                await _fault(client, node, i, action="delay_to", targets=targets, ms=int(ms))
                done[node] = targets
    finally:
        await client.close()
    return {"kind": "delay", "simulated": SIMULATED, "ms": ms, "rules": done}


async def heal(cluster: Cluster, nodes: list[str]) -> dict[str, Any]:
    """Remove every fault rule on the given nodes (unreachable ones are reported, not fatal)."""
    client = PeerClient(cluster.resolve, "loadgen", auth=cluster.authenticator())
    out: dict[str, Any] = {}
    try:
        for i, node in enumerate(nodes):
            try:
                await _fault(client, node, 1000 + i, action="heal")
                out[node] = "healed"
            except (asyncio.TimeoutError, ConnectionError, RuntimeError) as exc:
                out[node] = "error: %s" % type(exc).__name__
    finally:
        await client.close()
    return {"kind": "heal", "nodes": out}


async def edge_reads(cluster: Cluster, edge: str, count: int,
                     entry: list[str] | None = None) -> dict[str, Any]:
    """E3: write through the voters, then read the balance at `edge` with a fast and a fresh read.
    Fast reads may miss the write just acknowledged (stale); fresh reads (ReadIndex) never may."""
    writer = UserClient("e3-writer", cluster, entry, request_timeout_s=3.0)
    reader = UserClient("e3-reader", cluster, [edge], request_timeout_s=5.0)
    fast_ms: list[float] = []
    fresh_ms: list[float] = []
    stale_fast = stale_fresh = failed = 0
    try:
        for _ in range(count):
            w = await writer.write("DEPOSIT", deadline_s=5.0, user="e3-reader", amount=1)
            if not w.get("ok"):
                failed += 1
                continue
            expected = int(w["data"].get("balance", 0))
            for fresh, samples in ((False, fast_ms), (True, fresh_ms)):
                t0 = time.monotonic()
                r = await reader.read("QUERY", node=edge, what="balance", user="e3-reader",
                                      fresh=fresh)
                samples.append((time.monotonic() - t0) * 1000)
                seen = int((r.get("data") or {}).get("balance", -1)) if r.get("ok") else -1
                if seen < expected:
                    if fresh:
                        stale_fresh += 1
                    else:
                        stale_fast += 1
    finally:
        await writer.close()
        await reader.close()
    done = len(fast_ms)
    return {"kind": "edge_reads", "simulated": SIMULATED, "edge": edge, "reads": done,
            "failed_writes": failed, "fast_ms": summarize(fast_ms),
            "fresh_ms": summarize(fresh_ms), "stale_fast": stale_fast,
            "stale_fast_rate": round(stale_fast / done, 3) if done else None,
            "stale_fresh": stale_fresh}


async def deadline_failover(cluster: Cluster, kill: Callable[[str], Awaitable[None]],
                            lead_ms: int = 400, duration_ms: int = 4000, bidders: int = 3,
                            entry: list[str] | None = None) -> dict[str, Any]:
    """E5: create an auction with no bids, kill the leader `lead_ms` before its deadline, then
    let `bidders` bid (retrying through the election). Without the failover extension every one
    of them would be late; with it (V14) the new leader's NOOP moves the deadline to 60 s after
    itself and the bids count. A run where CLOSE committed before the kill is marked invalid."""
    ops = UserClient("e5-ops", cluster, entry, request_timeout_s=2.0)
    events: list[dict[str, Any]] = []
    watcher: asyncio.Future[None] | None = None
    clients = [UserClient("e5-b%d" % i, cluster, entry, request_timeout_s=2.0)
               for i in range(bidders)]
    try:
        leader = await current_leader(ops, cluster)
        r = await ops.write("CREATE_AUCTION", seller="e5-seller", item="e5", start_price=1,
                            duration_ms=duration_ms)
        if not r.get("ok"):
            raise RuntimeError("could not create the auction: %r" % (r,))
        aid, deadline = str(r["data"]["auction_id"]), int(r["data"]["deadline"])
        follower = next(n for n in cluster.node_ids() if n != leader
                        and not cluster.nodes[n].get("edge"))

        async def watch() -> None:
            async for msg in ops.watch(aid, follower, since=0):
                events.append(dict(msg["event"]))

        watcher = asyncio.ensure_future(watch())
        offset = await server_offset(ops, leader)
        await _sleep_until_server(deadline - lead_ms, offset)
        before = (await ops.read("QUERY", node=follower, what="auction",
                                 auction_id=aid))["data"]["auction"]
        t_kill = time.monotonic()
        await kill(leader)
        t_killed = time.monotonic()
        replies = await asyncio.gather(*(
            c.write("PLACE_BID", deadline_s=20.0, auction_id=aid, user="e5-b%d" % i,
                    amount=10 + i) for i, c in enumerate(clients)))
        took = round((time.monotonic() - t_killed) * 1000)
        alive = [n for n in cluster.node_ids() if n != leader]
        after = (await ops.read("QUERY", node=follower, what="auction",
                                auction_id=aid))["data"]["auction"]
        await asyncio.sleep(0.5)
    finally:
        if watcher is not None:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
        for c in [ops, *clients]:
            await c.close()
    codes = Counter("accepted" if x.get("ok") else str(x.get("code")) for x in replies)
    extended = [e for e in events if e.get("type") == "EXTENDED"]
    return {"kind": "deadline_failover", "killed": leader, "watched_at": follower,
            "alive": alive, "lead_ms": lead_ms, "valid": before.get("status") == OPEN,
            "deadline_before": deadline, "deadline_after": after.get("deadline"),
            "bids_codes": dict(codes), "late": codes.get("AUCTION_CLOSED", 0),
            "bids_done_ms": took,
            "kill_call_ms": round((t_killed - t_kill) * 1000),
            "extended": [{"reason": e.get("reason"), "deadline": e.get("deadline")}
                         for e in extended],
            "failover_extension": any(e.get("reason") == "failover" for e in extended)}
