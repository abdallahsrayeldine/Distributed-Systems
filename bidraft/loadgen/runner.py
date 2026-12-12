"""Closed-loop bid load: N workers each send one bid, wait for the answer, send the next.

Role: measures the write path end to end (client -> gateway -> Raft commit on a majority ->
reply). Throughput is what the workers achieve with the given concurrency; the latency samples
include redirects and retries, because that is what a user experiences. `sweep` repeats the run
with growing concurrency to show where latency starts to climb.

Each worker owns a user `u<i>` and bids on `auctions[i % len(auctions)]` with amounts that only
rise, in ranges that do not overlap between workers; with fewer auctions than workers some bids are
rejected as too low and counted separately. Since S24 (D35) the gateway refuses such a bid before
the log (early reject: no index, no fsync, no consensus round), so those replies are reported as
`early_rejected` and kept out of `logged_latency_ms`, which covers only replies with a log index;
`latency_ms` still covers every reply.
"""
from __future__ import annotations

import asyncio
import time
from collections import Counter
from collections.abc import Callable
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.loadgen.stats import summarize

LONG_AUCTION_MS = 3_600_000   # one hour: the run never reaches a deadline
EARLY_CODES = frozenset({"BID_TOO_LOW", "AUCTION_CLOSED", "SELLER_CANNOT_BID"})


async def create_auctions(cluster: Cluster, count: int, prefix: str = "lg",
                          entry: list[str] | None = None,
                          indexes: list[int] | None = None) -> list[str]:
    """Create `count` long auctions and return their ids.

    If `indexes` is given, the log index of each creation is appended to it.
    """
    seller = UserClient("%s-seller" % prefix, cluster, entry)
    ids: list[str] = []
    try:
        for i in range(count):
            r = await seller.write("CREATE_AUCTION", seller="%s-seller" % prefix,
                                   item="%s-item-%d" % (prefix, i), start_price=1,
                                   duration_ms=LONG_AUCTION_MS)
            if not r.get("ok"):
                raise RuntimeError("could not create an auction: %r" % (r,))
            ids.append(str(r["data"]["auction_id"]))
            if indexes is not None and r.get("index") is not None:
                indexes.append(int(r["index"]))
    finally:
        await seller.close()
    return ids


async def run_bids(
    cluster: Cluster, workers: int, duration_s: float, auctions: list[str] | None = None,
    entry: list[str] | None = None, prefix: str = "lg",
    on_sent: Callable[[str, str, int, float], None] | None = None,
    sim_rtt_ms: float = 0.0,
) -> dict[str, Any]:
    """Run `workers` closed-loop bidders for `duration_s` seconds and summarise.

    `on_sent(auction_id, user, amount, monotonic_time)` is called just before each bid is sent
    (the watcher measurement uses it to match events to bids). `sim_rtt_ms` makes every bidder
    a simulated distant user (S29, E1); the auctions are still created without it.
    """
    ids = auctions or await create_auctions(cluster, max(1, workers), prefix, entry)
    latencies: list[float] = []
    logged: list[float] = []                    # latencies of replies with a log index
    codes: Counter[str] = Counter()
    early = 0                                   # refused by the gateway before the log (S24)
    sent_total = 0
    committed = 0                               # replies that carry a log index
    end = time.monotonic() + duration_s
    clients = [UserClient("%s-u%d" % (prefix, w), cluster, entry, request_timeout_s=5.0,
                          sim_rtt_ms=sim_rtt_ms) for w in range(workers)]

    async def worker(w: int) -> None:
        nonlocal sent_total, committed, early
        client, user = clients[w], "%s-u%d" % (prefix, w)
        auction = ids[w % len(ids)]
        amount = 100 + w * 1_000_000
        while time.monotonic() < end:
            amount += 1
            t0 = time.monotonic()
            if on_sent is not None:
                on_sent(auction, user, amount, t0)
            sent_total += 1
            reply = await client.write("PLACE_BID", deadline_s=10.0, auction_id=auction,
                                       user=user, amount=amount)
            took = (time.monotonic() - t0) * 1000
            latencies.append(took)
            codes["OK" if reply.get("ok") else str(reply.get("code"))] += 1
            if reply.get("index") is not None:   # accepted, or refused by the state machine
                committed += 1                   # (timeouts and UNAVAILABLE have no index)
                logged.append(took)
            elif not reply.get("ok") and reply.get("code") in EARLY_CODES:
                early += 1

    started = time.monotonic()
    try:
        await asyncio.gather(*(worker(w) for w in range(workers)))
    finally:
        for c in clients:
            await c.close()
    elapsed = time.monotonic() - started
    accepted = codes.get("OK", 0)
    return {"kind": "bids", "workers": workers, "auctions": len(ids),
            "duration_s": round(elapsed, 2), "sent": sent_total,
            "committed_per_s": round(committed / elapsed, 1),
            "accepted_per_s": round(accepted / elapsed, 1), "codes": dict(codes),
            "early_rejected": early, "sim_rtt_ms": sim_rtt_ms,
            "latency_ms": summarize(latencies),
            "logged_latency_ms": summarize(logged)}


async def sweep(cluster: Cluster, levels: list[int], duration_s: float,
                entry: list[str] | None = None, sim_rtt_ms: float = 0.0) -> list[dict[str, Any]]:
    """Run `run_bids` once per concurrency level (fresh auctions each time)."""
    out = []
    for n in levels:
        out.append(await run_bids(cluster, n, duration_s, entry=entry, prefix="sw%d" % n,
                                  sim_rtt_ms=sim_rtt_ms))
    return out
