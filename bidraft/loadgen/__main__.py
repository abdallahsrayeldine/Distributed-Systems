"""Command line: `python -m bidraft.loadgen bids|sweep|watch|failover --cluster cluster.json`.

Role: the entry point for the measurements of docs/RESULTS.md. Every sub-command prints one JSON
document (the same dicts the library returns) and, with `--out FILE`, appends it as a line to FILE.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

from bidraft.cli.cluster import Cluster
from bidraft.loadgen.failover import measure_failover
from bidraft.loadgen.runner import run_bids, sweep
from bidraft.loadgen.watch import run_watchers
from bidraft.transport.client import PeerClient


def build_parser() -> argparse.ArgumentParser:
    """Argument parser for all sub-commands."""
    p = argparse.ArgumentParser(prog="bidraft-loadgen", description="BidRaft load and measurements")
    p.add_argument("--cluster", type=Path, required=True)
    p.add_argument("--entry", help="comma separated node ids to send writes to first")
    p.add_argument("--out", type=Path, help="append the result as one JSON line to this file")
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("bids", help="closed-loop bid load")
    b.add_argument("--workers", type=int, default=8)
    b.add_argument("--duration", type=float, default=20.0)
    s = sub.add_parser("sweep", help="bid load at growing concurrency")
    s.add_argument("--levels", default="1,2,4,8,16,32")
    s.add_argument("--duration", type=float, default=10.0)
    w = sub.add_parser("watch", help="event latency to many watchers")
    w.add_argument("--watchers", type=int, default=100)
    w.add_argument("--nodes", default="",
                   help="comma separated node ids to watch through (required without --srv; "
                        "with --srv it restricts the candidates)")
    w.add_argument("--srv", action="store_true",
                   help="place watchers with the name server's SRV records (D35) instead of "
                        "round robin")
    w.add_argument("--zone", help="the watchers' zone for --srv")
    w.add_argument("--seed", type=int, default=0, help="seed of the SRV choice")
    w.add_argument("--workers", type=int, default=4)
    w.add_argument("--duration", type=float, default=15.0)
    f = sub.add_parser("failover", help="kill the leader once and measure the outage")
    f.add_argument("--launcher",
                   help="launcher name to use for the KILL (default: the machine of the leader)")
    f.add_argument("--warmup", type=float, default=2.0)
    return p


def launcher_kill(cluster: Cluster, name: str | None) -> Any:
    """A `kill(node_id)` coroutine that sends a hard KILL to the launcher of the node's machine.

    `name` forces one launcher; otherwise the `machine` field of the node's cluster.json entry
    says which launcher manages it.
    """
    client = PeerClient(lambda dst: cluster.launcher_addr(dst), "loadgen",
                        auth=cluster.authenticator())
    seq = [0]

    async def kill(node_id: str) -> None:
        launcher = name or str(cluster.nodes[node_id].get("machine"))
        if cluster.launcher_addr(launcher) is None:
            raise RuntimeError("no launcher for %s (machine %r)" % (node_id, launcher))
        seq[0] += 1
        reply = await client.request(launcher, {"type": "KILL", "from": "loadgen",
                                                  "req_id": "lg-kill-%d" % seq[0],
                                                  "node_id": node_id, "hard": True}, 10.0)
        if not reply.get("ok"):
            raise RuntimeError("KILL %s failed: %r" % (node_id, reply))

    return kill


async def run(args: argparse.Namespace) -> dict[str, Any] | list[dict[str, Any]]:
    """Execute the chosen sub-command."""
    cluster = Cluster.load(args.cluster)
    entry = args.entry.split(",") if args.entry else None
    if args.cmd == "bids":
        return await run_bids(cluster, args.workers, args.duration, entry=entry)
    if args.cmd == "sweep":
        return await sweep(cluster, [int(x) for x in args.levels.split(",")], args.duration, entry)
    if args.cmd == "watch":
        nodes = [n for n in args.nodes.split(",") if n]
        return await run_watchers(cluster, args.watchers, nodes, args.workers, args.duration,
                                  entry, srv=args.srv, zone=args.zone, seed=args.seed)
    return await measure_failover(cluster, launcher_kill(cluster, args.launcher),
                                  warmup_s=args.warmup)


def main(argv: list[str] | None = None) -> int:
    """Entry point; prints the result as JSON."""
    args = build_parser().parse_args(argv)
    result = asyncio.run(run(args))
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        with open(args.out, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(result) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
