"""Command line of the dashboard: `python -m bidraft.dashboard --cluster cluster.json`.

Role: reads `cluster.json` (the same file the CLI uses; SSH-tunnel `local` addresses are
preferred), starts the dashboard and runs until Ctrl+C. It binds to 127.0.0.1 by default
because the page can kill nodes and inject faults and has no login.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path

from bidraft.cli.cluster import Cluster
from bidraft.dashboard.app import Dashboard


def build_parser() -> argparse.ArgumentParser:
    """Argument parser."""
    p = argparse.ArgumentParser(prog="bidraft-dashboard", description="BidRaft web dashboard")
    p.add_argument("--cluster", type=Path, required=True,
                   help="cluster.json (nodes, tunnels, launchers)")
    p.add_argument("--host", default="127.0.0.1",
                   help="address to listen on (default 127.0.0.1; there is no login)")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--data-dir", type=Path,
                   help="folder with one data directory per node: enables the checker panel")
    p.add_argument("--confirmed-file", type=Path,
                   help="append {req_id,index} of every bid confirmed through the dashboard")
    p.add_argument("--poll-interval", type=float, default=1.0,
                   help="seconds between polls of the nodes (default 1)")
    p.add_argument("--show-secrets", action="store_true",
                   help="show the maxima of automatic bids in the admin log tail (hidden by "
                        "default; on a cluster with a key, cluster.json must name the key file)")
    return p


async def serve(args: argparse.Namespace) -> int:
    """Run the dashboard until cancelled."""
    try:
        cluster = Cluster.load(args.cluster)
    except (OSError, ValueError, KeyError) as exc:
        print("cannot read %s: %s" % (args.cluster, exc), file=sys.stderr)
        return 2
    if not cluster.nodes:
        print("%s lists no nodes" % args.cluster, file=sys.stderr)
        return 2
    dash = Dashboard(cluster, args.host, args.port, data_dir=args.data_dir,
                     confirmed_file=args.confirmed_file, poll_interval_s=args.poll_interval,
                     show_secrets=args.show_secrets)
    try:
        await dash.start()
    except OSError as exc:
        print("cannot listen on %s:%d: %s" % (args.host, args.port, exc), file=sys.stderr)
        await dash.backend.stop()
        return 2
    print("BidRaft dashboard: %s   (user view /, admin view /admin; Ctrl+C to stop)" % dash.url,
          flush=True)
    if args.host not in ("127.0.0.1", "localhost", "::1"):
        print("warning: listening on %s without a login; anyone who can reach it can kill nodes"
              % args.host, file=sys.stderr, flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        await dash.stop()
    return 0


def main(argv: list[str] | None = None) -> int:
    """Entry point; returns the exit code."""
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        return asyncio.run(serve(args))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
