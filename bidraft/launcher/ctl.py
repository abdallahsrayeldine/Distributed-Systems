"""Command line client of the launcher: `python -m bidraft.launcher.ctl --port 47003 spawn n1`.

Role: used by `tools/deploy.py` on the machines themselves and by operators from the laptop (through
an SSH tunnel) to start, stop and list node processes without writing JSON by hand.
"""
import argparse
import asyncio
import json
import sys
from typing import Any

from bidraft.transport.auth import Authenticator
from bidraft.transport.client import PeerClient


async def call(host: str, port: int, message: dict[str, Any],
               timeout_s: float = 15.0, auth: Authenticator | None = None) -> dict[str, Any]:
    """Send one launcher message (signed with `auth` if given) and return the reply."""
    client = PeerClient(lambda dst: (host, port), "ctl", auth=auth)
    try:
        msg = {"from": "ctl", "req_id": "ctl-1", **message}
        return await client.request("launcher", msg, timeout_s)
    finally:
        await client.close()


def build_message(args: argparse.Namespace) -> dict[str, Any]:
    """Translate the sub-command into the launcher message."""
    if args.cmd == "list":
        return {"type": "LIST"}
    if args.cmd == "kill":
        return {"type": "KILL", "node_id": args.node_id, "hard": args.hard}
    if args.cmd == "start-edge":
        return {"type": "START_EDGE", "node_id": args.node_id, "port": args.edge_port}
    return {"type": args.cmd.upper(), "node_id": args.node_id}


def build_parser() -> argparse.ArgumentParser:
    """The argument parser; the edge port is `edge_port`, not the launcher `--port` (ISSUE-403)."""
    p = argparse.ArgumentParser(description="BidRaft launcher control")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=47003)
    p.add_argument("--key-file", default=None, help="cluster key file (D35): sign the command")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    for name in ("spawn", "restart", "stop-edge"):
        sub.add_parser(name).add_argument("node_id")
    k = sub.add_parser("kill")
    k.add_argument("node_id")
    k.add_argument("--hard", action="store_true", help="SIGKILL at once (like a crash)")
    e = sub.add_parser("start-edge")
    e.add_argument("node_id")
    e.add_argument("edge_port", type=int)
    return p


def main(argv: list[str] | None = None) -> int:
    """Entry point; prints the reply as JSON; exit code 0 when the launcher said ok."""
    args = build_parser().parse_args(argv)
    if args.cmd == "stop-edge":
        args.cmd = "stop_edge"
    reply = asyncio.run(call(args.host, args.port, build_message(args),
                             auth=Authenticator.from_file(args.key_file)))
    print(json.dumps(reply))
    return 0 if reply.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
