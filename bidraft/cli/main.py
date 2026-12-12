"""The `bidraft` command line: create, deposit, bid, auctions, watch, status, fault.

Role: the demo's command-line entry point (brief: "CLI as in the plan"). It is a user program, not
a node: it talks to nodes over the JSON/TCP protocol through `UserClient` and, from the laptop,
usually through SSH tunnels described in `cluster.json` (see `cluster.py`).

Examples:
  python -m bidraft.cli --cluster cluster.json create "old lamp" 10 120 --seller sam
  python -m bidraft.cli --cluster cluster.json deposit 100 --user alice
  python -m bidraft.cli --cluster cluster.json bid a1 --max 40 --user alice
  python -m bidraft.cli --cluster cluster.json watch a1 --node n2
  python -m bidraft.cli --cluster cluster.json status
  python -m bidraft.cli --cluster cluster.json fault n1 partition --targets n2 n3
"""
import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.cli.srv import discover

CODES = {"red": "31", "green": "32", "yellow": "33", "blue": "34", "dim": "2", "bold": "1"}


def paint(text: str, color: str) -> str:
    """ANSI colour when writing to a terminal, plain text otherwise."""
    if sys.stdout.isatty():
        return "\033[%sm%s\033[0m" % (CODES[color], text)
    return text


def build_parser() -> argparse.ArgumentParser:
    """Argument parser for all sub-commands."""
    p = argparse.ArgumentParser(prog="bidraft", description="BidRaft command line")
    p.add_argument("--cluster", type=Path, help="cluster.json (nodes, tunnels, name server)")
    p.add_argument("--node", help="host:port of one node (alternative to --cluster)")
    p.add_argument("--user", default="user", help="your user name (no password: plan scope)")
    p.add_argument("--entry", help="node id to talk to first (default: all in file order)")
    p.add_argument("--zone", help="your zone: nodes are ordered by the name server's SRV records "
                                  "(your zone first, less loaded nodes more often; D35); falls "
                                  "back to file order if the name server does not answer")
    p.add_argument("--confirmed-file", type=Path,
                   help="append {req_id,index} of every confirmed write (input for the checker)")
    p.add_argument("--json", action="store_true", help="print raw JSON replies")
    p.add_argument("--fresh", action="store_true",
                   help="reads wait for a read index confirmed by the leader, so they include "
                        "every write confirmed before (slower; default: the node's own copy)")
    p.add_argument("--req-id", help="resend a write with this request id (printed when an earlier "
                                    "write ended UNKNOWN); applied at most once")
    p.add_argument("--sim-rtt-ms", type=float, default=0.0,
                   help="simulate a distant user: add this round trip to every request "
                        "(S29, regions simulated)")
    sub = p.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("create", help="create an auction")
    c.add_argument("item")
    c.add_argument("start_price", type=int)
    c.add_argument("duration_s", type=float, help="auction length in seconds")
    c.add_argument("--seller")
    c.add_argument("--increment", type=int)

    d = sub.add_parser("deposit", help="add credits")
    d.add_argument("amount", type=int)

    b = sub.add_parser("bid", help="bid a fixed amount, or --max for automatic bidding")
    b.add_argument("auction_id")
    b.add_argument("amount", type=int, nargs="?")
    b.add_argument("--max", type=int, dest="maximum")

    sub.add_parser("auctions", help="list auctions")
    a = sub.add_parser("auction", help="show one auction")
    a.add_argument("auction_id")
    bal = sub.add_parser("balance", help="show a balance")
    bal.add_argument("who", nargs="?")

    w = sub.add_parser("watch", help="live feed of an auction (or * for all)")
    w.add_argument("auction_id")
    w.add_argument("--since", type=int, default=0)

    sub.add_parser("status", help="STATUS of every node")

    for name, what in (("add-voter", "make a caught-up edge node a voter"),
                       ("remove-voter", "make a voter a learner (never the leader)")):
        sub.add_parser(name, help=what + " (D35; one change at a time)").add_argument("node_id")
    f = sub.add_parser("fault", help="inject a fault into one node (testing only)")
    f.add_argument("target_node")
    f.add_argument("action", choices=["partition", "heal", "drop_to", "drop_from", "delay_to",
                                      "status"])
    f.add_argument("--targets", nargs="*", default=[])
    f.add_argument("--ms", type=int, default=0)
    f.add_argument("--jitter-ms", type=int, default=0)
    return p


def load_cluster(args: argparse.Namespace) -> Cluster:
    """Cluster from --cluster, or a single node from --node host:port."""
    if args.cluster:
        return Cluster.load(args.cluster)
    if args.node:
        host, _, port = args.node.rpartition(":")
        return Cluster.single(host, int(port))
    raise SystemExit("give --cluster cluster.json or --node host:port")


def fmt_auction(a: dict[str, Any]) -> str:
    """One readable line for an auction view."""
    status = {"open": "green", "closed": "yellow", "settled": "blue", "unsold": "dim"}.get(
        a["status"], "dim")
    outcome = a.get("outcome")
    text = "%s  %-12s %-8s price %-5s leader %-8s deadline %s" % (
        a["id"], a["item"][:12], paint(a["status"], status), a["price"], a["leader"] or "-",
        a["deadline"])
    if outcome:
        text += "  winner %s paid %s" % (outcome["winner"], outcome["price"])
    return text


def fmt_event(msg: dict[str, Any]) -> str:
    """One readable line for an EVENT message."""
    ev = msg["event"]
    head = paint("#%d.%d" % (msg["index"], msg.get("seq", 0)), "dim")
    kind = ev.get("type", "?")
    if kind == "BID":
        return "%s BID %s by %s (%s %s) -> price %s, leader %s" % (
            head, ev.get("auction_id"), ev.get("user"), ev.get("kind"),
            "hidden" if ev.get("value") is None else ev.get("value"),
            ev.get("price"), ev.get("leader"))
    if kind == "EXTENDED":
        why = " (failover)" if ev.get("reason") == "failover" else ""
        return "%s %s new deadline %s%s" % (head, paint("EXTENDED", "yellow"), ev.get("deadline"),
                                            why)
    if kind == "SETTLED":
        return "%s %s %s paid %s" % (head, paint("SETTLED", "blue"), ev.get("winner"),
                                     ev.get("price"))
    return "%s %s %s" % (head, kind, json.dumps({k: v for k, v in ev.items()
                                                  if k not in ("type", "index", "ts")}))


def record_confirmed(args: argparse.Namespace, reply: dict[str, Any]) -> None:
    """Append a confirmed write to the checker's input file (invariant 5)."""
    if args.confirmed_file and reply.get("ok") and reply.get("index") is not None:
        with open(args.confirmed_file, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"req_id": reply.get("reply_to"), "index": reply["index"]}) + "\n")


def show_result(args: argparse.Namespace, reply: dict[str, Any]) -> int:
    """Print a RESULT and return the process exit code."""
    if args.json:
        print(json.dumps(reply, indent=2))
    elif reply.get("ok"):
        print(paint("OK", "green"), json.dumps(reply.get("data", {})),
              paint("(log index %s)" % reply.get("index"), "dim") if reply.get("index") else "")
    elif reply.get("code") == "UNKNOWN":
        rid = reply.get("data", {}).get("req_id")
        print(paint("UNKNOWN", "yellow"), "the write may or may not have been applied; resend it "
              "with --req-id %s (it is applied at most once)" % rid)
    else:
        print(paint("REJECTED %s" % reply.get("code"), "red"), json.dumps(reply.get("data", {})))
    record_confirmed(args, reply)
    return 0 if reply.get("ok") else 1


async def run(args: argparse.Namespace) -> int:
    """Execute the chosen sub-command."""
    cluster = load_cluster(args)
    entry = [args.entry] if args.entry else None
    if entry is None and args.zone is not None:
        entry = await discover(cluster, args.zone, user=args.user)
    client = UserClient(args.user, cluster, entry, sim_rtt_ms=args.sim_rtt_ms)
    fresh: dict[str, Any] = {"fresh": True} if args.fresh else {}
    try:
        if args.cmd == "create":
            fields: dict[str, Any] = {"seller": args.seller or args.user, "item": args.item,
                                      "start_price": args.start_price,
                                      "duration_ms": int(args.duration_s * 1000)}
            if args.increment:
                fields["increment"] = args.increment
            return show_result(args, await client.write("CREATE_AUCTION", req_id=args.req_id,
                                                        **fields))
        if args.cmd == "deposit":
            return show_result(args, await client.write("DEPOSIT", req_id=args.req_id,
                                                        user=args.user,
                                                        amount=args.amount))
        if args.cmd == "bid":
            if (args.amount is None) == (args.maximum is None):
                print("give either AMOUNT or --max")
                return 2
            bid = {"max": args.maximum} if args.maximum is not None else {"amount": args.amount}
            return show_result(args, await client.write(
                "PLACE_BID", req_id=args.req_id, auction_id=args.auction_id, user=args.user,
                **bid))
        if args.cmd == "auctions":
            reply = await client.read("QUERY", node=args.entry, what="auctions", **fresh)
            if not reply.get("ok"):
                return show_result(args, reply)
            if args.json:
                print(json.dumps(reply, indent=2))
            for a in reply.get("data", {}).get("auctions", []) if not args.json else []:
                print(fmt_auction(a))
            return 0
        if args.cmd == "auction":
            reply = await client.read("QUERY", node=args.entry, what="auction",
                                      auction_id=args.auction_id, **fresh)
            if not reply.get("ok"):
                return show_result(args, reply)
            a = reply.get("data", {}).get("auction")
            if not a:
                print(paint("no such auction", "red"))
                return 1
            print(json.dumps(a, indent=2) if args.json else fmt_auction(a))
            for bid in a.get("bids", []):
                value = "hidden" if bid["value"] is None else bid["value"]
                print("   #%s %-8s %s %s -> price %s" % (bid["index"], bid["user"], bid["kind"],
                                                         value, bid["price_after"]))
            return 0
        if args.cmd == "balance":
            who = args.who or args.user
            reply = await client.read("QUERY", node=args.entry, what="balance", user=who, **fresh)
            if not reply.get("ok"):
                return show_result(args, reply)
            print("%s: %s" % (who, reply.get("data", {}).get("balance")))
            return 0
        if args.cmd == "watch":
            node = args.entry or (entry or cluster.node_ids())[0]
            print(paint("watching %s via %s (Ctrl+C to stop)" % (args.auction_id, node), "dim"))
            async for msg in client.watch(args.auction_id, node, args.since):
                print(fmt_event(msg), flush=True)
            return 0
        if args.cmd == "status":
            return await show_status(client, cluster, args)
        if args.cmd in ("add-voter", "remove-voter"):
            kind = "ADD_VOTER" if args.cmd == "add-voter" else "REMOVE_VOTER"
            return show_result(args, await client.membership(kind, args.node_id))
        if args.cmd == "fault":
            reply = await client.read("FAULT", node=args.target_node, action=args.action,
                                      targets=args.targets, ms=args.ms, jitter_ms=args.jitter_ms)
            print(json.dumps(reply.get("data", reply), indent=2))
            return 0 if reply.get("ok", True) else 1
    finally:
        await client.close()
    return 2


async def show_status(client: UserClient, cluster: Cluster, args: argparse.Namespace) -> int:
    """Print STATUS of every configured node (unreachable ones are shown as down)."""
    exit_code = 0
    for node_id in cluster.node_ids():
        try:
            reply = await client.read("STATUS", node=node_id)
        except ConnectionError:
            if cluster.nodes[node_id].get("edge"):
                continue         # optional edge nodes (autoscaled) are simply not running
            print("%-6s %s" % (node_id, paint("DOWN", "red")))
            exit_code = 1
            continue
        s = reply.get("data", {})
        if args.json:
            print(json.dumps({node_id: s}))
            continue
        role = paint(str(s.get("role")), "green" if s.get("role") == "LEADER" else "blue")
        print("%-6s %-9s term %-3s commit %-5s applied %-5s load %-4s ready %s leader %s" % (
            node_id, role, s.get("term"), s.get("commit"), s.get("applied"), s.get("load"),
            s.get("ready"), s.get("leader")))
    return exit_code


def main(argv: list[str] | None = None) -> int:
    """Entry point; returns the exit code."""
    args = build_parser().parse_args(argv)
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
