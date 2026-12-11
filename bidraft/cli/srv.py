"""Client-side load balancing over the name server's SRV-style records (D35, S25).

Role: the local load balancer of the build. There is no balancer process (no extra hop, no new
single point of failure): the name server gives every record a `priority` (0 = the client's
zone) and a `weight` (lower for busier nodes), and the client orders the nodes by the SRV rules
of RFC 2782: lowest priority first; inside one priority a weighted random order, so a node with
twice the weight is picked first about twice as often. Reads and watchers go to the first node;
writes start there and follow `NOT_LEADER` to the leader as before.

The name server stays optional for users: `discover` falls back to the order in `cluster.json`
when it is not configured, cannot be reached (short timeout) or lists no node.
"""
from __future__ import annotations

import asyncio
import random
from collections.abc import Sequence
from typing import Any

from bidraft.cli.cluster import Cluster
from bidraft.naming.client import NameClient

LOOKUP_TIMEOUT_S = 1.0   # a dead name server must not slow every command down


def srv_order(records: Sequence[dict[str, Any]], rng: random.Random) -> list[dict[str, Any]]:
    """Records in RFC 2782 order: by priority, weighted random inside each priority."""
    out: list[dict[str, Any]] = []
    for priority in sorted({int(r.get("priority", 0)) for r in records}):
        group = [r for r in records if int(r.get("priority", 0)) == priority]
        while group:
            weights = [max(0, int(r.get("weight", 0))) for r in group]
            total = sum(weights)
            if total == 0:              # all weight 0: plain random order (RFC 2782)
                pick = rng.randrange(len(group))
            else:
                point, pick = rng.uniform(0, total), 0
                while pick < len(group) - 1 and point > weights[pick]:
                    point -= weights[pick]
                    pick += 1
            out.append(group.pop(pick))
    return out


async def lookup(cluster: Cluster, zone: str | None = None, role: str | None = None,
                 user: str = "user") -> list[dict[str, Any]]:
    """Records from the cluster's name server; [] when there is none or it does not answer."""
    addr = cluster.name_server_addr()
    if addr is None:
        return []
    ns = NameClient(user, addr[0], addr[1], timeout_s=LOOKUP_TIMEOUT_S)
    try:
        return await ns.lookup(role, zone=zone)
    except (asyncio.TimeoutError, ConnectionError, OSError, ValueError):
        return []
    finally:
        await ns.close()


def learn(cluster: Cluster, records: Sequence[dict[str, Any]]) -> None:
    """Add the address of nodes `cluster.json` does not know. Known entries are never changed:
    on the laptop they hold the SSH tunnel address, the record only the real host."""
    for r in records:
        node_id = str(r["node_id"])
        if node_id not in cluster.nodes:
            cluster.nodes[node_id] = {"host": str(r["host"]), "port": int(r["port"]),
                                      "zone": r.get("zone", "")}


async def discover(cluster: Cluster, zone: str | None = None, role: str | None = None,
                   rng: random.Random | None = None, user: str = "user") -> list[str]:
    """Node ids to try, best first: SRV order from the name server, or `cluster.json` order."""
    records = await lookup(cluster, zone, role, user)
    if not records:
        return cluster.node_ids()
    learn(cluster, records)
    return [str(r["node_id"]) for r in srv_order(records, rng or random.Random())]
