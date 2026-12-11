"""Scenarios: a localhost cluster with a cluster key (D35, S27, problems #23 and #5).

Nodes sign every message to each other; Raft, FETCH and FAULT need the key while user requests
stay open; a node with another key cannot take part; the log tail hides proxy maxima unless a
signed request asks for them.
"""
from __future__ import annotations

import asyncio
import dataclasses
from pathlib import Path
from typing import Any

import pytest

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.node import Node
from bidraft.transport import Authenticator, PeerClient
from bidraft.transport.auth import write_key
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.scenario


def run(coro: Any) -> Any:
    """Run a scenario with an overall time limit."""
    return asyncio.run(asyncio.wait_for(coro, 60))


async def fault(c: LocalCluster, node: str, auth: Authenticator | None) -> dict[str, Any]:
    """Send a harmless FAULT (heal) to one node, signed with `auth` if given."""
    client = PeerClient(lambda d: ("127.0.0.1", c.ports[d]), "ops", auth=auth)
    try:
        msg = {"type": "FAULT", "from": "ops", "req_id": "ops-1", "action": "heal"}
        return await client.request(node, msg, 3.0)
    finally:
        await client.close()


async def proxy_bid(c: LocalCluster) -> None:
    """An auction with one automatic bid (maximum 40)."""
    sam, alice = c.client("sam"), c.client("alice")
    r = await sam.write("CREATE_AUCTION", seller="sam", item="lamp", start_price=10,
                        duration_ms=60000)
    assert r["ok"], r
    assert (await alice.write("DEPOSIT", user="alice", amount=100))["ok"]
    r = await alice.write("PLACE_BID", auction_id=r["data"]["auction_id"], user="alice", max=40)
    assert r["ok"], r


def maxima(reply: dict[str, Any]) -> list[Any]:
    """The `max` of every MAX_BID entry in a LOG_TAIL reply."""
    return [e["data"]["max"] for e in reply["data"]["entries"] if e["type"] == "MAX_BID"]


def test_a_keyed_cluster_works_for_users_and_refuses_unsigned_control(tmp_path: Path) -> None:
    key = write_key(tmp_path / "cluster.key")

    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1, cluster_key_file=str(key))
        await c.start()
        try:
            leader = await c.wait_leader()
            await proxy_bid(c)                            # users have no key and need none
            await c.wait_for(lambda: c.nodes["e1"].state.balance("alice") == 100, 10,
                             "the edge to pull the entries (signed FETCH)")
            assert c.nodes["e1"].fetch_source in c.voter_ids
            assert leader.server.stats["unauthenticated"] == 0
            # problem #23: FAULT needs the key
            refused = await fault(c, "n1", None)
            assert not refused["ok"] and refused["code"] == "UNAUTHENTICATED"
            assert (await fault(c, "n1", Authenticator.from_file(key)))["ok"]
            # problem #5: the log tail hides maxima unless a signed request asks for them
            user = c.client("eve")
            tail = await user.read("LOG_TAIL", node=leader.cfg.id, n=10)
            assert maxima(tail) == ["hidden"] and tail["data"]["redacted"] is True
            tail = await user.read("LOG_TAIL", node=leader.cfg.id, n=10, show_secrets=True)
            assert maxima(tail) == ["hidden"]             # asked, but not signed
            ops = UserClient("ops", Cluster(c.cluster().nodes, key_file=str(key)),
                             request_timeout_s=3.0)
            try:
                tail = await ops.read("LOG_TAIL", node=leader.cfg.id, n=10, show_secrets=True)
                assert maxima(tail) == [40] and tail["data"]["redacted"] is False
            finally:
                await ops.close()
        finally:
            await c.stop()

    run(scenario())


def test_a_node_with_another_key_cannot_take_part(tmp_path: Path) -> None:
    key = write_key(tmp_path / "cluster.key")
    other = write_key(tmp_path / "other.key")

    async def scenario() -> None:
        c = LocalCluster(tmp_path, cluster_key_file=str(key))
        await c.start(["n1", "n2"])
        outsider = Node(dataclasses.replace(c.config("n3"), cluster_key_file=str(other)))
        c.nodes["n3"] = outsider
        await outsider.start()
        try:
            leader = await c.wait_leader()
            assert leader.cfg.id in ("n1", "n2") and leader.raft is not None
            term = leader.raft.term
            assert (await c.client("alice", ["n1", "n2"]).write(
                "DEPOSIT", user="alice", amount=5))["ok"]
            await c.wait_for(lambda: leader.server.stats["unauthenticated"] > 0, 10,
                             "the outsider's messages to be refused")
            await asyncio.sleep(0.5)                      # several election timeouts of n3
            assert outsider.state.balance("alice") == 0
            assert outsider.raft is not None and outsider.raft.commit_index == 0
            assert leader.raft.term == term and c.leader() is leader   # it never disrupted us
        finally:
            await c.stop()

    run(scenario())


def test_without_a_key_the_log_tail_still_hides_maxima_by_default(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            await proxy_bid(c)
            user = c.client("eve")
            assert maxima(await user.read("LOG_TAIL", node=leader.cfg.id, n=10)) == ["hidden"]
            shown = await user.read("LOG_TAIL", node=leader.cfg.id, n=10, show_secrets=True)
            assert maxima(shown) == [40]                  # no key: the dashboard flag suffices
        finally:
            await c.stop()

    run(scenario())


def test_a_client_with_the_key_accepts_every_kind_of_reply(tmp_path: Path) -> None:
    """The laptop tools on svm hold the key and check every reply (STATUS, METRICS, fast and
    fresh QUERY, feed events, redirects, writes through an edge)."""
    key = write_key(tmp_path / "cluster.key")

    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1, cluster_key_file=str(key))
        await c.start()
        nodes = {**c.cluster(c.voter_ids + c.edge_ids).nodes}
        ops = UserClient("ops", Cluster(nodes, key_file=str(key)), request_timeout_s=3.0)
        try:
            leader = await c.wait_leader()
            follower = next(i for i in c.voter_ids if i != leader.cfg.id)
            r = await ops.write("CREATE_AUCTION", seller="ops", item="lamp", start_price=10,
                                duration_ms=60000)
            assert r["ok"], r
            aid = r["data"]["auction_id"]
            seen: list[str] = []

            async def watch() -> None:
                async for msg in ops.watch(aid, follower, since=0):
                    seen.append(msg["event"]["type"])
                    if msg["event"]["type"] == "BID":
                        return

            watcher = asyncio.ensure_future(watch())
            edge = UserClient("eve", Cluster(nodes, key_file=str(key)), ["e1"],
                              request_timeout_s=3.0)
            try:
                assert (await edge.write("DEPOSIT", user="eve", amount=50))["ok"]
                assert (await edge.write("PLACE_BID", auction_id=aid, user="eve",
                                         max=30))["ok"]
                assert edge._client.stats["recv_unauthenticated"] == 0
            finally:
                await edge.close()
            await asyncio.wait_for(watcher, 10)
            assert seen[0] == "AUCTION_CREATED" and "BID" in seen
            for node in (leader.cfg.id, follower, "e1"):
                assert (await ops.read("STATUS", node=node))["ok"]
                assert (await ops.read("METRICS", node=node))["ok"]
                fast = await ops.read("QUERY", node=node, what="balance", user="eve")
                fresh = await ops.read("QUERY", node=node, what="balance", user="eve",
                                       fresh=True)
                assert fast["ok"] and fresh["ok"] and fresh["data"]["balance"] == 50, node
                assert (await ops.read("QUERY", node=node, what="auctions"))["ok"]
            assert ops._client.stats["recv_unauthenticated"] == 0
            assert all(n.server.stats["unauthenticated"] == 0 for n in c.nodes.values())
            # membership changes (S28) are operator messages: unsigned ones are refused, the
            # leader's catch-up STATUS to the edge is signed, and a keyed request goes through
            r = await c.client("mallory").membership("ADD_VOTER", "e1")
            assert not r["ok"] and r["code"] == "UNAUTHENTICATED", r
            r = await ops.membership("ADD_VOTER", "e1")
            assert r["ok"] and "e1" in r["data"]["voters"], r
            assert ops._client.stats["recv_unauthenticated"] == 0
        finally:
            await ops.close()
            await c.stop()

    run(scenario())
