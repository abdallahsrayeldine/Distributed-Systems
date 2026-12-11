"""Scenarios for the node integration layer on a real localhost cluster.

Covers: a full auction (create, deposit, proxy bids, close, settle), redirect from followers,
idempotent resend, leader failover and restart catch-up, edge forwarding, STATUS/METRICS/LOG_TAIL,
group commit and early reject, and the checker over the resulting data directories (invariants 1-7).
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.state_machine import AuctionState
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.scenario


@pytest.fixture(autouse=True)
def short_anti_snipe_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real window is 60 s (V07); tests that wait for a close need it short."""
    monkeypatch.setattr("bidraft.state_machine.state.ANTI_SNIPE_WINDOW_MS", 500)


def run(coro: Any) -> Any:
    """Run a scenario with an overall time limit."""
    return asyncio.run(asyncio.wait_for(coro, 60))


async def create(cluster: LocalCluster, seller: str = "sam", duration_ms: int = 60000,
                 start_price: int = 10) -> str:
    """Create an auction and return its id."""
    r = await cluster.client(seller).write("CREATE_AUCTION", seller=seller, item="lamp",
                                           start_price=start_price, duration_ms=duration_ms)
    assert r["ok"], r
    return str(r["data"]["auction_id"])


def verify(cluster: LocalCluster) -> None:
    """Run the checker over the data directories of the cluster."""
    logs, commit = load_run(cluster.data_root)
    report = check(logs, commit, {}, AuctionState)
    assert report.ok, report.violations


def test_full_auction_flow_with_close_and_settle(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()
            aid = await create(c, duration_ms=2500)
            alice, bob = c.client("alice"), c.client("bob")
            assert (await alice.write("DEPOSIT", user="alice", amount=100))["ok"]
            assert (await bob.write("DEPOSIT", user="bob", amount=100))["ok"]
            r1 = await alice.write("PLACE_BID", auction_id=aid, user="alice", max=40)
            assert r1["ok"] and r1["data"]["leader"] == "alice" and r1["data"]["price"] == 10
            r2 = await bob.write("PLACE_BID", auction_id=aid, user="bob", amount=20)
            assert r2["ok"] and r2["data"]["leader"] == "alice" and r2["data"]["price"] == 21
            low = await bob.write("PLACE_BID", auction_id=aid, user="bob", amount=5)
            assert not low["ok"] and low["code"] == "BID_TOO_LOW"
            # the leader closes and settles by itself once the deadline passes
            await c.wait_for(lambda: all(
                n.state.get_auction(aid)["status"] == "settled" for n in c.nodes.values()),
                10, "the auction to settle on every node")
            await c.wait_converged()
            a = c.nodes["n1"].state.get_auction(aid)
            assert a["outcome"]["winner"] == "alice" and a["outcome"]["price"] == 21
            assert c.nodes["n1"].state.balance("alice") == 79
            assert c.nodes["n1"].state.balance("sam") == 21
            digests = {n.state.digest() for n in c.nodes.values()}
            assert len(digests) == 1
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_follower_redirects_and_leader_hint_is_followed(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            follower = next(i for i in c.voter_ids if i != leader.cfg.id)
            client = c.client("alice", entry=[follower])
            r = await client.write("DEPOSIT", user="alice", amount=5)
            assert r["ok"]
            # leadership may have moved on a slow machine (ISSUE-409): compare with the leader now
            current = c.leader()
            assert client.last_node != follower or (current and current.cfg.id == follower)
            assert client.last_node in c.voter_ids
        finally:
            await c.stop()

    run(scenario())


def test_resent_request_id_is_applied_once(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()
            client = c.client("alice")
            first = await client.write("DEPOSIT", req_id="alice-fixed-1", user="alice", amount=7)
            again = await client.write("DEPOSIT", req_id="alice-fixed-1", user="alice", amount=7)
            assert first["ok"] and again["ok"]
            assert first["index"] == again["index"] and again.get("duplicate") is True
            await c.wait_converged()
            assert all(n.state.balance("alice") == 7 for n in c.nodes.values())
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_session_resend_is_applied_once_and_acked_answers_are_dropped_everywhere(
        tmp_path: Path) -> None:
    """D35: a resend of a session id gets the stored answer; `acked` reaches every replica."""
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()
            client = c.client("alice")
            rid = client.new_req_id()
            first = await client.write("DEPOSIT", req_id=rid, user="alice", amount=7)
            again = await client.write("DEPOSIT", req_id=rid, user="alice", amount=7)
            assert first["ok"] and again.get("duplicate") is True
            assert first["index"] == again["index"]
            assert (await client.write("DEPOSIT", user="alice", amount=1))["ok"]   # acks rid
            await c.wait_converged()
            for n in c.nodes.values():
                assert n.state.balance("alice") == 8
                assert n.state.stored_result(rid) is None        # dropped after the ack
                assert n.state.sessions[client.session].low == 2
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_leader_failover_then_restart_catches_up(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            aid = await create(c)
            alice = c.client("alice")
            assert (await alice.write("DEPOSIT", user="alice", amount=100))["ok"]
            r = await alice.write("PLACE_BID", auction_id=aid, user="alice", max=30)
            assert r["ok"]
            old = leader.cfg.id
            await c.stop_node(old)
            new = await c.wait_leader()
            assert new.cfg.id != old
            # the committed bid survived and writing continues under the new leader
            assert new.state.get_auction(aid)["leader"] == "alice"
            bob = c.client("bob")
            assert (await bob.write("DEPOSIT", user="bob", amount=100))["ok"]
            r = await bob.write("PLACE_BID", auction_id=aid, user="bob", amount=15)
            assert r["ok"]
            await c.restart(old)
            await c.wait_converged()
            assert len({n.state.digest() for n in c.nodes.values()}) == 1
            price = new.state.get_auction(aid)["price"]
            assert c.nodes[old].state.get_auction(aid)["price"] == price
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_watchers_see_committed_events_in_order(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()
            aid = await create(c, duration_ms=1500)
            seen: list[tuple[int, int, str]] = []

            async def watch() -> None:
                async for msg in c.client("w").watch(aid, "n2", since=0):
                    seen.append((msg["index"], msg["seq"], msg["event"]["type"]))
                    if msg["event"]["type"] == "SETTLED":
                        return

            watcher = asyncio.ensure_future(watch())
            alice = c.client("alice")
            assert (await alice.write("DEPOSIT", user="alice", amount=50))["ok"]
            assert (await alice.write("PLACE_BID", auction_id=aid, user="alice", amount=12))["ok"]
            await asyncio.wait_for(watcher, 15)
            kinds = [k for _, _, k in seen]
            assert kinds[0] == "AUCTION_CREATED" and "BID" in kinds
            assert kinds[-2:] == ["CLOSED", "SETTLED"]
            keys = [(i, s) for i, s, _ in seen]
            assert keys == sorted(set(keys))
        finally:
            await c.stop()

    run(scenario())


def test_edge_node_forwards_writes_and_serves_reads(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            await c.wait_leader()
            await c.wait_for(lambda: c.nodes["e1"].raft is not None
                             and c.nodes["e1"].raft.leader_id is not None, 10, "edge to follow")
            client = c.client("alice", nodes=["e1"], entry=["e1"])
            r = await client.write("DEPOSIT", user="alice", amount=9)
            assert r["ok"], r
            await c.wait_converged()
            q = await client.read("QUERY", node="e1", what="balance", user="alice")
            assert q["data"]["balance"] == 9
            st = await client.read("STATUS", node="e1")
            assert st["data"]["role"] == "LEARNER"
        finally:
            await c.stop()

    run(scenario())


def test_status_metrics_and_log_tail(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            aid = await create(c)
            alice = c.client("alice")
            await alice.write("DEPOSIT", user="alice", amount=50)
            await alice.write("PLACE_BID", auction_id=aid, user="alice", amount=11)
            st = (await alice.read("STATUS", node=leader.cfg.id))["data"]
            assert st["role"] == "LEADER" and st["ready"] and st["name_server"] == "none"
            assert set(st["peers"]) == set(c.voter_ids) - {leader.cfg.id}
            m = (await alice.read("METRICS", node=leader.cfg.id))["data"]
            assert m["bids_total"] == 1 and m["bid_latency_ms"]["count"] == 1
            tail = (await alice.read("LOG_TAIL", node=leader.cfg.id, n=3))["data"]
            assert [e["type"] for e in tail["entries"]][-1] == "BID"
            bad = await alice.read("QUERY", node=leader.cfg.id, what="nonsense")
            assert bad["code"] == "INVALID"
        finally:
            await c.stop()

    run(scenario())


def test_write_proposed_on_an_isolated_leader_is_not_confirmed_and_applies_once(
        tmp_path: Path) -> None:
    """A deposed leader must answer NOT_LEADER, never OK; the resend lands exactly once."""
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            old = await c.wait_leader()
            others = [i for i in c.voter_ids if i != old.cfg.id]
            old.faults.apply_rule("partition", others, 0, 0)
            for i in others:
                c.nodes[i].faults.apply_rule("partition", [old.cfg.id], 0, 0)
            assert old.gateway is not None
            msg = {"type": "DEPOSIT", "from": "alice", "req_id": "alice-iso-1",
                   "user": "alice", "amount": 11}
            stuck = await old.gateway.handle_write(msg)      # proposed, can never commit
            assert stuck["type"] == "NOT_LEADER" or stuck["code"] == "TIMEOUT"
            assert stuck.get("ok") is not True
            await c.wait_for(lambda: any(
                c.nodes[i].gateway is not None and c.nodes[i].gateway.ready() for i in others),
                10, "a new leader on the majority side")
            r = await c.client("alice", entry=others).write(
                "DEPOSIT", req_id="alice-iso-1", user="alice", amount=11)
            assert r["ok"]
            for n in c.nodes.values():
                n.faults.apply_rule("heal", [], 0, 0)
            await c.wait_converged()
            assert all(n.state.balance("alice") == 11 for n in c.nodes.values())
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_client_request_ids_reserved_for_the_leader_are_refused_before_the_log(
        tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            assert leader.raft is not None
            before = leader.raft.last_index
            client = c.client("mallory")
            for rid in ("close:a1", "settle:a1:0"):
                r = await client.write("DEPOSIT", req_id=rid, user="mallory", amount=1)
                assert r["ok"] is False and r["code"] == "INVALID"
            assert leader.raft.last_index == before
        finally:
            await c.stop()

    run(scenario())


def test_leader_killed_just_before_a_deadline_gives_bidders_the_window_again(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """D35/S22: the new leader's NOOP extends an auction that would end inside the window, so a
    bid sent after the original deadline (while there was no leader) still counts."""
    monkeypatch.setattr("bidraft.state_machine.state.ANTI_SNIPE_WINDOW_MS", 5000)

    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            aid = await create(c, duration_ms=6000)
            deadline = leader.state.get_auction(aid)["deadline"]
            alice, bob = c.client("alice"), c.client("bob")
            for who in (alice, bob):
                assert (await who.write("DEPOSIT", user=who.user_id, amount=100))["ok"]
            assert (await alice.write("PLACE_BID", auction_id=aid, user="alice", amount=12))["ok"]
            await c.wait_for(lambda: leader.now() > deadline - 1000, 10)   # inside the window
            await c.stop_node(leader.cfg.id)
            new = await c.wait_leader()
            noop = next(new.raft.entry(i) for i in range(new.raft.last_index, 0, -1)
                        if new.raft.entry(i).type == "NOOP")      # type: ignore[union-attr]
            assert noop is not None and noop.term == new.raft.term
            extended = new.state.get_auction(aid)["deadline"]
            assert extended == noop.ts + 5000 > deadline
            await c.wait_for(lambda: new.now() > deadline + 200, 10)   # original end has passed
            late = await bob.write("PLACE_BID", auction_id=aid, user="bob", amount=20)
            assert late["ok"], late
            await c.wait_for(lambda: new.state.get_auction(aid)["status"] == "settled", 15)
            assert new.state.get_auction(aid)["outcome"]["winner"] == "bob"
            await c.restart(leader.cfg.id)
            await c.wait_converged()
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_fresh_reads_never_return_stale_data(tmp_path: Path) -> None:
    """D35/S23 ReadIndex: a lagging follower and a cut-off leader refuse a fresh read rather than
    answer with old data; once caught up, followers and edges answer fresh reads themselves."""
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1, commit_timeout_s=1.0)
        await c.start()
        try:
            leader = await c.wait_leader()
            await c.wait_for(lambda: c.nodes["e1"].raft is not None
                             and c.nodes["e1"].raft.leader_id is not None, 10, "edge to follow")
            lagging, other = [n for n in c.voter_ids if n != leader.cfg.id]
            alice = c.client("alice", nodes=c.voter_ids + c.edge_ids, entry=c.voter_ids)
            leader.faults.apply_rule("drop_to", [lagging])          # lagging gets no entries
            w = await alice.write("DEPOSIT", user="alice", amount=7)
            assert w["ok"], w
            fast = await alice.read("QUERY", node=lagging, what="balance", user="alice")
            assert fast["data"]["balance"] == 0 and fast["data"]["applied"] < w["index"]
            fresh = await alice.read("QUERY", node=lagging, what="balance", user="alice",
                                     fresh=True)
            assert not fresh["ok"] and fresh["code"] == "UNAVAILABLE"
            leader.faults.apply_rule("heal")
            for node in (lagging, other, "e1", leader.cfg.id):
                fresh = await alice.read("QUERY", node=node, what="balance", user="alice",
                                         fresh=True)
                assert fresh["ok"] and fresh["data"]["balance"] == 7, (node, fresh)
                assert fresh["data"]["fresh"] and fresh["data"]["read_index"] >= w["index"]
            leader.faults.apply_rule("partition", [lagging, other, "e1"])   # cut the leader off
            cut = await alice.read("QUERY", node=leader.cfg.id, what="balance", user="alice",
                                   fresh=True)
            assert not cut["ok"] and cut["code"] == "UNAVAILABLE"
            leader.faults.apply_rule("heal")
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_concurrent_bids_are_group_committed_and_hopeless_ones_never_reach_the_log(
        tmp_path: Path) -> None:
    """S24: many clients bidding at once share durable writes (group_commits < proposals) and
    a bid below the price is refused by the gateway without a log entry; the checker passes."""
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            aid = await create(c, start_price=10)
            users = ["u%d" % i for i in range(12)]
            deposits = await asyncio.gather(*(
                c.client(u).write("DEPOSIT", user=u, amount=500) for u in users))
            assert all(r["ok"] for r in deposits)
            bids = await asyncio.gather(*(
                c.client(u).write("PLACE_BID", auction_id=aid, user=u, max=20 + 10 * k)
                for k, u in enumerate(users)))
            assert all(r["code"] in ("OK", "BID_TOO_LOW") for r in bids), bids
            assert leader.state.get_auction(aid)["leader"] == "u11"
            raft = leader.raft
            assert raft is not None
            st = raft.status()["stats"]
            assert st["group_commits"] < st["proposals"], st
            last = raft.last_index
            low = await c.client("u0").write("PLACE_BID", auction_id=aid, user="u0", amount=11)
            assert low["code"] == "BID_TOO_LOW" and "index" not in low
            assert raft.last_index == last and leader.gateway.stats["early_rejects"] >= 1
            await c.wait_converged()
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_an_edge_refuses_a_hopeless_bid_without_asking_the_leader(tmp_path: Path) -> None:
    """S24: early reject also runs on an edge node before it forwards."""
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            leader = await c.wait_leader()
            aid = await create(c, start_price=10)
            edge = c.nodes[c.edge_ids[0]]
            await c.wait_for(lambda: edge.state.get_auction(aid) is not None, 10,
                             "the edge to apply the auction")
            raft = leader.raft
            assert raft is not None
            last = raft.last_index
            via_edge = c.client("bob", nodes=c.edge_ids)
            low = await via_edge.write("PLACE_BID", auction_id=aid, user="bob", amount=3)
            assert low["code"] == "BID_TOO_LOW" and low["from"] == c.edge_ids[0], low
            assert raft.last_index == last and edge.gateway.stats["early_rejects"] == 1
            ok = await via_edge.write("PLACE_BID", auction_id=aid, user="bob", amount=12)
            assert ok["ok"], ok
        finally:
            await c.stop()
        verify(c)

    run(scenario())
