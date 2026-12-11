"""Edges pull committed entries from a voter (D35, S26) on a real localhost cluster.

The leader sends no APPEND_ENTRIES to edges; an edge long-polls FETCH at a voter, switches voter
when its source dies, re-applies its stored log after a restart, and drops a tail that push
replication left behind and that never committed. The checker runs over every data directory.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.entries import LogEntry
from bidraft.raft.storage import FileStorage
from bidraft.state_machine import AuctionState
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.scenario


def run(coro: Any) -> Any:
    return asyncio.run(asyncio.wait_for(coro, 60))


def verify(c: LocalCluster) -> None:
    logs, commit = load_run(c.data_root)
    report = check(logs, commit, {}, AuctionState)
    assert report.ok, report.violations


async def deposit(c: LocalCluster, user: str, amount: int) -> int:
    r = await c.client(user).write("DEPOSIT", user=user, amount=amount)
    assert r["ok"], r
    return int(r["index"])


async def edge_has(c: LocalCluster, user: str, amount: int, edge: str = "e1") -> None:
    await c.wait_for(lambda: c.nodes[edge].state.balance(user) == amount, 10,
                     "%s to apply %s=%d" % (edge, user, amount))


def test_an_edge_catches_up_by_fetching_and_the_leader_never_pushes(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            leader = await c.wait_leader()
            await deposit(c, "alice", 7)
            await edge_has(c, "alice", 7)
            edge = c.nodes["e1"]
            assert edge.raft is not None and leader.raft is not None
            assert edge.raft.stats["entries_installed"] >= 2
            assert edge.raft.leader_id == leader.cfg.id
            assert "e1" in leader.raft.learners and "e1" not in leader.raft._last_sent
            assert edge.status()["ready"] and edge.status()["fetch_source"] in c.voter_ids
            assert "e1" not in leader.status()["peers"]      # no replication arrow to draw
            r = await c.client("bob", nodes=["e1"]).read("QUERY", what="balance", user="alice")
            assert r["data"]["balance"] == 7
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_the_edge_switches_voter_when_its_source_dies(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            await c.wait_leader()
            await deposit(c, "alice", 1)
            await edge_has(c, "alice", 1)
            source = c.nodes["e1"]._fetch_sources()[0]
            await c.stop_node(source)
            await c.wait_leader()
            others = [v for v in c.voter_ids if v != source]
            r = await c.client("carol", nodes=others).write("DEPOSIT", user="carol", amount=5)
            assert r["ok"], r
            await edge_has(c, "carol", 5)
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_a_restarted_edge_reapplies_its_log_and_continues(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            await c.wait_leader()
            await deposit(c, "alice", 3)
            await edge_has(c, "alice", 3)
            await c.restart("e1")
            await edge_has(c, "alice", 3)
            await deposit(c, "dave", 4)
            await edge_has(c, "dave", 4)
            await c.wait_converged()
            assert len({n.state.digest() for n in c.nodes.values()}) == 1
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_a_tail_left_by_push_replication_is_dropped_and_replaced(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            await c.wait_leader()
            await deposit(c, "alice", 2)
            await edge_has(c, "alice", 2)
            edge = c.nodes["e1"]
            assert edge.raft is not None
            last = edge.raft.last_index
            await c.stop_node("e1")
            bogus = LogEntry(index=last + 1, term=99, type="DEPOSIT", ts=0, req_id="bogus",
                             data={"user": "mallory", "amount": 1000})
            FileStorage(c.data_root / "e1").append([bogus])     # never committed
            await c.start(["e1"])
            for i in range(3):
                await deposit(c, "erin%d" % i, 1)
            await edge_has(c, "erin2", 1)
            edge = c.nodes["e1"]
            assert edge.raft is not None
            assert edge.state.balance("mallory") == 0
            assert edge.raft.term_at(last + 1) != 99
            assert edge.raft.stats["entries_truncated"] == 1
        finally:
            await c.stop()
        verify(c)

    run(scenario())


def test_fetch_answers_for_bad_requests_and_from_an_edge(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            await c.wait_leader()
            op = c.client("op", nodes=c.voter_ids + c.edge_ids)
            bad = await op.read("FETCH", node="n1", prev_index="x", prev_term=0)
            assert bad["code"] == "INVALID"
            neg = await op.read("FETCH", node="n1", prev_index=-1, prev_term=0)
            assert neg["code"] == "INVALID"
            edge = await op.read("FETCH", node="e1", prev_index=0, prev_term=0)
            assert edge["code"] == "NOT_VOTER"
            fresh = await op.read("FETCH", node="n2", prev_index=0, prev_term=0, wait_ms=0)
            assert fresh["ok"] and fresh["data"]["entries"][0]["type"] == "NOOP"
        finally:
            await c.stop()

    run(scenario())
