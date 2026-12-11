"""Scenarios: membership changes on a real localhost cluster (D35, S28, problem #15).

Replace a voter while the cluster runs: remove a follower (it becomes a learner and keeps up by
pulling), promote a caught-up edge, lose the old leader, and keep writing; the checker passes over
all data directories, CONFIG entries included.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.raft.node import Role
from bidraft.state_machine import AuctionState
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.scenario


def run(coro: Any) -> Any:
    """Run a scenario with an overall time limit."""
    return asyncio.run(asyncio.wait_for(coro, 90))


def test_replace_a_voter_while_the_cluster_runs(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            leader = await c.wait_leader()
            everyone = c.voter_ids + c.edge_ids
            ops = c.client("ops", everyone)
            alice = c.client("alice", everyone)
            assert (await alice.write("DEPOSIT", user="alice", amount=10))["ok"]
            follower, other = [v for v in c.voter_ids if v != leader.cfg.id]

            r = await ops.membership("REMOVE_VOTER", follower)
            assert r["ok"], r
            assert sorted(r["data"]["voters"]) == sorted([leader.cfg.id, other])
            gone = c.nodes[follower]
            await c.wait_for(lambda: gone.raft is not None and gone.raft.role is Role.LEARNER,
                             5, "the removed voter to become a learner")
            assert (await alice.write("DEPOSIT", user="alice", amount=5))["ok"]
            await c.wait_for(lambda: gone.state.balance("alice") == 15, 10,
                             "the removed voter to keep up by pulling")

            r = await ops.membership("ADD_VOTER", "e1")
            assert r["ok"], r
            e1 = c.nodes["e1"]
            await c.wait_for(lambda: e1.raft is not None and e1.raft.role is Role.FOLLOWER, 5,
                             "the edge to become a voter")
            assert (await ops.read("STATUS", node="e1"))["data"]["node_role"] == "voter"

            # the leader dies: two of the three voters (other, e1) elect a new one
            await c.stop_node(leader.cfg.id)
            new = await c.wait_leader(15)
            assert new.cfg.id in (other, "e1")
            assert (await c.client("bob", [other, "e1"]).write(
                "DEPOSIT", user="bob", amount=3))["ok"]
            await c.wait_for(lambda: gone.state.balance("bob") == 3, 10,
                             "the learner to follow the new leader")
        finally:
            await c.stop()
        logs, commit = load_run(c.data_root)
        report = check(logs, commit, {}, AuctionState)
        assert report.ok, report.violations

    run(scenario())


def test_membership_requests_that_are_refused(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            leader = await c.wait_leader()
            ops = c.client("ops", c.voter_ids + c.edge_ids)
            cases = [("REMOVE_VOTER", leader.cfg.id, "CANNOT_REMOVE_LEADER"),
                     ("ADD_VOTER", "zz", "UNKNOWN_NODE"),
                     ("ADD_VOTER", c.voter_ids[1], "ALREADY_VOTER"),
                     ("REMOVE_VOTER", "e1", "NOT_A_VOTER")]
            for kind, node, code in cases:
                r = await ops.membership(kind, node)
                assert not r["ok"] and r["code"] == code, (kind, node, r)
            await c.stop_node("e1")                       # known address, but it does not answer
            r = await ops.membership("ADD_VOTER", "e1")
            assert not r["ok"] and r["code"] == "NOT_CAUGHT_UP", r
            assert sorted(leader.raft.voters) == c.voter_ids     # type: ignore[union-attr]
        finally:
            await c.stop()

    run(scenario())
