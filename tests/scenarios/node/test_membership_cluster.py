"""Scenarios: membership changes on a real localhost cluster (D35, S28, problem #15).

Replace a voter while the cluster runs: remove a follower (it becomes a learner and keeps up by
pulling), promote a caught-up edge, lose the old leader, and keep writing; the checker passes over
all data directories, CONFIG entries included.
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.naming import NameClient, NameServer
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


def test_name_server_mode_restarts_with_the_roles_the_log_gives(tmp_path: Path) -> None:
    """With a name server, voters are "the first expected_voters voter records". After a
    membership change a restarted node must register with the role its log gives it: a removed
    voter as an edge, a promoted edge as a voter; a fresh edge must still join and keep up."""
    async def scenario() -> None:
        server = NameServer("127.0.0.1", 0, heartbeat_interval_s=0.1)
        await server.start()
        ns = NameClient("op", "127.0.0.1", server.bound_port)
        c = LocalCluster(tmp_path, edges=2, heartbeat_s=0.05, bootstrap_wait_s=1.0,
                         name_server={"host": "127.0.0.1", "port": server.bound_port})

        async def roles() -> dict[str, str]:
            return {r["node_id"]: r["role"] for r in await ns.lookup()}

        try:
            await c.start(only=c.voter_ids + ["e1"])
            leader = await c.wait_leader(15)
            if leader.cfg.id == "n3":
                # remove n3: once e1 is a voter, n3 is not among the first 3 voter records
                await c.stop_node("n3")
                leader = await c.wait_leader(15)
                await c.start(only=["n3"])
            follower = "n3"
            ops = c.client("ops", c.voter_ids + ["e1"])
            alice = c.client("alice", c.voter_ids + ["e1"])
            assert (await alice.write("DEPOSIT", user="alice", amount=10))["ok"]
            assert (await ops.membership("REMOVE_VOTER", follower))["ok"]
            assert (await ops.membership("ADD_VOTER", "e1"))["ok"]
            want = {follower: "edge", "e1": "voter"}

            async def registered() -> bool:
                r = await roles()
                return all(r.get(k) == v for k, v in want.items())

            def saved_voters(node: str) -> list[str]:
                path = c.data_root / node / "bootstrap.json"
                return list(json.loads(path.read_text(encoding="utf-8"))["voters"])

            for _ in range(100):
                if await registered():
                    break
                await asyncio.sleep(0.05)
            for node in (follower, "e1"):
                await c.restart(node)
                for _ in range(100):
                    if await registered():
                        break
                    await asyncio.sleep(0.05)
                assert await registered(), await roles()
            await c.wait_for(lambda: c.nodes["e1"].raft is not None
                             and c.nodes["e1"].raft.role in (Role.FOLLOWER, Role.LEADER),
                             10, "the restarted promoted edge to be a voter")
            assert c.nodes[follower].raft is not None
            assert c.nodes[follower].raft.role is Role.LEARNER
            assert c.nodes["e1"].ns_role == "voter" and c.nodes[follower].ns_role == "edge"
            # bootstrap.json keeps the set the cluster began with (the log has the changes)
            assert saved_voters(follower) == saved_voters("e1") == c.voter_ids

            await c.start(only=["e2"])                    # a fresh edge joins after the change
            assert (await alice.write("DEPOSIT", user="alice", amount=5))["ok"]
            for n in (follower, "e1", "e2"):
                await c.wait_for(lambda n=n: c.nodes[n].state.balance("alice") == 15, 15,
                                 "%s to keep up after the restarts" % n)
            e2 = c.nodes["e2"]
            assert e2.raft is not None and e2.raft.role is Role.LEARNER
            assert "e1" in e2.raft.voters and follower not in e2.raft.voters
        finally:
            await c.stop()
            await ns.close()
            await server.stop()
        logs, commit = load_run(c.data_root)
        report = check(logs, commit, {}, AuctionState)
        assert report.ok, report.violations

    run(scenario())
