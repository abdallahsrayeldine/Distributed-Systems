"""Real processes: bootstrap through the name server, kill -9 the leader, restart, then check.

This is the demo's failure story on one machine: three voter processes find each other through
the name server, writes survive the death of the leader and of the name server, a killed node
catches up after restart, and the invariant checker passes on the files the processes left.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.state_machine import AuctionState
from tests.multiprocess.procs import ProcCluster

pytestmark = pytest.mark.multiprocess


def test_failover_restart_and_name_server_loss(tmp_path: Path) -> None:
    async def scenario() -> None:
        pc = ProcCluster(tmp_path)
        pc.start_all()
        clients = []
        try:
            leader = await pc.wait_ready_leader()
            alice = pc.client("alice")
            clients.append(alice)
            created = await alice.write("CREATE_AUCTION", seller="sam", item="lamp",
                                        start_price=10, duration_ms=600_000)
            assert created["ok"], created
            aid = created["data"]["auction_id"]
            assert (await alice.write("DEPOSIT", user="alice", amount=100))["ok"]
            assert (await alice.write("PLACE_BID", auction_id=aid, user="alice", max=40))["ok"]

            # the name server is not needed once the cluster runs
            pc.kill_name_server()
            assert (await alice.write("DEPOSIT", user="alice", amount=1))["ok"]

            # kill -9 the leader: a new one is elected and the committed bid survives
            pc.kill(leader)
            new = await pc.wait_ready_leader(among=[i for i in pc.procs])
            assert new != leader
            bob = pc.client("bob")
            clients.append(bob)
            assert (await bob.write("DEPOSIT", user="bob", amount=100))["ok"]
            r = await bob.write("PLACE_BID", auction_id=aid, user="bob", amount=15)
            assert r["ok"] and r["data"]["leader"] == "alice"

            # restart the killed node (name server is still down: it uses its own files and peers)
            pc.start_node(leader)
            await pc.wait_converged(timeout_s=40)
            q: dict[str, Any] = await alice.read("QUERY", node=leader, what="auction",
                                                 auction_id=aid)
            assert q["data"]["auction"]["leader"] == "alice"
        finally:
            for c in clients:
                await c.close()
            pc.stop_all()
        logs, commit = load_run(pc.data_root)
        report = check(logs, commit, {}, AuctionState)
        assert report.ok, report.violations
        assert max(commit.values()) >= 6

    asyncio.run(asyncio.wait_for(scenario(), 120))
