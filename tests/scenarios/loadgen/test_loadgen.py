"""The load generator against a real localhost cluster: bids, fan-out to watchers, failover."""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.loadgen import measure_failover, run_bids, run_watchers, sweep
from bidraft.state_machine import AuctionState
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.scenario


def run(coro: Any) -> Any:
    """Run a scenario with an overall time limit."""
    return asyncio.run(asyncio.wait_for(coro, 90))


def test_bid_load_and_sweep_report_sane_numbers(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()
            r = await run_bids(c.cluster(), workers=4, duration_s=2.0)
            assert r["sent"] >= 4 and r["codes"].get("OK", 0) >= 4
            lat = r["latency_ms"]
            assert lat["count"] == sum(r["codes"].values())
            assert 0 < lat["p50"] <= lat["p95"] <= lat["max"] and r["committed_per_s"] > 0
            rows = await sweep(c.cluster(), [1, 2], 1.0)
            assert [x["workers"] for x in rows] == [1, 2]
            await c.wait_converged()
        finally:
            await c.stop()
        logs, commit = load_run(c.data_root)
        assert check(logs, commit, {}, AuctionState).ok

    run(scenario())


def test_watchers_receive_every_accepted_bid_through_voters_and_edges(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            await c.wait_leader()
            await c.wait_for(lambda: c.nodes["e1"].raft is not None
                             and c.nodes["e1"].raft.leader_id is not None, 10, "edge to follow")
            cluster = c.cluster(["n1", "n2", "n3", "e1"])
            await run_bids(cluster, workers=2, duration_s=1.0, entry=["n1", "n2", "n3"])  # history
            r = await run_watchers(cluster, count=8, nodes=["n2", "n3", "e1"], bid_workers=2,
                                   duration_s=1.5, entry=["n1", "n2", "n3"])
            assert r["bids"]["codes"].get("OK", 0) >= 2
            assert r["events_delivered"] > 0 and r["complete_watchers"] == 8
            assert r["event_latency_ms"]["p50"] is not None
        finally:
            await c.stop()

    run(scenario())


def test_failover_measurement_sees_an_outage_and_a_new_leader(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()

            async def kill(node_id: str) -> None:
                await c.stop_node(node_id)

            r = await measure_failover(c.cluster(), kill, warmup_s=0.5, timeout_s=20)
            assert r["new_leader"] and r["new_leader"] != r["killed"]
            assert r["outage_ms"] is not None and 0 < r["outage_ms"] < 15000
            assert r["server_failover_ms"] is not None
        finally:
            await c.stop()

    run(scenario())
