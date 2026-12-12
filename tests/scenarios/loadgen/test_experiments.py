"""Scenarios: the S29 experiment tools on a localhost cluster (regions simulated with delay)."""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.cli.client import UserClient
from bidraft.loadgen import run_bids
from bidraft.loadgen.experiments import (
    deadline_failover,
    deadline_probe,
    edge_reads,
    heal,
    server_offset,
    set_delays,
)
from bidraft.state_machine import AuctionState
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.scenario


def run(coro: Any) -> Any:
    """Run a scenario with an overall time limit."""
    return asyncio.run(asyncio.wait_for(coro, 120))


def test_a_simulated_distant_user_pays_the_round_trip(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()
            near = await run_bids(c.cluster(), 1, 1.0, prefix="near")
            far = await run_bids(c.cluster(), 1, 1.0, prefix="far", sim_rtt_ms=150)
            assert far["sim_rtt_ms"] == 150
            # at least most of the round trip (Windows timers are about 15 ms coarse)
            assert far["latency_ms"]["p50"] >= near["latency_ms"]["p50"] + 120
            assert far["codes"] == {"OK": far["sent"]}
        finally:
            await c.stop()

    run(scenario())


def test_e1_bids_after_the_deadline_are_late_and_bids_well_before_are_not(
        tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            probe = c.client("probe")
            assert abs(await server_offset(probe, leader.cfg.id)) < 100   # one machine
            r = await deadline_probe(c.cluster(), [400, -200], 2, sim_rtt_ms=100,
                                     duration_ms=1000)
            assert "simulated" in r["simulated"]
            early, late = r["rows"]
            assert early["margin_ms"] == 400 and early["late"] == 0 and early["sent"] == 2
            assert late["margin_ms"] == -200 and late["late_rate"] == 1.0
        finally:
            await c.stop()

    run(scenario())


def test_e2_delay_between_voters_slows_commits_and_heal_removes_it(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, raft={"heartbeat_ms": 40, "election_timeout_min_ms": 600,
                                         "election_timeout_max_ms": 900})
        await c.start()
        try:
            await c.wait_leader()
            set_up = await set_delays(c.cluster(), c.voter_ids, 40)
            assert set(set_up["rules"]) == set(c.voter_ids)
            slow = await run_bids(c.cluster(), 1, 1.5, prefix="slow")
            assert slow["latency_ms"]["p50"] >= 75          # one round trip of 2 x 40 ms
            healed = await heal(c.cluster(), c.voter_ids)
            assert set(healed["nodes"].values()) == {"healed"}
            fast = await run_bids(c.cluster(), 1, 1.0, prefix="fast")
            assert fast["latency_ms"]["p50"] < slow["latency_ms"]["p50"] / 2
        finally:
            await c.stop()

    run(scenario())


def test_e3_fresh_reads_at_a_remote_edge_never_miss_a_write(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path, edges=1)
        await c.start()
        try:
            await c.wait_leader()
            everyone = c.cluster(c.voter_ids + c.edge_ids)
            near = await edge_reads(everyone, "e1", 10, entry=c.voter_ids)
            # the edge's requests to the voters (FETCH, READ_INDEX) wait 60 ms each
            await set_delays(everyone, ["e1"], 60, to=c.voter_ids)
            far = await edge_reads(everyone, "e1", 10, entry=c.voter_ids)
            for r in (near, far):
                assert r["reads"] == 10 and r["stale_fresh"] == 0 and r["failed_writes"] == 0
            assert far["fresh_ms"]["p50"] >= 55 > far["fast_ms"]["p50"]
        finally:
            await c.stop()

    run(scenario())


def test_e5_bids_during_a_failover_before_the_deadline_still_count(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()

            async def kill(node_id: str) -> None:
                await c.stop_node(node_id)

            r = await deadline_failover(c.cluster(), kill, lead_ms=300, duration_ms=2000,
                                        bidders=2)
            assert r["valid"], r
            assert r["failover_extension"], str(r)
            # nobody is late; concurrent bidders may outbid each other (BID_TOO_LOW)
            assert r["late"] == 0 and r["bids_codes"].get("accepted", 0) >= 1, str(r)
            assert set(r["bids_codes"]) <= {"accepted", "BID_TOO_LOW"}, str(r)
            assert r["deadline_after"] > r["deadline_before"]
            alive = UserClient("check", c.cluster(r["alive"]))
            try:
                auction = (await alive.read("QUERY", what="auction", auction_id="a1"))
                assert auction["data"]["auction"]["status"] == "open"
            finally:
                await alive.close()
        finally:
            await c.stop()
        logs, commit = load_run(c.data_root)
        report = check(logs, commit, {}, AuctionState)
        assert report.ok, report.violations

    run(scenario())
