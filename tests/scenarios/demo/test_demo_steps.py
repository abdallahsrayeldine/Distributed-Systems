"""The scripted demo steps run against a real localhost cluster (same code as on the svm)."""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.demo import STEPS, DemoEnv, run_steps
from bidraft.state_machine import AuctionState
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.scenario


def test_every_step_has_a_unique_name_and_a_title() -> None:
    names = [name for name, _title, _fn in STEPS]
    assert len(names) == len(set(names)) and all(title for _n, title, _f in STEPS)
    assert names[0] == "ready" and "kill" in names and "partition" in names


def test_all_steps_pass_on_a_local_cluster(tmp_path: Path,
                                           monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("bidraft.state_machine.state.ANTI_SNIPE_WINDOW_MS", 3000)
    lines: list[str] = []

    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()

        async def check_run() -> str:
            logs, commit = load_run(c.data_root)
            report = check(logs, commit, None, AuctionState)
            return "" if report.ok else "; ".join(str(v) for v in report.violations)

        async def spawn(node: str) -> None:
            await c.start([node])

        env = DemoEnv(cluster=c.cluster(), voters=c.voter_ids, kill=c.stop_node, spawn=spawn,
                      check=check_run, auction_s=6.0, snipe_s=3.0, margin_s=2.0,
                      say=lines.append)
        try:
            results = await run_steps(env)
        finally:
            await c.stop()
        failed = [r for r in results if not r.ok]
        assert not failed, "%s\n%s" % (failed, "\n".join(lines))
        assert [r.name for r in results] == [
            "ready", "bid", "proxy", "feed", "race", "snipe", "close", "kill", "restart",
            "partition"], "nsdown is skipped without hooks, edges without autoscale"

    asyncio.run(asyncio.wait_for(scenario(), 240))


def test_a_failing_step_is_reported_and_stops_the_run(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()

        async def never(_node: str) -> None:
            raise AssertionError("no hook")

        async def fine() -> str:
            return ""

        # four voters expected, three exist: the step "ready" cannot pass
        env = DemoEnv(cluster=c.cluster(), voters=c.voter_ids + ["n9"], kill=never, spawn=never,
                      check=fine, say=lambda _m: None)
        try:
            results = await run_steps(env, ["ready", "bid"])
        finally:
            await c.stop()
        assert len(results) == 1 and not results[0].ok and results[0].name == "ready"

    asyncio.run(asyncio.wait_for(scenario(), 90))


def test_quorum_step_on_five_voters_survives_two_losses_and_stops_at_three(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("bidraft.state_machine.state.ANTI_SNIPE_WINDOW_MS", 500)
    lines: list[str] = []

    async def scenario() -> None:
        c = LocalCluster(tmp_path, voters=5)
        await c.start()

        async def spawn(node: str) -> None:
            await c.start([node])

        async def fine() -> str:
            logs, commit = load_run(c.data_root)
            report = check(logs, commit, None, AuctionState)
            return "" if report.ok else "; ".join(str(v) for v in report.violations)

        env = DemoEnv(cluster=c.cluster(), voters=c.voter_ids, kill=c.stop_node, spawn=spawn,
                      check=fine, auction_s=30.0, snipe_s=0.5, say=lines.append)
        try:
            results = await run_steps(env, ["ready", "quorum"])
        finally:
            await c.stop()
        assert all(r.ok for r in results), "%s\n%s" % (results, "\n".join(lines))
        assert [r.name for r in results] == ["ready", "quorum"]

    asyncio.run(asyncio.wait_for(scenario(), 240))
