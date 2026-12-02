"""ISSUE-411: the demo's payment check failed when an earlier run's auctions settled during it.

Rehearsal B on the svm machines started a minute after rehearsal A. A's last auction (bob leading)
closed during B's `close` step, so bob was charged twice and the step reported "bob was not
charged once" although the cluster was right. The buyer of the checked auction is now a fresh user
per run. This test starts a second run while the first run's auction is still open.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from bidraft.demo import DemoEnv, run_steps
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.regression


def test_second_run_is_not_disturbed_by_the_first_runs_open_auction(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("bidraft.state_machine.state.ANTI_SNIPE_WINDOW_MS", 500)

    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()

        async def never(_node: str) -> None:
            raise AssertionError("no hook needed")

        async def fine() -> str:
            return ""

        def env() -> DemoEnv:
            return DemoEnv(cluster=c.cluster(), voters=c.voter_ids, kill=never, spawn=never,
                           check=fine, auction_s=4.0, snipe_s=0.5, say=lambda _m: None)
        try:
            first = await run_steps(env(), ["ready", "bid"])          # leaves its lamp open
            second = await run_steps(env(), ["ready", "bid", "close"])
        finally:
            await c.stop()
        assert all(r.ok for r in first), first
        assert all(r.ok for r in second), second

    asyncio.run(asyncio.wait_for(scenario(), 90))
