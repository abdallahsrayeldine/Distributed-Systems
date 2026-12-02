"""ISSUE-405: STATUS hashed the whole auction state on the event loop and made leaders churn.

`Node.status()` called `AuctionState.digest()` (canonical JSON of every auction and bid plus
SHA-256) on every STATUS. On the svm machines with 29 000 bids that took 1.1 s, longer than the
election timeout (0.5-1 s), so every `status` call, and the dashboard polls STATUS all the time,
stalled the node long enough to start an election. The fan-out and failover measurements showed
the leader changing every few seconds on an idle cluster. STATUS now reports a running hash of
the applied entries (constant cost per entry); the full-state digest stays available through
`QUERY digest`.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from bidraft.state_machine import AuctionState
from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.regression


def test_status_does_not_compute_the_state_digest_and_digests_still_agree(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    real = AuctionState.digest

    def counting(self: AuctionState) -> str:
        calls.append(1)
        return real(self)

    monkeypatch.setattr(AuctionState, "digest", counting)

    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()
            client = c.client("alice")
            assert (await client.write("DEPOSIT", user="alice", amount=50))["ok"]
            await c.wait_converged()
            seen = set()
            for node_id in c.voter_ids:
                st = (await client.read("STATUS", node=node_id))["data"]
                seen.add((st["applied"], st["digest"]))
            assert len(seen) == 1 and next(iter(seen))[1]
            assert not calls, "STATUS must not hash the whole state"
            # the full digest is still there for whoever asks for it explicitly
            q = (await client.read("QUERY", node="n1", what="digest"))["data"]
            assert q["digest"] == real(c.nodes["n1"].state) and calls
        finally:
            await c.stop()

    asyncio.run(asyncio.wait_for(scenario(), 40))


def test_running_hash_survives_a_restart_and_differs_when_entries_differ(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            await c.wait_leader()
            client = c.client("alice")
            await client.write("DEPOSIT", user="alice", amount=5)
            await c.wait_converged()
            before = c.nodes["n3"].status()["digest"]
            await client.write("DEPOSIT", user="alice", amount=6)
            await c.wait_converged()
            assert c.nodes["n3"].status()["digest"] != before
            await c.restart("n3")
            await c.wait_converged()
            assert c.nodes["n3"].status()["digest"] == c.nodes["n1"].status()["digest"]
        finally:
            await c.stop()

    asyncio.run(asyncio.wait_for(scenario(), 40))
