"""ISSUE-422: `committed_per_s` counted every reply, including timeouts and UNAVAILABLE.

Found by the independent review. During a leader change or overload the load generator reported
a throughput as if the failed requests had been committed. A request counts as committed only if
the reply carries a log index (a bid the state machine refused still has one; a timeout does not).
"""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.loadgen import run_bids

pytestmark = pytest.mark.regression


def cluster() -> Cluster:
    return Cluster({"n1": {"host": "127.0.0.1", "port": 1}}, None, {})


def test_failed_requests_are_not_throughput(monkeypatch: pytest.MonkeyPatch) -> None:
    async def failing(self: UserClient, *_a: Any, **_k: Any) -> dict[str, Any]:
        await asyncio.sleep(0.01)
        return {"ok": False, "code": "UNAVAILABLE", "index": None}

    monkeypatch.setattr(UserClient, "write", failing)
    r = asyncio.run(run_bids(cluster(), workers=2, duration_s=0.3, auctions=["a1"]))
    assert r["sent"] > 0 and r["codes"] == {"UNAVAILABLE": r["sent"]}
    assert r["committed_per_s"] == 0 and r["accepted_per_s"] == 0


def test_a_refused_but_committed_bid_is_throughput(monkeypatch: pytest.MonkeyPatch) -> None:
    async def refused(self: UserClient, *_a: Any, **_k: Any) -> dict[str, Any]:
        await asyncio.sleep(0.01)
        return {"ok": False, "code": "BID_TOO_LOW", "index": 7}

    monkeypatch.setattr(UserClient, "write", refused)
    r = asyncio.run(run_bids(cluster(), workers=1, duration_s=0.3, auctions=["a1"]))
    assert r["committed_per_s"] > 0 and r["accepted_per_s"] == 0


def test_an_early_rejected_bid_is_counted_apart(monkeypatch: pytest.MonkeyPatch) -> None:
    """S24 (D35): the gateway refuses a hopeless bid before the log (no index); the load
    generator reports it as `early_rejected` and keeps it out of `logged_latency_ms`."""
    async def early(self: UserClient, *_a: Any, **_k: Any) -> dict[str, Any]:
        await asyncio.sleep(0.01)
        return {"ok": False, "code": "BID_TOO_LOW"}

    monkeypatch.setattr(UserClient, "write", early)
    r = asyncio.run(run_bids(cluster(), workers=1, duration_s=0.3, auctions=["a1"]))
    assert r["early_rejected"] == r["sent"] > 0 and r["committed_per_s"] == 0
    assert r["logged_latency_ms"]["count"] == 0 and r["latency_ms"]["count"] == r["sent"]
