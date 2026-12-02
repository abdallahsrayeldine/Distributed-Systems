"""ISSUE-423: a probe sent while the kill was still in progress counted as the recovery.

Found by the independent review. Probes qualified if they started after the moment *before* the
kill command was sent. The command takes time (a launcher round trip), during which the old leader
still acknowledges writes, so the measured outage could be near zero. A probe now qualifies only if
it started after the kill command had returned; the outage is still counted from before the command.
"""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.loadgen import failover

pytestmark = pytest.mark.regression


class AlwaysAcknowledges:
    """A client for which every write succeeds, like a leader that is not dead yet."""

    def __init__(self, *_a: Any, **_k: Any) -> None:
        pass

    async def write(self, *_a: Any, **_k: Any) -> dict[str, Any]:
        await asyncio.sleep(0.005)
        return {"ok": True}

    async def read(self, *_a: Any, **_k: Any) -> dict[str, Any]:
        return {"data": {"role": "LEADER", "ready": True, "failover_ms": 5}}

    async def close(self) -> None:
        pass


def test_probes_during_the_kill_command_do_not_count(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(failover, "UserClient", AlwaysAcknowledges)
    cluster = Cluster({"n1": {"host": "127.0.0.1", "port": 1},
                       "n2": {"host": "127.0.0.1", "port": 2}}, None, {})

    async def slow_kill(_node: str) -> None:
        await asyncio.sleep(0.5)                     # the launcher round trip

    r = asyncio.run(failover.measure_failover(cluster, slow_kill, warmup_s=0.2, interval_s=0.01,
                                              timeout_s=10))
    assert r["outage_ms"] is not None and r["outage_ms"] >= 450, r
