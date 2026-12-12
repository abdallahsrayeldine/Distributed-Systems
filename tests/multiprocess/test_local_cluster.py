"""tools/local_cluster.py starts a working cluster on localhost and stops every process."""
from __future__ import annotations

import asyncio
import socket
from pathlib import Path

import pytest

from bidraft.checker.checks import check
from bidraft.checker.loader import load_run
from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.state_machine import AuctionState
from tools.local_cluster import LocalCluster

pytestmark = pytest.mark.multiprocess


def _free_block(size: int) -> int:
    """A base port such that `size` consecutive ports are free right now."""
    for base in range(47400, 48000, 10):
        socks = []
        try:
            for port in range(base, base + size):
                s = socket.socket()
                socks.append(s)
                s.bind(("127.0.0.1", port))
            return base
        except OSError:
            continue
        finally:
            for s in socks:
                s.close()
    raise AssertionError("no free port block")


def test_local_cluster_accepts_writes_and_stops(tmp_path: Path) -> None:
    lc = LocalCluster(tmp_path, voters=3, base_port=_free_block(4))
    lc.start()

    async def use() -> None:
        alice = UserClient("alice", Cluster.load(lc.cluster_json))
        try:
            for _ in range(60):
                r = await alice.write("DEPOSIT", user="alice", amount=10)
                if r["ok"]:
                    return
                await asyncio.sleep(0.5)
            raise AssertionError("no leader accepted a write: %s" % r)
        finally:
            await alice.close()

    try:
        asyncio.run(asyncio.wait_for(use(), 90))
        assert lc.stopped() == []
    finally:
        lc.stop()
    assert sorted(lc.stopped()) == ["n1", "n2", "n3", "ns"]
    logs, commit = load_run(tmp_path / "data")
    assert check(logs, commit, None, AuctionState).ok
