"""Gateway group commit and early reject (D35, S24) on a one-voter node.

Writes that arrive in the same event-loop turn go to Raft as one ``propose_many`` (one fsync);
a resend of an id already in the batch shares its entry; a bid that can never succeed is
answered before it reaches the log.
"""
from __future__ import annotations

import asyncio
import random
from typing import Any

import pytest

from bidraft.node.gateway import Gateway
from bidraft.raft.node import RaftConfig, RaftNode
from bidraft.raft.storage import MemoryStorage
from bidraft.state_machine import AuctionState

pytestmark = pytest.mark.unit


class CountingStorage(MemoryStorage):
    """MemoryStorage that counts durable writes (one fsync each in FileStorage)."""

    def __init__(self) -> None:
        super().__init__()
        self.appends = 0

    def append(self, entries: list[Any]) -> None:
        self.appends += 1
        super().append(entries)


def setup() -> tuple[Gateway, RaftNode, AuctionState, CountingStorage]:
    state = AuctionState()
    storage = CountingStorage()
    raft = RaftNode("n1", ["n1"], storage, lambda dst, msg: None, state.apply,
                    random.Random(1), RaftConfig())
    raft.start(1000)
    raft.tick(3000)
    assert raft.role.value == "LEADER"
    gw = Gateway("n1", raft, state, lambda: 3000, lambda node: None, timeout_s=1.0)
    raft.add_listener(gw.on_applied)
    return gw, raft, state, storage


def write(rid: str, kind: str, **fields: Any) -> dict[str, Any]:
    return {"type": kind, "req_id": rid, **fields}


def test_concurrent_writes_share_one_durable_write():
    gw, raft, state, storage = setup()
    before = storage.appends

    async def go() -> list[dict[str, Any]]:
        return await asyncio.gather(*(
            gw.handle_write(write("d%d" % i, "DEPOSIT", user="u%d" % i, amount=10 + i))
            for i in range(8)))

    replies = asyncio.run(go())
    assert all(r["ok"] for r in replies)
    assert [r["index"] for r in replies] == list(range(2, 10))   # entry 1 is the NOOP
    assert storage.appends - before == 1
    assert gw.stats["batches"] == 1 and gw.stats["max_batch"] == 8
    assert raft.status()["stats"]["group_commits"] == 1
    assert state.balance("u7") == 17


def test_a_resend_inside_one_batch_is_one_entry():
    gw, raft, state, _ = setup()

    async def go() -> list[dict[str, Any]]:
        msg = write("d1", "DEPOSIT", user="alice", amount=5)
        return await asyncio.gather(gw.handle_write(dict(msg)), gw.handle_write(dict(msg)))

    a, b = asyncio.run(go())
    assert a["ok"] and b["ok"] and a["index"] == b["index"]
    assert raft.last_index == 2 and state.balance("alice") == 5


def test_hopeless_bid_is_answered_without_a_log_entry():
    gw, raft, state, _ = setup()

    async def go() -> tuple[dict[str, Any], dict[str, Any]]:
        await gw.handle_write(write("c1", "CREATE_AUCTION", seller="sam", item="lamp",
                                    start_price=10, duration_ms=60000))
        last = raft.last_index
        low = await gw.handle_write(write("b1", "PLACE_BID", auction_id="a1", user="bob",
                                          amount=3))
        assert raft.last_index == last
        own = await gw.handle_write(write("b2", "PLACE_BID", auction_id="a1", user="sam",
                                          amount=30))
        assert raft.last_index == last
        return low, own

    low, own = asyncio.run(go())
    assert not low["ok"] and low["code"] == "BID_TOO_LOW" and low["data"]["min_bid"] == 10
    assert "index" not in low
    assert own["code"] == "SELLER_CANNOT_BID"
    assert gw.stats["early_rejects"] == 2
    assert state.stored_result("b1") is None   # not recorded: a resend is judged again


class FailingStorage(CountingStorage):
    """Storage whose durable write fails (a full disk), once armed."""

    armed = False

    def append(self, entries: list[Any]) -> None:
        if self.armed:
            raise OSError("disk full")
        super().append(entries)


def test_a_failed_batch_write_reaches_every_writer_and_strands_none():
    state = AuctionState()
    storage = FailingStorage()
    raft = RaftNode("n1", ["n1"], storage, lambda dst, msg: None, state.apply,
                    random.Random(1), RaftConfig())
    raft.start(1000)
    raft.tick(3000)
    gw = Gateway("n1", raft, state, lambda: 3000, lambda node: None, timeout_s=1.0)
    raft.add_listener(gw.on_applied)
    storage.armed = True

    async def go() -> list[Any]:
        return await asyncio.gather(*(
            gw.handle_write(write("d%d" % i, "DEPOSIT", user="u", amount=1)) for i in range(3)),
            return_exceptions=True)

    out = asyncio.run(go())
    assert all(isinstance(r, OSError) for r in out)
    assert gw.inflight_count == 0 and raft.last_index == 1


def test_cancelling_one_copy_of_a_batched_id_does_not_cancel_the_other():
    gw, raft, state, _ = setup()

    async def go() -> dict[str, Any]:
        msg = write("d1", "DEPOSIT", user="alice", amount=5)
        first = asyncio.ensure_future(gw.handle_write(dict(msg)))
        second = asyncio.ensure_future(gw.handle_write(dict(msg)))
        await asyncio.sleep(0)       # both are queued in the same batch
        first.cancel()
        return await second

    r = asyncio.run(go())
    assert r["ok"] and state.balance("alice") == 5
