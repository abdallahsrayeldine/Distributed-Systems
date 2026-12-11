"""Unit tests for the node pieces that need no sockets: config, feed and leader duties."""
from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path
from typing import Any

import pytest

from bidraft.entries import LogEntry
from bidraft.node.config import NodeConfig
from bidraft.node.duties import LeaderDuties
from bidraft.node.feed import Feed
from bidraft.raft import MemoryStorage, RaftConfig, RaftNode
from bidraft.state_machine import AuctionState

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------------------------- config
def test_config_loads_and_rejects_unknown_keys(tmp_path: Path) -> None:
    path = tmp_path / "n.json"
    path.write_text(json.dumps({"id": "n1", "peers": {"n1": {"host": "h", "port": 1}}}))
    cfg = NodeConfig.load(path)
    assert cfg.id == "n1" and cfg.role == "voter" and not cfg.is_edge and cfg.expected_voters == 3
    with pytest.raises(ValueError, match="unknown config keys"):
        NodeConfig.from_dict({"id": "n1", "peers": {"n1": {}}, "porrt": 5})


@pytest.mark.parametrize("raw", [
    {"id": "", "peers": {"a": {}}},
    {"id": "n1", "role": "boss", "peers": {"a": {}}},
    {"id": "n1"},                                   # neither name server nor peers
    {"id": "n1", "peers": {"a": {}}, "expected_voters": 0},
    {"id": "n1", "peers": {"a": {}}, "zone": 3},    # D35: zone is a label (string)
])
def test_config_rejects_unusable_values(raw: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        NodeConfig.from_dict(raw)


# ---------------------------------------------------------------------------------- feed
class Collector:
    """A watcher that records what it is sent."""

    def __init__(self) -> None:
        self.got: list[dict[str, Any]] = []
        self.closed = False

    async def send(self, msg: dict[str, Any]) -> None:
        self.got.append(msg)


def ev(kind: str, aid: str | None = "a1") -> dict[str, Any]:
    out: dict[str, Any] = {"type": kind}
    if aid:
        out["auction_id"] = aid
    return out


def test_feed_replays_since_and_filters_by_auction() -> None:
    async def go() -> None:
        feed = Feed("n1")
        feed.publish(1, [ev("AUCTION_CREATED", "a1")])
        feed.publish(2, [ev("AUCTION_CREATED", "a2")])
        feed.publish(3, [ev("BID", "a1"), ev("EXTENDED", "a1")])
        feed.publish(4, [ev("DEPOSIT", None)])
        a1, everything = Collector(), Collector()
        feed.subscribe("a1", 1, a1.send, lambda: a1.closed)
        feed.subscribe("*", 0, everything.send, lambda: everything.closed)
        feed.publish(5, [ev("CLOSED", "a1")])
        await asyncio.sleep(0.05)
        assert [(m["index"], m["seq"]) for m in a1.got] == [(3, 0), (3, 1), (5, 0)]
        assert [(m["index"], m["seq"]) for m in everything.got] == [
            (1, 0), (2, 0), (3, 0), (3, 1), (4, 0), (5, 0)]
        assert a1.got[0]["type"] == "EVENT" and a1.got[0]["event"]["type"] == "BID"
        feed.close()

    asyncio.run(go())


def test_feed_drops_closed_and_too_slow_watchers() -> None:
    async def go() -> None:
        feed = Feed("n1", queue_size=2)
        gone = Collector()
        feed.subscribe("*", 0, gone.send, lambda: gone.closed)
        gone.closed = True
        feed.reap()
        assert feed.count == 0

        stuck_event = asyncio.Event()

        async def never(_msg: dict[str, Any]) -> None:
            await stuck_event.wait()

        feed.subscribe("*", 0, never, lambda: False)
        for i in range(1, 8):
            feed.publish(i, [ev("BID")])
            await asyncio.sleep(0)
        assert feed.count == 0 and feed.dropped >= 1   # overflowed: it must reconnect with since
        feed.close()

    asyncio.run(go())


# ---------------------------------------------------------------------------------- duties
def single_voter() -> tuple[RaftNode, AuctionState, list[int]]:
    """A one-voter Raft node that applies into an AuctionState, plus a settable clock."""
    state = AuctionState()
    raft = RaftNode("n1", ["n1"], MemoryStorage(), lambda dst, msg: None, state.apply,
                    random.Random(1), RaftConfig())
    clock = [1000]
    raft.start(clock[0])
    clock[0] += 2000
    raft.tick(clock[0])
    assert raft.role.value == "LEADER"
    return raft, state, clock


def test_duties_close_then_settle_and_do_not_repeat() -> None:
    raft, state, clock = single_voter()
    duties = LeaderDuties(raft, state, lambda: clock[0], lambda: True)
    raft.add_listener(lambda e, r: duties.applied(e))
    raft.propose("DEPOSIT", {"user": "alice", "amount": 50}, "d1", clock[0])
    raft.propose("CREATE_AUCTION", {"seller": "sam", "item": "x", "start_price": 5,
                                    "duration_ms": 100}, "c1", clock[0])
    raft.propose("BID", {"auction_id": "a1", "user": "alice", "amount": 5}, "b1", clock[0])
    assert duties.step() == 0                        # not due yet
    clock[0] += 70_000                               # past the deadline (extended by the bid)
    assert duties.step() >= 1                        # CLOSE (and, being synchronous, SETTLE next)
    assert state.get_auction("a1")["status"] in ("closed", "settled")
    for _ in range(3):
        duties.step()
    assert state.get_auction("a1")["status"] == "settled"
    assert state.balance("alice") == 45 and state.balance("sam") == 5
    before = raft.last_index
    assert duties.step() == 0 and raft.last_index == before   # nothing left to do


def test_duties_idle_unless_leader_and_ready() -> None:
    raft, state, clock = single_voter()
    ready = [False]
    duties = LeaderDuties(raft, state, lambda: clock[0], lambda: ready[0])
    raft.propose("CREATE_AUCTION", {"seller": "s", "item": "x", "start_price": 1,
                                    "duration_ms": 10}, "c1", clock[0])
    clock[0] += 1000
    assert duties.step() == 0                        # leader but not ready: do nothing
    ready[0] = True
    assert duties.step() == 1


def test_duties_retry_a_proposal_that_never_applied() -> None:
    raft, state, clock = single_voter()
    duties = LeaderDuties(raft, state, lambda: clock[0], lambda: True, retry_ms=1000)
    raft.propose("CREATE_AUCTION", {"seller": "s", "item": "x", "start_price": 1,
                                    "duration_ms": 10}, "c1", clock[0])
    clock[0] += 1000
    proposed: list[str] = []
    real = raft.propose

    def swallow(t: str, d: dict[str, Any], rid: str, now: int) -> int | None:
        proposed.append(rid)
        return 1                                      # pretend it was appended, never applies

    raft.propose = swallow  # type: ignore[method-assign]
    duties.step()
    duties.step()
    assert proposed == ["close:a1"]                  # not proposed twice within the retry window
    clock[0] += 1500
    duties.step()
    assert proposed == ["close:a1", "close:a1"]      # retried once the window has passed
    raft.propose = real  # type: ignore[method-assign]
    assert isinstance(LogEntry(1, 1, "NOOP", 0, "x", {}), LogEntry)
