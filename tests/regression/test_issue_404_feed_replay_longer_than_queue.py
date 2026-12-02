"""ISSUE-404: a watcher whose replay is longer than its queue got nothing, silently.

`Feed.subscribe` pre-filled the bounded per-watcher queue with every buffered event after `since`.
With more buffered events than the queue holds (10 000 by default, reached after a few seconds of
load) it marked the watcher dead and returned without registering it or telling the client, so a
watcher with `since=0` on a busy node stayed connected and saw nothing, also not the live events.
Found when the fan-out measurement on the svm machines delivered zero events to 200 watchers.
"""
from __future__ import annotations

import asyncio
from typing import Any

from bidraft.node.feed import Feed

pytestmark = __import__("pytest").mark.regression


def _event(i: int) -> dict[str, Any]:
    return {"type": "BID", "auction_id": "a1", "value": i}


def test_replay_longer_than_the_queue_is_delivered_in_order_then_live_events_follow() -> None:
    async def scenario() -> None:
        feed = Feed("n1", queue_size=5)
        for i in range(1, 51):
            feed.publish(i, [_event(i)])
        got: list[int] = []

        async def send(msg: dict[str, Any]) -> None:
            got.append(msg["index"])

        sub = feed.subscribe("*", 0, send, lambda: False)
        for _ in range(100):
            await asyncio.sleep(0.01)
            if len(got) >= 50:
                break
        assert got == list(range(1, 51))
        feed.publish(51, [_event(51)])           # a live event after the replay finished
        feed.publish(52, [_event(52)])
        await asyncio.sleep(0.1)
        assert got[-2:] == [51, 52] and not sub.dead
        feed.close()

    asyncio.run(asyncio.wait_for(scenario(), 10))


def test_live_events_published_during_a_long_replay_are_neither_lost_nor_doubled() -> None:
    async def scenario() -> None:
        feed = Feed("n1", queue_size=16)
        for i in range(1, 31):
            feed.publish(i, [_event(i)])
        got: list[int] = []

        async def send(msg: dict[str, Any]) -> None:
            got.append(msg["index"])
            await asyncio.sleep(0)               # slow enough for publishes to interleave

        feed.subscribe("a1", 0, send, lambda: False)
        for i in range(31, 41):
            feed.publish(i, [_event(i)])
            await asyncio.sleep(0)
        for _ in range(200):
            await asyncio.sleep(0.01)
            if len(got) >= 40:
                break
        assert got == list(range(1, 41))
        feed.close()

    asyncio.run(asyncio.wait_for(scenario(), 10))
