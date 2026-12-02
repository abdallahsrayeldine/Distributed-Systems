"""EventHub: one subscription to the cluster's live feed, fanned out to every browser.

Role: the dashboard opens a single `UserClient.watch("*")` stream to one node (not one per
browser tab), keeps the last events in a ring buffer and pushes each new one to the queues of
the connected Server-Sent-Events clients. Events are ordered and de-duplicated by
`(index, seq)` (plan Section 5.2); a browser that reconnects with `Last-Event-ID` is replayed
the buffered events after that id.

Fail-over: `UserClient.watch` reconnects to the *same* node forever, so the hub supervises it.
Every `supervise_s` it asks `choose(current)` which node it should follow; when the answer is
a different node (the current one died, or it is cut off and no longer ready) the watch task
is cancelled and a new one starts on the other node, resuming from the last index seen.
Committed events are identical on every node, so nothing is lost or repeated.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections import deque
from collections.abc import Callable
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster

log = logging.getLogger("bidraft.dashboard")

Key = tuple[int, int]
LAGGED: dict[str, Any] = {"lagged": True}


class EventHub:
    """Feed subscription with fail-over, a replay buffer and bounded per-client queues."""

    def __init__(self, cluster: Cluster, choose: Callable[[str | None], str | None], *,
                 buffer: int = 2000, queue_size: int = 1000, supervise_s: float = 0.5,
                 user_id: str = "dashboard-feed") -> None:
        """`choose(current)` returns the node to follow (or None when none is usable)."""
        self._client = UserClient(user_id, cluster)
        self._choose = choose
        self._buffer: deque[dict[str, Any]] = deque(maxlen=buffer)
        self._subs: set[asyncio.Queue[dict[str, Any]]] = set()
        self._queue_size = queue_size
        self._supervise_s = supervise_s
        self._task: asyncio.Task[None] | None = None
        self.current: str | None = None
        self.last_key: Key = (0, -1)
        self.events_seen = 0
        self.switches = 0

    # ------------------------------------------------------------------ lifecycle

    async def start(self) -> None:
        """Start following the cluster."""
        if self._task is None:
            self._task = asyncio.ensure_future(self._run())

    async def stop(self) -> None:
        """Stop following and release every subscriber."""
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        for q in list(self._subs):
            self._offer(q, LAGGED)
        await self._client.close()

    # ------------------------------------------------------------------ subscribers

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        """A new queue that receives every event published from now on."""
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(self._queue_size)
        self._subs.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        """Forget a queue (idempotent)."""
        self._subs.discard(q)

    def since(self, key: Key | None) -> list[dict[str, Any]]:
        """Buffered events with a key greater than `key` (all of them when None)."""
        if key is None:
            return list(self._buffer)
        return [m for m in self._buffer if (int(m["index"]), int(m["seq"])) > key]

    @property
    def subscribers(self) -> int:
        """Number of connected clients."""
        return len(self._subs)

    def describe(self) -> dict[str, Any]:
        """Small status object for /api/state."""
        return {"node": self.current, "events_seen": self.events_seen, "switches": self.switches,
                "last_index": self.last_key[0], "subscribers": len(self._subs)}

    # ------------------------------------------------------------------ publishing

    def publish(self, msg: dict[str, Any]) -> bool:
        """Add one EVENT message (uses `index`, `seq`, `event`); False if it is a duplicate."""
        try:
            key = (int(msg["index"]), int(msg.get("seq", 0)))
        except (KeyError, TypeError, ValueError):
            return False
        if key <= self.last_key:
            return False
        self.last_key = key
        self.events_seen += 1
        item = {"index": key[0], "seq": key[1], "from": msg.get("from"),
                "event": msg.get("event", {})}
        self._buffer.append(item)
        for q in list(self._subs):
            self._offer(q, item)
        return True

    def _offer(self, q: asyncio.Queue[dict[str, Any]], item: dict[str, Any]) -> None:
        """Put into a client queue; a client that cannot keep up is told to reconnect."""
        try:
            q.put_nowait(item)
        except asyncio.QueueFull:
            self._subs.discard(q)
            with contextlib.suppress(asyncio.QueueEmpty):
                while True:
                    q.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                q.put_nowait(LAGGED)

    # ------------------------------------------------------------------ following the feed

    async def _consume(self, node: str) -> None:
        """Read events from `node` until cancelled (the watch itself retries the connection)."""
        async for msg in self._client.watch("*", node, since=self.last_key[0]):
            self.publish(msg)

    async def _run(self) -> None:
        """Supervisor: follow the chosen node, move to another when told to."""
        while True:
            try:
                node = self._choose(None)
                if node is None:
                    await asyncio.sleep(self._supervise_s)
                    continue
                if self.current is not None and node != self.current:
                    self.switches += 1
                self.current = node
                task = asyncio.ensure_future(self._consume(node))
                try:
                    while not task.done():
                        await asyncio.sleep(self._supervise_s)
                        better = self._choose(node)
                        if better is not None and better != node:
                            break
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                if task.done() and not task.cancelled() and task.exception() is not None:
                    log.warning("feed watch on %s ended: %r", node, task.exception())
                    await asyncio.sleep(self._supervise_s)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("feed supervisor error")
                await asyncio.sleep(1.0)
