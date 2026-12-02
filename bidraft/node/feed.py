"""Live feed: committed events pushed to watchers (plan Section 5.2, CONTRACTS 8).

Role: the state machine returns `events` for every applied entry; the feed buffers them (so a
watcher can resume with `since`) and pushes each one as `EVENT {index, seq, event}` to every
subscriber of that auction. Because events come only from applied (= committed) entries, a
watcher never sees something that could still be rolled back. `index` is the log index and is
the same on every node, so a watcher that reconnects to a different node can de-duplicate.

Each subscriber has its own bounded queue and sender task, so one slow watcher never delays the
Raft thread or the other watchers; a watcher that falls too far behind is dropped and simply
reconnects with `since`.
"""
from __future__ import annotations

import asyncio
from bisect import bisect_right
from collections.abc import Awaitable, Callable
from typing import Any

Send = Callable[[dict[str, Any]], Awaitable[None]]


class Subscriber:
    """One watcher: which auction it follows and the queue of messages waiting for it."""

    def __init__(self, auction_id: str, send: Send, is_closed: Callable[[], bool],
                 queue_size: int) -> None:
        """`send` writes one message to the watcher; `is_closed` says whether it left."""
        self.auction_id = auction_id
        self.send = send
        self.is_closed = is_closed
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=queue_size)
        self.task: asyncio.Task[None] | None = None
        self.dead = False
        self.replay: tuple[int, int] = (0, 0)   # slice of the feed's event buffer still to send

    def wants(self, event: dict[str, Any]) -> bool:
        """True if this watcher follows the auction the event belongs to (`*` follows all)."""
        return self.auction_id == "*" or event.get("auction_id") == self.auction_id


class Feed:
    """Event buffer plus subscribers."""

    def __init__(self, node_id: str, *, queue_size: int = 10_000) -> None:
        """Create an empty feed for node `node_id`."""
        self.node_id = node_id
        self._queue_size = queue_size
        self._indexes: list[int] = []                     # index of each buffered event
        self._events: list[tuple[int, int, dict[str, Any]]] = []   # (index, seq, event)
        self._subs: list[Subscriber] = []
        self.dropped = 0

    @property
    def count(self) -> int:
        """Number of live subscribers."""
        return len(self._subs)

    def _message(self, index: int, seq: int, event: dict[str, Any]) -> dict[str, Any]:
        """The EVENT wire message for one buffered event."""
        return {"type": "EVENT", "from": self.node_id,
                "req_id": "%s-ev-%d-%d" % (self.node_id, index, seq),
                "index": index, "seq": seq, "event": event}

    def publish(self, index: int, events: list[dict[str, Any]]) -> None:
        """Buffer the events of one applied entry and queue them for the subscribers."""
        for seq, event in enumerate(events):
            self._indexes.append(index)
            self._events.append((index, seq, event))
            for sub in list(self._subs):
                if not sub.wants(event):
                    continue
                try:
                    sub.queue.put_nowait(self._message(index, seq, event))
                except asyncio.QueueFull:
                    self._drop(sub)   # too slow: it reconnects and resumes from `since`

    def subscribe(self, auction_id: str, since: int, send: Send,
                  is_closed: Callable[[], bool]) -> Subscriber:
        """Register a watcher; buffered events with index > `since` are sent first.

        The replay range is fixed and the watcher is registered in one synchronous step, so no
        event is lost or doubled between the replay and the live stream (clients also
        de-duplicate by (index, seq)).
        """
        sub = Subscriber(auction_id, send, is_closed, self._queue_size)
        # The replay is read lazily from the (append-only) buffer by the sender task, so it may be
        # far longer than the live queue (ISSUE-404); events published meanwhile go to the queue,
        # which is only drained after the replay, so order is kept and nothing is doubled.
        sub.replay = (bisect_right(self._indexes, since), len(self._events))
        self._subs.append(sub)
        sub.task = asyncio.ensure_future(self._pump(sub))
        return sub

    async def _pump(self, sub: Subscriber) -> None:
        """Send queued messages to one watcher until it leaves or is dropped."""
        try:
            start, end = sub.replay
            for n, (index, seq, event) in enumerate(self._events[start:end]):
                if sub.is_closed():
                    return
                if sub.wants(event):
                    await sub.send(self._message(index, seq, event))
                if n % 256 == 255:
                    await asyncio.sleep(0)             # let the node keep serving others
            while not sub.dead:
                msg = await sub.queue.get()
                if sub.is_closed():
                    break
                await sub.send(msg)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        finally:
            self._drop(sub)

    def _drop(self, sub: Subscriber) -> None:
        """Forget a watcher and stop its sender."""
        if sub in self._subs:
            self._subs.remove(sub)
            self.dropped += 1
        sub.dead = True
        task = sub.task
        if task is not None and task is not asyncio.current_task():
            task.cancel()

    def reap(self) -> None:
        """Drop watchers whose connection closed (called a few times per second)."""
        for sub in list(self._subs):
            if sub.is_closed():
                self._drop(sub)

    def close(self) -> None:
        """Drop every watcher (node shutdown)."""
        for sub in list(self._subs):
            self._drop(sub)
