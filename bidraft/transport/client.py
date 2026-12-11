"""PeerClient: the sending side of the transport (one persistent connection per destination).

Role: lets Raft, the gateway and the name-server client talk to other nodes without ever
blocking. `send()` is fire-and-forget (Raft tolerates loss, paper section 5); `request()` waits
for the reply whose `reply_to` equals the request's `req_id`.

Where it sits in the flow: `node.py` passes `RaftNode(send=...)` a thin wrapper around
`PeerClient.send`, and gateways use `request()`. The FaultLayer hooks are called here:
`on_send` before a message is queued, `on_recv` for every message read from a peer.

How it works: each destination has its own bounded queue and its own sender task. The task
connects lazily (retrying with exponential backoff capped at `backoff_cap_s`, ~1 s), writes the
queued messages in order and keeps the connection open. A reader task per connection resolves
pending requests. If the queue is full, the *oldest* message is dropped and counted: for
heartbeats and replication the newest message supersedes older ones, so dropping the oldest
loses the least information. Injected delays are applied at the head of the queue, which keeps
per-destination ordering like a slow TCP link would.

Identity: every outgoing message gets `from = self_id` unless it already has one; the receiver
identifies the sender by that field (node ids come from config, never from hostnames).
"""
from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from bidraft.faults.layer import FaultLayer
from bidraft.transport.auth import Authenticator
from bidraft.transport.framing import (
    MAX_LINE_BYTES,
    FrameTooLarge,
    MalformedMessage,
    decode_line,
    encode_message,
)

Resolver = Callable[[str], tuple[str, int] | None]
Logger = Callable[..., None]


class RequestNotSent(asyncio.TimeoutError):
    """`request()` timed out before the request was ever written to a connection (no connection,
    or the fault layer dropped it), so the destination certainly never received it. A subclass of
    asyncio.TimeoutError, so callers that only care about "no reply" need no change."""


@dataclass
class _Item:
    """One queued message: encoded bytes, earliest send time (loop clock) and request id."""

    data: bytes
    not_before: float
    req_id: str | None


class _Peer:
    """Per-destination state: queue, sender task, current connection."""

    def __init__(self, dst: str) -> None:
        """Create empty state for destination `dst`."""
        self.dst = dst
        self.queue: deque[_Item] = deque()
        self.wake = asyncio.Event()
        self.task: asyncio.Task[None] | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.reader_task: asyncio.Task[None] | None = None
        self.inflight: set[str] = set()  # request ids written on the current connection
        self.down_logged = False


class PeerClient:
    """Fire-and-forget and request/response messaging to peers over persistent connections."""

    def __init__(
        self,
        resolve: Resolver,
        self_id: str,
        faults: FaultLayer | None = None,
        *,
        logger: Logger | None = None,
        queue_size: int = 1024,
        backoff_initial_s: float = 0.05,
        backoff_cap_s: float = 1.0,
        connect_timeout_s: float = 3.0,
        write_timeout_s: float = 10.0,
        max_line_bytes: int = MAX_LINE_BYTES,
        auth: Authenticator | None = None,
    ) -> None:
        """Create a client; nothing connects until the first message is sent.

        `resolve(node_id)` returns `(host, port)` or None when the destination is unknown
        (it is asked again on every connection attempt, so addresses may change).
        `auth` (D35, S27): every message sent is signed and every message received must carry
        a valid MAC, else it is dropped.
        """
        if queue_size < 1:
            raise ValueError("queue_size must be >= 1")
        self._resolve = resolve
        self.self_id = self_id
        self._faults = faults
        self._auth = auth
        self._logger = logger
        self._queue_size = queue_size
        self._backoff_initial = backoff_initial_s
        self._backoff_cap = backoff_cap_s
        self._connect_timeout = connect_timeout_s
        self._write_timeout = write_timeout_s
        self._max_line = max_line_bytes
        self._peers: dict[str, _Peer] = {}
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._closed = False
        self._seq = 0
        self.stats: dict[str, int] = {
            "sent": 0,
            "dropped_overflow": 0,
            "dropped_fault": 0,
            "dropped_oversize": 0,
            "dropped_closed": 0,
            "received": 0,
            "recv_faulted": 0,
            "unmatched_replies": 0,
            "malformed": 0,
            "connects": 0,
            "connect_failures": 0,
            "write_errors": 0,
            "sender_errors": 0,
            "recv_unauthenticated": 0,
        }

    # ------------------------------------------------------------------ public API

    def send(self, dst: str, msg: dict[str, Any]) -> None:
        """Queue `msg` for `dst` and return immediately (never blocks, never raises on I/O).

        Must be called from the event loop thread. The message is dropped (and counted) when
        the fault layer says so, when it is larger than the line limit, or, oldest first, when
        the destination's queue is full. A non-serialisable message raises TypeError because
        that is a programming error.
        """
        try:
            self._enqueue(dst, msg, None)
        except FrameTooLarge as exc:
            self.stats["dropped_oversize"] += 1
            self._emit("send_dropped", dst=dst, reason="oversize", error=str(exc))

    async def request(self, dst: str, msg: dict[str, Any], timeout_s: float) -> dict[str, Any]:
        """Send `msg` and wait for the reply with `reply_to == msg["req_id"]`.

        A `req_id` is generated when missing. Raises asyncio.TimeoutError if no reply arrives
        within `timeout_s` (also when the request or reply was dropped by the fault layer or
        lost; its subclass `RequestNotSent` when the request was never written at all),
        ConnectionError if the connection broke after the request was written (so the caller may
        retry with the same `req_id`, which the state machine deduplicates) or the
        queue overflowed or the client is closed, and ValueError for an oversize message or a
        `req_id` that is already in flight.
        """
        if self._closed:
            raise ConnectionError("client is closed")
        out = dict(msg)
        if out.get("req_id") is None:
            self._seq += 1
            out["req_id"] = f"{self.self_id}-req-{self._seq}"
        rid = str(out["req_id"])
        if rid in self._pending:
            raise ValueError(f"request {rid!r} is already in flight")
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        try:
            self._enqueue(dst, out, rid)
            return await asyncio.wait_for(fut, timeout_s)
        except asyncio.TimeoutError:
            peer = self._peers.get(dst)
            if peer is None or rid not in peer.inflight:
                raise RequestNotSent(f"request {rid!r} was never written to {dst}") from None
            raise
        finally:
            self._pending.pop(rid, None)
            peer = self._peers.get(dst)
            if peer is not None:
                peer.inflight.discard(rid)

    def queue_len(self, dst: str) -> int:
        """Number of messages waiting for `dst` (0 for an unknown destination)."""
        peer = self._peers.get(dst)
        return len(peer.queue) if peer else 0

    def connected(self, dst: str) -> bool:
        """True while there is an open connection to `dst`."""
        peer = self._peers.get(dst)
        return bool(peer and peer.writer is not None and not peer.writer.is_closing())

    async def close(self) -> None:
        """Stop all sender tasks, close every connection and fail pending requests."""
        self._closed = True
        tasks: list[asyncio.Task[None]] = []
        writers: list[asyncio.StreamWriter] = []
        for peer in self._peers.values():
            for t in (peer.task, peer.reader_task):
                if t is not None:
                    t.cancel()
                    tasks.append(t)
            if peer.writer is not None:
                peer.writer.close()
                writers.append(peer.writer)
        await asyncio.gather(*tasks, return_exceptions=True)
        for w in writers:
            try:
                await w.wait_closed()
            except (OSError, asyncio.CancelledError):
                pass
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(ConnectionError("client closed"))

    # ------------------------------------------------------------------ queueing

    def _enqueue(self, dst: str, msg: dict[str, Any], req_id: str | None) -> None:
        """Stamp, fault-filter, encode and queue one message."""
        if self._closed:
            self.stats["dropped_closed"] += 1
            return
        out = dict(msg)
        out.setdefault("from", self.self_id)
        delay = 0.0
        if self._faults is not None:
            verdict = self._faults.on_send(dst, out)
            if verdict is None:
                self.stats["dropped_fault"] += 1
                return
            delay = verdict
        if self._auth is not None:
            out = self._auth.sign(out)
        data = encode_message(out, self._max_line)  # snapshot: later mutation by caller is harmless
        loop = asyncio.get_running_loop()
        peer = self._peers.get(dst)
        if peer is None:
            peer = self._peers[dst] = _Peer(dst)
            peer.task = loop.create_task(self._run(peer))
        while len(peer.queue) >= self._queue_size:
            dropped = peer.queue.popleft()
            self.stats["dropped_overflow"] += 1
            self._fail_request(dropped.req_id, ConnectionError("send queue overflow"))
        peer.queue.append(_Item(data, loop.time() + delay, req_id))
        peer.wake.set()

    def _fail_request(self, req_id: str | None, exc: Exception) -> None:
        """Fail the pending request `req_id` (if any) with `exc`."""
        if req_id is None:
            return
        fut = self._pending.get(req_id)
        if fut is not None and not fut.done():
            fut.set_exception(exc)

    # ------------------------------------------------------------------ sender task

    async def _run(self, peer: _Peer) -> None:
        """Sender loop of one destination: connect (with backoff) and write in order."""
        loop = asyncio.get_running_loop()
        backoff = self._backoff_initial
        while not self._closed:
            try:
                if not peer.queue:
                    peer.wake.clear()  # no await since the emptiness check: no lost wake-up
                    await peer.wake.wait()
                    continue
                if peer.writer is None or peer.writer.is_closing():
                    if not await self._connect(peer):
                        await asyncio.sleep(backoff)
                        backoff = min(backoff * 2, self._backoff_cap)
                        continue
                    backoff = self._backoff_initial
                wait = peer.queue[0].not_before - loop.time()
                if wait > 0:
                    # Sleep, then re-read the head: overflow may have dropped it meanwhile.
                    await asyncio.sleep(wait)
                    continue
                item = peer.queue.popleft()
                await self._write(peer, item)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Anything unexpected (a resolver returning garbage, a bug) must not end this
                # task: it would silently disable the destination for good. Log, back off, go on.
                self.stats["sender_errors"] += 1
                self._emit("sender_error", peer=peer.dst, error=repr(exc))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self._backoff_cap)

    async def _connect(self, peer: _Peer) -> bool:
        """Open the connection to `peer.dst`; returns False (and logs once) on failure."""
        try:
            addr = self._resolve(peer.dst)
        except Exception:  # resolver belongs to the caller
            addr = None
        if addr is None:
            self._connect_failed(peer, "unresolved")
            return False
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(addr[0], addr[1], limit=self._max_line),
                self._connect_timeout,
            )
        except (OSError, asyncio.TimeoutError) as exc:
            self._connect_failed(peer, repr(exc))
            return False
        peer.writer = writer
        peer.inflight.clear()
        loop = asyncio.get_running_loop()
        peer.reader_task = loop.create_task(self._read_loop(peer, reader, writer))
        self.stats["connects"] += 1
        if peer.down_logged or self.stats["connects"] == 1:
            self._emit("peer_up", peer=peer.dst, addr=f"{addr[0]}:{addr[1]}")
        peer.down_logged = False
        return True

    def _connect_failed(self, peer: _Peer, reason: str) -> None:
        """Count a failed attempt; log only the first failure of an outage."""
        self.stats["connect_failures"] += 1
        if not peer.down_logged:
            peer.down_logged = True
            self._emit("peer_down", peer=peer.dst, reason=reason)

    async def _write(self, peer: _Peer, item: _Item) -> None:
        """Write one item; on failure drop the connection (the item is lost, as on a real link)."""
        writer = peer.writer
        if writer is None:
            return
        try:
            writer.write(item.data)
            await asyncio.wait_for(writer.drain(), self._write_timeout)
        except (OSError, RuntimeError, asyncio.TimeoutError) as exc:
            self.stats["write_errors"] += 1
            self._emit("write_error", peer=peer.dst, error=repr(exc))
            self._fail_request(item.req_id, ConnectionError("write failed"))
            self._drop_connection(peer, writer)
            return
        self.stats["sent"] += 1
        if item.req_id is not None:
            peer.inflight.add(item.req_id)

    def _drop_connection(self, peer: _Peer, writer: asyncio.StreamWriter) -> None:
        """Forget a broken connection and fail the requests that were in flight on it."""
        if peer.writer is writer:
            peer.writer = None
            for rid in list(peer.inflight):
                self._fail_request(rid, ConnectionError("connection lost"))
            peer.inflight.clear()
        writer.close()

    # ------------------------------------------------------------------ reader task

    async def _read_loop(
        self, peer: _Peer, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Read replies from one connection and resolve the matching pending requests."""
        try:
            while True:
                try:
                    line = await reader.readline()
                except (ValueError, ConnectionError, OSError):
                    break
                if not line or not line.endswith(b"\n"):
                    break
                if not line.strip():
                    continue
                try:
                    msg = decode_line(line)
                except MalformedMessage as exc:
                    self.stats["malformed"] += 1
                    self._emit("malformed_message", peer=peer.dst, reason=str(exc))
                    continue
                self._on_message(peer, msg)
        finally:
            self._drop_connection(peer, writer)
            if not self._closed:
                self._emit("peer_closed", peer=peer.dst)

    def _on_message(self, peer: _Peer, msg: dict[str, Any]) -> None:
        """Apply the receive hook and complete the matching request, if any."""
        src = msg.get("from")
        if self._faults is not None and not self._faults.on_recv(
            src if isinstance(src, str) else peer.dst, msg
        ):
            self.stats["recv_faulted"] += 1
            return
        if self._auth is not None and not self._auth.verify(msg):
            self.stats["recv_unauthenticated"] += 1
            self._emit("unauthenticated_reply", peer=peer.dst, msg_type=str(msg.get("type")))
            return
        self.stats["received"] += 1
        rid = msg.get("reply_to")
        fut = self._pending.get(rid) if isinstance(rid, str) else None
        if fut is None or fut.done():
            self.stats["unmatched_replies"] += 1  # late reply after a timeout, or unsolicited
            return
        fut.set_result(msg)

    def _emit(self, event: str, **fields: Any) -> None:
        """Call the injected logger; never lets a logging error escape."""
        if self._logger is None:
            return
        try:
            self._logger(event, **fields)
        except Exception:
            pass
