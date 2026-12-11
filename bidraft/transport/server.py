"""MessageServer and Reply: the listening side of the transport.

Role: accepts TCP connections, reads one JSON message per line and hands each to a handler
together with a `Reply` object for answering on the same connection (request/response by
`req_id`; the reply carries `reply_to`).

Where it sits in the flow: `node.py` creates one MessageServer per node (and the name server,
launcher and gateway reuse it). Raft messages arrive here as one-way messages sent by the
peer's `PeerClient`; client requests arrive here and are answered through `Reply`.

Robustness: nothing a remote peer sends can crash the server. A line that is not a JSON
object with a `type` is logged and skipped; a line longer than the limit, or a truncated last
line, closes only that connection; an exception in the handler is logged and the connection
keeps working.

Ordering: messages of one connection are handled strictly in arrival order. A synchronous
handler runs to completion before the next line is read. An async handler is awaited before
the next line is read unless the server is created with `concurrent_async=True`, in which
case each awaitable runs as its own task (use that for gateways whose handlers wait for a
Raft commit, so one slow request does not block the requests behind it).
"""
from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from typing import Any

from bidraft.faults.layer import FAULT_TYPE, FaultLayer
from bidraft.transport.auth import Authenticator
from bidraft.transport.framing import (
    MAX_LINE_BYTES,
    FrameTooLarge,
    MalformedMessage,
    decode_line,
    encode_message,
)

Handler = Callable[[dict[str, Any], "Reply"], Awaitable[None] | None]
# Per-connection cap on concurrently running async handlers (concurrent_async mode).
DEFAULT_MAX_INFLIGHT_PER_CONN = 256
Logger = Callable[..., None]


class Reply:
    """Sends a message back on the connection a request arrived on, with `reply_to` set."""

    def __init__(self, server: MessageServer, conn: _Conn, request: dict[str, Any]) -> None:
        """Bind to one connection and the request being answered (created by the server)."""
        self._server = server
        self._conn = conn
        self._request = request

    @property
    def closed(self) -> bool:
        """True once the connection this reply writes to is closed (a feed uses it to give up)."""
        return self._conn.writer.is_closing()

    async def __call__(self, msg: dict[str, Any]) -> None:
        """Send `msg` (a copy, with `reply_to` = the request's `req_id`) to the requester.

        A missing `type` is filled in as "REPLY". Never raises for a closed connection or a
        faulted reply: the requester simply does not get an answer, exactly as when the network
        loses it.
        """
        out = dict(msg)
        if not isinstance(out.get("type"), str):
            # The receiving PeerClient drops lines without a string `type` as malformed, so a
            # typeless reply would just make the requester time out. Give it a neutral type.
            out["type"] = "REPLY"
        if self._request.get("req_id") is not None:
            out["reply_to"] = self._request["req_id"]
        if self._server.auth is not None:
            out = self._server.auth.sign(out)
        faults = self._server.faults
        peer = self._request.get("from")
        if faults is not None and isinstance(peer, str):
            delay = faults.on_send(peer, out)
            if delay is None:
                return
            if delay > 0:
                await asyncio.sleep(delay)
        await self._server._write(self._conn, out)


class _Conn:
    """State of one accepted connection."""

    def __init__(self, writer: asyncio.StreamWriter) -> None:
        """Create the per-connection write lock (writes + drain are serialised)."""
        self.writer = writer
        self.lock = asyncio.Lock()
        self.tasks: set[asyncio.Task[None]] = set()  # concurrent async handlers
        self.slots: asyncio.Semaphore | None = None  # bounds len(tasks), see max_inflight


class MessageServer:
    """Asyncio TCP server speaking newline-delimited JSON."""

    def __init__(
        self,
        host: str,
        port: int,
        handler: Handler,
        *,
        faults: FaultLayer | None = None,
        logger: Logger | None = None,
        max_line_bytes: int = MAX_LINE_BYTES,
        concurrent_async: bool = False,
        max_inflight_per_conn: int = DEFAULT_MAX_INFLIGHT_PER_CONN,
        auth: Authenticator | None = None,
    ) -> None:
        """Create the server (not yet listening).

        `port=0` picks a free port, readable from `bound_port` after `start()`.
        `faults`, if given, filters inbound messages with `on_recv(msg["from"], msg)` and
        makes the server answer `FAULT` messages itself with `faults.handle`.
        `logger(event, **fields)` receives protocol problems (see README for the events).
        With `concurrent_async=True`, at most `max_inflight_per_conn` handlers of one connection
        run at once; the read loop then stops reading, so TCP back-pressure slows a flooding
        client instead of memory growing without bound.
        `auth` (D35, S27): node and control messages (`auth.AUTH_TYPES`) need a valid MAC, a
        request without one is refused before the fault layer and the handler, and every reply
        is signed.
        """
        if max_inflight_per_conn < 1:
            raise ValueError("max_inflight_per_conn must be >= 1")
        self._max_inflight = max_inflight_per_conn
        self._host = host
        self._port = port
        self._handler = handler
        self.faults = faults
        self.auth = auth
        self._logger = logger
        self._max_line = max_line_bytes
        self._concurrent = concurrent_async
        self._server: asyncio.Server | None = None
        self._conns: dict[asyncio.Task[Any], _Conn] = {}
        self._stopping = False
        self.stats: dict[str, int] = {
            "connections": 0,
            "received": 0,
            "malformed": 0,
            "oversize": 0,
            "faulted": 0,
            "handler_errors": 0,
            "reply_errors": 0,
            "unauthenticated": 0,
        }

    @property
    def bound_port(self) -> int:
        """The TCP port actually in use (the requested one until `start()` has run)."""
        if self._server is not None and self._server.sockets:
            return int(self._server.sockets[0].getsockname()[1])
        return self._port

    async def start(self) -> None:
        """Begin listening."""
        self._stopping = False
        self._server = await asyncio.start_server(
            self._on_connect, self._host, self._port, limit=self._max_line
        )

    async def stop(self) -> None:
        """Stop listening and close every open connection (idempotent).

        Connections are closed *before* waiting for the listener: since Python 3.12
        `Server.wait_closed()` waits for all connections, so waiting first would hang.
        """
        if self._server is None:
            return
        server, self._server = self._server, None
        self._stopping = True
        server.close()
        tasks = list(self._conns)
        for conn in list(self._conns.values()):
            for t in conn.tasks:
                t.cancel()
            conn.writer.close()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            await asyncio.wait_for(server.wait_closed(), timeout=2.0)
        except (asyncio.TimeoutError, OSError):
            pass

    # ------------------------------------------------------------------ internals

    async def _on_connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Read loop of one connection (runs as the task asyncio creates for it)."""
        task = asyncio.current_task()
        assert task is not None
        conn = _Conn(writer)
        if self._concurrent:
            conn.slots = asyncio.Semaphore(self._max_inflight)
        self._conns[task] = conn
        self.stats["connections"] += 1
        try:
            await self._read_loop(reader, conn)
        except asyncio.CancelledError:
            pass  # only stop() cancels us
        finally:
            self._conns.pop(task, None)
            for t in conn.tasks:
                t.cancel()
            writer.close()
            try:
                await writer.wait_closed()
            except (OSError, asyncio.CancelledError):
                pass

    async def _read_loop(self, reader: asyncio.StreamReader, conn: _Conn) -> None:
        """Read, decode and dispatch lines until EOF, error or a protocol violation."""
        while True:
            try:
                line = await reader.readline()
            except ValueError:
                # Line longer than the limit. We cannot resynchronise cheaply, so close.
                self.stats["oversize"] += 1
                self._emit("oversize_line", limit=self._max_line)
                return
            except (ConnectionError, OSError):
                return
            if not line:
                return
            if not line.endswith(b"\n"):
                # EOF in the middle of a line: the sender died; never act on half a message.
                self.stats["malformed"] += 1
                self._emit("malformed_message", reason="truncated line at end of stream")
                return
            if not line.strip():
                continue
            try:
                msg = decode_line(line)
            except MalformedMessage as exc:
                self.stats["malformed"] += 1
                self._emit("malformed_message", reason=str(exc))
                continue
            self.stats["received"] += 1
            await self._dispatch(conn, msg)

    async def _dispatch(self, conn: _Conn, msg: dict[str, Any]) -> None:
        """Apply the fault hook, answer FAULT messages, then call the user handler."""
        reply = Reply(self, conn, msg)
        if self.auth is not None and self.auth.required(msg) and not self.auth.verify(msg):
            self.stats["unauthenticated"] += 1
            self._emit("unauthenticated", msg_type=msg["type"], src=str(msg.get("from")))
            if msg["type"] not in ("REQUEST_VOTE", "VOTE", "APPEND_ENTRIES", "APPEND_REPLY"):
                await reply({"type": "RESULT", "from": "server", "req_id": "auth", "ok": False,
                             "code": "UNAUTHENTICATED", "data": {}})
            return
        if self.faults is not None:
            if msg["type"] == FAULT_TYPE:
                await reply(self.faults.handle(msg))
                return
            src = msg.get("from")
            if isinstance(src, str) and not self.faults.on_recv(src, msg):
                self.stats["faulted"] += 1
                return
        try:
            result = self._handler(msg, reply)
            if inspect.isawaitable(result):
                if self._concurrent:
                    assert conn.slots is not None
                    try:
                        await conn.slots.acquire()  # pauses the read loop at the cap
                    except asyncio.CancelledError:
                        if inspect.iscoroutine(result):
                            result.close()  # never started: avoid "never awaited" warning
                        raise
                    self._spawn(conn, result, msg)
                else:
                    await result
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # a handler bug must not kill the connection
            self.stats["handler_errors"] += 1
            self._emit("handler_error", error=repr(exc), msg_type=msg["type"])

    def _spawn(self, conn: _Conn, awaitable: Awaitable[None], msg: dict[str, Any]) -> None:
        """Run an async handler as its own task (concurrent_async mode)."""

        async def run() -> None:
            """Await the handler, containing its exceptions like the inline path does."""
            try:
                await awaitable
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.stats["handler_errors"] += 1
                self._emit("handler_error", error=repr(exc), msg_type=msg["type"])

        def close_unstarted(t: asyncio.Task[None]) -> None:
            """A task cancelled before it ran never awaited the handler (ISSUE-431)."""
            if t.cancelled() and inspect.iscoroutine(awaitable) \
                    and inspect.getcoroutinestate(awaitable) == inspect.CORO_CREATED:
                awaitable.close()

        task = asyncio.ensure_future(run())
        conn.tasks.add(task)
        task.add_done_callback(conn.tasks.discard)
        task.add_done_callback(close_unstarted)
        slots = conn.slots
        if slots is not None:
            task.add_done_callback(lambda _t: slots.release())

    async def _write(self, conn: _Conn, msg: dict[str, Any]) -> None:
        """Write one message to a connection; failures are counted, not raised."""
        try:
            data = encode_message(msg, self._max_line)
        except (FrameTooLarge, TypeError, ValueError) as exc:
            self.stats["reply_errors"] += 1
            self._emit("reply_error", error=repr(exc))
            return
        async with conn.lock:
            if conn.writer.is_closing():
                self.stats["reply_errors"] += 1
                return
            try:
                conn.writer.write(data)
                await conn.writer.drain()
            except (ConnectionError, OSError, RuntimeError):
                self.stats["reply_errors"] += 1

    def _emit(self, event: str, **fields: Any) -> None:
        """Call the injected logger; never lets a logging error escape."""
        if self._logger is None:
            return
        try:
            self._logger(event, **fields)
        except Exception:
            pass
