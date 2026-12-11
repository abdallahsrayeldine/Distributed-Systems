"""The dashboard's HTTP API: routes, parameter checks and the Server-Sent Events stream.

Role: glue between `httpd.HttpServer` and `backend.Backend`. Each handler checks its input
(`validate.py`), calls one backend method and returns JSON; a bad input is a 400 with a reason,
a node that cannot be reached is a 502, and nothing a client sends can raise out of a handler.

Routes (all JSON unless noted):
  GET  /api/state      snapshot of every node, the leader, auctions and balances
  GET  /api/auctions   auctions and balances only
  POST /api/write      {type, user, ...fields}: CREATE_AUCTION, DEPOSIT or PLACE_BID
  GET  /api/log_tail   ?node=n1&n=20: last committed log entries of one node
  GET  /api/metrics    latency percentiles, commit and bid rates, last failover time
  POST /api/fault      {node, action, targets, ms, jitter_ms}: inject or heal network faults
  POST /api/proc       {node, action}: kill, restart or spawn a node, or list launchers' nodes
  GET  /api/events     Server-Sent Events: committed auction events, resumable by Last-Event-ID
  GET  /api/checker    verdict of `bidraft.checker` over the configured data directory
  GET  /api/health     liveness of the dashboard itself
Everything else is served from `static/`.
"""
from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from bidraft.dashboard import validate
from bidraft.dashboard.backend import Backend
from bidraft.dashboard.httpd import (
    LOOPBACK_NAMES,
    HttpError,
    HttpServer,
    Request,
    Response,
    StreamResponse,
)
from bidraft.dashboard.static import DEFAULT_ROOT, StaticFiles

MAX_STREAMS = 32
KEEPALIVE_S = 15.0
MAX_LOG_TAIL = 200


def parse_event_id(value: str | None) -> tuple[int, int] | None:
    """`index.seq` from a Last-Event-ID header or `last` parameter (None if absent or bad)."""
    if not value:
        return None
    index, _, seq = value.partition(".")
    try:
        return int(index), int(seq or 0)
    except ValueError:
        return None


def frame(event: str, data: Any, event_id: str | None = None) -> bytes:
    """One Server-Sent Events frame (data is JSON, so it never contains a raw newline)."""
    head = "id: %s\n" % event_id if event_id else ""
    return ("%sevent: %s\ndata: %s\n\n" % (head, event, json.dumps(data, separators=(",", ":")))
            ).encode()


class Api:
    """Handlers bound to one backend."""

    def __init__(self, backend: Backend, *, max_streams: int = MAX_STREAMS,
                 keepalive_s: float = KEEPALIVE_S) -> None:
        """`keepalive_s` is the SSE comment interval (short in tests)."""
        self.backend = backend
        self.max_streams = max_streams
        self.keepalive_s = keepalive_s
        self._streams = 0

    # ------------------------------------------------------------------ helpers

    @staticmethod
    def _flag(request: Request, name: str) -> bool:
        """True for `?name=1` / `true` / `yes`."""
        return request.query.get(name, "").lower() in ("1", "true", "yes")

    def _node_param(self, request: Request) -> str:
        """The `node` query parameter, which must name a configured node."""
        node = request.query.get("node", "")
        if node not in self.backend.cluster.nodes:
            raise HttpError(400, "BAD_REQUEST", "node must be one of %s" %
                            ", ".join(self.backend.cluster.node_ids()))
        return node

    # ------------------------------------------------------------------ handlers

    async def health(self, request: Request) -> Response:
        """Liveness."""
        return Response.json({"ok": True, "now_ms": self.backend.now_ms()})

    async def state(self, request: Request) -> Response:
        """Aggregated state of the cluster."""
        return Response.json(await self.backend.state(self._flag(request, "fresh")))

    async def auctions(self, request: Request) -> Response:
        """Auctions and balances."""
        return Response.json(await self.backend.auctions(self._flag(request, "fresh")))

    async def write(self, request: Request) -> Response:
        """Forward a write to the cluster and return its RESULT."""
        body = request.json()
        try:
            user, kind, fields, req_id = validate.write_request(body)
        except ValueError as exc:
            raise HttpError(400, "BAD_REQUEST", str(exc)) from exc
        result = await self.backend.write(user, kind, fields, req_id)
        return Response.json(result, 503 if result["code"] in ("UNAVAILABLE", "UNKNOWN") else 200)

    async def log_tail(self, request: Request) -> Response:
        """Recent committed entries of one node."""
        node = self._node_param(request)
        try:
            n = int(request.query.get("n", "20"))
        except ValueError:
            raise HttpError(400, "BAD_REQUEST", "n must be a whole number") from None
        return Response.json(await self.backend.log_tail(node, max(1, min(n, MAX_LOG_TAIL))))

    async def metrics(self, request: Request) -> Response:
        """Metrics of every node and the summary."""
        return Response.json(await self.backend.metrics(self._flag(request, "fresh")))

    async def fault(self, request: Request) -> Response:
        """Inject or heal a network fault."""
        body = request.json()
        try:
            req = validate.fault_request(body, self.backend.cluster.node_ids())
        except ValueError as exc:
            raise HttpError(400, "BAD_REQUEST", str(exc)) from exc
        return Response.json(await self.backend.fault(req))

    async def proc(self, request: Request) -> Response:
        """Kill, restart or spawn a node process (or list them)."""
        body = request.json()
        try:
            action, node = validate.proc_request(body, self.backend.cluster.node_ids())
        except ValueError as exc:
            raise HttpError(400, "BAD_REQUEST", str(exc)) from exc
        return Response.json(await self.backend.proc(action, node))

    async def checker(self, request: Request) -> Response:
        """Checker verdict."""
        return Response.json(await self.backend.checker(self._flag(request, "fresh")))

    async def events(self, request: Request) -> Response | StreamResponse:
        """Server-Sent Events: buffered events after Last-Event-ID, then live ones."""
        if self._streams >= self.max_streams:
            raise HttpError(503, "BUSY", "too many live-feed clients")
        last = parse_event_id(request.headers.get("last-event-id") or request.query.get("last"))
        # Subscribe and take the backlog in one step (no await between): nothing is missed or
        # repeated.
        hub = self.backend.hub
        queue = hub.subscribe()
        backlog = hub.since(last)
        self._streams += 1
        released = False

        def release() -> None:
            """Give the slot and the queue back (once)."""
            nonlocal released
            if not released:
                released = True
                hub.unsubscribe(queue)
                self._streams -= 1

        return StreamResponse(self._event_stream(queue, backlog), on_close=release)

    async def _event_stream(self, queue: asyncio.Queue[dict[str, Any]],
                            backlog: list[dict[str, Any]]) -> AsyncIterator[bytes]:
        """The body of one SSE connection."""
        hub = self.backend.hub
        try:
            yield b"retry: 2000\n\n"
            yield frame("hello", {"node": hub.current, "now_ms": self.backend.now_ms(),
                                  "buffered": len(backlog)})
            for item in backlog:
                yield frame("auction", item, "%d.%d" % (item["index"], item["seq"]))
            while True:
                try:
                    item = await asyncio.wait_for(queue.get(), self.keepalive_s)
                except asyncio.TimeoutError:
                    yield b": keepalive\n\n"
                    continue
                if item.get("lagged"):
                    yield frame("lagged", {"reason": "client too slow, reconnect"})
                    return
                yield frame("auction", item, "%d.%d" % (item["index"], item["seq"]))
        finally:
            hub.unsubscribe(queue)           # idempotent; the slot is given back by on_close only


def build_server(backend: Backend, host: str = "127.0.0.1", port: int = 8080, *,
                 static_root: Path = DEFAULT_ROOT, keepalive_s: float = KEEPALIVE_S,
                 allowed_hosts: frozenset[str] | None | str = "auto") -> HttpServer:
    """An `HttpServer` with every dashboard route registered.

    `allowed_hosts="auto"` accepts Host headers naming loopback when bound to a loopback
    address and any host otherwise.
    """
    if allowed_hosts == "auto":
        loopback = host in LOOPBACK_NAMES or host.startswith("127.")
        allowed_hosts = LOOPBACK_NAMES if loopback else None
    assert allowed_hosts is None or isinstance(allowed_hosts, frozenset)
    server = HttpServer(host, port, allowed_hosts=allowed_hosts)
    api = Api(backend, keepalive_s=keepalive_s)
    for path, handler in (("/api/health", api.health), ("/api/state", api.state),
                          ("/api/auctions", api.auctions), ("/api/log_tail", api.log_tail),
                          ("/api/metrics", api.metrics), ("/api/events", api.events),
                          ("/api/checker", api.checker)):
        server.route("GET", path, handler)
    server.route("POST", "/api/write", api.write)
    server.route("POST", "/api/fault", api.fault)
    server.route("POST", "/api/proc", api.proc)
    server.fallback(StaticFiles(static_root))
    return server
