"""A tiny HTTP/1.1 server on asyncio streams (no aiohttp, no flask).

Role: serves the dashboard's static files, its JSON API and its Server-Sent Events stream.
It is deliberately small: one request per connection (`Connection: close`), no chunked request
bodies, no TLS, no HTTP/2. What it does do, it does defensively, because it is an operator
tool that can kill nodes:

* every read has a size cap and a timeout (request line + headers 16 KiB, body 64 KiB, 10 s);
* a malformed request gets a 4xx answer, never an exception; a handler that raises gets a 500
  and the server keeps running (the repository has had bugs from unhandled handler errors);
* the `Host` header must name this machine (defeats DNS rebinding) and a state-changing request
  must carry a JSON content type and, when it has an `Origin`, one that matches the `Host`
  (defeats cross-site form posts);
* the number of simultaneous connections is capped.

A handler is `async def handler(request) -> Response | StreamResponse` and may raise
`HttpError`. A `StreamResponse` is an open-ended body (used for Server-Sent Events): the server
writes each chunk the handler's async iterator yields and stops when the client disconnects.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

log = logging.getLogger("bidraft.dashboard")

MAX_HEAD_BYTES = 16 * 1024
MAX_REQUEST_LINE = 4096
MAX_HEADERS = 64
MAX_BODY_BYTES = 64 * 1024
READ_TIMEOUT_S = 10.0
HANDLER_TIMEOUT_S = 30.0
MAX_CONNECTIONS = 64

REASONS = {
    200: "OK", 204: "No Content", 400: "Bad Request", 403: "Forbidden", 404: "Not Found",
    405: "Method Not Allowed", 408: "Request Timeout", 411: "Length Required",
    413: "Payload Too Large", 414: "URI Too Long", 415: "Unsupported Media Type",
    431: "Request Header Fields Too Large", 500: "Internal Server Error",
    501: "Not Implemented", 503: "Service Unavailable", 504: "Gateway Timeout",
}

# Sent with every response. The page uses no inline script or style and no other origin, so the
# policy can be strict; it also stops a hostile item name from running script if a template bug
# ever let one through.
SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": ("default-src 'self'; img-src 'self' data:; "
                                "style-src 'self'; script-src 'self'; connect-src 'self'; "
                                "base-uri 'none'; form-action 'self'; frame-ancestors 'none'"),
}

LOOPBACK_NAMES = frozenset({"localhost", "127.0.0.1", "::1"})


class HttpError(Exception):
    """Raised by the server or a handler to answer with a JSON error body."""

    def __init__(self, status: int, code: str, message: str = "") -> None:
        """`code` is a short machine-readable word, `message` is for humans."""
        super().__init__("%d %s %s" % (status, code, message))
        self.status = status
        self.code = code
        self.message = message or REASONS.get(status, "")


@dataclass
class Request:
    """A parsed request. `path` is percent-decoded, `raw_path` is as sent (without query)."""

    method: str
    target: str
    path: str
    raw_path: str
    query: dict[str, str]
    headers: dict[str, str]
    body: bytes = b""
    peer: str = ""

    def json(self) -> dict[str, Any]:
        """The body as a JSON object; HttpError 415 / 400 otherwise (never another exception)."""
        ctype = self.headers.get("content-type", "").split(";")[0].strip().lower()
        if ctype != "application/json":
            raise HttpError(415, "UNSUPPORTED_MEDIA_TYPE", "Content-Type must be application/json")
        try:
            value = json.loads(self.body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError) as exc:
            # RecursionError is not a ValueError: a body of 30000 '[' would otherwise escape
            # (the same trap as ISSUE-301 on the transport).
            raise HttpError(400, "BAD_JSON",
                            "body is not valid JSON (%s)" % type(exc).__name__) from None
        if not isinstance(value, dict):
            raise HttpError(400, "BAD_JSON", "body must be a JSON object")
        return value


def to_json_bytes(obj: Any) -> bytes:
    """Serialise for the browser: compact, UTF-8, and never `NaN` or `Infinity` (invalid JSON)."""
    try:
        return json.dumps(obj, separators=(",", ":"), allow_nan=False, default=str).encode()
    except ValueError:
        return json.dumps(_finite(obj), separators=(",", ":"), default=str).encode()


def _finite(obj: Any) -> Any:
    """Copy of `obj` with non-finite floats replaced by None."""
    if isinstance(obj, float):
        return obj if obj == obj and obj not in (float("inf"), float("-inf")) else None
    if isinstance(obj, dict):
        return {str(k): _finite(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_finite(v) for v in obj]
    return obj


@dataclass
class Response:
    """A complete response."""

    status: int = 200
    body: bytes = b""
    content_type: str = "text/plain; charset=utf-8"
    headers: dict[str, str] = field(default_factory=dict)

    @classmethod
    def json(cls, obj: Any, status: int = 200) -> Response:
        """A JSON response (never cached)."""
        return cls(status, to_json_bytes(obj), "application/json; charset=utf-8",
                   {"Cache-Control": "no-store"})


@dataclass
class StreamResponse:
    """An open-ended response; `chunks` yields the body pieces (Server-Sent Events)."""

    chunks: AsyncIterator[bytes]
    content_type: str = "text/event-stream; charset=utf-8"
    status: int = 200
    headers: dict[str, str] = field(default_factory=lambda: {"Cache-Control": "no-store"})
    on_close: Callable[[], None] | None = None   # always called once, even if never started


Handler = Callable[[Request], Awaitable["Response | StreamResponse"]]


def error_response(err: HttpError) -> Response:
    """JSON body `{"ok": false, "code", "error"}` for an HttpError."""
    resp = Response.json({"ok": False, "code": err.code, "error": err.message}, err.status)
    return resp


def host_name(header: str) -> str:
    """The host part of a `Host` header value (port stripped, IPv6 brackets removed)."""
    value = header.strip().lower()
    if value.startswith("["):
        return value[1:].split("]", 1)[0]
    return value.rsplit(":", 1)[0] if value.count(":") == 1 else value


class HttpServer:
    """The server: exact-match routes, one optional fallback for other GET/HEAD paths."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0, *,
                 allowed_hosts: frozenset[str] | None = LOOPBACK_NAMES,
                 max_body: int = MAX_BODY_BYTES, max_connections: int = MAX_CONNECTIONS,
                 read_timeout_s: float = READ_TIMEOUT_S,
                 handler_timeout_s: float = HANDLER_TIMEOUT_S) -> None:
        """`allowed_hosts=None` accepts any Host header (use only when binding a public address)."""
        self._host = host
        self._port = port
        self.allowed_hosts = allowed_hosts
        self.max_body = max_body
        self.max_connections = max_connections
        self.read_timeout_s = read_timeout_s
        self.handler_timeout_s = handler_timeout_s
        self._routes: dict[tuple[str, str], Handler] = {}
        self._fallback: Handler | None = None
        self._server: asyncio.Server | None = None
        self._conns: dict[asyncio.Task[Any], asyncio.StreamWriter] = {}
        self.stats = {"requests": 0, "errors": 0, "rejected": 0, "handler_errors": 0}

    # ------------------------------------------------------------------ configuration

    def route(self, method: str, path: str, handler: Handler) -> None:
        """Register `handler` for an exact method and path."""
        self._routes[(method.upper(), path)] = handler

    def fallback(self, handler: Handler) -> None:
        """Handler for GET/HEAD requests that match no route (static files)."""
        self._fallback = handler

    @property
    def bound_port(self) -> int:
        """The TCP port actually in use."""
        if self._server is not None and self._server.sockets:
            return int(self._server.sockets[0].getsockname()[1])
        return self._port

    async def start(self) -> None:
        """Begin listening."""
        self._server = await asyncio.start_server(
            self._on_connect, self._host, self._port, limit=MAX_HEAD_BYTES)

    async def stop(self) -> None:
        """Stop listening and drop every connection (idempotent)."""
        server, self._server = self._server, None
        if server is None:
            return
        server.close()
        tasks = list(self._conns)
        for task, writer in list(self._conns.items()):
            writer.close()
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        with contextlib.suppress(asyncio.TimeoutError, OSError):
            await asyncio.wait_for(server.wait_closed(), 2.0)

    # ------------------------------------------------------------------ connection handling

    async def _on_connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """One connection = one request (the task asyncio creates for each client)."""
        task = asyncio.current_task()
        assert task is not None
        self._conns[task] = writer
        try:
            if len(self._conns) > self.max_connections:
                self.stats["rejected"] += 1
                busy = HttpError(503, "BUSY", "too many connections")
                await self._send(writer, error_response(busy))
                await self._linger(reader, writer)
                return
            await self._serve_one(reader, writer)
        except asyncio.CancelledError:
            pass  # only stop() cancels us
        except Exception:  # last resort: nothing a client sends may take the server down
            self.stats["errors"] += 1
            log.exception("connection handler failed")
        finally:
            self._conns.pop(task, None)
            writer.close()
            with contextlib.suppress(OSError, asyncio.CancelledError, RuntimeError):
                await writer.wait_closed()

    async def _serve_one(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Read one request, run its handler, write the answer."""
        peer = writer.get_extra_info("peername")
        try:
            request = await self._read_request(reader, writer, str(peer[0]) if peer else "")
        except HttpError as err:
            self.stats["rejected"] += 1
            await self._send(writer, error_response(err))
            await self._linger(reader, writer)
            return
        if request is None:
            return
        self.stats["requests"] += 1
        try:
            result = await asyncio.wait_for(self._dispatch(request), self.handler_timeout_s)
        except HttpError as err:
            result = error_response(err)
        except asyncio.TimeoutError:
            result = error_response(HttpError(504, "TIMEOUT", "the handler took too long"))
        except Exception:
            self.stats["handler_errors"] += 1
            log.exception("handler failed for %s %s", request.method, request.path)
            result = error_response(HttpError(500, "INTERNAL", "internal error"))
        if isinstance(result, StreamResponse):
            await self._stream(reader, writer, result)
        else:
            await self._send(writer, result, head_only=request.method == "HEAD")

    async def _read_request(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                            peer: str) -> Request | None:
        """Parse the request head and body; HttpError for anything malformed or too large."""
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), self.read_timeout_s)
        except asyncio.IncompleteReadError:
            return None          # the client went away before finishing the request
        except asyncio.LimitOverrunError:
            raise HttpError(431, "HEADERS_TOO_LARGE") from None
        except asyncio.TimeoutError:
            raise HttpError(408, "TIMEOUT", "request head not received in time") from None
        except ConnectionError:
            return None
        except ValueError:       # a line longer than the stream limit
            raise HttpError(431, "HEADERS_TOO_LARGE") from None
        lines = head[:-4].decode("latin-1").split("\r\n")
        request_line = lines[0]
        if len(request_line) > MAX_REQUEST_LINE:
            raise HttpError(414, "URI_TOO_LONG")
        parts = request_line.split(" ")
        if len(parts) != 3 or not parts[2].startswith("HTTP/1."):
            raise HttpError(400, "BAD_REQUEST", "malformed request line")
        method, target = parts[0].upper(), parts[1]
        if not target.startswith("/"):
            raise HttpError(400, "BAD_REQUEST", "only origin-form targets are accepted")
        headers = self._parse_headers(lines[1:])
        self._check_host_and_origin(method, headers)
        if "transfer-encoding" in headers:
            raise HttpError(501, "NOT_IMPLEMENTED", "chunked request bodies are not supported")
        body = await self._read_body(reader, writer, method, headers)
        try:
            split = urlsplit(target)
            query = {k: v[0] for k, v in parse_qs(split.query, keep_blank_values=True,
                                                  max_num_fields=32).items()}
        except ValueError:
            raise HttpError(400, "BAD_REQUEST", "malformed request target") from None
        return Request(method, target, unquote(split.path), split.path, query, headers, body,
                       peer)

    @staticmethod
    def _parse_headers(lines: list[str]) -> dict[str, str]:
        """Header name -> value (names lower-cased); duplicates of framing headers are errors."""
        if len(lines) > MAX_HEADERS:
            raise HttpError(431, "HEADERS_TOO_LARGE", "too many headers")
        headers: dict[str, str] = {}
        for line in lines:
            name, sep, value = line.partition(":")
            if not sep or not name or name != name.strip() or " " in name:
                raise HttpError(400, "BAD_REQUEST", "malformed header line")
            key = name.lower()
            if key in headers and key in ("content-length", "host", "transfer-encoding"):
                raise HttpError(400, "BAD_REQUEST", "duplicate %s header" % key)
            headers[key] = value.strip()
        return headers

    def _check_host_and_origin(self, method: str, headers: dict[str, str]) -> None:
        """Reject requests meant for another site (DNS rebinding, cross-site posts)."""
        host = headers.get("host")
        if host is None:
            raise HttpError(400, "BAD_REQUEST", "missing Host header")
        if self.allowed_hosts is not None and host_name(host) not in self.allowed_hosts:
            raise HttpError(403, "BAD_HOST", "unexpected Host header")
        origin = headers.get("origin")
        if method not in ("GET", "HEAD") and origin is not None:
            origin_host = origin.split("://", 1)[-1].lower()
            if origin_host != host.strip().lower():
                raise HttpError(403, "BAD_ORIGIN", "cross-origin request refused")

    async def _read_body(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                         method: str, headers: dict[str, str]) -> bytes:
        """Read the body announced by Content-Length (required for POST), within the cap."""
        raw = headers.get("content-length")
        if raw is None:
            if method == "POST":
                raise HttpError(411, "LENGTH_REQUIRED")
            return b""
        if not raw.isascii() or not raw.isdigit() or len(raw) > 9:
            raise HttpError(400, "BAD_REQUEST", "invalid Content-Length")
        length = int(raw)
        if length > self.max_body:
            raise HttpError(413, "BODY_TOO_LARGE", "limit is %d bytes" % self.max_body)
        if length == 0:
            return b""
        if headers.get("expect", "").lower() == "100-continue":
            writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
            await writer.drain()
        try:
            return await asyncio.wait_for(reader.readexactly(length), self.read_timeout_s)
        except asyncio.IncompleteReadError:
            raise HttpError(400, "BAD_REQUEST", "body shorter than Content-Length") from None
        except asyncio.TimeoutError:
            raise HttpError(408, "TIMEOUT", "request body not received in time") from None

    async def _dispatch(self, request: Request) -> Response | StreamResponse:
        """Find the handler for a request."""
        handler = self._routes.get((request.method, request.path))
        if handler is not None:
            return await handler(request)
        allowed = sorted({m for (m, p) in self._routes if p == request.path})
        if request.method in ("GET", "HEAD") and not request.path.startswith("/api/"):
            if self._fallback is not None:
                return await self._fallback(request)
        if request.method == "HEAD" and ("GET", request.path) in self._routes:
            return await self._routes[("GET", request.path)](request)
        if allowed:
            err = error_response(HttpError(405, "METHOD_NOT_ALLOWED"))
            err.headers["Allow"] = ", ".join(allowed)
            return err
        if request.method not in ("GET", "HEAD", "POST"):
            raise HttpError(405, "METHOD_NOT_ALLOWED")
        raise HttpError(404, "NOT_FOUND", "no such resource")

    # ------------------------------------------------------------------ writing

    @staticmethod
    def _head(status: int, content_type: str, headers: dict[str, str],
              length: int | None) -> bytes:
        """The status line and headers of a response."""
        out = ["HTTP/1.1 %d %s" % (status, REASONS.get(status, "OK")),
               "Content-Type: %s" % content_type, "Connection: close"]
        if length is not None:
            out.append("Content-Length: %d" % length)
        merged = {**SECURITY_HEADERS, **headers}
        out.extend("%s: %s" % (k, v) for k, v in merged.items())
        return ("\r\n".join(out) + "\r\n\r\n").encode("latin-1")

    async def _send(self, writer: asyncio.StreamWriter, response: Response,
                    head_only: bool = False) -> None:
        """Write a complete response; a vanished client is not an error."""
        head = self._head(response.status, response.content_type, response.headers,
                          len(response.body))
        try:
            writer.write(head if head_only else head + response.body)
            await writer.drain()
        except (ConnectionError, OSError, RuntimeError):
            pass

    @staticmethod
    async def _linger(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """After an early error answer: finish our side, then swallow what the client still sends.

        Closing a socket that holds unread data resets the connection, and the client may then
        lose the error response we just wrote (it would see "connection reset" instead of 413).
        """
        with contextlib.suppress(OSError, RuntimeError, NotImplementedError):
            if writer.can_write_eof():
                writer.write_eof()
        with contextlib.suppress(OSError, asyncio.TimeoutError, ValueError, ConnectionError):
            for _ in range(4):
                if not await asyncio.wait_for(reader.read(65536), 0.25):
                    break

    async def _stream(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                      stream: StreamResponse) -> None:
        """Write the head, then every chunk, until the stream ends or the client leaves."""
        gone = asyncio.ensure_future(reader.read(1))   # completes (b"") when the client closes
        iterator = stream.chunks.__aiter__()
        pending: asyncio.Future[bytes] | None = None
        try:
            writer.write(self._head(stream.status, stream.content_type, stream.headers, None))
            await writer.drain()
            while True:
                pending = asyncio.ensure_future(iterator.__anext__())
                await asyncio.wait({pending, gone}, return_when=asyncio.FIRST_COMPLETED)
                if not pending.done():
                    break                           # the client closed first
                try:
                    chunk = pending.result()
                except StopAsyncIteration:
                    break
                writer.write(chunk)
                await writer.drain()
        except (ConnectionError, OSError, RuntimeError):
            pass
        finally:
            if pending is not None and not pending.done():
                pending.cancel()
            gone.cancel()
            if stream.on_close is not None:
                with contextlib.suppress(Exception):
                    stream.on_close()
            aclose = getattr(iterator, "aclose", None)
            if aclose is not None:
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await aclose()
