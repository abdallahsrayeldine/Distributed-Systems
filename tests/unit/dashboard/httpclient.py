"""A minimal asyncio HTTP/1.1 client for the dashboard tests (no urllib, no threads).

Role: tests run the dashboard server in the same event loop as the test, so a blocking client
such as urllib would deadlock. `http()` sends one request (or raw bytes) and reads the whole
response (the server closes the connection); `SseClient` reads a Server-Sent Events stream
frame by frame.
"""
from __future__ import annotations

import asyncio
import json
from typing import Any


class Reply:
    """A parsed HTTP response."""

    def __init__(self, status: int, headers: dict[str, str], body: bytes) -> None:
        """Hold the pieces."""
        self.status = status
        self.headers = headers
        self.body = body

    def json(self) -> Any:
        """The body decoded as JSON."""
        return json.loads(self.body.decode("utf-8"))


async def http(port: int, method: str = "GET", path: str = "/", *, body: Any = None,
               headers: dict[str, str] | None = None, raw: bytes | None = None,
               host: str | None = None, content_type: str | None = "application/json",
               timeout: float = 15.0) -> Reply:
    """One request. `body` is JSON-encoded unless it is bytes; `raw` replaces everything."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        if raw is None:
            payload = b""
            if body is not None:
                payload = body if isinstance(body, bytes) else json.dumps(body).encode()
            hdrs = {"Host": host or "127.0.0.1:%d" % port}
            if method == "POST" or payload:
                hdrs["Content-Length"] = str(len(payload))
                if content_type:
                    hdrs["Content-Type"] = content_type
            hdrs.update(headers or {})
            head = "%s %s HTTP/1.1\r\n" % (method, path)
            head += "".join("%s: %s\r\n" % kv for kv in hdrs.items()) + "\r\n"
            raw = head.encode("latin-1") + payload
        writer.write(raw)
        await writer.drain()
        data = await asyncio.wait_for(reader.read(-1), timeout)
    finally:
        writer.close()
    return parse_response(data)


def parse_response(data: bytes) -> Reply:
    """Split a raw response into status, headers and body."""
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split(" ")[1])
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(":")
        headers[name.lower()] = value.strip()
    return Reply(status, headers, body)


class SseClient:
    """Reads Server-Sent Events frames from `/api/events`."""

    def __init__(self, port: int, path: str = "/api/events",
                 headers: dict[str, str] | None = None) -> None:
        """Nothing is opened until `open()`."""
        self.port = port
        self.path = path
        self.extra = headers or {}
        self.status = 0
        self.headers: dict[str, str] = {}
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None

    async def open(self) -> SseClient:
        """Connect, send the request and read the response head."""
        self._reader, self._writer = await asyncio.open_connection("127.0.0.1", self.port)
        hdrs = {"Host": "127.0.0.1:%d" % self.port, "Accept": "text/event-stream", **self.extra}
        head = "GET %s HTTP/1.1\r\n" % self.path
        head += "".join("%s: %s\r\n" % kv for kv in hdrs.items()) + "\r\n"
        self._writer.write(head.encode("latin-1"))
        await self._writer.drain()
        raw = await asyncio.wait_for(self._reader.readuntil(b"\r\n\r\n"), 10)
        reply = parse_response(raw)
        self.status, self.headers = reply.status, reply.headers
        return self

    async def frame(self, timeout: float = 10.0) -> dict[str, Any]:
        """The next frame as `{event, id, data (decoded JSON or None), comment}`."""
        assert self._reader is not None
        out: dict[str, Any] = {"event": "message", "id": None, "data": None, "comment": None}
        got = False
        while True:
            raw = await asyncio.wait_for(self._reader.readline(), timeout)
            line = raw.decode().rstrip(chr(10))
            if line == "":
                if got:
                    return out
                continue
            got = True
            if line.startswith(":"):
                out["comment"] = line[1:].strip()
            elif line.startswith("data:"):
                out["data"] = json.loads(line[5:].strip())
            elif line.startswith("event:"):
                out["event"] = line[6:].strip()
            elif line.startswith("id:"):
                out["id"] = line[3:].strip()
            elif line.startswith("retry:"):
                out["retry"] = int(line[6:].strip())

    async def until(self, event: str, timeout: float = 10.0) -> dict[str, Any]:
        """Skip frames until one with this event name arrives."""
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while True:
            f = await self.frame(max(0.05, end - loop.time()))
            if f["event"] == event:
                return f

    async def close(self) -> None:
        """Close the connection."""
        if self._writer is not None:
            self._writer.close()
