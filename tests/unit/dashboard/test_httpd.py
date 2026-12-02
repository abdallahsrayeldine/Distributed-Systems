"""The HTTP layer: routing, limits, malformed input, origin checks, handler errors, SSE framing."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest

from bidraft.dashboard.httpd import HttpError, HttpServer, Request, Response, StreamResponse
from tests.unit.dashboard.httpclient import SseClient, http

pytestmark = pytest.mark.unit


def serving(setup: Callable[[HttpServer], None],
            body: Callable[[HttpServer], Awaitable[None]], **opts: Any) -> None:
    """Run `body` against a started server configured by `setup`."""
    async def go() -> None:
        server = HttpServer("127.0.0.1", 0, **opts)
        setup(server)
        await server.start()
        try:
            await asyncio.wait_for(body(server), 20)
        finally:
            await server.stop()

    asyncio.run(go())


async def echo(request: Request) -> Response:
    """Echo method, path and query as JSON."""
    return Response.json({"method": request.method, "path": request.path, "query": request.query})


async def post_json(request: Request) -> Response:
    """Return the posted JSON object."""
    return Response.json({"got": request.json()})


def basic(server: HttpServer) -> None:
    """Routes used by most tests."""
    server.route("GET", "/api/echo", echo)
    server.route("POST", "/api/post", post_json)


def test_routing_404_405_and_head() -> None:
    async def body(server: HttpServer) -> None:
        port = server.bound_port
        r = await http(port, "GET", "/api/echo?a=1&b=x%20y")
        assert r.status == 200 and r.json()["query"] == {"a": "1", "b": "x y"}
        assert r.headers["content-type"].startswith("application/json")
        assert r.headers["x-content-type-options"] == "nosniff"
        assert "default-src 'self'" in r.headers["content-security-policy"]
        assert (await http(port, "GET", "/api/nothing")).status == 404
        r = await http(port, "GET", "/api/post")
        assert r.status == 405 and r.headers["allow"] == "POST"
        assert (await http(port, "DELETE", "/api/echo")).status == 405
        head = await http(port, "HEAD", "/api/echo")
        assert head.status == 200 and head.body == b""
        assert int(head.headers["content-length"]) > 0

    serving(basic, body)


def test_fallback_handles_other_get_paths_but_never_api_paths() -> None:
    async def page(request: Request) -> Response:
        return Response(200, b"page " + request.path.encode(), "text/plain")

    def setup(server: HttpServer) -> None:
        basic(server)
        server.fallback(page)

    async def body(server: HttpServer) -> None:
        port = server.bound_port
        assert (await http(port, "GET", "/anything")).body == b"page /anything"
        assert (await http(port, "GET", "/api/unknown")).status == 404
        assert (await http(port, "POST", "/anything", body={})).status == 404

    serving(setup, body)


def test_post_json_round_trip_and_bad_bodies() -> None:
    async def body(server: HttpServer) -> None:
        port = server.bound_port
        ok = await http(port, "POST", "/api/post", body={"a": [1, 2]})
        assert ok.status == 200 and ok.json() == {"got": {"a": [1, 2]}}
        for bad in (b"{not json", b"", b"[1,2]", b"\"str\"", b"\xff\xfe", b"123"):
            r = await http(port, "POST", "/api/post", body=bad)
            assert r.status == 400, bad
            assert r.json()["ok"] is False and r.json()["code"] == "BAD_JSON"
        deep = b"[" * 30000 + b"]" * 30000      # json.loads raises RecursionError (ISSUE-301 style)
        assert (await http(port, "POST", "/api/post", body=deep)).status == 400
        wrong = await http(port, "POST", "/api/post", body={}, content_type="text/plain")
        assert wrong.status == 415
        none = await http(port, "POST", "/api/post", body={}, content_type=None)
        assert none.status == 415
        assert (await http(port, "GET", "/api/echo")).status == 200   # server still alive

    serving(basic, body)


def test_size_limits_and_framing_errors() -> None:
    async def body(server: HttpServer) -> None:
        port = server.bound_port
        big = await http(port, "POST", "/api/post", body=b"x" * 5000)
        assert big.status == 413
        huge_header = await http(port, "GET", "/api/echo", headers={"X-Big": "a" * 20000})
        assert huge_header.status == 431
        many = {"X-%d" % i: "v" for i in range(100)}
        assert (await http(port, "GET", "/api/echo", headers=many)).status == 431
        long_target = await http(port, "GET", "/api/echo?" + "q" * 5000)
        assert long_target.status == 414
        nolen = await http(port, raw=b"POST /api/post HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        assert nolen.status == 411
        chunked = await http(port, raw=(b"POST /api/post HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                                        b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n"))
        assert chunked.status == 501
        for bad_len in (b"-1", b"abc", b"1e3", b"99999999999"):
            r = await http(port, raw=b"POST /api/post HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                           b"Content-Type: application/json\r\nContent-Length: " + bad_len
                           + b"\r\n\r\n")
            assert r.status in (400, 413), bad_len
        dup = await http(port, raw=b"POST /api/post HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                         b"Content-Length: 2\r\nContent-Length: 3\r\n\r\n{}")
        assert dup.status == 400
        assert (await http(port, raw=b"GARBAGE\r\n\r\n")).status == 400
        assert (await http(port, raw=b"GET /x HTTP/2.0\r\nHost: a\r\n\r\n")).status == 400
        absolute = b"GET http://evil/x HTTP/1.1\r\nHost: a\r\n\r\n"
        assert (await http(port, raw=absolute)).status == 400
        assert (await http(port, raw=b"GET /x HTTP/1.1\r\nbad header\r\n\r\n")).status == 400
        assert (await http(port, raw=b"GET /api/echo HTTP/1.1\r\n\r\n")).status == 400  # no Host
        # a body shorter than announced, then the client closes
        short = await http(port, raw=b"POST /api/post HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                           b"Content-Type: application/json\r\nContent-Length: 50\r\n\r\n{}")
        assert short.status in (400, 408) or short.body == b""
        assert (await http(port, "GET", "/api/echo")).status == 200

    serving(basic, body, max_body=1000, read_timeout_s=0.5)


def test_host_and_origin_checks() -> None:
    async def body(server: HttpServer) -> None:
        port = server.bound_port
        for host in ("evil.example.com", "evil.example.com:80", "10.0.0.5:%d" % port):
            assert (await http(port, "GET", "/api/echo", host=host)).status == 403, host
        for host in ("localhost:%d" % port, "127.0.0.1", "[::1]:%d" % port):
            assert (await http(port, "GET", "/api/echo", host=host)).status == 200, host
        origin = "http://127.0.0.1:%d" % port
        good = await http(port, "POST", "/api/post", body={}, headers={"Origin": origin})
        assert good.status == 200
        for evil in ("http://evil.example.com", "null", "http://127.0.0.1:1"):
            r = await http(port, "POST", "/api/post", body={}, headers={"Origin": evil})
            assert r.status == 403 and r.json()["code"] == "BAD_ORIGIN", evil

    serving(basic, body)


def test_any_host_is_accepted_when_not_restricted() -> None:
    async def body(server: HttpServer) -> None:
        r = await http(server.bound_port, "GET", "/api/echo", host="dashboard.lan")
        assert r.status == 200

    serving(basic, body, allowed_hosts=None)


def test_a_handler_exception_is_a_500_and_the_server_keeps_serving() -> None:
    async def boom(request: Request) -> Response:
        raise RuntimeError("secret internal detail")

    async def teapot(request: Request) -> Response:
        raise HttpError(418, "TEAPOT", "short and stout")

    def setup(server: HttpServer) -> None:
        basic(server)
        server.route("GET", "/api/boom", boom)
        server.route("GET", "/api/teapot", teapot)

    async def body(server: HttpServer) -> None:
        port = server.bound_port
        r = await http(port, "GET", "/api/boom")
        assert r.status == 500 and "secret" not in r.body.decode()
        assert (await http(port, "GET", "/api/teapot")).json()["code"] == "TEAPOT"
        assert (await http(port, "GET", "/api/echo")).status == 200
        assert server.stats["handler_errors"] == 1

    serving(setup, body)


def test_a_slow_handler_times_out_with_504() -> None:
    async def slow(request: Request) -> Response:
        await asyncio.sleep(5)
        return Response()

    def setup(server: HttpServer) -> None:
        server.route("GET", "/api/slow", slow)

    async def body(server: HttpServer) -> None:
        assert (await http(server.bound_port, "GET", "/api/slow")).status == 504

    serving(setup, body, handler_timeout_s=0.2)


def test_a_client_that_sends_half_a_request_gets_408() -> None:
    async def body(server: HttpServer) -> None:
        r = await http(server.bound_port, raw=b"GET /api/echo HTTP/1.1\r\nHost: x")
        assert r.status == 408

    serving(basic, body, read_timeout_s=0.3)


def test_connection_cap_answers_503() -> None:
    async def body(server: HttpServer) -> None:
        port = server.bound_port
        idle = [await asyncio.open_connection("127.0.0.1", port) for _ in range(2)]
        await asyncio.sleep(0.1)
        r = await http(port, "GET", "/api/echo")
        assert r.status == 503
        for _r, w in idle:
            w.close()
        await asyncio.sleep(0.2)
        assert (await http(port, "GET", "/api/echo")).status == 200

    serving(basic, body, max_connections=2)


def test_non_finite_numbers_are_serialised_as_null() -> None:
    async def nan(request: Request) -> Response:
        return Response.json({"a": float("nan"), "b": [float("inf")], "c": 1.5})

    def setup(server: HttpServer) -> None:
        server.route("GET", "/api/nan", nan)

    async def body(server: HttpServer) -> None:
        r = await http(server.bound_port, "GET", "/api/nan")
        assert r.json() == {"a": None, "b": [None], "c": 1.5}

    serving(setup, body)


def test_stream_response_framing_and_cleanup_when_the_client_leaves() -> None:
    closed = asyncio.Event
    state: dict[str, Any] = {}

    async def chunks() -> AsyncIterator[bytes]:
        yield b"retry: 1000\n\n"
        yield b"event: hello\ndata: {\"n\":1}\n\n"
        await asyncio.sleep(30)
        yield b"never\n\n"

    async def stream(request: Request) -> StreamResponse:
        return StreamResponse(chunks(), on_close=lambda: state["closed"].set())

    def setup(server: HttpServer) -> None:
        server.route("GET", "/api/stream", stream)

    async def body(server: HttpServer) -> None:
        state["closed"] = closed()
        sse = await SseClient(server.bound_port, "/api/stream").open()
        assert sse.status == 200
        assert sse.headers["content-type"].startswith("text/event-stream")
        assert "content-length" not in sse.headers and sse.headers["cache-control"] == "no-store"
        first = await sse.frame()
        assert first["retry"] == 1000
        hello = await sse.frame()
        assert hello["event"] == "hello" and hello["data"] == {"n": 1}
        await sse.close()                       # the browser tab closes
        await asyncio.wait_for(state["closed"].wait(), 5)

    serving(setup, body)


def test_stop_closes_open_streams() -> None:
    async def forever() -> AsyncIterator[bytes]:
        yield b": hi\n\n"
        await asyncio.sleep(60)
        yield b"x"

    async def stream(request: Request) -> StreamResponse:
        return StreamResponse(forever())

    async def go() -> None:
        server = HttpServer("127.0.0.1", 0)
        server.route("GET", "/api/s", stream)
        await server.start()
        sse = await SseClient(server.bound_port, "/api/s").open()
        await sse.frame()
        await asyncio.wait_for(server.stop(), 5)       # must not hang on the open stream
        await sse.close()

    asyncio.run(go())
