"""Static file serving: content types, the single-page routes and path-traversal refusal."""
from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest

from bidraft.dashboard.httpd import HttpServer
from bidraft.dashboard.static import DEFAULT_ROOT, StaticFiles, safe_relative
from tests.unit.dashboard.httpclient import http

pytestmark = pytest.mark.unit

TRAVERSAL = [
    "/../secret.txt", "/%2e%2e/secret.txt", "/%2E%2E/secret.txt", "/..%2fsecret.txt",
    "/..%5csecret.txt", "/sub/../../secret.txt", "/sub/%2e%2e/%2e%2e/secret.txt",
    "/..\\secret.txt", "//secret.txt", "/sub//x.txt", "/C:/Windows/win.ini",
    "/c%3a/Windows/win.ini", "/index.html::$DATA", "/index.html%00.png", "/%00",
    "/.hidden", "/sub/.git/config", "/./index.html", "/sub/", "/sub", "/missing.js",
    "/" + "a" * 2000,
]


@pytest.fixture()
def site(tmp_path: Path) -> Path:
    """A static root with a secret file next to it (the thing traversal would reach)."""
    root = tmp_path / "static"
    (root / "sub").mkdir(parents=True)
    (root / "index.html").write_text("<h1>home</h1>", encoding="utf-8")
    (root / "app.css").write_text("body{}", encoding="utf-8")
    (root / "sub" / "x.js").write_text("export {}", encoding="utf-8")
    (root / ".hidden").write_text("no", encoding="utf-8")
    (tmp_path / "secret.txt").write_text("TOP SECRET", encoding="utf-8")
    return root


def serving(root: Path, body: Callable[[HttpServer], Awaitable[None]]) -> None:
    """Serve `root` with the static handler as the fallback and run `body`."""
    async def go() -> None:
        server = HttpServer("127.0.0.1", 0)
        server.fallback(StaticFiles(root))
        await server.start()
        try:
            await asyncio.wait_for(body(server), 20)
        finally:
            await server.stop()

    asyncio.run(go())


def test_pages_and_content_types(site: Path) -> None:
    async def body(server: HttpServer) -> None:
        port = server.bound_port
        for path in ("/", "/admin", "/index.html"):
            r = await http(port, "GET", path)
            assert r.status == 200 and r.body == b"<h1>home</h1>", path
            assert r.headers["content-type"] == "text/html; charset=utf-8"
        css = await http(port, "GET", "/app.css")
        assert css.headers["content-type"] == "text/css; charset=utf-8"
        js = await http(port, "GET", "/sub/x.js")
        assert js.headers["content-type"] == "text/javascript; charset=utf-8"
        assert js.headers["cache-control"] == "no-cache"
        head = await http(port, "HEAD", "/app.css")
        assert head.status == 200 and head.body == b""

    serving(site, body)


@pytest.mark.parametrize("path", TRAVERSAL)
def test_traversal_and_odd_paths_are_refused(site: Path, path: str) -> None:
    async def body(server: HttpServer) -> None:
        r = await http(server.bound_port, raw=("GET %s HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n" % path
                                              ).encode("latin-1"))
        assert r.status in (400, 404, 414), (path, r.status)
        assert b"TOP SECRET" not in r.body

    serving(site, body)


def test_safe_relative_accepts_plain_paths_only() -> None:
    assert safe_relative("/js/app.js") == Path("js/app.js")
    for bad in ("/", "", "/a/../b", "/a/%2e%2e/b", "/a\\b", "/a:b", "/.x", "/a\x01b"):
        assert safe_relative(bad) is None, bad


def test_a_symlink_pointing_outside_the_root_is_refused(site: Path, tmp_path: Path) -> None:
    link = site / "link.txt"
    try:
        os.symlink(tmp_path / "secret.txt", link)
    except (OSError, NotImplementedError):
        pytest.skip("cannot create symlinks here")

    async def body(server: HttpServer) -> None:
        r = await http(server.bound_port, "GET", "/link.txt")
        assert r.status == 404 and b"TOP SECRET" not in r.body

    serving(site, body)


def test_the_real_front_end_files_exist_and_every_script_and_style_it_links_is_served() -> None:
    """index.html references only files that exist under static/ (no CDN, no inline code)."""
    import re

    index = (DEFAULT_ROOT / "index.html").read_text(encoding="utf-8")
    refs = re.findall(r'(?:src|href)="(/[^"]+)"', index)
    assert refs, "index.html links no assets"
    handler = StaticFiles(DEFAULT_ROOT)
    for ref in refs:
        assert ref.startswith("/") and not ref.startswith("//"), ref
        assert handler.locate(ref) is not None, "missing asset " + ref
    assert "http://" not in index and "https://" not in index, "the page must work offline"
    assert "<script>" not in index and " style=" not in index   # the CSP forbids both
