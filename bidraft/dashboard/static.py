"""Serve the front-end files from `bidraft/dashboard/static/`, and nothing else.

Role: the dashboard page is plain HTML, CSS and JavaScript without a build step. This module
maps a request path to a file under the static root and refuses everything that could escape it.

Defence in depth for the path: it is percent-decoded once, then rejected if it contains a NUL,
a backslash, a drive or stream marker (`:`), an empty, `.` or `..` segment, or a hidden
(dot-prefixed) segment; after that the resolved file must still lie under the resolved root
(which also catches symlinks), and must be a regular file. `/` and `/admin` serve the single
page `index.html` (the page switches view by itself).
"""
from __future__ import annotations

from pathlib import Path
from urllib.parse import unquote

from bidraft.dashboard.httpd import HttpError, Request, Response

DEFAULT_ROOT = Path(__file__).resolve().parent / "static"
PAGE_PATHS = ("/", "/admin", "/index.html")

CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
    ".txt": "text/plain; charset=utf-8",
}


def safe_relative(raw_path: str) -> Path | None:
    """The path below the static root that `raw_path` names, or None if it is not acceptable."""
    if len(raw_path) > 1024:
        return None
    decoded = unquote(raw_path)
    if "\x00" in decoded or "\\" in decoded or ":" in decoded:
        return None
    segments = decoded.split("/")[1:]
    if not segments or segments[0] == "" and len(segments) > 1:
        return None                        # "//x": a network-path reference, not one of ours
    clean: list[str] = []
    for seg in segments:
        if seg in ("", ".", "..") or seg.startswith(".") or any(ord(c) < 32 for c in seg):
            return None
        clean.append(seg)
    return Path(*clean)


class StaticFiles:
    """GET/HEAD handler for the front-end files."""

    def __init__(self, root: Path = DEFAULT_ROOT) -> None:
        """`root` is the directory served (its resolved path is the only allowed prefix)."""
        self.root = root.resolve()

    def locate(self, raw_path: str) -> Path | None:
        """The file to serve for a request path, or None."""
        if raw_path in PAGE_PATHS:
            raw_path = "/index.html"
        rel = safe_relative(raw_path)
        if rel is None:
            return None
        try:
            candidate = (self.root / rel).resolve()
            if not candidate.is_relative_to(self.root) or not candidate.is_file():
                return None
        except (OSError, ValueError):
            return None
        return candidate

    async def __call__(self, request: Request) -> Response:
        """Answer one request (HttpServer fallback handler)."""
        path = self.locate(request.raw_path)
        if path is None:
            raise HttpError(404, "NOT_FOUND", "no such file")
        try:
            data = path.read_bytes()
        except OSError:
            raise HttpError(404, "NOT_FOUND", "no such file") from None
        ctype = CONTENT_TYPES.get(path.suffix.lower(), "application/octet-stream")
        # no-cache: always revalidate, so editing a file and reloading shows the change
        return Response(200, data, ctype, {"Cache-Control": "no-cache"})
