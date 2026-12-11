"""`Dashboard`: backend and HTTP server started and stopped together.

Role: the one object the command line and the tests create. `start()` opens the backend
(poller, live feed, clients) and then the HTTP server; `stop()` closes them in reverse order.
"""
from __future__ import annotations

from pathlib import Path

from bidraft.cli.cluster import Cluster
from bidraft.dashboard.api import KEEPALIVE_S, build_server
from bidraft.dashboard.backend import Backend
from bidraft.dashboard.httpd import HttpServer
from bidraft.dashboard.static import DEFAULT_ROOT


class Dashboard:
    """A running dashboard: `await Dashboard(cluster, port=8080).start()`."""

    def __init__(self, cluster: Cluster, host: str = "127.0.0.1", port: int = 8080, *,
                 data_dir: Path | None = None, confirmed_file: Path | None = None,
                 poll_interval_s: float = 1.0, keepalive_s: float = KEEPALIVE_S,
                 static_root: Path = DEFAULT_ROOT, show_secrets: bool = False) -> None:
        """`port=0` picks a free port (see `port` after `start()`). `show_secrets`: the admin
        log tail shows proxy maxima (hidden by default, D35)."""
        self.host = host
        self.backend = Backend(cluster, data_dir=data_dir, confirmed_file=confirmed_file,
                               poll_interval_s=poll_interval_s, show_secrets=show_secrets)
        self.server: HttpServer = build_server(self.backend, host, port,
                                               static_root=static_root, keepalive_s=keepalive_s)

    @property
    def port(self) -> int:
        """The TCP port the server listens on."""
        return self.server.bound_port

    @property
    def url(self) -> str:
        """Base URL of the dashboard."""
        host = "127.0.0.1" if self.host in ("0.0.0.0", "") else self.host
        return "http://%s:%d" % (host, self.port)

    async def start(self) -> None:
        """Start polling the cluster, then accept browsers."""
        await self.backend.start()
        await self.server.start()

    async def stop(self) -> None:
        """Stop accepting browsers, then stop the backend."""
        await self.server.stop()
        await self.backend.stop()
