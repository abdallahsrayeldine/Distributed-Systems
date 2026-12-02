"""ISSUE-417: a closed live-feed connection gave its slot back twice, so the client cap leaked.

Found by the independent review. `release()` (the `on_close` hook) and the `finally` of the event
generator both decremented the stream counter, so after one client left the counter was -1 and one
more client than the cap was accepted; every further disconnect widened the gap.
"""
from __future__ import annotations

import asyncio

import pytest

from bidraft.dashboard import Dashboard
from tests.unit.dashboard.fakecluster import FakeCluster
from tests.unit.dashboard.httpclient import SseClient, http
from tests.unit.dashboard.test_api import run

pytestmark = pytest.mark.regression


def test_the_cap_still_holds_after_a_client_has_left() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            first = await SseClient(dash.port).open()
            await first.until("hello")
            await first.close()
            for _ in range(100):                  # the server notices the closed client
                if dash.backend.hub.subscribers == 0:
                    break
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.2)
            held = [await SseClient(dash.port).open() for _ in range(32)]
            r = await http(dash.port, "GET", "/api/events")
            assert r.status == 503, "the 33rd client was accepted: the counter went negative"
            for c in held:
                await c.close()

        run(fake, body, keepalive_s=5)
