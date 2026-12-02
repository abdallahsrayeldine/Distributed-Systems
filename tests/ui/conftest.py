"""Fixtures for the browser tests: a live cluster with the dashboard, and a Chromium page.

Role: the tests need Playwright and its Chromium build. When either is missing the whole folder
is skipped cleanly (`pytest.importorskip`, and a skip when the browser cannot be launched), so a
machine without a browser still passes the suite. The stack (3 real nodes, a launcher that can
kill and restart them in-process, the dashboard) is shared by the tests of one module.
"""
from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.scenarios.dashboard.stack import LiveStack

SHOTS = Path(__file__).resolve().parent / "screenshots"


@pytest.fixture(scope="module")
def browser() -> Iterator[Any]:
    """A headless Chromium, or a skip when Playwright / the browser is unavailable.

    Module scoped on purpose (ISSUE-502): while `sync_playwright()` is entered the main thread has
    a running event loop, which breaks every `asyncio.run` in the tests that run afterwards.
    """
    sync_api = pytest.importorskip("playwright.sync_api")
    with sync_api.sync_playwright() as p:
        try:
            br = p.chromium.launch()
        except Exception as exc:     # browser binaries not installed
            pytest.skip("Chromium cannot be launched: %s" % str(exc).splitlines()[0])
        yield br
        br.close()


@pytest.fixture(scope="module")
def stack(tmp_path_factory: pytest.TempPathFactory) -> Iterator[LiveStack]:
    """Cluster + dashboard; the anti-sniping window is shortened like in the node scenarios."""
    import bidraft.state_machine.state as state_module

    original = state_module.ANTI_SNIPE_WINDOW_MS
    state_module.ANTI_SNIPE_WINDOW_MS = 4000
    live = LiveStack(tmp_path_factory.mktemp("uistack"), poll_interval_s=0.3)
    live.start()
    try:
        yield live
    finally:
        live.stop()
        state_module.ANTI_SNIPE_WINDOW_MS = original


@pytest.fixture()
def make_page(browser: Any) -> Iterator[Callable[..., Any]]:
    """Factory of pages, each in its own browser context (own localStorage, own user)."""
    contexts: list[Any] = []

    def make(width: int = 1440, height: int = 900, scheme: str = "dark") -> Any:
        context = browser.new_context(viewport={"width": width, "height": height},
                                      color_scheme=scheme)
        contexts.append(context)
        pg = context.new_page()
        pg.errors = []                   # console errors and uncaught exceptions of the page
        pg.on("pageerror", lambda e: pg.errors.append(str(e)))
        pg.on("console", lambda m: pg.errors.append(m.text) if m.type == "error" else None)
        return pg

    yield make
    for context in contexts:
        context.close()


@pytest.fixture()
def page(make_page: Callable[..., Any]) -> Any:
    """One desktop page in dark mode."""
    return make_page()


def shot(pg: Any, name: str, full_page: bool = False) -> Path:
    """Save a screenshot under tests/ui/screenshots/ (gitignored) and return its path."""
    SHOTS.mkdir(exist_ok=True)
    path = SHOTS / ("%s.png" % name)
    pg.screenshot(path=str(path), full_page=full_page)
    return path
