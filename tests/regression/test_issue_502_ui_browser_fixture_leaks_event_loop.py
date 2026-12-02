"""ISSUE-502: a session-scoped Playwright fixture broke every later asyncio.run in the suite.

Playwright's sync API keeps an event loop marked as running on the main thread for as long as
`sync_playwright()` is entered. The `browser` fixture of tests/ui was session-scoped, so all tests
that ran after tests/ui (tests/unit, ...) failed with "asyncio.run() cannot be called from a
running event loop". The fixture must end with the module that uses it.
"""
from __future__ import annotations

import ast
from pathlib import Path

CONFTEST = Path(__file__).resolve().parents[1] / "ui" / "conftest.py"


def fixture_scope(name: str) -> str:
    """The `scope=` of the `@pytest.fixture` decorator of function `name` ('function' if none)."""
    tree = ast.parse(CONFTEST.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == name:
            for deco in node.decorator_list:
                if isinstance(deco, ast.Call):
                    for kw in deco.keywords:
                        if kw.arg == "scope" and isinstance(kw.value, ast.Constant):
                            return str(kw.value.value)
            return "function"
    raise AssertionError("fixture %s not found" % name)


def test_the_playwright_fixture_does_not_outlive_the_ui_module() -> None:
    assert fixture_scope("browser") in {"module", "function"}


def test_asyncio_run_works_in_the_main_thread() -> None:
    import asyncio

    async def one() -> int:
        return 1

    assert asyncio.run(one()) == 1
