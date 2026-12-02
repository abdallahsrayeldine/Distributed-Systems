"""ISSUE-420: the edges step passed if an *earlier* edge start was still in the autoscaler log.

Found by the independent review. The step looked for any successful `start` in STATUS `recent`,
which keeps the last ten actions, so a second run on the same cluster (or a start caused by other
load) passed without the step's own load having done anything.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from bidraft.demo import steps
from bidraft.demo.env import DemoEnv

pytestmark = pytest.mark.regression

OLD = {"ts": 1000, "action": "start", "edge": "e1", "ok": True}
NEW = {"ts": 2000, "action": "start", "edge": "e2", "ok": True}


def test_started_edges_lists_only_successful_starts() -> None:
    sts: list[dict[str, Any] | None] = [
        {"autoscale": {"recent": [OLD, {"ts": 5, "action": "stop", "edge": "e1", "ok": True},
                                  {"ts": 6, "action": "start", "edge": "e3", "ok": False}]}},
        None, {"autoscale": {}}]
    assert steps.started_edges(sts) == {(1000, "e1")}


def run_step(monkeypatch: pytest.MonkeyPatch, answers: list[list[dict[str, Any]]]) -> None:
    """Run the edges step against a status that shows `answers[i]` as the log on poll i."""
    polls = {"n": 0}

    async def fake_status(_env: DemoEnv, _node: str) -> dict[str, Any]:
        i = min(polls["n"], len(answers) - 1)
        polls["n"] += 1
        return {"autoscale": {"recent": answers[i]}}

    async def fake_create(*_a: Any, **_k: Any) -> str:
        return "a1"

    async def fake_leader(_env: DemoEnv, _among: Any = None) -> str:
        return "n1"

    async def quick(cond: Any, _timeout: float, what: str) -> Any:
        for _ in range(8):
            value = await cond()
            if value:
                return value
        raise AssertionError("timed out waiting for %s" % what)

    async def go() -> None:
        server = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        env = DemoEnv(cluster=SimpleNamespace(resolve=lambda _n: ("127.0.0.1", port)),  # type: ignore[arg-type]
                      voters=["n1"], kill=None, spawn=None, check=None,  # type: ignore[arg-type]
                      autoscale=True, say=lambda _l: None)
        try:
            await steps.step_edge_scaling(env)
        finally:
            server.close()

    monkeypatch.setattr(steps, "status", fake_status)
    monkeypatch.setattr(steps, "create", fake_create)
    monkeypatch.setattr(steps, "ready_leader", fake_leader)
    monkeypatch.setattr(steps, "wait_until", quick)
    asyncio.run(go())


def test_an_old_start_does_not_pass_the_step(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(AssertionError, match="timed out"):
        run_step(monkeypatch, [[OLD]])


def test_a_new_start_passes_the_step(monkeypatch: pytest.MonkeyPatch) -> None:
    run_step(monkeypatch, [[OLD], [OLD], [OLD, NEW]])
