"""ISSUE-419: a failed demo step left nodes down, a partition in place or the name server stopped.

Found by the independent review. Steps that inject a failure only undid it on their success path,
so with `--keep-going` (or just for the next rehearsal) the cluster stayed damaged. `run_steps` now
restores whatever the steps recorded: killed nodes are started, partitions healed, the name
server started, after a failed step and at the end of the run.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from bidraft.demo import steps
from bidraft.demo.env import DemoEnv

pytestmark = pytest.mark.regression


class FakeOps:
    """Records the FAULT requests of the restore step."""

    def __init__(self) -> None:
        self.faults: list[tuple[str, str]] = []

    async def read(self, kind: str, **kw: Any) -> dict[str, Any]:
        assert kind == "FAULT"
        self.faults.append((kw["node"], kw["action"]))
        return {"ok": True}


def make_env() -> tuple[DemoEnv, dict[str, list[str]], FakeOps]:
    calls: dict[str, list[str]] = {"kill": [], "spawn": [], "ns": []}
    ops = FakeOps()

    async def kill(node: str) -> None:
        calls["kill"].append(node)

    async def spawn(node: str) -> None:
        calls["spawn"].append(node)

    async def check() -> str:
        return ""

    async def stop_ns() -> None:
        calls["ns"].append("stop")

    async def start_ns() -> None:
        calls["ns"].append("start")

    env = DemoEnv(cluster=SimpleNamespace(), voters=["n1", "n2", "n3"],  # type: ignore[arg-type]
                  kill=kill, spawn=spawn, check=check, stop_ns=stop_ns, start_ns=start_ns,
                  say=lambda _line: None)
    env.client = lambda *_a, **_k: ops                                   # type: ignore[method-assign]
    return env, calls, ops


def test_a_failed_step_is_cleaned_up(monkeypatch: pytest.MonkeyPatch) -> None:
    env, calls, ops = make_env()

    async def breaks_things(e: DemoEnv) -> None:
        await steps.kill_node(e, "n2")
        e.ctx["killed"] = "n2"
        e.faulted.add("n1")
        e.ns_down = True
        raise AssertionError("boom")

    monkeypatch.setattr(steps, "STEPS", [("x", "breaks things", breaks_things)])
    results = asyncio.run(steps.run_steps(env, keep_going=True))
    assert [r.ok for r in results] == [False]
    assert calls["kill"] == ["n2"] and calls["spawn"] == ["n2"]
    assert ("n1", "heal") in ops.faults
    assert calls["ns"] == ["start"]
    assert not env.down and not env.faulted and not env.ns_down
    assert "killed" not in env.ctx, "the restart step must not start the node a second time"


def test_a_passing_kill_step_stays_down_until_restart_but_not_after_the_run(
        monkeypatch: pytest.MonkeyPatch) -> None:
    env, calls, _ops = make_env()

    async def kill_only(e: DemoEnv) -> None:
        await steps.kill_node(e, "n3")

    async def check_down(e: DemoEnv) -> None:
        assert e.down == {"n3"}, "the node must stay down between steps"

    monkeypatch.setattr(steps, "STEPS", [("a", "a", kill_only), ("b", "b", check_down)])
    results = asyncio.run(steps.run_steps(env))
    assert all(r.ok for r in results)
    assert calls["spawn"] == ["n3"], "restored at the end of the run"
