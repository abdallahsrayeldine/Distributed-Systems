"""LauncherOps sends KILL (hard) and SPAWN to the launcher of the node's machine."""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.demo.ops import LauncherOps
from bidraft.launcher import procs
from bidraft.launcher.launcher import Launcher, LauncherServer
from bidraft.launcher.procs import ProcessSpec


def test_kill_spawn_and_name_server_hooks_reach_the_right_launcher(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, Any]] = []

    def fake_spawn(spec: ProcessSpec, run_dir: Path) -> int:
        calls.append(("spawn", spec.node_id))
        return 5

    def fake_stop(run_dir: Path, node_id: str, hard: bool = False) -> bool:
        calls.append(("stop", (node_id, hard)))
        return True

    monkeypatch.setattr(procs, "spawn", fake_spawn)
    monkeypatch.setattr(procs, "stop", fake_stop)
    specs = {"n1": ProcessSpec("n1", ["x"], None, {}), "ns": ProcessSpec("ns", ["y"], None, {})}

    async def scenario() -> None:
        server = LauncherServer(Launcher(tmp_path / "run", specs), "127.0.0.1", 0)
        await server.start()
        try:
            addr = "127.0.0.1:%d" % server.bound_port
            cluster = Cluster({"n1": {"host": "h", "port": 1, "machine": "m1"}}, None,
                              {"m1": {"local": addr}})
            ops = LauncherOps(cluster)
            try:
                await ops.kill("n1")
                await ops.spawn("n1")
                await ops.stop_ns()
                await ops.start_ns()
                with pytest.raises(AssertionError):
                    await ops.spawn("nope")
            finally:
                await ops.close()
        finally:
            await server.stop()

    asyncio.run(asyncio.wait_for(scenario(), 30))
    assert calls == [("stop", ("n1", True)), ("spawn", "n1"), ("stop", ("ns", True)),
                     ("spawn", "ns")]
