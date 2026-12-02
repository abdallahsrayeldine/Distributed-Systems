"""Regression for ISSUE-403: `ctl start-edge <id> <port>` must still talk to the launcher's port.

The positional edge `port` and the global `--port` (the launcher's) shared one argparse
destination, so the edge's port replaced the launcher's: `--port 47003 start-edge e1 47011`
connected to 47011, where nothing listens, and timed out. Found while running the fan-out
measurement on the svm machines. Flow: `ctl.main` -> `build_message` -> `call`.
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from bidraft.launcher import procs
from bidraft.launcher.ctl import build_parser, main
from bidraft.launcher.launcher import Launcher, LauncherServer

pytestmark = pytest.mark.regression


def test_parser_keeps_launcher_port_and_edge_port_apart() -> None:
    args = build_parser().parse_args(["--port", "47003", "start-edge", "e1", "47011"])
    assert args.port == 47003 and args.edge_port == 47011 and args.node_id == "e1"


def test_start_edge_reaches_the_launcher_and_carries_the_edge_port(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    started: list[list[str]] = []
    monkeypatch.setattr(procs, "spawn", lambda spec, run_dir: started.append(spec.argv) or 99)
    launcher = Launcher(tmp_path / "run", {}, ["prog", "--id", "{node_id}", "--port", "{port}"])

    async def go() -> int:
        server = LauncherServer(launcher, "127.0.0.1", 0)
        await server.start()
        try:
            return await asyncio.get_running_loop().run_in_executor(
                None, lambda: main(["--port", str(server.bound_port), "start-edge", "e1",
                                    "47011"]))
        finally:
            await server.stop()

    assert asyncio.run(go()) == 0
    assert json.loads(capsys.readouterr().out)["ok"] is True
    assert started == [["prog", "--id", "e1", "--port", "47011"]]
