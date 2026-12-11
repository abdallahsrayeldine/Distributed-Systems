"""The launcher control CLI talks to a real LauncherServer; `hard` kills at once."""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

from bidraft.launcher import procs
from bidraft.launcher.ctl import call, main
from bidraft.launcher.launcher import Launcher, LauncherServer
from bidraft.launcher.procs import ProcessSpec

pytestmark = pytest.mark.unit

STUBBORN = ("import signal, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
            "print('up', flush=True)\n[time.sleep(0.1) for _ in range(600)]\n")


def test_hard_kill_does_not_wait_for_the_grace_period(tmp_path: Path) -> None:
    script = tmp_path / "stubborn.py"
    script.write_text(STUBBORN)
    run = tmp_path / "run"
    spec = ProcessSpec("s1", [sys.executable, str(script)])
    procs.spawn(spec, run)
    assert procs.running_pid(run, "s1") is not None
    import time
    t0 = time.monotonic()
    assert procs.stop(run, "s1", grace_s=30.0, hard=True)
    assert time.monotonic() - t0 < 5 and procs.running_pid(run, "s1") is None


def test_ctl_lists_spawns_and_kills_through_a_real_server(tmp_path: Path,
                                                          capsys: pytest.CaptureFixture[str]
                                                          ) -> None:
    script = tmp_path / "idle.py"
    script.write_text("import time\n[time.sleep(0.1) for _ in range(600)]\n")
    launcher = Launcher(tmp_path / "run", {"x": ProcessSpec("x", [sys.executable, str(script)])})

    async def scenario() -> None:
        server = LauncherServer(launcher, "127.0.0.1", 0)
        await server.start()
        port = server.bound_port
        try:
            r = await call("127.0.0.1", port, {"type": "SPAWN", "node_id": "x"})
            assert r["ok"]
            listed = await call("127.0.0.1", port, {"type": "LIST"})
            assert listed["data"]["nodes"][0]["running"] is True
            k = await call("127.0.0.1", port, {"type": "KILL", "node_id": "x", "hard": True})
            assert k["ok"]
            again = await call("127.0.0.1", port, {"type": "KILL", "node_id": "x"})
            assert again["ok"] is False and again["code"] == "NOT_RUNNING"
        finally:
            launcher.kill("x", hard=True)
            await server.stop()

    asyncio.run(scenario())


def test_ctl_command_line_prints_json_and_sets_the_exit_code(tmp_path: Path,
                                                             capsys: pytest.CaptureFixture[str]
                                                             ) -> None:
    launcher = Launcher(tmp_path / "run", {})
    holder: dict[str, int] = {}

    async def serve_and_ask() -> int:
        server = LauncherServer(launcher, "127.0.0.1", 0)
        await server.start()
        holder["port"] = server.bound_port
        try:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(
                None, lambda: main(["--port", str(holder["port"]), "list"]))
        finally:
            await server.stop()

    assert asyncio.run(serve_and_ask()) == 0
    assert json.loads(capsys.readouterr().out)["ok"] is True


def test_a_launcher_with_a_key_obeys_only_signed_commands(tmp_path: Path) -> None:
    from bidraft.launcher.ctl import call
    from bidraft.transport.auth import Authenticator, write_key
    auth = Authenticator.from_file(write_key(tmp_path / "cluster.key"))
    launcher = Launcher(tmp_path / "run", {})

    async def go() -> None:
        server = LauncherServer(launcher, "127.0.0.1", 0, auth=auth)
        await server.start()
        try:
            port = server.bound_port
            refused = await call("127.0.0.1", port, {"type": "KILL", "node_id": "n1"}, 3.0)
            assert not refused["ok"] and refused["code"] == "UNAUTHENTICATED"
            assert (await call("127.0.0.1", port, {"type": "LIST"}, 3.0, auth=auth))["ok"]
        finally:
            await server.stop()

    asyncio.run(go())


def test_a_signed_command_to_a_launcher_without_the_key_gets_no_usable_reply(
        tmp_path: Path) -> None:
    """Pins why `deploy.py down` falls back to unsigned calls for old launchers."""
    from bidraft.launcher.ctl import call
    from bidraft.transport.auth import Authenticator, write_key
    auth = Authenticator.from_file(write_key(tmp_path / "cluster.key"))
    launcher = Launcher(tmp_path / "run", {})

    async def go() -> None:
        server = LauncherServer(launcher, "127.0.0.1", 0)          # started without a key
        await server.start()
        try:
            with pytest.raises(asyncio.TimeoutError):
                await call("127.0.0.1", server.bound_port, {"type": "LIST"}, 0.5, auth=auth)
            assert (await call("127.0.0.1", server.bound_port, {"type": "LIST"}, 3.0))["ok"]
        finally:
            await server.stop()

    asyncio.run(go())
