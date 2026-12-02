"""Launcher behaviour: spawn, list, restart, edge start/stop, and the message server."""
import asyncio
import sys

import pytest

from bidraft.launcher import Launcher, LauncherServer, ProcessSpec, procs
from bidraft.transport.client import PeerClient

pytestmark = pytest.mark.unit

SLEEP = [sys.executable, "-c", "import time; time.sleep(120)"]


def test_spawn_list_restart_kill(tmp_path):
    launcher = Launcher(tmp_path / "run", {"n1": ProcessSpec("n1", list(SLEEP))})
    try:
        first = launcher.spawn("n1")
        assert first["code"] == "OK"
        assert launcher.spawn("n1")["code"] == "ALREADY_RUNNING"
        assert launcher.list() == [{"node_id": "n1", "running": True, "pid": first["data"]["pid"]}]
        second = launcher.restart("n1")
        assert second["ok"] and second["data"]["pid"] != first["data"]["pid"]
        assert not procs.is_alive(first["data"]["pid"])
        assert launcher.kill("n1")["ok"]
        assert launcher.list()[0]["running"] is False
        assert launcher.kill("n1")["code"] == "NOT_RUNNING"
    finally:
        launcher.kill("n1")


def test_unknown_node(tmp_path):
    assert Launcher(tmp_path / "run", {}).spawn("zzz")["code"] == "UNKNOWN_NODE"


def test_edge_nodes_are_created_from_the_template_and_forgotten(tmp_path):
    template = [sys.executable, "-c", "import time; time.sleep(120)  # {node_id} {port}"]
    launcher = Launcher(tmp_path / "run", {}, edge_argv=template)
    try:
        assert launcher.start_edge("e1", 47011)["ok"]
        assert [n["node_id"] for n in launcher.list()] == ["e1"]
        assert launcher.stop_edge("e1")["ok"]
        assert launcher.list() == []
    finally:
        launcher.kill("e1")
    assert Launcher(tmp_path / "run2", {}).start_edge("e1", 1)["code"] == "NO_EDGE_TEMPLATE"


def test_output_goes_to_a_log_file(tmp_path):
    spec = ProcessSpec("n1", [sys.executable, "-c", "print('hello from node')"])
    launcher = Launcher(tmp_path / "run", {"n1": spec})
    launcher.spawn("n1")
    for _ in range(100):
        out = (tmp_path / "run" / "n1.out").read_text()
        if "hello" in out:
            break
        import time
        time.sleep(0.05)
    assert "hello from node" in out


def test_message_server_round_trip(tmp_path):
    async def scenario():
        launcher = Launcher(tmp_path / "run", {"n1": ProcessSpec("n1", list(SLEEP))})
        server = LauncherServer(launcher, "127.0.0.1", 0)
        await server.start()
        client = PeerClient(lambda dst: ("127.0.0.1", server.bound_port), "dash")
        try:
            async def ask(type_, **fields):
                return await client.request(
                    "launcher", {"type": type_, "from": "dash", "req_id": "r-%s-%d" % (
                        type_, len(fields)), **fields}, 5.0)
            assert (await ask("SPAWN", node_id="n1"))["code"] == "OK"
            listing = await ask("LIST")
            assert listing["data"]["nodes"][0]["running"] is True
            assert (await ask("KILL", node_id="n1"))["ok"] is True
            assert (await ask("RESTART", node_id="n1"))["ok"] is True
            assert (await ask("KILL", node_id="n1"))["ok"] is True
            assert (await ask("SPAWN", node_id="nope"))["code"] == "UNKNOWN_NODE"
            assert (await ask("STATUS"))["code"] == "UNSUPPORTED"
        finally:
            launcher.kill("n1")
            await client.close()
            await server.stop()

    asyncio.run(scenario())
