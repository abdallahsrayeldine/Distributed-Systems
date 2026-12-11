"""The launcher: spawn, kill and restart node processes on one machine; serves the messages.

Role: decision D06. One small stdlib process per machine, started by hand once. The dashboard
sends SPAWN / KILL / RESTART / LIST (deviation V04); the leader's autoscaler sends START_EDGE /
STOP_EDGE (plan Section 4, Table "Edge node"). Process handling is in `procs.py`.

Config file (JSON): `{"run_dir": "run", "nodes": {"n1": {"argv": [...], "cwd": ".", "env": {}}},
"edge_argv": ["python", "-m", "bidraft.node", "--id", "{node_id}", "--port", "{port}", ...]}`.
"""
import asyncio
import json
import re
from pathlib import Path
from typing import Any

from bidraft import messages
from bidraft.launcher import procs
from bidraft.launcher.procs import ProcessSpec
from bidraft.transport.auth import Authenticator
from bidraft.transport.server import MessageServer, Reply

NODE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,31}")


def valid_node_id(node_id: object) -> bool:
    """A plain name: it becomes part of file names in the run directory (ISSUE-415)."""
    return isinstance(node_id, str) and NODE_ID_RE.fullmatch(node_id) is not None


def _invalid(node_id: object) -> dict[str, Any]:
    return {"ok": False, "code": "INVALID", "data": {"error": "bad node id %r" % (node_id,)}}


class Launcher:
    """Owns the process specs of this machine and the pidfile directory."""

    def __init__(self, run_dir: Path, specs: dict[str, ProcessSpec],
                 edge_argv: list[str] | None = None,
                 edge_env: dict[str, str] | None = None) -> None:
        """`edge_argv` may contain `{node_id}` and `{port}` placeholders for START_EDGE."""
        self.run_dir = run_dir
        self.specs = dict(specs)
        self.edge_argv = edge_argv
        self.edge_env = dict(edge_env or {})

    @classmethod
    def from_config(cls, path: Path) -> "Launcher":
        """Build from the JSON config described in the module docstring."""
        cfg = json.loads(path.read_text(encoding="utf-8"))
        base = path.parent
        specs = {nid: ProcessSpec(nid, list(n["argv"]), n.get("cwd"), dict(n.get("env", {})))
                 for nid, n in cfg.get("nodes", {}).items()}
        return cls(base / cfg.get("run_dir", "run"), specs, cfg.get("edge_argv"),
                   cfg.get("edge_env"))

    def spawn(self, node_id: str) -> dict[str, Any]:
        """Start a configured node; no-op if it already runs."""
        if not valid_node_id(node_id):
            return _invalid(node_id)
        spec = self.specs.get(node_id)
        if spec is None:
            return {"ok": False, "code": "UNKNOWN_NODE", "data": {"node_id": node_id}}
        pid = procs.running_pid(self.run_dir, node_id)
        if pid is not None:
            return {"ok": True, "code": "ALREADY_RUNNING", "data": {"node_id": node_id, "pid": pid}}
        pid = procs.spawn(spec, self.run_dir)
        return {"ok": True, "code": "OK", "data": {"node_id": node_id, "pid": pid}}

    def kill(self, node_id: str, hard: bool = False) -> dict[str, Any]:
        """Stop a node process (found by pidfile); `hard` kills it like a crash (SIGKILL)."""
        if not valid_node_id(node_id):
            return _invalid(node_id)
        stopped = procs.stop(self.run_dir, node_id, hard=hard)
        return {"ok": stopped, "code": "OK" if stopped else "NOT_RUNNING",
                "data": {"node_id": node_id}}

    def restart(self, node_id: str) -> dict[str, Any]:
        """Kill (if running) and start again."""
        if not valid_node_id(node_id):
            return _invalid(node_id)
        self.kill(node_id)
        return self.spawn(node_id)

    def start_edge(self, node_id: str, port: int) -> dict[str, Any]:
        """Create (or reuse) an edge spec from the template and start it."""
        if not valid_node_id(node_id):
            return _invalid(node_id)
        if node_id not in self.specs:
            if not self.edge_argv:
                return {"ok": False, "code": "NO_EDGE_TEMPLATE", "data": {}}
            argv = [a.format(node_id=node_id, port=port) for a in self.edge_argv]
            self.specs[node_id] = ProcessSpec(node_id, argv, None, dict(self.edge_env))
        return self.spawn(node_id)

    def stop_edge(self, node_id: str) -> dict[str, Any]:
        """Stop an edge node and forget its dynamic spec."""
        if not valid_node_id(node_id):
            return _invalid(node_id)
        result = self.kill(node_id)
        self.specs.pop(node_id, None)
        return result

    def list(self) -> list[dict[str, Any]]:
        """State of every known node: running flag and pid."""
        out = []
        for node_id in sorted(self.specs):
            pid = procs.running_pid(self.run_dir, node_id)
            out.append({"node_id": node_id, "running": pid is not None, "pid": pid})
        return out


def _log(event: str, /, **fields: Any) -> None:
    """Print server problems (handler errors, malformed lines) to the launcher output file."""
    print(event, fields, flush=True)


class LauncherServer:
    """Serves launcher messages over the JSON transport."""

    def __init__(self, launcher: Launcher, host: str = "0.0.0.0", port: int = 47003,
                 node_id: str = "launcher", auth: Authenticator | None = None) -> None:
        """`port=0` picks a free port. With `auth` every launcher command needs the cluster key
        (D35, S27)."""
        self.launcher = launcher
        self.node_id = node_id
        self._seq = 0
        self._server = MessageServer(host, port, self._handle, logger=_log, auth=auth)

    @property
    def bound_port(self) -> int:
        """The port actually listened on."""
        return self._server.bound_port

    async def start(self) -> None:
        """Start listening."""
        await self._server.start()

    async def stop(self) -> None:
        """Stop listening."""
        await self._server.stop()

    async def _handle(self, msg: dict[str, Any], reply: Reply) -> None:
        self._seq += 1
        error = messages.validate(msg)
        kind = msg.get("type")
        if error:
            body: dict[str, Any] = {"ok": False, "code": "INVALID", "data": {"error": error}}
        elif kind == "SPAWN":
            body = self.launcher.spawn(msg["node_id"])
        elif kind == "KILL":
            body = self.launcher.kill(msg["node_id"], bool(msg.get("hard", False)))
        elif kind == "RESTART":
            body = self.launcher.restart(msg["node_id"])
        elif kind == "START_EDGE":
            body = self.launcher.start_edge(msg["node_id"], int(msg["port"]))
        elif kind == "STOP_EDGE":
            body = self.launcher.stop_edge(msg["node_id"])
        elif kind == "LIST":
            body = {"ok": True, "code": "OK", "data": {"nodes": self.launcher.list()}}
        else:
            body = {"ok": False, "code": "UNSUPPORTED", "data": {"type": kind}}
        await reply({"type": "RESULT", "from": self.node_id,
                     "req_id": "%s-%d" % (self.node_id, self._seq), **body})


async def run_forever(launcher: Launcher, host: str, port: int,
                      auth: Authenticator | None = None) -> None:
    """Serve until cancelled (used by `python -m bidraft.launcher`)."""
    server = LauncherServer(launcher, host, port, auth=auth)
    await server.start()
    print("launcher listening on port", server.bound_port, flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        await server.stop()
