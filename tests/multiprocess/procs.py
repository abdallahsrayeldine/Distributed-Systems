"""Helpers that run the name server and nodes as real OS processes on localhost.

Role: the multiprocess tests (and later the demo smoke test) start `python -m bidraft.naming` and
`python -m bidraft.node` as separate processes, kill them with SIGKILL (TerminateProcess on
Windows) and start them again on the same data directory, like the demo does on the svm machines.
Processes are tracked by their own `Popen` handles, never found by name (ISSUE-006).
"""
from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from tests.scenarios.node.harness import free_ports

RAFT = {"heartbeat_ms": 50, "election_timeout_min_ms": 300, "election_timeout_max_ms": 600}


class ProcCluster:
    """A name server plus `voters` voter processes (and optional edges) on localhost."""

    def __init__(self, tmp: Path, voters: int = 3, edges: int = 0,
                 extra: dict[str, Any] | None = None) -> None:
        """Pick ports; nothing runs until `start_all()`."""
        self.tmp = tmp
        self.ids = (["n%d" % (i + 1) for i in range(voters)]
                    + ["e%d" % (i + 1) for i in range(edges)])
        ports = free_ports(len(self.ids) + 1)
        self.ns_port = ports[0]
        self.ports = dict(zip(self.ids, ports[1:], strict=True))
        self.voters = voters
        self.extra = extra or {}      # extra config keys for every voter (e.g. autoscale)
        self.procs: dict[str, subprocess.Popen[bytes]] = {}
        self.ns: subprocess.Popen[bytes] | None = None
        self._logs: list[Any] = []

    @property
    def data_root(self) -> Path:
        """Folder with one data directory per node."""
        return self.tmp / "data"

    def _spawn(self, args: list[str], name: str) -> subprocess.Popen[bytes]:
        """Start a Python module process with its output going to a log file."""
        out = open(self.tmp / ("%s.out" % name), "ab")
        self._logs.append(out)
        return subprocess.Popen([sys.executable, "-I", "-m", *args], stdout=out, stderr=out,
                                cwd=str(Path(__file__).resolve().parents[2]))

    def start_name_server(self) -> None:
        """Start the name server process."""
        self.ns = self._spawn(["bidraft.naming", "--host", "127.0.0.1", "--port",
                               str(self.ns_port), "--heartbeat-interval", "1"], "ns")

    def config_path(self, node_id: str) -> Path:
        """Write (or rewrite) the config file of a node and return its path."""
        cfg = {
            "id": node_id, "role": "edge" if node_id.startswith("e") else "voter",
            "host": "127.0.0.1", "bind_host": "127.0.0.1", "port": self.ports[node_id],
            "data_dir": str(self.data_root / node_id),
            "name_server": {"host": "127.0.0.1", "port": self.ns_port},
            "expected_voters": self.voters, "raft": RAFT, "heartbeat_s": 0.5,
        }
        if not node_id.startswith("e"):
            cfg.update(self.extra)
        path = self.tmp / ("%s.json" % node_id)
        path.write_text(json.dumps(cfg), encoding="utf-8")
        return path

    def edge_template(self) -> Path:
        """A config file the launcher starts edge nodes from (id, port, data dir overridden)."""
        cfg = {"id": "e0", "role": "edge", "host": "127.0.0.1", "bind_host": "127.0.0.1",
               "port": 1, "data_dir": str(self.data_root / "e0"),
               "name_server": {"host": "127.0.0.1", "port": self.ns_port},
               "expected_voters": self.voters, "raft": RAFT, "heartbeat_s": 0.5}
        path = self.tmp / "edge-template.json"
        path.write_text(json.dumps(cfg), encoding="utf-8")
        return path

    def start_node(self, node_id: str) -> None:
        """Start (or restart) one node process."""
        self.procs[node_id] = self._spawn(
            ["bidraft.node", "--config", str(self.config_path(node_id))], node_id)

    def start_all(self) -> None:
        """Name server, then every node."""
        self.start_name_server()
        for i in self.ids:
            self.start_node(i)

    def kill(self, node_id: str) -> None:
        """Hard-kill one node process (no clean shutdown) and wait for it to be gone."""
        proc = self.procs.pop(node_id)
        proc.kill()
        proc.wait(10)

    def kill_name_server(self) -> None:
        """Hard-kill the name server."""
        assert self.ns is not None
        self.ns.kill()
        self.ns.wait(10)
        self.ns = None

    def stop_all(self) -> None:
        """Kill everything we started and close the output files."""
        for proc in [*self.procs.values(), *([self.ns] if self.ns else [])]:
            proc.kill()
        for proc in [*self.procs.values(), *([self.ns] if self.ns else [])]:
            proc.wait(10)
        self.procs.clear()
        self.ns = None
        for f in self._logs:
            f.close()

    def cluster(self, nodes: list[str] | None = None) -> Cluster:
        """Client-side description of the running nodes."""
        ids = nodes or [i for i in self.ids if not i.startswith("e")]
        return Cluster({i: {"host": "127.0.0.1", "port": self.ports[i]} for i in ids})

    def client(self, user: str, nodes: list[str] | None = None) -> UserClient:
        """A user client against the (voter) nodes."""
        return UserClient(user, self.cluster(nodes), request_timeout_s=3.0)

    async def status(self, node_id: str) -> dict[str, Any] | None:
        """STATUS of one node, or None when it does not answer."""
        c = self.client("probe", [node_id])
        try:
            return dict((await c.read("STATUS", node=node_id))["data"])
        except (ConnectionError, KeyError):
            return None
        finally:
            await c.close()

    async def wait_ready_leader(self, timeout_s: float = 30.0,
                                among: list[str] | None = None) -> str:
        """Wait until some node reports itself a ready leader; return its id."""
        end = time.monotonic() + timeout_s
        candidates = among or [i for i in self.ids if not i.startswith("e")]
        while time.monotonic() < end:
            for i in candidates:
                s = await self.status(i)
                if s and s["role"] == "LEADER" and s["ready"]:
                    return i
            await asyncio.sleep(0.2)
        raise AssertionError("no ready leader within %.0f s" % timeout_s)

    async def wait_converged(self, timeout_s: float = 30.0) -> None:
        """Wait until every running node has the same applied index and digest."""
        end = time.monotonic() + timeout_s
        while time.monotonic() < end:
            sts = [await self.status(i) for i in self.procs if not i.startswith("e")]
            if all(sts) and len({(s["applied"], s["digest"]) for s in sts if s}) == 1:
                return
            await asyncio.sleep(0.2)
        raise AssertionError("nodes did not converge")
