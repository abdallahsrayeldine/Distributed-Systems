"""Cluster description file used by the CLI and the dashboard (addresses, tunnels).

Role: our laptop cannot reach the svm machines directly (S0b), so users reach nodes through SSH
port forwards. `cluster.json` lists every node with its real address and, optionally, the local
address of its tunnel; `resolve()` prefers the tunnel. A `NOT_LEADER` reply names the leader by id,
and this file turns that id into something the laptop can connect to.

Format: `{"nodes": {"n1": {"host": "128.214.11.91", "port": 47001, "local": "127.0.0.1:47101"}},
"name_server": {"host": "...", "port": 47002, "local": "127.0.0.1:47102"},
"launchers": {"svm-11": {"host": "...", "port": 47003, "local": "127.0.0.1:47103"}},
"key_file": "deploy/generated/cluster.key"}`. `key_file` (optional, D35/S27) is the operator's
cluster key: tools that load this file sign their messages, so FAULT and launcher commands work
on an authenticated cluster; relative paths are relative to the cluster.json file.
"""
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from bidraft.transport.auth import Authenticator


def _addr(entry: dict[str, Any]) -> tuple[str, int]:
    """(host, port) of a cluster entry, preferring its `local` tunnel address."""
    local = entry.get("local")
    if local:
        host, _, port = str(local).rpartition(":")
        return host, int(port)
    return str(entry["host"]), int(entry["port"])


@dataclass
class Cluster:
    """Addresses of nodes, name server and launchers."""

    nodes: dict[str, dict[str, Any]] = field(default_factory=dict)
    name_server: dict[str, Any] | None = None
    launchers: dict[str, dict[str, Any]] = field(default_factory=dict)
    key_file: str | None = None

    @classmethod
    def load(cls, path: Path) -> "Cluster":
        """Read a cluster.json file."""
        raw = json.loads(path.read_text(encoding="utf-8"))
        key = raw.get("key_file")
        if key:
            key = str((path.parent / key) if not Path(key).is_absolute() else Path(key))
        return cls(dict(raw.get("nodes", {})), raw.get("name_server"),
                   dict(raw.get("launchers", {})), key)

    def authenticator(self) -> Authenticator | None:
        """Signer for this cluster's key (None without `key_file`)."""
        return Authenticator.from_file(self.key_file)

    @classmethod
    def single(cls, host: str, port: int, node_id: str = "node") -> "Cluster":
        """A one-node cluster for `--node host:port` (no leader redirection map)."""
        return cls({node_id: {"host": host, "port": port}})

    def node_ids(self) -> list[str]:
        """Node ids in file order."""
        return list(self.nodes)

    def resolve(self, node_id: str) -> tuple[str, int] | None:
        """Address to connect to for `node_id`, or None if unknown."""
        entry = self.nodes.get(node_id)
        return _addr(entry) if entry else None

    def resolve_leader(self, leader: dict[str, Any] | None) -> tuple[str, int] | None:
        """Turn the `leader` object of a NOT_LEADER reply into a connectable address."""
        if not leader:
            return None
        known = self.resolve(str(leader.get("id")))
        if known:
            return known
        if "host" in leader and "port" in leader:
            return str(leader["host"]), int(leader["port"])
        return None

    def name_server_addr(self) -> tuple[str, int] | None:
        """Address of the name server, if configured."""
        return _addr(self.name_server) if self.name_server else None

    def launcher_addr(self, name: str) -> tuple[str, int] | None:
        """Address of a named launcher."""
        entry = self.launchers.get(name)
        return _addr(entry) if entry else None
