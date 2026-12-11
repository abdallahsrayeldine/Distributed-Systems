"""Node configuration file (docs/CONTRACTS.md section 8).

Role: one JSON file per node process says who the node is, where it listens, where its data
lives and how it finds its peers. Node identity comes from this file and never from the hostname
(all three svm machines report the same hostname, D20).

Example:
`{"id": "n1", "role": "voter", "host": "128.214.11.91", "port": 47001, "data_dir": "data/n1",
"name_server": {"host": "128.214.11.91", "port": 47002}, "expected_voters": 3}`
or, without a name server, `"peers": {"n1": {"host": ..., "port": ...}, "n2": {...}}` listing
every voter (and optionally edge nodes with `"role": "edge"`).
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from bidraft.node.autoscaler import AutoscaleConfig

VOTER = "voter"
EDGE = "edge"


@dataclass
class NodeConfig:
    """Everything a node process needs to start."""

    id: str
    role: str = VOTER
    host: str = "127.0.0.1"          # address other nodes and clients use to reach us
    port: int = 47001
    bind_host: str = "0.0.0.0"       # interface we listen on
    data_dir: str = "data/node"      # this node's own directory (log, meta, events)
    name_server: dict[str, Any] | None = None
    peers: dict[str, dict[str, Any]] = field(default_factory=dict)
    expected_voters: int = 3
    increment: int = 1
    raft: dict[str, int] = field(default_factory=dict)
    tick_ms: int = 10
    commit_timeout_s: float = 5.0
    heartbeat_s: float = 2.0         # name-server heartbeat period
    bootstrap_wait_s: float = 3.0    # a node that joined before waits this long for the name server
    seed: int | None = None
    autoscale: dict[str, Any] = field(default_factory=dict)
    zone: str = ""                   # failure domain label (D35, S25): one svm machine per zone
    cluster_key_file: str = ""       # HMAC key file (D35, S27); empty: messages are not signed

    def __post_init__(self) -> None:
        """Reject configurations that can never work."""
        if not self.id:
            raise ValueError("config needs a non-empty id")
        if self.role not in (VOTER, EDGE):
            raise ValueError("role must be 'voter' or 'edge'")
        if self.name_server is None and not self.peers:
            raise ValueError("config needs a name_server or a static peers list")
        if self.expected_voters < 1:
            raise ValueError("expected_voters must be >= 1")
        if self.tick_ms < 1:
            raise ValueError("tick_ms must be >= 1")
        if not isinstance(self.zone, str):
            raise ValueError("zone must be a string")
        if not isinstance(self.cluster_key_file, str):
            raise ValueError("cluster_key_file must be a string (a path)")
        AutoscaleConfig.from_dict(self.autoscale)   # fail early on a bad autoscale section

    @property
    def is_edge(self) -> bool:
        """True for an edge node (non-voting learner)."""
        return self.role == EDGE

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> NodeConfig:
        """Build from parsed JSON; unknown keys are an error so typos are not silently ignored."""
        known = set(cls.__dataclass_fields__)
        unknown = set(raw) - known
        if unknown:
            raise ValueError("unknown config keys: %s" % ", ".join(sorted(unknown)))
        return cls(**raw)

    @classmethod
    def load(cls, path: str | Path) -> NodeConfig:
        """Read a config file."""
        return cls.from_dict(json.loads(Path(path).read_text(encoding="utf-8")))
