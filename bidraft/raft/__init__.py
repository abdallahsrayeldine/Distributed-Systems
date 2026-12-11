"""Raft consensus core (docs/CONTRACTS.md section 4): event-driven, no clock, sockets or files.

Flow: the node composition root (or the simulator) builds a ``RaftNode`` with an injected
``Storage``, ``send`` and ``apply`` and then drives it with ``tick`` and ``receive``.
"""
from bidraft.raft.log import RaftLog
from bidraft.raft.node import CONFIG, RaftConfig, RaftNode, Role
from bidraft.raft.storage import FileStorage, MemoryStorage, Storage

__all__ = [
    "CONFIG", "FileStorage", "MemoryStorage", "RaftConfig", "RaftLog", "RaftNode", "Role",
    "Storage",
]
