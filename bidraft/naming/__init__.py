"""Name server (plan Section 4): SRV-style records, heartbeats, and bootstrap discovery.

Public names: `Registry` (pure logic), `NameServer` (asyncio server), `NameClient` (used by
nodes and users). The name server only stores addresses; Raft elects the leader.
"""
from bidraft.naming.client import NameClient
from bidraft.naming.registry import Registry
from bidraft.naming.server import NameServer

__all__ = ["NameClient", "NameServer", "Registry"]
