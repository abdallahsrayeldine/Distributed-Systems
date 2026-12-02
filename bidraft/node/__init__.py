"""Node process (docs/CONTRACTS.md section 8): config, gateway, leader duties, feed, wiring.

Flow: `python -m bidraft.node --config node.json` builds a `Node`, which owns the event loop and
connects transport, Raft, the state machine, the gateway, the feed, the fault layer and the
name-server client. Other packages import `Node` and `NodeConfig` from here.
"""
from bidraft.node.config import NodeConfig
from bidraft.node.node import Node

__all__ = ["Node", "NodeConfig"]
