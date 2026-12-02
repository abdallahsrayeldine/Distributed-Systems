"""Command line and client library for users (bidders, watchers, operators).

`UserClient` is shared with the load generator and the dashboard backend; `Cluster` describes
node addresses and SSH tunnels; `main` is the `bidraft` command.
"""
from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster

__all__ = ["Cluster", "UserClient"]
