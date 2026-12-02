"""Web dashboard: a user view (auctions, bidding, live feed) and an admin view (cluster).

A small asyncio backend plus a static page (no build step, no CDN). It runs on the operator's
laptop, not on a node, and talks to the cluster through the same client classes as the CLI.
Start it with `python -m bidraft.dashboard --cluster cluster.json --port 8080`.
"""
from bidraft.dashboard.app import Dashboard

__all__ = ["Dashboard"]
