"""Load generator and measurements (plan Section 9): bids per second, p50/p95 latency, event
fan-out to watchers with and without edge nodes, and failover time.

Role: a user-side program like the CLI (it only needs `cluster.json` and the JSON/TCP protocol).
Every run returns a plain dict that `python -m bidraft.loadgen` prints and can append to a results
file, which `docs/RESULTS.md` quotes.
"""
from bidraft.loadgen.failover import measure_failover
from bidraft.loadgen.runner import run_bids, sweep
from bidraft.loadgen.watch import run_watchers

__all__ = ["measure_failover", "run_bids", "run_watchers", "sweep"]
