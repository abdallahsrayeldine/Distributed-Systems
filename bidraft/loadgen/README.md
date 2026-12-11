# bidraft/loadgen

Load generator and measurements for `docs/RESULTS.md` (a user-side program, like the CLI).

| File | Content |
|---|---|
| `runner.py` | `run_bids` (closed-loop bidders: committed bids/s, p50/p95/max latency, outcome codes; since S24 `early_rejected` (refused by the gateway before the log) and `logged_latency_ms` (replies with a log index only)) and `sweep` (growing concurrency) |
| `watch.py` | `run_watchers`: N watchers spread over chosen nodes (voters only, or with edge nodes), round robin or with `srv=True` by the SRV load balancer (D35: the watchers' zone first, less loaded nodes more often; `per_node` in the output); time from sending a bid to a watcher receiving its BID event. CLI `watch --srv [--zone Z] [--seed N]` |
| `failover.py` | `measure_failover`: kill the leader (caller supplies `kill`), report the outage a writing client sees and the new leader's own `failover_ms` |
| `stats.py` | exact nearest-rank percentiles (ISSUE-308) |
| `__main__.py` | `python -m bidraft.loadgen --cluster cluster.json bids\|sweep\|watch\|failover` |

```
python -m bidraft.loadgen --cluster cluster.json sweep --levels 1,2,4,8,16,32 --duration 10 --out results.jsonl
python -m bidraft.loadgen --cluster cluster.json watch --nodes n1,n2,n3 --watchers 200 --duration 15
python -m bidraft.loadgen --cluster cluster.json watch --nodes n1,n2,n3,e1,e2 --watchers 200
python -m bidraft.loadgen --cluster cluster.json failover --launcher svm-11
```
Each worker bids on long (one hour) auctions, so the run never meets a deadline or the anti-sniping
window. Latency includes redirects and retries. Sender and watchers share one process, so the
fan-out latency needs no clock synchronisation between machines.
