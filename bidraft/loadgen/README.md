# bidraft/loadgen

Load generator and measurements for `docs/RESULTS.md` (a user-side program, like the CLI).

| File | Content |
|---|---|
| `runner.py` | `run_bids` (closed-loop bidders: committed bids/s, p50/p95/max latency, outcome codes; since S24 `early_rejected` (refused by the gateway before the log) and `logged_latency_ms` (replies with a log index only)) and `sweep` (growing concurrency) |
| `watch.py` | `run_watchers`: N watchers spread over chosen nodes (voters only, or with edge nodes), round robin or with `srv=True` by the SRV load balancer (D35: the watchers' zone first, less loaded nodes more often; `per_node` in the output); time from sending a bid to a watcher receiving its BID event. CLI `watch --srv [--zone Z] [--seed N]` |
| `failover.py` | `measure_failover`: kill the leader (caller supplies `kill`), report the outage a writing client sees and the new leader's own `failover_ms` |
| `experiments.py` | S29 experiments, regions simulated with injected delay and labelled so: `deadline_probe` (E1: one bid `margin` ms before a short auction's deadline by the leader's clock, Cristian offset from STATUS `now_ms`; late = `AUCTION_CLOSED`), `set_delays`/`heal` (E2/E3: FAULT `delay_to`, signed on a keyed cluster), `edge_reads` (E3: fast and fresh reads at an edge right after a write; a fresh read must never miss it), `deadline_failover` (E5: leader killed `lead_ms` before a deadline, bids during the outage; `valid` false if CLOSE came first) |
| `stats.py` | exact nearest-rank percentiles (ISSUE-308) |
| `__main__.py` | `python -m bidraft.loadgen --cluster cluster.json [--sim-rtt-ms MS] bids\|sweep\|watch\|failover\|deadline\|delay\|heal\|reads\|deadline-failover` |

```
python -m bidraft.loadgen --cluster cluster.json sweep --levels 1,2,4,8,16,32 --duration 10 --out results.jsonl
python -m bidraft.loadgen --cluster cluster.json watch --nodes n1,n2,n3 --watchers 200 --duration 15
python -m bidraft.loadgen --cluster cluster.json watch --nodes n1,n2,n3,e1,e2 --watchers 200
python -m bidraft.loadgen --cluster cluster.json failover --launcher svm-11
python -m bidraft.loadgen --cluster cluster.json --sim-rtt-ms 200 deadline --margins 50,100,200,400
python -m bidraft.loadgen --cluster cluster.json delay --nodes n1,n2,n3 --ms 50   # then heal
python -m bidraft.loadgen --cluster cluster.json reads --edge e1 --count 100
python -m bidraft.loadgen --cluster cluster.json deadline-failover --lead-ms 400
```
`tools/measure.py e1|e2|e3|e5` runs these on svm (E4 is the plain sweep).
Each worker bids on long (one hour) auctions, so the run never meets a deadline or the anti-sniping
window. Latency includes redirects and retries. Sender and watchers share one process, so the
fan-out latency needs no clock synchronisation between machines.
