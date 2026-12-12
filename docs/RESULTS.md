# Measurements (svm machines, 2026-12-02)

All numbers come from `tools/measure.py` against the real cluster: three voters on svm-11,
svm-11-2 and svm-11-3, one Raft log per node on local disk (fsync before every acknowledgement),
Python 3.10.12, autoscaler off (`--no-autoscale`). The load generator runs on svm-11 itself, so
client and node share that machine's CPU. Raw rows: `results/raw/v1/{sweep,fanout,failover}.jsonl`.
Numbers are single runs on shared university VMs, so read them as orders of magnitude, not as
benchmarks.
These runs had no message authentication. Since S27 (D35) every message on a deployed cluster is
signed and checked (one extra JSON encoding and one HMAC-SHA256 per message on each side), so the
S29 re-measurement includes that cost.

## 1. Write throughput and latency (sweep of closed-loop bidders)

Each worker bids on its own long auction (one auction per worker), one request at a time (`PLACE_BID`, committed on
a majority before the reply). Two sweeps: before and after ISSUE-402 (pipelined replication).

| workers | before: bids/s | p50 ms | p95 ms | after: bids/s | p50 ms | p95 ms |
|---|---|---|---|---|---|---|
| 1 | 105 | 6.7 | 25.8 | 162 | 5.9 | 7.3 |
| 2 | 49 | 37.6 | 85.0 | 230 | 8.2 | 11.0 |
| 4 | 52 | 69.7 | 140.7 | 211 | 18.4 | 25.2 |
| 8 | 56 | 140.8 | 230.4 | 202 | 38.9 | 53.4 |
| 16 | 65 | 225.6 | 438.3 | 201 | 77.9 | 107.0 |
| 32 | 85 | 331.5 | 620.6 | 194 | 162.8 | 201.1 |
| 64 | 66 | 1036.6 | 1446.6 | 191 | 330.7 | 384.0 |

Reading: before the fix, more writers made things worse (the leader resent every unacknowledged
entry, ISSUE-402). After it, throughput peaks near 230 bids/s at two workers and holds about
190-200 bids/s up to 64 workers, with latency growing linearly (a queue in front of one leader).
The plateau is most likely the leader's serial work per entry (one fsync and one JSON round per
entry); group commit (batching several proposals per fsync) is the obvious next step and was
listed as P2, not done (implemented in S24, D35; to be re-measured in S29, the numbers here are
from before). A single bid takes about 6 ms end to end, with a majority of three
machines and a disk flush in the path.

## 2. Live-feed fan-out, with and without edge nodes

(Measured while the leader still pushed the log to edges. Since S26 (D35, V15) edges pull committed
entries from a voter; E3/S29 measures the pull design against these numbers.)

200 and 600 watchers (all auctions, from "now") spread round robin over the listed nodes, with
four bidders at full speed. Event latency is the time from sending a bid to a watcher receiving
its BID event, measured in one process (no clock skew).

| watchers | nodes serving watchers | event p50 ms | event p95 ms | bids/s |
|---|---|---|---|---|
| 200 | 3 voters | 36.9 | 58.7 | 99 |
| 200 | 3 voters + 3 edges | 39.4 | 64.7 | 103 |
| 600 | 3 voters | 81.2 | 109.2 | 47 |
| 600 | 3 voters + 3 edges | 81.7 | 130.3 | 48 |

Reading, honestly: **this setup does not show a benefit from edge nodes.** Every watcher lives
in the one load-generator process on svm-11, which parses all events (up to 400 000 per run) and
shares the machine with a voter, so the client is the bottleneck, not the nodes; bid throughput
falls from 200/s to 100/s and 47/s only because of that process. Showing the edge effect needs
watchers spread over several client processes or machines; that is the planned follow-up for
the report. What the run does show: delivery is complete (every watcher received every accepted bid, `complete_watchers` equals the watcher count), watchers
on voters and on edges behave the same, and the extra edges cost nothing measurable.

## 3. Failover (leader killed with SIGKILL while a client writes)

The killed node is the leader found by STATUS; the kill goes through that machine's launcher
(`kill --hard`, SIGKILL). A probe client writes a small deposit every 50 ms. "Outage" is the time
from just before the kill command is sent until the first write that started after the command
had returned was acknowledged (so it includes the election, the new leader becoming ready and the
client's retry; ISSUE-423 made the start of that write later than before, the rows below were
measured earlier, so they may be low by the launcher round trip, tens of ms). `failover_ms` is
the new leader's own metric: from the moment it noticed the leader was lost until it knew a new
one, so it does **not** include the time the followers needed to detect the failure (the election
timeout); the client outage does.

| run | killed | new leader | client outage ms | new leader failover_ms |
|---|---|---|---|---|
| 1 | n2 | n3 | 1162 | 11 |
| 2 | n3 | n2 | 1692 | 21 |
| 3 | n2 | n3 | 1160 | 10 |
| 4 | n3 | n2 | 1695 | 21 |
| 5 | n2 | n1 | 1662 | 23 |

Median outage 1.66 s, range 1.16-1.70 s: the election timeout (500-1000 ms) plus pre-vote and the
client's retry back-off; the new leader itself is ready within about 20 ms of winning. After all five kills (each node restarted afterwards) the invariant checker
passed on the data of the three machines (`tools/deploy.py check`: 29 711 committed entries,
159 auctions, identical digests, invariants 1-6 hold).

## 4. Three, four and five voters

Same machines and tools; voters n4 and n5 are extra processes on svm-11 and svm-11-2 (deviation
V12), so with 4 and 5 voters some machines carry two voters and the load generator. Every row was
measured on a freshly deployed cluster. Sweep: 8 s per level.

| voters | quorum | bids/s (1 / 4 / 16 workers) | p50 ms at 4 workers | failover outage median (runs) |
|---|---|---|---|---|
| 3 | 2 | 162 / 211 / 201 | 18.4 | 1662 ms (5) |
| 4 | 3 | 109 / 177 / 164 | 21.2 | 1146 ms (3) |
| 5 | 3 | 93 / 120 / 111 | 24.3 | 1141 ms (4; mean of the two middle runs) |

Reading: more voters cost throughput (every entry goes to more disks and the leader sends more
messages; two machines also host two voters), as expected for Raft. Failover time does not depend on
the voter count in our runs (about 1.1-1.7 s). Four voters tolerate one failure, like three, because
the quorum is three; five tolerate two. The demo step `quorum` checks this on the real cluster for 4
and 5 voters: losing the maximum tolerable number keeps bids flowing, one more stops every commit,
and bringing one back resumes (the refused bid may still commit afterwards, which is correct Raft
behaviour). The invariant checker passed after every failure step on 3, 4 and 5 voters.

## 5. What the measurements found (bugs, not only numbers)

| Issue | How the measurement exposed it |
|---|---|
| ISSUE-402 | throughput fell when going from one to two writers |
| ISSUE-403 | `ctl start-edge` dialled the wrong port while starting the fan-out edges |
| ISSUE-404 | zero events delivered to 200 watchers once the history exceeded the watcher queue |
| ISSUE-405 | after the load tests every STATUS stalled a node for over a second and caused elections |

## 6. Not measured yet

adding voters at runtime (P2, still open); fan-out with watchers on several machines;
autoscaler reaction time on the real cluster (the demo thresholds are in `deploy.py --demo`).
