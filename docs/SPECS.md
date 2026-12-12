# Specs in use

Every concrete value or rule the implementation relies on, with its source.
"Plan" = the approved design plan (1 Dec 2026). "Dec." = `DECISIONS.md`.
Values marked *tunable* live in config, never in code.

## Runtime
| Spec | Value | Source |
|---|---|---|
| Language | Python 3, asyncio, standard library only for nodes (no TaskGroup/asyncio.timeout) | Plan 5.5, Dec. D20 |
| Minimum Python | 3.10 (provisional; svm-11 has 3.10.12; CI runs 3.10 and 3.12) | Dec. D20 |
| Transport | JSON over TCP, newline-delimited; TCP keeps per-pair order | Plan 5.5 |
| Machines | svm-11 (128.214.11.91), svm-11-2 (128.214.9.25), svm-11-3 (128.214.9.26): separate Ubuntu 22.04 VMs, 4 CPUs, 8 GB RAM, ~20 GB free disk, Python 3.10.12, no root, high ports only. All three report hostname `svm-11` and one machine-id (cloned image), so node identity comes from the config file only. Reached from the laptop through the jump host `melkki` (SSH key, `ProxyJump`) | Plan 3, Dec. D21 |
| Cross-host ports | Tested 2026-12-02 on port 47001: every svm machine reaches every other (and itself) on its public IP. The laptop cannot connect directly (all three refused); laptop access needs SSH tunnels (`ssh -L`) through the `melkki` jump host | S0b result |
| Port plan | Voter client/Raft port 47001 on each svm machine; extra processes (name server, edge nodes, launcher, extra voters) use 47002-47099 | Dec. D24 |
| Internet / pip on svm | `pip install` works from svm-11 (pytest installed in a venv there); `git` 2.34.1 present | S0b result |
| Containers / port 53 / tc / iptables | Not available | Plan 3 |

## Message authentication (D35, S27)
| Spec | Value | Source |
|---|---|---|
| MAC | HMAC-SHA256 with one cluster key over the canonical JSON of the message (sorted keys, no `auth`) and `auth.ts`; carried as `auth = {"ts": ms, "mac": hex}` | D35, problem #23 |
| Key | 32 random bytes, hex, in `deploy/generated/cluster.key` on the laptop (git-ignored, created once by `tools/deploy.py files`, mode 600) and `~/bidraft/conf/cluster.key` on each machine (mode 600 before the copy); node configs carry only the path `cluster_key_file`, cluster.json carries `key_file` | D35 |
| Checked types | Raft (REQUEST_VOTE, VOTE, APPEND_ENTRIES, APPEND_REPLY), FETCH, READ_INDEX, FAULT, ADD_VOTER, REMOVE_VOTER (S28), name-server REGISTER/HEARTBEAT, launcher SPAWN/KILL/RESTART/START_EDGE/STOP_EDGE/LIST; user messages (writes, QUERY, SUBSCRIBE, STATUS, METRICS, LOG_TAIL, LOOKUP) stay open | D35 |
| Refusal | Raft messages without a valid MAC are dropped silently; other checked types get RESULT `UNAUTHENTICATED`; counted in `stats["unauthenticated"]` | D35 |
| Replay window | a MAC is valid for 30 s either side of the receiver's clock; a message captured and resent within 30 s is accepted (Raft and FAULT tolerate duplicates) | D35 |
| Replies | servers with a key sign every reply and feed event; clients with a key drop replies without a valid MAC | D35 |
| Not covered | no encryption (bids and maxima travel in plain text inside the cluster); a node that holds the key and lies is not stopped (Byzantine faults out of scope); users are not authenticated (out of plan scope) | D35, report |
| Without a key | nothing is signed or checked (local tests, the laptop demo, and `deploy.py --no-key`, used only for the S29 baseline that separates the HMAC cost; measured rows carry `keyed`) | D35; user, 2026-12-12 |

## Raft
| Spec | Value | Source |
|---|---|---|
| Voters | 3 (4 and 5 for scaling runs) at start-up; since S28 changeable at runtime, one voter at a time | Plan 1, 8; D35 |
| Membership change | `CONFIG` entry with the whole voter set, in force when appended (committed or not), undone when truncated; the leader accepts a change only after the NOOP of its term is committed (`TERM_NOT_READY`), never while an earlier change is uncommitted (`CHANGE_IN_PROGRESS`), only one voter added or removed (`INVALID`), never itself (`CANNOT_REMOVE_LEADER`); a removed voter stays a learner; learners answer vote requests | D35, S28, V16; Raft thesis 4.1; Ongaro 2015 |
| ADD_VOTER catch-up | the candidate's commit index (asked with STATUS) within 50 entries of the leader's (`CATCH_UP_SLACK`), else `NOT_CAUGHT_UP` | D35, S28 |
| Heartbeat | 100 ms, *tunable* | Plan 5.1 |
| Election timeout | random 500-1000 ms, *tunable* | Plan 5.1 |
| Clock bound | `max_clock_skew_ms` 1000, *tunable* (0 = off): voters refuse a candidate whose clock is more than that **ahead** (delay can only make a reading look behind, ISSUE-435); a leader steps down when fewer than a majority of voters (itself included) are within it in either direction, allowing for the estimate's error (half the round trip); offsets from `APPEND_REPLY` (`clock_ms`, Cristian) | D35, S21; D37 |
| Persistence | term, vote and log written to disk before replying | Plan 5.1, Raft paper Fig. 2 |
| Group commit | the leader proposes all writes that arrive in one event-loop turn as one batch: one fsync, one APPEND_ENTRIES round, the same `ts`; followers already fsync once per APPEND_ENTRIES | D35, S24 |
| Votes | one per term, only for an up-to-date candidate | Plan 5.1 |
| New leader | appends a no-op entry first; commits only current-term entries by counting replicas (Raft 5.4.2) | Plan 5.1 |
| Log compaction | none | Plan 5.1 |
| Election | Raft only; Bully removed | Plan 1, 7 |

## Naming
| Spec | Value | Source |
|---|---|---|
| Name server | one process, high port | Plan 4 |
| Record | SRV-style: role (voter/edge), target address, port, priority, weight, TTL, zone | Plan 4, Dec. D07 |
| Zones | node config `zone` = its svm machine (a label for placement: the VMs may share hardware); `deploy.py` refuses a layout where one zone holds a majority of voters and warns when losing one zone leaves less than a quorum (the 4-voter layout 2/1/1; 3 = 1/1/1 and 5 = 2/2/1 pass) | D35, S25 |
| Local load balancer | no balancer process: `LOOKUP` with the client's `zone` gives priority 0 to nodes there and 1 to the rest; weight = round(100 * 10 / (10 + load)), at least 1, load (watchers + writes in flight) from each `HEARTBEAT`; clients order by RFC 2782 (lowest priority, weighted random) for reads, watchers and the first write attempt (writes then follow `NOT_LEADER`). CLI `--zone`, loadgen `watch --srv [--zone]`; without an answering name server (1 s timeout) the `cluster.json` order is used | D35, S25 |
| TTL | at most 60 s | Plan 4 |
| Heartbeat | every few seconds (default 5 s, *tunable*); removed after 3 missed | Plan 4 |
| Bootstrap | wait until 3 voters are listed, then start Raft; a node whose log holds a `CONFIG` entry (S28) registers with the role that entry gives it and starts from its saved start-up set without waiting; a fresh edge still waits for `expected_voters` voter records, so a plain removal (3 -> 2 voters) leaves new edges waiting until a voter is added (replace = remove, then add) | Plan 4; D35, S28 |
| Leader lookup | not provided; followers answer `NOT_LEADER` + leader address | Plan 4 |

## Auction rules
| Spec | Value | Source |
|---|---|---|
| Valid bid | auction open and amount >= current price + increment | Plan 5.2 |
| Increment | 1 credit, *tunable* per auction | Dec. D11 |
| Proxy bid price | one increment above the second-highest maximum, never above the winner's maximum | Plan 5.2 |
| Anti-sniping | bid within the last 60 s resets remaining time to 60 s, unlimited | Plan 5.3 |
| Closing | leader appends CLOSE when its clock passes the deadline | Plan 5.3 |
| Failover extension | a new leader's NOOP sets `deadline = NOOP.ts + 60 s` for every open auction ending before that (overdue ones included), event `EXTENDED` with `reason: failover`; replaces "new leader first closes overdue auctions" | D35, S22, V14 |
| Log time | never goes backwards after failover | Plan 5.3 |
| Money | no reservation; SETTLE after CLOSE; payment id makes it idempotent | Plan 2, 5.2 |
| Fallback | winner cannot pay: next-highest bidder, paying their own highest standing price | Plan 5.2, Dec. D09 |
| Idempotency | unique request id, leader remembers the answer | Plan 5.2 |
| Client sessions | request id `<user>.<16 random hex>#<seq>`; per-session answers in the replicated state; `acked` drops answers the client has; `STALE_REQUEST` for an older copy; sessions idle 24 h of log time are forgotten; client result `UNKNOWN` when a write may have reached the log unanswered (resend with `--req-id`), `UNAVAILABLE` when no node took it | D35, ISSUE-427 |
| Demo auction length | 90-120 s (D11); the demo uses 75 s, see V13 | Dec. D11 |

## Live feed and scaling
| Spec | Value | Source |
|---|---|---|
| Events | only committed entries; every node emits EVENT with log index | Plan 5.2 |
| Edge replication | edges pull committed entries from a voter (same zone first) with long-polling `FETCH` (wait 500 ms, voter caps at 2 s); the leader sends them nothing; consistency check on `prev_index`/`prev_term`, `FETCH_CONFLICT` makes the edge drop its last entry | D35, S26, V15 |
| Autoscaler | leader starts an edge node after load stays high 20 s, stops one when low | Plan 5.5 |
| Autoscaler edge pool | only learners with an `eN` id; a voter removed by a membership change is a learner but never started or stopped by the autoscaler, and a promoted edge keeps its id taken (S28) | D35, S28 |
| Autoscaler defaults | high 50 (watchers + writes in flight on the busiest voter), low 5, sustain 20 s, cooldown 20 s, at most 3 edges, edge `eN` on port base+N, newest edge stopped first | D30 |
| Edge load for the autoscaler | from the `FETCH` the leader served (10 s), else the name-server record; unknown = busy (an edge is never stopped on a missing figure) | D35, S26 |
| Load report | carried in APPEND_REPLY | Plan 7 |
| STATUS `digest` | running SHA-256 chain over the applied entries (not a hash of the whole state, which cost 1.1 s at 29 000 bids); `QUERY digest` gives the full-state digest | ISSUE-405 |
| Node feed buffer | every applied event is kept in memory for `since` replay (never trimmed, fine for a demo run); replay is read lazily by each watcher's sender task, live events wait in a 10 000-message queue per watcher and a watcher that overflows it is dropped and resumes with `since` | ISSUE-404 |

## Safety invariants (checked by `checker`)
1. All nodes apply the same committed entries in the same order.
2. No bid is accepted after its auction's CLOSE entry.
3. Each closed auction has exactly one outcome, identical everywhere: (winner, price) or unsold (no bids, or the fallback chain ran out). Only the final winner is settled (D15).
4. The winner is charged exactly once.
5. A bid confirmed to a user is never lost while a majority survives.
6. A minority partition never commits anything.
7. Deadlines never move backwards, and after a new leader's NOOP no open auction ends within the anti-sniping window (D35, S22).

## Observability
Per-node JSON-lines log, fields `ts, node, term, role, event, index`; every injected fault is logged.

## Node process
- Config: JSON per node (`bidraft/node/config.py`); identity from `id`, never the hostname. Defaults: tick 10 ms, commit timeout 5 s, name-server heartbeat 2 s, `bootstrap_wait_s` 3 s, increment 1.
- Files in `data_dir`: `meta.json`, `log.jsonl` (Raft), `events.jsonl` (structured log with `commit` lines), `bootstrap.json` (voter set and peer addresses of the last successful join).
- Voter set = the first `expected_voters` ids registered as `voter` (sorted), identical on every node.
- Early reject (D35, S24): the leader, and an edge before forwarding, refuse a bid on a closed auction, from the seller, or (non-leader) below price + increment, without a log entry (no `index` in the reply; stat `early_rejects`).
- Leader duties run every 50 ms; a CLOSE/SETTLE proposal is not repeated for 2 s.
- QUERY `what`: `auctions`, `auction`, `balance`, `balances`, `digest` (all answered from the node's applied state, with `applied`).
- Read levels (D35, S23): default = fast, from the node's applied state, may be stale; `fresh: true` = ReadIndex (leader-confirmed read index, one heartbeat round; followers and edges ask with `READ_INDEX`), linearizable, `UNAVAILABLE` if no leader can confirm or the node cannot catch up within `commit_timeout_s`. CLI `--fresh`.

## Measurements (`bidraft/loadgen`)
| Spec | Value |
|---|---|
| Bid load | closed loop: each worker sends one bid and waits for the answer; amounts only rise; auctions last one hour so no deadline or anti-sniping interferes |
| Latency | client-side, from send to final RESULT, includes redirects and retries; nearest-rank p50/p95/max (ISSUE-308) |
| Throughput | committed bids per second (replies with a log index: accepted + rejected by the state machine) and accepted bids per second; since S24 bids refused by the gateway before the log are counted as `early_rejected`, and `logged_latency_ms` covers only replies with a log index |
| Fan-out | sender and watchers share one process, so event latency (send to BID event received) needs no clock sync |
| Failover | outage = kill to first acknowledged probe write started after the kill; also the new leader's own `failover_ms` from METRICS |
| Simulated regions (S29) | distant user: client `sim_rtt_ms` (half before each request, half after the reply); voters in other regions: FAULT `delay_to` between voters (one-way, so a voter round trip costs 2x); remote edge: `delay_to` on the edge towards the voters (its FETCH and READ_INDEX wait once); every result row carries `simulated` |
| E1 late bid | one bid `margin` ms before the deadline by the leader's clock (Cristian offset from STATUS `now_ms`, shortest of 5 round trips); late = `AUCTION_CLOSED` (entry time at or after the deadline, CONTRACTS 3.3); one bid per auction (an accepted bid would extend it) |
| E5 failover before a deadline | auction with no bids, leader killed `lead_ms` (400) before its deadline, bidders start after the kill (write deadline 20 s); a run where the auction was no longer open before the kill is `valid: false` |


## Dashboard (`bidraft/dashboard`)
| Spec | Value |
|---|---|
| Process | laptop-side program `python -m bidraft.dashboard --cluster cluster.json --port 8080`; asyncio and stdlib only; nodes serve no HTTP |
| Binding | `127.0.0.1` by default (a warning for anything else); `Host` must be a loopback name, `Origin` (if sent) must match; strict CSP, no inline script or style |
| Limits | body 64 KiB, headers 16 KiB, request line 4096 B, 64 headers, 64 connections, 32 live-feed clients, read timeout 10 s, handler timeout 30 s; log tail at most 200 entries |
| Input | JSON with `application/json` only; whitelist per request type (user `[A-Za-z0-9_.-]{1,32}`, integer bounds, delay at most `MAX_DELAY_MS`); malformed input gets 4xx, never a crash |
| Reads | `STATUS`/`METRICS` polled every second from each node (connect-probe first, so a dead node is not queued); auctions read from the best-ranked reachable node; leader = ready LEADER with the highest term |
| Writes | through `UserClient.write` with a 8 s deadline and a request id namespaced by user; the node's RESULT (`ok`, `code`, `data`, `index`) is returned unchanged, so rejection codes and the proxy-bid outcome show in the UI |
| Live feed | one `watch` supervised by `EventHub`: ring buffer of 2000 events, de-duplicated by `(index, seq)`, SSE id `index.seq`, resume with `Last-Event-ID`, bounded per-client queue (overflow sends `lagged` and a resync); the hub moves to another reachable node when the current one fails |
| Faults | `isolate` = a partition rule on that node alone (one-sided, enough because outbound and inbound are both blocked on it); `heal_all` heals every reachable node |
| Process control | launcher messages KILL, RESTART, SPAWN, LIST; a node maps to a launcher by the `launcher` field in `cluster.json` (written by `deploy.py`), else by its `machine` field, else the only launcher (ISSUE-432) |
| Quorum tile | voter set of the ready leader, else of the node with the newest `config_index` (S28, ISSUE-433) |
| Secrecy | public views hide maximum bids (the state machine already does); the admin log tail shows the maximum of a MAX_BID as `"hidden"` unless the dashboard runs with `--show-secrets` (then the node shows it only to a request signed with the cluster key, when the cluster has one); the note under the table says which (D35, S27, problem #5) |
| Time | countdowns use the server's clock offset; node deadlines are the leader's wall clock, so skew between the leader's machine and the laptop shifts a countdown (the node stays authoritative) |
| Checker | `/api/checker` runs `load_run` and `check` over `--data-dir` in a worker thread, cached for 2 s |
| Tests | unit (fake cluster), scenario (real 3-node cluster plus in-process launcher), browser (Playwright, marker `ui`, screenshots) |

## Demo and voter counts
| Spec | Value | Source |
|---|---|---|
| Demo auction length | 75 s (anti-sniping window 60 s, V07; deviation V13 from the 90-120 s of D11) | DEMO_SCRIPT |
| Demo runner | `python tools/demo.py [--steps a,b] [--voters 3\|4\|5] [--autoscale]`; exit code 0 when all steps pass | D33 |
| Voter counts | 3 (default), 4 or 5 via `tools/deploy.py --voters N`; extra voters n4, n5 on svm-11 and svm-11-2 at ports 47021, 47022 | V12 |
