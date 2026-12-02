# Implementation plan

Source of truth: the approved design plan (1 Dec 2026). Where this file adds detail the plan
does not give, it says so and points to `DECISIONS.md` / `DEVIATIONS.md`. Concrete values are in `SPECS.md`.

## 1. Principles that shape the layout
- **Raft knows nothing about auctions.** It replicates opaque entries and calls `apply(entry)` on commit.
- **The state machine knows nothing about networking.** It is a pure function `apply(state, entry) -> (state, result)`, with no clocks, no randomness, no I/O. Time comes only from the `ts` the leader stored in the entry.
- **Everything with time or I/O is injected**: clock, timers, random source, transport and storage are passed in. The same Raft code runs on a simulated network (tests) and on real TCP (nodes). This is what lets us test partitions, drops and crashes deterministically.
- **Standard library only for nodes**, Python 3.8-compatible until the svm check (D03).

## 2. Module layout
```
bidraft/
  messages.py        dataclasses + (de)serialisation for every message type (Plan Sec. 7)
  transport/         newline-delimited JSON over TCP (asyncio); Connection, Server, request/response by request id;
                     fault hook points live here (send/recv)
  raft/              node.py (state machine of roles, timers), log.py (in-memory log + helpers),
                     storage.py (term/vote/log persistence), rpc.py (RequestVote / AppendEntries logic).
                     Interfaces: Clock, Timers, Network, Storage, Applier. No auction imports.
  state_machine/     auction.py (apply), model.py (dataclasses: Auction, Bid, Account, Entry), proxy.py (proxy-bid rules),
                     settle.py. Pure, deterministic.
  gateway/           accepts user requests, answers NOT_LEADER, dedups by request id, waits for commit, replies RESULT
  feed/              SUBSCRIBE / EVENT fan-out from committed entries, with log index
  naming/            name server (REGISTER, HEARTBEAT, LOOKUP, expiry) and client helper
  edge/              edge node role (log copy, no vote, forwards bids) + autoscaler logic on the leader
  launcher/          per-machine supervisor: spawn / kill / restart node processes (D06)
  faults/            fault layer: drop/delay rules per destination, FAULT message handling, fault logging
  metrics/           latency histogram (p50/p95), throughput, failover timer; exposed through STATUS
  node.py            composition root: wires config -> transport -> raft -> state machine -> gateway/feed
  cli/               bidraft create | deposit | bid | watch | status | fault | loadgen
  dashboard/         laptop-side asyncio web server + static HTML/JS (user view and admin view)
  checker/           reads node logs, verifies invariants 1-6
tests/ unit/ scenarios/ regression/ hygiene/ multiprocess/ ui/
docs/  ...
```
Each sub-package gets its own `README.md` in the commit that creates it (enforced by a hygiene test).

## 3. On-disk formats (per node, under `data/<node-id>/`)
| File | Content | Write rule |
|---|---|---|
| `meta.json` | `{"term": n, "voted_for": id or null}` | write temp file, `fsync`, atomic rename, **before** replying to RequestVote/AppendEntries that changes it |
| `log.jsonl` | one JSON entry per line: `{"index","term","type","ts","req_id","data"}` | append + `fsync` before acknowledging; a conflicting suffix is removed by rewriting through a temp file |
| `events.jsonl` | structured node log: `ts, node, term, role, event, index, ...` | append, line-buffered; also the input of the checker and the dashboard |
| `config.json` | id, host, port, role, name-server address, tunables (heartbeat, election range, increment) | read at start; never hard-coded |

## 4. Design details the plan leaves open (decisions to confirm in review)
1. **Idempotency table lives in the state machine**, not only in leader memory. The plan says the leader "remembers" request ids; a new leader after failover must remember too, otherwise a resend after a crash double-counts. Storing `request_id -> result` in replicated state keeps invariant 4/5 across failover. Same behaviour from the user's side. **Duplicates are filtered inside `apply`**, not only at the gateway before the append: after a failover a resend can reach the new leader while the first copy is already in the log, giving two entries with the same request id. The second one applies as a no-op that returns the stored result.
2. **EXTEND is derived inside BID apply.** Plan 6 says each auction step (open, extended, closed, settled) is one log entry, and anti-sniping must not race with CLOSE. Appending a separate EXTEND after a BID would allow a CLOSE to slip between them. We compute the new deadline inside `apply(BID)` from the stored `ts`, and emit an `EXTENDED` event (same log index) for the feed and the admin view. The `EXTEND` entry type is reserved but unused. To be recorded as deviation V07 after you approve.
3. **A bid is rejected if its `ts` is at or after the auction deadline**, even if the leader's CLOSE has not been appended yet. This is deterministic (uses only the stored `ts`), so every node agrees.
4. **Entry timestamps**: leader sets `ts = max(own clock, last log ts)` (never backwards, Plan 5.3). A new leader also takes the max.
5. **Proxy-bid rules** (to be pinned down with tests first): ties go to the earlier bidder; a bidder raising their own maximum does not change the price; a new bid below `price + increment` is rejected with the current price; the displayed price is one increment above the second-highest maximum, capped at the leader's maximum.
6. **Settlement**: after CLOSE the leader appends SETTLE with a payment id (`<auction>-<attempt>`); `apply(SETTLE)` charges the winner and credits the seller or, if the balance is too low, advances to the next-highest bidder who pays their own highest standing price (D09) and records a new attempt. No candidate left: auction ends unsold.
7. **Read path**: STATUS and watching are served from committed state on any node. Bids and deposits always go through the leader. No read-your-writes promise across nodes for the feed (eventual, Plan 1).
8. **Leader step-down and check-quorum.** A leader steps down when it hears a higher term, **and also when it has not heard from a majority within one election timeout** (check-quorum). After that its gateway answers `NOT_LEADER`/refuses bids. This implements the plan's "the side without a majority stops accepting bids" (Sec. 2) and Figure 2 ("no majority: stay, refuse bids"). Without it an isolated leader would keep showing itself as leader and accept bids that can never commit, and the admin view would show two leaders in different terms during the partition demo. It is an implementation of the plan, not a deviation; recorded as D16.
9. **Outcome of an auction (invariant 3).** "Exactly one winner" is made precise as: every closed auction has exactly one *outcome*, identical on every node, either (winner, price) or *unsold* (no bids, or the fallback chain ran out); only the final winner is charged, once. After a fallback the winner may change from A to B before settlement completes, but there is never more than one settled outcome. Recorded as D15; the checker is written against this definition.

## 5. Message-to-module map
| Message (Plan Sec. 7) | Sender -> receiver | Handled in |
|---|---|---|
| REQUEST_VOTE, VOTE | voter -> voter | `raft/rpc.py` |
| APPEND_ENTRIES, APPEND_REPLY (carries load) | leader <-> voter/edge | `raft/rpc.py`; load filled in by `node.py` |
| REGISTER, HEARTBEAT, LOOKUP | node/user -> name server | `naming/` |
| CREATE_AUCTION, DEPOSIT, PLACE_BID, RESULT | user/edge -> gateway -> leader | `gateway/`, entry built in `node.py`, applied in `state_machine/` |
| SUBSCRIBE, EVENT | watcher <-> any node | `feed/` |
| START_EDGE, STOP_EDGE | leader -> launcher | `edge/autoscaler.py`, `launcher/` |
| STATUS | anyone -> node | `node.py`, `metrics/` |
| FAULT | test script/dashboard -> node | `faults/` |
| **Added (not in Sec. 7)** SPAWN, KILL, RESTART, LIST | dashboard/CLI -> launcher | `launcher/` (D06, deviation V04) |
| **Added** LOG_TAIL (read-only recent entries), METRICS snapshot | dashboard -> node | `node.py`, `metrics/` (deviation V08, to record) |
| **Reserved for P2** ADD_VOTER (Raft paper single-server change) | operator -> leader | `raft/` |
Every message gets a JSON example in `docs/PROTOCOL.md`; a hygiene test fails if a message in `messages.py` has none.

## 6. Demo script mapped to plan Section 8
| Demo step (Plan Sec. 8) | Needs | Slice |
|---|---|---|
| Three servers start, register, elect, become ready | naming, bootstrap, raft, STATUS | S3-S6 |
| Create auction, bid | state machine, gateway, CLI | S4-S5 |
| Automatic bidding to a maximum | proxy rules | S4 |
| Live feed on several nodes | feed | S6 |
| Two simultaneous bids | leader ordering by log index | S5 |
| Anti-sniping | `apply(BID)` deadline reset | S4, visible in dashboard S10 |
| Close and payment | CLOSE/SETTLE | S4 |
| Kill leader just before deadline | launcher, failover, new-leader close | S7, S8 |
| Restart a server | persistence, catch-up | S3, S8 |
| Partition with fault layer | faults | S7 |
| Stop name server, bidding continues | naming independence | S6 |
| Edge nodes 3 -> 6 | edge, autoscaler | S11 |
| 4 and 5 voters | config-driven voter set | S12 |
| Add voters while running (stretch) | ADD_VOTER | S13 |

## 7. Test strategy (written before or with each slice)
- **Unit** per module in `tests/unit/<module>/`. State machine is table-driven: one test per rule (valid/invalid bid, proxy rules, anti-sniping boundary at exactly 60 s, bid at/after deadline, close, settle, fallback, idempotent resend, money conservation).
- **Raft on a simulated network** (`tests/scenarios/`): fake clock + seeded random, controllable drops, delays, reordering, partitions, crashes and restarts. Properties checked after every run: election safety (one leader per term), log matching, leader completeness, state-machine safety, and invariants 1-6 through `checker`. A fixed list of seeds runs in CI; failing seeds are logged so they replay exactly.
- **Scenario per demo step** on the simulated network; a smaller `multiprocess` suite runs real nodes on localhost ports (start, bid, kill leader, check).
- **Regression**: each issue found gets `test_issue_NNN_*` first (red), then the fix.
- **Hygiene guards** (exist now): docstrings, package READMEs, record files, issue-to-test link, secret scan, no attribution trailer. To add: PROTOCOL examples for every message, nodes import only the standard library, every `bidraft/<module>` has tests.
- **UI**: Python Playwright against the dashboard backend with a fake cluster; screenshots saved as artifacts.
- **Coverage gate** starts at 0 (set in `pyproject.toml`) and is raised as modules land (target 85% for `raft/` and `state_machine/`).

## 8. Schedule: ordered slices, each ends demoable
No calendar dates yet (D01). Every slice ends with tests green on CI, docs and journal updated, and a push. Tags mark demo-ready points.

| Slice | Content | Tier | Demoable at the end | Tag |
|---|---|---|---|---|
| S0 | Scaffold, records, CI guardrails | - | Repo, CI green | (done) |
| S0b | **svm check before any code**: you paste the output of `python3 --version`, `pip install --user --dry-run pytest` and a reachability test of a high port from the laptop. The version shapes the transport code (no `asyncio.run` before 3.7; 3.10+ would lift the 3.8 limits). Until then we keep to 3.8 | - | Python target confirmed or kept at 3.8 | |
| S1 | `messages`, `transport`, fault hook points, structured logging | P0 | Two processes exchange messages | |
| S2 | Raft core on simulated network: election, heartbeats | P0 | Scenario: one leader per term under drops | `v0.1-election` |
| S3 | Replication, persistence, restart/catch-up; real-TCP nodes on localhost | P0 | 3 local processes elect a leader and replicate a no-op | |
| S4 | State machine: auctions, bids, proxy, anti-sniping, close, settle, idempotency | P0 | Full auction lifecycle in unit tests | |
| S5 | Gateway, NOT_LEADER, node wiring, CLI create/deposit/bid/status | P0 | Run an auction from the command line | `v0.5-demo-p0` |
| S6 | Name server + bootstrap, live feed, `watch` | P0 | 3 nodes start via DNS, watchers on any node | |
| S7 | Fault layer, launcher (kill/restart), failover (new leader closes overdue auctions) | P0 | Kill the leader before a deadline | |
| S8 | Checker, scenario suite for every demo step, random-fault seeds | P0 | Checker passes after all failure scenarios | |
| S9 | Deploy to the svm machines (after SSH setup), run S8 there | P0 | Cluster on svm-11/-11-2/-11-3 | |
| S10 | Dashboard backend + admin view, then user view | P0 | Live diagram, controls, countdown that jumps back | `v0.9-dashboard` |
| S11 | Edge nodes, autoscaler, load generator, metrics (p50/p95, bids/s, failover) | P1 | 3 -> 6 nodes under load | |
| S12 | 4- and 5-voter runs, measurements into `RESULTS.md` | P1 | Table and charts for the report | |
| S13 | Add voters while running (stretch); batching/pipelining; early reject | P2 | Cluster grows 3 -> 5 | |
| S14 | Demo pack: `DEMO_SCRIPT.md`, fallbacks, architecture explainer, full rehearsal twice | P0 | `v1.0-demo` | `v1.0-demo` |

**Cut line if time runs short**: first cut the user view of the dashboard down to bid/watch/countdown; then drop S13; then trim S12 to one extra voter configuration. The admin view, checker and fault demos are not cut.

## 9. Risks and how we handle them
- *Raft subtleties* (commit rule for old terms, vote persistence, log truncation): simulated-network property tests with many seeds, plus the Students' Guide checklist (reference only).
- *svm environment unknown* (Python version, ports reachable from the laptop, `pip --user`): checked in S0b, before the first line of node code; local multi-process mode is the fallback for every demo step.
- *CI is only a claim until observed.* The repo is private, so the GitHub Actions API is not readable from here: you open the Actions tab and tell me the result (or give me a way to read it), and no slice is called done until its run is green. Optional extra: protect `main` with a required status check (repo setting you control; I'll check first how it treats direct pushes by the owner so it does not block our own pushes).
- *Dashboard scope*: built last among P0, on top of STATUS/LOG_TAIL/METRICS so it can be cut independently.
- *Clock on the svm machines*: NTP assumed (Plan 5.3). If skew shows up, it is recorded in `ISSUES.md` with a regression test.

## 10. Open questions for you
1. Do you approve 4.1 (replicated idempotency table, dedupe in `apply`), 4.2 (EXTEND derived inside BID), the LOG_TAIL/METRICS messages (V07-V09), check-quorum (4.8, D16) and the outcome definition (4.9, D15)?
2. Branching: direct pushes to `main` (as now) versus a short-lived branch that is merged only after CI is green.
3. Tools: enable Python Playwright, fetching a frontend-design skill, and web research?
4. Names of teammates and who presents which component (for `OWNERSHIP.md`); demo date and slot length when known.
5. The svm check (S0b) output, and a look at the first CI run (private repo).
