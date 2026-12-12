# Improvement plan v2: resolving the distributed-systems problems

**Status: APPROVED by the user 2026-12-11 with the decisions in section 6 (D34-D36).** Progress is
tracked per slice in section 4.
Written 2026-12-11 after the review of the theoretical design (conversation of the same day). The
problem numbers (#5-#23) are the ones used in that review; each row repeats the problem in one line so
this file stands alone. **Guiding rule from the user: this is a simple distributed-systems project;
keep every fix and every design answer simple.**

## 1. Scope (user answers, 2026-12-11)

- Resolve the 14 distributed-systems problems and the distributed side of 4 partly-distributed ones.
  Auction-rule and security-only problems (#1-#4, #22) are out of scope.
- **Build, in simplified form, everything that changes one Raft group** (the prototype). The parts
  that need several groups or regions are **design only**, written into the report and recorded in
  `docs/DECISIONS.md` (until now the global design lived only in the git-ignored `dist/`).
- The system design becomes **multi-region**. Experiments simulate regions with injected delay and
  say so.
- Presentation is done; the **report and the code repository** are graded. Hand-in date: no pressure, so every slice is in.
- svm machines may be used for deployment and measurement; **ask before every run**.
- `v1.0-demo` stays where it is; the end result gets a new tag.

## 2. Constraints every slice keeps

1. **Determinism.** A state-machine change depends only on the log (entry contents and `entry.ts`),
   never on what a node noticed locally. Example: the failover extension (#8) is computed in
   `apply(NOOP)` from `entry.ts`.
2. **Checker.** Any change to bid, deadline or idempotency semantics updates the invariant checker in
   the same slice; the changed invariant is named in the slice's commit and in SPECS.
3. **Non-standard Raft changes** are proved first in the deterministic simulation
   (`bidraft/simulation/`) before they run on real nodes.
4. **Numbers change.** Group commit and others change throughput and latency: `docs/RESULTS.md` and the
   report tables are re-measured on svm (asking first) at the end, not mixed with old numbers.
5. **Process as before:** a branch per slice, CI green before merge, every bug an `ISSUES.md` entry
   with a red-first regression test, DECISIONS / DEVIATIONS / SPECS / JOURNAL in the same commit,
   standard library only, Python 3.10.
6. **Simulated regions.** The fault layer delays only node-to-node traffic (`on_send` by node id), so
   a "remote user" needs a client-side delay option (`--sim-rtt-ms` in the CLI and load generator).
   Voters in different "regions" use the existing `delay_to`.

## 3. Problem by problem

Size: S = up to a day, M = a few days, L = a week or more. "Rec." = recommended option.

### Built (local, one Raft group)

| # | Problem | Rec. fix (simplified) | Alternative | Size |
|---|---|---|---|---|
| 10 | A timeout cannot tell "lost" from "committed"; exactly-once holds only within one client process; request ids can collide (real bug: `user-(ms % 10^7)-seq`, table keyed by id alone, never trimmed) | **Client sessions** (Raft thesis 6.3): id = (random client id, sequence number); the state keeps per client the answers it has not acknowledged yet; the client sends `acked_upto`; idle sessions expire after 24 h of log time (deterministic, from `entry.ts`). *As built, simpler:* an unknown session is simply a new one (no registration step and no `SESSION_EXPIRED`); a resend more than 24 h after its session's last use would be applied again, which clients cannot do because they stop resending after 15 s. An older copy of an acknowledged request is refused `STALE_REQUEST`. The client answers `UNKNOWN` (not `UNAVAILABLE`) when a write was sent but no answer came, and can resend it with the same id. The collision bug gets its own ISSUE and red test first | Random 128-bit ids plus time-based expiry: simpler, but a resend after expiry is applied twice | M |
| 7 | Log time = the fastest clock any past leader had; one fast clock closes auctions early for good | **Bounded clock skew, enforced at elections and while leading.** Votes and pre-votes carry the candidate's clock; a voter refuses a candidate whose clock differs from its own by more than `max_skew_ms` (default 1000). Followers put their clock in `APPEND_REPLY`; a leader that differs from the majority by more than the bound steps down. The log-acceptance rules of Raft stay unchanged | Followers reject entries stamped more than the bound ahead of their clock: stronger, but changes Raft's acceptance rule (needs `nextIndex` handling) | S-M |
| 8, 9 | A failover or a no-quorum period near the deadline decides who wins; anti-sniping cannot help because only an accepted bid extends | **Extension after a leaderless gap.** Every new leader appends a `NOOP` first. In `apply(NOOP)`: every open auction whose deadline is already past (the old leader died before closing it) or less than 60 s ahead gets `deadline = ts + 60 s` and an `EXTENDED` event with `reason: failover`. Deterministic, no new entry type. Replaces "the new leader first closes overdue auctions" | Do nothing and document it as a known unfairness | S-M |
| 11 | Reads may be stale; the design never states a read consistency level | **Two read levels.** Default: fast read from any node, labelled with its applied index. `fresh`: ReadIndex (Raft thesis 6.4): the leader notes its commit index, confirms it is still leader with one heartbeat round, waits until applied, answers. Followers and edges serve `fresh` reads by asking the leader for the read index, then answering locally (follower reads, 6.4.1) | Leader leases: fewer messages, but correct only under the clock bound of #7 | M |
| 12 | One leader per group orders every write; anti-sniping crowds bids into the last minute | **Group commit:** the leader batches all proposals that arrive in one event-loop turn into one disk write, one `fsync` and one `APPEND_ENTRIES`; followers `fsync` once per batch. **Early reject:** the leader, and an edge before forwarding, refuse a bid below their applied price + increment before Raft (other voters still answer `NOT_LEADER`) (safe: an open auction's price never falls). The single hot auction stays one leader's work: that limit is stated in the design | Group commit only | M |
| 13 | Edge nodes get the log from the leader, so adding edges adds work to the bottleneck | **Edges pull committed entries from a voter** (nearest by zone, see #14) with a new read-only `FETCH(from_index)`; committed entries never change, so any voter is a safe source. Edges still forward writes to the leader. The leader no longer replicates to edges | The leader assigns each edge a follower that pushes to it | M |
| 14 | "Majority survives" assumes independent failures; placement is not designed | **Zones.** Every node's config gets a `zone` (one svm machine; a label, since the VMs may share hardware); the name server records it; `deploy.py` refuses a layout where one zone holds a majority of voters and warns when losing one zone still leaves less than a quorum (the 4-voter layout 2/1/1; the 5-voter layout 2/2/1 passes); the load balancer below prefers the client's zone | Warning only | S |
| LB | No load balancing (new) | **Local load balancer = real SRV records.** The name server fills `priority` (0 for the client's zone, 1 for others) and `weight` (lower for nodes reporting high load); clients pick by SRV rules (lowest priority, then weighted random) for reads and watchers; writes still reach the leader by redirect. No extra hop and no new single point of failure | A separate load-balancer process: one more hop, and it must be replicated | S-M |
| 23 | Everyone with network access is trusted: anyone can send `FAULT`, launcher `KILL` or Raft messages | **Message authentication:** HMAC-SHA256 over every node-to-node and control message with a cluster key from a file outside the repository, generated by `deploy.py`, never committed or logged (as built, S27: the file is in the git-ignored `deploy/generated/` on the laptop, so nothing outside the repo is written, and in `~/bidraft/conf/` with mode 600 on the machines). Byzantine fault tolerance stays out of scope and is stated as an assumption | Authenticate only control messages (`FAULT`, launcher) | S-M |
| 5 | The secret maximum is on every replica and in the admin log tail | **Cannot be removed by a simplified build:** every voter and edge needs the plaintext maximum to compute prices deterministically; hiding it needs secure computation or trusted hardware. Built part: the admin log tail redacts maxima unless the dashboard is started with `--show-secrets`. Design part: the operator is trusted (stated) | Design statement only | S |
| 15 | Voters cannot be replaced while running | **Single-server membership change** (Raft thesis 4.1): `ADD_VOTER` (the node first catches up as a learner), `REMOVE_VOTER`; one change at a time. As the user asked ("at the beginning of a new term, like regular Raft"): a leader accepts a change only after the `NOOP` it appended at the start of its term is committed (the published fix to single-server changes), and never while an earlier change is uncommitted. Last slice: the riskiest | Leave out; keep it as future work | L |
| Dash | Known defect: Kill / Restart / Start disabled with the `cluster.json` that `deploy.py` generates (no `launcher` field per node) | Resolve it (user decision): ISSUE with a red-first test; the dashboard falls back to the node's `machine` field, and `deploy.py` writes `launcher` too | - | S |

### Design only (global: several groups or regions), written into the report

| # | Problem | Design answer |
|---|---|---|
| Regions, GLB | No notion of place; no global load balancer | Each region runs its own account groups, auction groups, edges and directory replica. A **global load balancer** (GeoDNS, or anycast to regional entry points) sends a user to the nearest region for login, browsing and reads. Accounts are placed in the user's **home region**, auctions in the **seller's region** (replacing placement by hash). Voters of a group sit in three zones of one region (fast commits, survives a zone); a group that must survive a whole region spreads its voters over three regions and pays a cross-region round trip per commit (trade-off table in the report) |
| 6 | "Before the deadline" means "when the auction's leader wrote it"; distance to that leader decides | Stated rule: the cut-off is measured at the auction's leader, which lives in the auction's home region. Remote users read and watch through **edges in their own region** (#13), but their bids still travel to the leader. The handicap is measured with simulated delay (E1). Option recorded, not built: nodes stamp the receive time of a bid and the leader judges by it within `max_skew_ms` (needs #7) |
| 9 (global) | An unreachable account group locks its users out of auctions in progress | **Pre-admission:** a user is admitted to an auction when they open or watch it, not at their first bid, so the account check does not fall in the last seconds; the permission is cached with an expiry. An outage of the auction's own group extends its deadlines (#8, built) |
| 16 | The first bid waits on another group | Same pre-admission; the auction group never waits on another group to commit a bid |
| 17 | One person leading several auctions makes payments fail in a chain decided by message timing | Each account group applies charges in the order it commits them (its own log), so the outcome is decided in one place and is reproducible from that log; the report states that the global order of charges is not defined |
| 18 | A due payment can wait forever | A **payment deadline** (parameter, e.g. 48 h). After it, the auction group moves to the next bidder or marks the auction unsold. Inside one group (prototype) settlement is immediate, so nothing to build |
| 19 | Money in transit has no undo; reconciliation is vague | The payment is a **saga** with logged states `DUE -> CHARGED -> CREDITED`, retried with fixed ids, and a **compensating refund** if the credit cannot be made before a deadline. **Reconciliation** reads every group at a known log index (each group's log gives a consistent state of that group); a transfer is "in transit" if it is charged but not credited and younger than the deadline; anything older is repaired by a compensating entry |
| 20 | Moving accounts between groups is not designed | Versioned directory. Move: freeze the account (writes get `MOVED`), copy its state at a log index, switch the directory, unfreeze. Charges in flight are retried to the new group with the same payment id (idempotent) |
| 21 | Listing, search and global feeds need every group | Each auction group publishes committed events to a regional **index service** (eventually consistent) for listing and search; a global feed merges per-group streams ordered by (group, index) and is labelled as having no global order; "my bids" is an index fed asynchronously into the user's account group |
| 14 (global) | Failure domains | Zones within a region, regions for region failures (see the first row) |
| 23 (global) | One operator for all groups | Stated assumption; groups authenticate each other with keys per group |

## 4. Slices (order: smallest and safest first)

| Slice | Content | Problems | Status |
|---|---|---|---|
| S20 | Request-id collision fix (ISSUE-427, red test first); client sessions; `UNKNOWN`; same-id resend | #10 | done |
| S21 | Clock bound at elections and while leading | #7 | done |
| S22 | Extension after a leaderless gap; checker invariant 7; deviation V14 | #8, #9 | done |
| S23 | ReadIndex and follower reads | #11 | done |
| S24 | Group commit; early reject | #12 | done |
| S25 | Zones; SRV priority and weight; client-side selection | #14, LB | done |
| S26 | Edges pull committed entries | #13 | done |
| S27 | HMAC on node and control messages; admin redaction | #23, #5 | done |
| S28 | Single-server membership change, after the start-of-term NOOP commits | #15 | done |
| S28b | Dashboard Kill/Restart/Start defect (ISSUE-432, red test first); quorum tile after a membership change (ISSUE-433) | Dash | done |
| S29 | Re-measurement on svm (asking before each run), experiments E1-E5 | all | tools done (`--sim-rtt-ms`, loadgen `deadline`/`delay`/`heal`/`reads`/`deadline-failover`, `measure.py e1-e5`); first keyed sweep found ISSUE-435 (fixed); the remaining svm runs wait for the machines' disks (fsync p95 0.75-1.6 s on 2026-12-12) |
| S30 | Report and slides: global design, multi-region, new numbers; DECISIONS for the global design in `docs/` | design rows | report rewritten (design D36, mechanisms, tests), numbers wait for S29 |

## 5. Experiments (S29; simulated regions labelled as such)

| | Question | Set-up |
|---|---|---|
| E1 | How much later does a distant bidder's bid arrive, and how often does it miss a close deadline? | client-side `--sim-rtt-ms` 0 / 100 / 200 |
| E2 | Voters in one region vs in three regions: commit latency and failover | `delay_to` between voters, 0 vs ~100 ms |
| E3 | Fresh vs fast reads from a remote edge: latency and staleness | edge with delay to the voters |
| E4 | Group commit: throughput and latency against the current sweep | same sweep as RESULTS section 1 |
| E5 | Leader killed just before a deadline: bids sent during the outage are no longer lost | scripted kill near the deadline |

## 6. Decisions (user, 2026-12-11)

| Question | Answer |
|---|---|
| Hand-in date | No pressure; do every slice |
| #8 extension after a leaderless gap | Recommended option: extend in `apply(NOOP)` |
| #7 clock | Recommended option: bound at elections and while leading. eBay checked (below): one official server clock decides, so a leader within a bounded skew is the same idea |
| Load balancer | In the build a simplified one is fine: client-side SRV priority and weight. The design (report) has a global load balancer plus a local one per region |
| #15 membership change | In, applied only after the leader's start-of-term `NOOP` is committed, like regular Raft |
| Dashboard defect | Resolve it |
| #6 distant bidders | Design only, kept simple |
| eBay | Use it for the design where it helps, without being too specific |
| S29 runs (2026-12-12) | Approved as one sequence: `down`, sync, up; every existing RESULTS table again (sweep, fan-out, failover, 3/4/5 voters); then E4, E2, E3, E1, E5. Stop and ask if anything fails |
| HMAC vs group commit (2026-12-12) | Also measure a sweep on a cluster deployed with `--no-key`, so the report separates the HMAC cost from the group-commit gain |

### What we take from eBay (kept general on purpose)

- **One official clock.** eBay shows a single official time and judges the end of an auction by its own
  servers' clock; the countdown on a user's screen only polls the server. Our auction leader plays that
  role, and #7 keeps every possible leader within a bounded skew of the others.
- **Payment deadline and second chance.** eBay buyers have 4 calendar days to pay; after that the seller
  can cancel, and once the sale will not complete the seller may make a second-chance offer to the next
  highest bidder. Our design (#18) uses a payment deadline (a parameter, 4 days like eBay) and then moves
  to the next bidder.
- **Split by function, then horizontally; sites near the users.** eBay splits data by function (users,
  items, purchases) and within each function, uses load-balanced server pools, and has added smaller
  sites close to users to cut latency. Our design: account and auction groups (split by function), placed
  by region (split horizontally), a global and a local load balancer, and edges near users.

Sources (read 2026-12-11): eBay help, "Resolving unpaid items" (https://www.ebay.com/help/selling/getting-paid/resolving-unpaid-items?id=4137);
eBay community and a For Dummies guide on eBay's official time and auction end times
(https://www.dummies.com/article/technology/notable-websites/ebay/for-seniors-how-to-synchronize-your-clock-with-an-ebay-auction-189655);
R. Shoup, "Scalability best practices: lessons from eBay", InfoQ 2008
(https://www.infoq.com/articles/ebay-scalability-best-practices); Data Center Knowledge on eBay's
decentralised data centres (https://www.datacenterknowledge.com/servers/ebay-designs-own-servers-decentralizes-data-center-strategy).
