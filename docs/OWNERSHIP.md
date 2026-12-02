# Ownership: who explains which component

Group 25, Distributed Systems. **The names are not filled in yet**: the group has not given them
to the assistant (open question since Phase 0). Write the names in the "Owner" column; the rest
is ready. Everything is also written in `docs/` so any member can answer for any part.

| Component | Code | Owner | One-sentence explanation | Demo steps it shows | Questions to expect |
|---|---|---|---|---|---|
| Transport and framing | `bidraft/transport/` | _name_ | JSON lines over TCP, one persistent connection per peer, bounded queues, never blocks Raft | all | what happens to a lost message (Raft resends; nothing relies on delivery) |
| Raft core | `bidraft/raft/` | _name_ | our own Raft: elections with pre-vote, replication (pipelined), persistence before replying, check-quorum | ready, kill, partition | why pre-vote (D26), why check-quorum (D16), what is persisted |
| Auction state machine | `bidraft/state_machine/` | _name_ | deterministic `apply(entry)`: bids, proxy bids, anti-sniping, close, settle, fallback, idempotency | bid, proxy, race, snipe, close | why money is charged once (V09, reserved ids), what the secret maximum does (ISSUE-103) |
| Node, gateway and feed | `bidraft/node/` | _name_ | the process: writes only after commit, NOT_LEADER redirects, live feed from committed events | feed, bid | what a client does on NOT_LEADER, why a restarted node replays |
| Name server | `bidraft/naming/` | _name_ | SRV-style JSON lookup; nodes register and heartbeat; bidding does not need it | ready, nsdown | what happens when it is down (saved bootstrap, ISSUE-401) |
| Launcher | `bidraft/launcher/` | _name_ | one small supervisor per machine: spawn, kill (hard), restart, start/stop edge nodes | kill, restart, edges | why a launcher at all (no root, no containers) |
| Edge nodes and autoscaler | `bidraft/node/autoscaler.py` | _name_ | non-voting copies of the log serve watchers; the leader adds or removes them by load | edges | why they cannot vote (quorum stays 2 of 3) |
| Fault layer | `bidraft/faults/` | _name_ | drop, delay and partition rules applied at the transport | partition | one-sided partition, ISSUE-501 |
| Invariant checker | `bidraft/checker/` | _name_ | reads the logs after a run and proves invariants 1-6 | after kill, restart, partition, nsdown | what each invariant means (SPECS) |
| Dashboard | `bidraft/dashboard/` | _name_ | user view (auction, bid, countdown) and admin view (nodes, leader, faults, checker) | all (visual) | where it runs (laptop, over the tunnels) |
| Load generator and measurements | `bidraft/loadgen/`, `tools/measure.py` | _name_ | closed-loop bidders, watcher fan-out, failover timing | none (report) | what `RESULTS.md` shows and does not show |
| Deployment and demo runner | `bidraft/deploy/`, `tools/deploy.py`, `tools/demo.py`, `bidraft/demo/` | _name_ | one command deploys to the three svm machines; the demo steps are code | all | how to run it again |

## Suggested order on stage
1. System overview and `ready` (Transport, Raft core).
2. Auction rules: `bid`, `proxy`, `race`, `snipe`, `close` (State machine, Gateway).
3. Failures: `kill`, `restart`, `partition`, `nsdown` (Raft core, Launcher, Fault layer, Checker).
4. Scaling and numbers: `edges`, then `docs/RESULTS.md` (Edge nodes, Load generator).

## Where each person finds the details
`docs/SPECS.md` (every number we use), `docs/DECISIONS.md` (why), `docs/DEVIATIONS.md` (where we
differ from the plan), `docs/ISSUES.md` (bugs found and the test that guards each),
`docs/RESULTS.md` (measurements), `docs/DEMO_SCRIPT.md` (the script).
