# Project journal

Chronological record of what happened, what we tried, what broke, how it was fixed and why.
Newest entries at the bottom. Updated in the same commit as the change it describes.
See also: `DECISIONS.md`, `DEVIATIONS.md`, `ISSUES.md`, `SPECS.md`.

## 2026-12-02: Phase 0 (understand and discover)

**Input.** The approved design plan (12 pages, revised 1 Dec 2026) plus a detailed engineering brief
(role, phases, priorities, demo interfaces, git rules, asking protocol).

**Starting state.** Local repo had no commits; remote `origin` (`abdallahsrayeldine/Distributed-Systems`)
had no commits either (`git ls-remote origin` returned nothing), so the first push cannot diverge.
Local tools: Python 3.12.10, OpenSSH client, Git Credential Manager. Not installed: `gh`, Node.

**Plan summary confirmed.** Three-voter Raft auction service, deterministic state machine, proxy
bidding, anti-sniping, idempotent requests, SRV-style name server, edge nodes with autoscaler,
fault layer, checker, CLI and web dashboard. (Twelve-bullet summary given in chat.)

**Advisor input.** Consulted before proposing anything. Points taken:
- check the remote before the first commit (done; empty);
- do not ask for facts already known (repo URL, username);
- report schedule, name-server priority, launcher messages and the missing fallback price as conflicts;
- avoid Python 3.9+ features until the svm version is known;
- recommend a no-build dashboard because Node is not installed.

**Tool discovery.** Enabled: Python Playwright via `pip --user` (screenshots/UI tests), web research,
`dataviz` skill. Rejected for now: Playwright MCP and Context7 MCP (need `npx`/Node), GitHub CLI
(plain `git` over HTTPS works). A frontend-design skill is to be fetched from Anthropic's public
skills repo and its exact name verified first.

**Questions asked and answered.** See `DECISIONS.md` D01-D09. Noteworthy: the commit email given by
the user differs by one letter from the one on file for the account; the user explicitly confirmed
`srayeldine@gmail.com`.

**Conflict noted (ISSUE-001).** A harness reminder asked for a `Co-Authored-By: Claude` trailer; the
brief forbids Claude attribution. The user's instruction wins; attribution is disabled and tested.

**Plan mode.** The plan was first rejected with a request to add: a full written record of the
project, tests for every unit and feature, and CI guardrails with a regression test per issue.
Added as D13/D14 and approved on the second attempt.

**Done in this session after approval.** Repo-local git identity set (global config untouched);
created `docs/` records (DECISIONS, DEVIATIONS, ISSUES, SPECS, REFERENCES, JOURNAL).

**Attribution setting verified.** A delegated docs check confirmed `attribution` (object with `commit` and `pr`)
is current and `includeCoAuthoredBy` is deprecated. We use `{"attribution": {"commit": "", "pr": ""}}`, which
works on every version (the boolean `false` form needs a recent build and would make an older one skip the
whole settings file). Project-level `.claude/settings.json` is honoured; a local settings file would override it.

**Scaffold built (first slice).** `.gitignore`, `pyproject.toml`, `Makefile`, GitHub Actions CI
(lint+types, tests on Python 3.8 and 3.12, multiprocess smoke job, non-blocking dashboard UI job),
pre-push hook installer, README, and the guard tests: module docstrings, package READMEs, required records,
issue-to-regression-test link, secret scan. Local venv in `.venv/` (ignored). Result: ruff, mypy and 9 tests green.

**Hurdle (ISSUE-002).** mypy refused `python_version = "3.8"`. Removed the pin; ruff and the 3.8 CI job guard
compatibility. Regression test added.

**First commit pushed.** `chore: scaffold repo ...` on `origin/main`; author check showed
`abdallahsrayeldine <srayeldine@gmail.com>` and no trailer.

**Phase 1 written.** `docs/IMPLEMENTATION_PLAN.md`: module layout, on-disk formats, message-to-module map,
demo mapped to plan Section 8, test strategy and slices S0-S14 with tiers and a cut line. Three gaps in the plan
surfaced while writing it and are logged as proposed deviations V07-V09 (EXTEND derived inside BID,
LOG_TAIL/METRICS messages, replicated idempotency table), awaiting approval.

**Advisor review of the pushed scaffold.** Found, and fixed in the next commit:
- ISSUE-003: `pytest -m multiprocess` exits 5 with no tests, so those CI jobs would be red. Confirmed locally (exit 5). Now tolerated explicitly until S3/S10, with a regression test.
- ISSUE-004: the pre-push hook called `make`, which Git for Windows lacks. Confirmed `make` is missing here. Hook now uses `.venv` Python directly.
- The GitHub Actions API returned 404 for the repo, i.e. it is private: CI results cannot be read from this machine, so CI is **not yet observed**. Asked the user to look at the Actions tab.
- Plan gaps closed: check-quorum (D16), dedupe at apply time, the one-outcome definition for unsold/fallback auctions (D15), svm Python check moved to S0b before any node code.
- Housekeeping: row order in DECISIONS/DEVIATIONS, quoted Mermaid subgraph title, `.gitattributes` with LF endings, direct `python -m` commands in the README.

**Phase 1 checkpoint answers (same day).** User approved V07, V08, V09, D15 and D16; chose short-lived
branches merged only after green CI (D17, supersedes D12); enabled all proposed tools (D18); will paste the
svm check output and teammate names in their next message. Records updated on branch `docs/record-approvals`.
The repo is private, so I cannot read CI; the user relays the Actions result before anything is merged to `main`.
`main` itself has had two pushes whose CI runs are still unobserved.

**svm access findings (same day).** The user pasted a login session. It shows: svm machines are reached
through the jump host `melkki.cs.helsinki.fi` (an interactive server where heavy jobs are forbidden); svm-11 runs
Ubuntu 22.04 and has a **local home directory per host** (so an SSH key must be installed on each of the three svm
machines separately); melkki's home is a network home. Python version and `pip --user` are still unchecked.
Consequence for the plan: svm ports are probably not reachable straight from the laptop, so the laptop dashboard
and CLI would need SSH tunnels (`-L` through melkki) or must run on a machine inside the network; to be
confirmed in S0b and recorded as a deviation if it changes D08.
The user also pasted the account password in chat. It was **not used and not stored anywhere**; the user was told to change it
and to use key-based login instead (D02). No credential is in the repo (a hygiene test scans for them).

**Standing instruction.** After any context compaction, read all of `docs/` first. Made durable in `CLAUDE.md`.

**svm check results (same day).** svm-11: Ubuntu 22.04, Python 3.10.12, `asyncio.run` available, IP 128.214.11.91;
its pip is old (`--dry-run` unsupported), irrelevant because nodes use only the standard library. DNS shows
`svm-11`, `svm-11-2`, `svm-11-3` and `svm-12` all resolve (128.214.11.91 / 9.25 / 9.26 / 11.92), but the user says only two
svm machines work for them ("11 and 12", no 13) and proposes `melkki` as the third node. Recorded as D21/V10 (proposed):
melkki is a shared jump host that asks users not to run CPU/memory-intensive jobs, has a network home (so Raft data must
live on local disk), and runs Ubuntu 24.04. Python floor raised to 3.10 provisionally (D20, supersedes D03); CI matrix
now 3.10 and 3.12; regression test for ISSUE-002 now follows the declared floor.

**SSH setup.** With the user's consent I wrote `~/.ssh/config` (hosts `melkki`, `svm-11`, `svm-11-2`, `svm-11-3`, `svm-12`,
key-only, `ProxyJump melkki`). Windows OpenSSH rejected it ("Bad permissions") until I restricted the file's ACL to the
current user. The user generated the key `id_ed25519_helsinki`; a key-only test login to melkki fails because the public
key is not yet installed (expected). I did not and will not enter a password: the user installs the key themselves.

**SSH key installed (user approval, D23).** The user approved the assistant entering the password once. The public key
went onto melkki and the svm hosts via a temporary `SSH_ASKPASS` script (deleted afterwards) with the password only in a
process-local environment variable; nothing was written to disk. Key-only login then worked for melkki, svm-11, svm-11-2
and svm-11-3 (`svm-12` refused the login: not usable, not needed). Hurdle on the way: the first `ssh` calls could not
prompt for a password in a non-interactive shell, so askpass with `SSH_ASKPASS_REQUIRE=force` was used.

**Finding: three real machines.** The user thought only two svm machines worked. Read-only checks (hostname, machine-id,
boot id, uptime, interfaces) show `svm-11`, `svm-11-2` and `svm-11-3` are three separate VMs (boot ids differ, IPs
128.214.11.91 / 9.25 / 9.26, own disks) cloned from one image: same hostname `svm-11` and same machine-id on all three,
Python 3.10.12 on each, 4 CPUs, 8 GB RAM. So D21 resolved to the plan's own machines, melkki is not needed, V10 withdrawn,
D20 confirmed. Lesson: node identity must never be derived from the hostname (all three say `svm-11`).

**Autonomy granted; S0b done (D24).** The user asked me to work autonomously and ask only when extremely important.
GitHub's Actions API still answers 404 (private repo), so CI could not be read; I did not extract tokens from the
credential manager. Substitute gate: the repo was shipped to svm-11 as a git bundle and the whole suite ran there on
Python 3.10.12 (15 passed; pip and git work there). Port test on 47001 (throwaway listeners, 45 s, cleaned up
afterwards): all svm-to-svm paths work, the laptop cannot reach the svm IPs directly, so tunnels are required.

**Core build launched (branch `feat/core-components`).** `docs/CONTRACTS.md` (decisions D25-D27) fixes the entries,
state-machine rules, Raft core API (pre-vote, check-quorum, learners), transport, fault layer and observability
interfaces. A multi-agent workflow builds three components in parallel against it (state machine; Raft core + deterministic
simulator; transport/faults/obs/metrics), then two independent adversarial reviewers per component try to break it,
then a fixer reproduces each real finding with a failing regression test before fixing it. In the meantime the lead wrote
`bidraft/messages.py` (all 25 wire messages, generated `docs/PROTOCOL.md`, V11 QUERY) and fetched the frontend-design
skill's principles (REFERENCES.md) for the dashboard.

**Hurdle (ISSUE-005).** A scripted edit with PowerShell `Set-Content -Encoding utf8` wrote a BOM into `pyproject.toml`,
`ci.yml`, `CLAUDE.md` and `SPECS.md`; pytest could not even start. Reproduced with a new guard test, stripped the BOMs,
all 15 tests green.

**Next.** Wait for the user's CI report for `main` and `docs/record-approvals`, then the svm output (S0b);
then S1 (messages, transport, logging) on its own branch.

## 2026-12-02 (evening): core components integrated
- Workflow builds landed: state machine (176 tests), transport, faults, observability, metrics, Raft node with in-process simulator and scenarios. Adversarial reviewers found ISSUE-101, 102, 301..308 (recorded in ISSUES.md, each with a regression test).
- Integrated tree: 733 passed, 1 skipped (Linux-only), ruff and mypy clean on the laptop.
- Next: node wiring (gateway, feed, leader duties) in `bidraft/node/`, then multiprocess localhost tests.

## 2026-12-02 (night): node wiring
- `bidraft/node/` written by the lead: config, gateway, leader duties, feed, node. Eight scenarios on a real localhost cluster (full auction with automatic close and settle, redirect, idempotent resend, failover and restart, watchers, edge forwarding, STATUS/METRICS/LOG_TAIL, isolated leader); the checker passes after each.
- Learned: the 60 s anti-sniping window (V07) also applies to short test auctions, so scenario tests shrink `ANTI_SNIPE_WINDOW_MS` by monkeypatch. Demo auctions that receive a bid in their last minute extend, as designed.
- Fixed the EVENT example in `messages.py` (events use the key `type`, not `event`) and regenerated PROTOCOL.md. Added `Reply.closed` to the transport so the feed can drop a watcher that left.
- Multiprocess test (real processes, name server bootstrap, kill -9 of the leader, restart, checker) found ISSUE-401 immediately: restart with the name server down never completed. Red test first, then the saved `bootstrap.json` fallback.
- Edge nodes and the autoscaler (P1): `RaftNode.peer_load`, `Autoscaler` policy with unit tests, leader wiring, `--id/--port/--data-dir` overrides so the launcher starts edges from one template. A multiprocess test starts three voters, a name server and a launcher, opens four watchers, sees the leader start edge `e1` through the launcher (it joins as a learner and serves STATUS), then stops it when the watchers leave. Deployment note: do not run nodes with `python -I` on the svm machines (the package is not pip-installed there; use the repository as working directory).
- Load generator (`bidraft/loadgen`): `bids`, `sweep`, `watch` (voters only versus voters plus edge nodes) and `failover` (launcher KILL on the svm machines) with exact percentiles; scenario tests run all of them against a real localhost cluster.
- Deployment tooling: `bidraft/deploy/plan.py` (pure: ports, per-machine configs, cluster.json with tunnel ports, tunnel commands) with unit tests; `tools/deploy.py` (ssh/scp with BatchMode only; `sync`, `up`, `status`, `tunnels`, `down`, `clean`, `--dry-run`); `bidraft.launcher.ctl` (control CLI); KILL gets `hard` (SIGKILL, like a crash). Edge `eN` is placed on machine (N-1) mod 3, so clients can compute where an edge runs. Layout on each machine: `~/bidraft/{code,conf,data,run}`.

## 2026-12-02: ISSUE-403, the launcher START_EDGE "hang"
Hours went into suspecting the launcher server (faulthandler dumps, handler logging, fresh-process
comparisons) because `start-edge` timed out on the svm machines while every in-process path
worked. The cause was in the client: the sub-command's positional `port` overwrote the global
`--port`, so ctl dialled the edge's port. Fix and regression test in the same commit; the lesson is
in ISSUES.md. Also added `bidraft/deploy/README.md` (the hygiene guard had flagged the package).

## 2026-12-02: web dashboard (`bidraft/dashboard`)
- Built the user and admin dashboard as a laptop-side program: own asyncio HTTP/1.1 server (limits, Host and Origin checks, CSP, static files without traversal, SSE), a polling backend over `UserClient`/`PeerClient`, an `EventHub` that supervises the nodes' `watch` and moves to another node on failure, and a vanilla JS front end (user view with feed, rejection codes, proxy-bid outcome, anti-sniping notice and balances; admin view with node cards, topology, log tail, metrics, fault and process buttons, checker, no-leader banner).
- Tests: unit tests against a fake cluster (routing, size limits, bad JSON, SSE framing, traversal, handlers, hub), scenario tests on a real 3-node cluster with an in-process launcher (full auction, feed order, isolate and heal of the leader, kill and restart through `/api/proc`, feed fail-over, checker), and Playwright browser tests with screenshots (`tests/ui/screenshots`, git-ignored; skipped when Playwright is missing).
- **ISSUE-501.** Wiring the fault buttons showed that `FAULT drop_to`/`delay_to` changed a second `FaultLayer` that the `PeerClient` never consulted (`Node.start` replaced `self.faults`). STATUS looked right while traffic was unaffected; only the inbound half of a partition worked. Fixed with a one-line reorder in `bidraft/node/node.py` and a regression test.
- Hurdles: Windows resets a connection that is closed with unread data, which lost early error responses (cure: half-close and drain before closing, `_linger`); Playwright's sync API cannot run inside an asyncio loop, so the UI tests run the cluster and dashboard on a background thread (`tests/scenarios/dashboard/stack.py`); an HTML5-invalid bid silently blocked submission, so the form uses `novalidate` and the server's rejection is shown; the 60 s anti-sniping window is patched to a few seconds in scenario and UI tests.
- Known limits: countdown clock skew (see SPECS), the symlink-traversal unit test skips on Windows.

## 2026-12-02: ISSUE-404, the fan-out measurement delivered zero events
With ctl fixed the edges started and the fan-out run finished, but 200 watchers (and a 6-watcher
and a bare-socket probe) saw no events at all. The probe showed that even live events were missing
on a cluster that had already committed tens of thousands of bids: the replay for `since=0`
overflowed the per-watcher queue and the watcher was silently discarded. Fixed in the feed (lazy
replay) and in the load generator (watchers start from "now"). Results of the earlier zero-event
run were discarded (rows removed from `results/raw/fanout.jsonl`).

## 2026-12-02: ISSUE-405, an idle cluster that kept changing leader
The failover measurement could not find a ready leader. The cluster was idle yet its term rose every
few seconds and two nodes claimed leadership. Polling STATUS made it worse, and `status` took 21 s.
Profiling the real log on svm-11 showed `digest()` at 1.1 s for 29 000 bids: STATUS blocked the loop
longer than the election timeout. STATUS now reports a running hash; details in ISSUES.md.

## 2026-12-02: why was CI red? (ISSUE-406)
The user asked why CI failed for the last 15 commits. We cannot read the CI result, so each CI job
was repeated by hand: lint, types, tests on Python 3.12 (laptop) and on Linux Python 3.10 (svm-11),
and the multiprocess job (which needs the package installed because it starts `python -I -m`).
All passed. A fresh virtualenv with `pip install -e ".[dev]"`, the first step of every job, failed:
setuptools could not choose between `bidraft` and `results/`. Fixed in pyproject; the gate now
starts from a fresh venv.

## 2026-12-02: CI history became readable (GitHub CLI)
The user logged in to `gh` through the browser device flow (the token stays in gh's keyring; nothing
is written to the repo). The history shows 19 runs: green up to e329421, then red from 34f80f4. Causes, in order:
an unsorted import and `bidraft.entries` missing from the first push of the core (34f80f4);
mypy on Linux (ISSUE-407, 8 runs); a flaky test and the failover metric on Python 3.10 (ISSUE-408,
409 and ISSUE-501's test, which depended on who the leader was); and the install failure (ISSUE-406)
in c69cff4. ISSUE-406 was therefore real but not the only cause, and my first answer to the user
("found a likely cause") was incomplete. Lesson recorded in ISSUE-407: read the CI log first.

## 2026-12-02: the demo became code, and was rehearsed on the real cluster
`bidraft/demo/` holds the twelve demo steps (ready, bid, proxy, feed, race, snipe, close, kill,
restart, partition, nsdown, edges) as assertions; `tools/demo.py` runs them against the three svm
machines through the tunnels, killing and starting processes through the launchers and running the
checker over the data copied with ssh after each failure step. The same steps pass in a scenario test
on localhost. The first rehearsal stopped at the checker (ISSUE-410, `tar` exit status 1 on a live
file); rehearsal A then passed all twelve steps (about 6 minutes, the long steps are the 75 s auctions).
Added 4 and 5 voter deployments (`--voters`, deviation V12) and `docs/OWNERSHIP.md` (names still missing).

## 2026-12-02: pre-tag review and its first fixes
Before tagging, a multi-agent review of the whole branch found real defects; each finding was
checked by two skeptic agents before being accepted. Fixed so far, each with a red-first regression
test: dead edges stayed learners (ISSUE-414), launcher node ids were not validated (ISSUE-415),
`deploy.py down` interpolated unquoted names into a remote shell (ISSUE-416). Still open from the
review (listed in the next entry when done): SSE stream counter, validator regexes, demo-step
cleanup on failure, failover timing window, and a few stale docs.

## 2026-12-02: pre-tag review, the rest of the fixes
Also fixed, each red first: the live-feed slot given back twice (ISSUE-417), dashboard names
validated with `fullmatch` (ISSUE-418), demo steps that left the cluster damaged after a failure
(ISSUE-419, a `restore()` owned by `run_steps`), the edges step passing on an old autoscaler entry
(ISSUE-420), a shared seller in the kill step (ISSUE-421), throughput counting failed requests
(ISSUE-422), the failover probe window (ISSUE-423), a failed data copy aborting the demo run
(ISSUE-424), the median of an even count (ISSUE-425). Not fixed on purpose: pid-reuse protection on
Windows (ISSUE-426, wontfix; the launcher runs on Linux). Documentation corrected: RESULTS (one
auction per worker, failover wording, the 5-voter median 1141 ms), SPECS and deviation V13 (demo
auctions 75 s, not 90-120 s), DEMO_SCRIPT (`clean` before changing the voter count), READMEs of
demo, metrics, launcher, deploy, node and the repository map. The raw rows of the 4 and 5 voter
runs are committed under `results/raw/`.

## 2026-12-02: merged, final rehearsals, tag
`feat/demo` was merged into `main` (CI green on all five jobs before and after the merge; fresh-clone
gate: ruff, mypy on both platforms, 971 tests). On a freshly deployed 3-voter cluster with the demo
autoscaler, `tools/demo.py --autoscale` passed all twelve steps twice in a row (second run on the
same cluster, so the per-run users of ISSUE-411 and ISSUE-421 were exercised), the checker held
after every failure step, and a last `tools/deploy.py check` reported `OK: all invariants hold`
(3 nodes, commit 90 on each, 18 auctions, 14 settled, identical digest). Tagged `v1.0-demo`.
Still open for the group: the owners' names in `docs/OWNERSHIP.md` and the demo date; P2 items
(group commit, early rejection, runtime voter addition) and a fan-out measurement with several
load-generator processes were not done.

## 2026-12-11: design review and the improvement plan
After the presentation the user asked for the theoretical approach, its limits and its problems. A
review sorted 23 problems into distributed-systems problems (14), partly (4) and not (5: auction
rules and security). The user chose to resolve the 18 distributed ones: simplified builds for
everything inside one Raft group, design only for several groups and regions (D34-D36). The plan,
its slices S20-S30 and the experiments are in `docs/IMPROVEMENT_PLAN.md`. Found during the review
and fixed first in S20: CLI request ids can collide for one user (ISSUE-427).

## 2026-12-11: S20 client sessions (ISSUE-427)
Red first: two `UserClient`s of one user created in the same millisecond, or 10 000 s apart, made
the same first request id. Fixed with client sessions after the Raft thesis (6.3), kept simple:
ids `<user>.<random>#<seq>`, answers per session in the replicated state, `acked` drops what the
client already has, sessions forgotten after 24 h of log time, an older copy refused
`STALE_REQUEST`. No registration step: an unknown session is a new one (the plan's
`SESSION_EXPIRED` was dropped as unnecessary; recorded in the plan). The client now says `UNKNOWN`
when a write may have reached the log without an answer and `UNAVAILABLE` only when no node took it;
the transport tells the two apart with `RequestNotSent`. The CLI resends with `--req-id`. Old logs
and the leader's `close:`/`settle:` ids use the plain table unchanged, and a state without sessions
has the same digest as before.

## 2026-12-11: S21 clock bound
Votes and pre-votes carry the candidate's clock and `APPEND_REPLY` carries the follower's; a voter
refuses a candidate more than `max_clock_skew_ms` (1 s) away, and a leader counts in check-quorum
only voters whose estimated offset (Cristian, from `echo_ms`) is within the bound. In the
simulator a leader whose clock drifts away steps down (`clock_step_downs`) and a node one minute
fast is never elected again, so log time stays with the majority's clocks. A first test that
jumped the clock 5 s at once proved nothing new: the jump already trips the old check-quorum rule,
so the leader-side rule is now tested with gradual drift. The price is recorded as a test too:
three clocks pairwise 2.5 s apart elect nobody. The D25 test runs with the bound off so it still
tests what it names.

## 2026-12-11: S22 failover extension
`apply(NOOP)` now gives every open auction that ends within the anti-sniping window after the new
leader's first entry (or is already overdue) the full window again, with `EXTENDED` events marked
`reason: failover`. It is computed from the NOOP's `ts`, so every replica extends the same auctions.
This replaces "the new leader first closes overdue auctions" (deviation V14). The checker gained
invariant 7 (deadlines never move back; nothing open ends inside the window after a NOOP); writing
its test showed that a deadline shortened by the first bid went unnoticed, because the checker first
saw the auction at that bid, so it now records the deadline at creation. The checker reads the
window from the state module at call time, because scenario tests shorten it. A real-cluster
scenario kills the leader one second before the end: the bid sent after the original deadline wins.

## 2026-12-11: S23 fresh reads (ReadIndex)
Two read levels now. Default reads stay fast and say how far the node has applied. `fresh: true`
uses ReadIndex: the leader notes its commit index, confirms with one heartbeat round that a majority
still follows it (answers to messages sent after the read began, tracked by `echo_ms`), and the node
answers once it has applied that far; followers and edges ask the leader with the new `READ_INDEX`
message and answer locally. A real-cluster scenario shows the point: a follower cut off from
replication answers a fast read with a balance of 0 but refuses the fresh read, and a leader cut off
from everyone refuses a fresh read instead of serving its old state. The CLI has `--fresh`; client
reads no longer use session sequence numbers.

## 2026-12-11: S24 group commit and early reject
The leader used to write and fsync every proposal on its own, which RESULTS section 1 names as the
likely plateau near 200 bids/s. Now the gateway queues the writes that arrive in one event-loop turn
and hands them to the new `RaftNode.propose_many`: one storage append (one fsync), one
APPEND_ENTRIES round, one `ts` for the batch. Followers already fsynced once per APPEND_ENTRIES.
A copy of a request id already in the queue shares the first one's entry, and the index is recorded
when the batch is proposed, not when the writer resumes, so a resend in between does not propose
it again. Early reject: a bid on a closed auction, from the seller, or (from anyone but the current
leader) below price + increment is refused at the leader, or at an edge before forwarding, without
a log entry. It is safe on lagging state because those conditions only get worse, and a randomized
test checks it against `apply` on the current state (same code) and on older copies (still refused).
On a localhost cluster twelve concurrent bidders already give fewer group commits than proposals;
the throughput effect is measured on svm in S29 (E4), so RESULTS keeps the old numbers until then.
A review before pushing found three gaps, now closed with tests: a failed batch write (full disk)
now reaches every writer instead of leaving them waiting forever; a writer cancelled while it
shares a batched id with a resend no longer cancels the resend (`asyncio.shield`); and the edge
path had no test. The load generator now reports early rejects apart (`early_rejected`) and gives
`logged_latency_ms` for replies with a log index, so E4 measures group commit without the cheap
refusals mixed in. The checker needed no change: it records only accepted writes with an index.

## 2026-12-11: S25 zones and client-side load balancing
Every node config now has a `zone`; `deploy.py` sets it to the node's svm machine, which is only a
label (the VMs may share hardware), the same honesty as the simulated regions. The layout rule
checks what a zone failure does, not just "a majority in one zone": `deploy.py` refuses a layout
where one zone holds a majority of voters and warns when losing one zone still leaves less than a
quorum. With our layouts 3 voters (1/1/1) and 5 voters (2/2/1) pass and 4 voters (2/1/1) warns,
which the plan text now says. The check is a pure function called by `deploy.py`, not by
`DeployPlan` itself, so small test layouts still build.

The load balancer is the name server's SRV records, used as SRV is meant to be: nodes register
their zone (in both registration paths, so a name-server restart does not lose it) and report their
load in every heartbeat; a `LOOKUP` that names the client's zone gets priority 0 for nodes there
and 1 for the rest, and a weight that falls with load. Clients order nodes by RFC 2782. There is no
balancer process, so no extra hop and no new single point of failure, and the name server stays
optional: without an answer within 1 s the `cluster.json` order is used, and a known address (the
laptop's SSH tunnels) is never replaced by a record. The CLI has `--zone`; the load generator can
place watchers by SRV (`watch --srv`) and reports where they went, so the effect can be measured.
A test shows the spread: with weights 100 and 10 in the client's zone about 91% of watchers pick
the idle node and none leave the zone.

## 2026-12-11: ISSUE-428 ReadIndex and the millisecond
Gating S25, the S23 fresh-read scenario failed once in four runs: a leader cut off from everyone
still confirmed a fresh read. Not S25's doing: a heartbeat sent and answered in the same
millisecond, just before the read began, counted as an answer to the read's round, because rounds
were told apart by the millisecond clock. The first fix stamped each round one millisecond after
the last message; a review before merging pointed out that a burst of fresh reads would push
message times seconds ahead of the clock, which skews the clock-bound offsets of S21 and delays
heartbeats. Rounds are now numbered instead: the leader's message ids already grow (`n1-<seq>`) and
followers echo them, so `heartbeat_now` returns the number of its first message and only answers
to that message or later count. A unit-level regression test reproduces the tie deterministically
(red before the fix), a second one sends 3000 rounds in one millisecond and checks that message
times stay on the clock and the leader keeps its followers; the scenario passed 15 runs in a row.

## 2026-12-11: S26 edges pull committed entries
Edges were meant to take load off the leader, yet every edge added replication work to it. Now an
edge long-polls `FETCH` at a voter, its own zone first, and the leader sends edges nothing (V15).
Committed entries never change, so any voter can serve them; the voter still checks the edge's last
entry (`prev_index`, `prev_term`) like Raft's consistency check, because svm data directories from
the push era can end in entries that never committed. The first version dropped everything after
the edge's commit index on a conflict, which after a restart (commit index 0) meant the whole log;
it now drops one entry per conflict, like Raft's step back. Edges keep forwarding writes and
`READ_INDEX` to the leader named in the replies. The Raft core keeps push as its default (its learner
tests are unchanged) and the node turns it off.

Two side effects needed care. The autoscaler read edge load from the edges' replies to the leader,
which no longer exist: the leader now uses the load from a `FETCH` it served itself, else the
name-server record (S25 heartbeats carry load; every autoscaling setup has a name server because
edges are found through it), and an edge whose load nobody knows counts as busy, so it is never
stopped on a missing figure. The dashboard drew a replication arrow to every peer in the leader's
status, so edges would have looked permanently behind; the leader now lists only the peers it
replicates to, and an edge's STATUS says which voter it fetches from. Latency trade-off, stated in
RESULTS: a follower learns of a commit one append later, so an edge fetching from a follower trails
by up to one heartbeat when the cluster is idle; the old fan-out numbers were measured with push.

## 2026-12-11: S27 message authentication and log-tail redaction
Problem #23: anyone who could reach a port could send Raft messages, `FAULT` rules or launcher
`KILL`s. Now every node, name-server and launcher process can hold one cluster key, and every
message carries an HMAC-SHA256 over its canonical JSON and a timestamp. Node-to-node and control
types (Raft, FETCH, READ_INDEX, FAULT, REGISTER, HEARTBEAT, launcher commands) need a valid MAC,
checked before the fault layer and the handler. User messages stay open, because the plan has no
user accounts. The 30 s timestamp window stops a captured message from being replayed later, but
not within those 30 s; Raft and FAULT tolerate duplicates, so the window is not tighter. There is
no encryption, and a node holding the key is trusted (Byzantine faults are out of scope). The
report states both.

The key is generated once by `deploy.py files` into `deploy/generated/cluster.key`. That folder is
git-ignored (the plan row said "outside the repository"; inside an ignored folder needs no write
outside the repo and is never committed). `sync` copies the key with mode 600; the file is
created with that mode before the copy, so it is never readable by others on the shared machines.
Configs carry only the path. Servers also sign their replies, and a client with the key drops
unsigned ones, so the laptop tools (dashboard, demo, load generator) read `key_file` from
cluster.json and sign through `UserClient`. A launcher started before this change has no key and
answers unsigned, which a signed `ctl` call drops, so `deploy.py down` falls back to unsigned calls
for such a launcher (tested with a fake runner). `sign` sends the JSON round trip of the message,
so dicts keyed by numbers verify on the other side; a keyed client is tested against every reply
type (STATUS, METRICS, fast and fresh QUERY, feed events, writes through an edge).

Problem #5, built part: the admin log tail showed every proxy maximum. A node now replaces it with
`"hidden"` unless the request asks with `show_secrets` and, on a keyed cluster, is signed. The
dashboard asks only when started with `--show-secrets`, and the note under the table says which
view is shown. Every replica still holds the plaintext maximum (needed to compute prices
deterministically); the report keeps that as a stated trust assumption about the operator.

Tests: unit tests of signing (tamper, other key, age window, key files), transport tests (unsigned
FAULT refused, unsigned Raft dropped, user messages open, a client with the key drops unsigned
replies), naming and launcher tests with a key, deploy-plan tests (path in every config, no key
material) and scenarios. In the keyed-cluster scenario users write without a key, an edge pulls
over signed FETCH, FAULT without the key is refused, and the log tail is redacted unless a signed
request asks. A node with another key never commits anything and never disturbs the leader's term.

The first CI run failed on 3.10 only (ISSUE-430): three new tests caught the builtin `TimeoutError`,
which on 3.10 is not `asyncio.TimeoutError`. A hygiene test now rejects that pattern everywhere.

## 2026-12-11: S28 single-server membership change
Problem #15: a voter on a failed machine could not be replaced without stopping the cluster. Now a
`CONFIG` entry carries the whole voter set (Raft thesis 4.1). It takes effect when it is appended,
committed or not, and a truncated one falls back to the previous set. As the user asked ("add/remove
voters in beginning of new term like regular raft"), a leader accepts a change only after the NOOP
of its term is committed, and never while an earlier change is uncommitted. That is the published
fix (Ongaro, raft-dev, 2015) to single-server changes. A simulator scenario rebuilds the published
counterexample: S1 adds S5, which only S5 stores; S2 removes S1 with a majority of the new set; S1
returns and wins with S4 and S5. With the guard switched off by a test-only flag, the checker
reports a lost committed entry on every seed tried. With the guard on, S2's change is refused
until its NOOP is committed on the old majority, and nothing is lost. The leader never removes
itself (a simplification).

The review before coding found the cases that decide correctness:
- Learners must answer vote requests. A just-added voter that has not stored its `CONFIG` yet may
  be needed for a majority; only a candidate that counts it as a voter asks.
- The node layer must never treat a voter as an edge. `_sync_learners` called `add_learner` for
  every name-server edge, which raises for a voter, and the autoscaler could have stopped one.
- A removed voter stays a learner on every node. The leader keeps sending it entries until its
  removal commits, even when learners pull, and after a restart a node rebuilds this list from the
  `CONFIG` entries in its log.

The fuzz with random changes found the last point: a removed voter that nobody replicated to stayed
behind for ever. It also showed that the simulator's "stored on a majority" sweep must count with
the committed voter set in force at an index, or a later `CONFIG` in a log that holds the entry. An
uncommitted, later-truncated `CONFIG` once made it report a false loss.

The node layer only promotes a running learner (an edge) whose commit index is within 50 entries
of the leader's, asked with a signed STATUS. It does not push to the edge while it also pulls,
because two writers into one log could fight. Every node runs the fetch loop, which idles while the
node is a voter or was pushed to recently. The gateway always has the forward function. A node
whose membership changed registers again under its new role.

`ADD_VOTER` and `REMOVE_VOTER` are operator messages in `AUTH_TYPES`; the CLI has `add-voter` and
`remove-voter`. A real-cluster scenario removes a follower, promotes the edge, kills the old leader
and keeps writing; the checker passes over the data directories. Replacing a dead voter is
documented as remove first, then add, so there is never a window with four voters and one of them
down. A full test run also exposed a shutdown race in the transport (ISSUE-431).

A second review, before pushing, found two gaps the static-peer scenarios could not show. With a
name server, the voters are "the first `expected_voters` voter records", and those records follow
membership. A restarted removed voter registered as a voter again and, once a promoted `e1` sorted
first, found itself outside the first three and refused to start; a restarted promoted edge
registered as an edge for a moment. A node now reads the newest `CONFIG` in its own log before it
registers, takes its role from it and starts from its saved start-up set without waiting for the
voter count; `bootstrap.json` keeps the set the cluster began with. A name-server scenario removes
n3, promotes e1, restarts both and starts a fresh edge (red before the fix with the exact error).
The autoscaler took every learner for an edge, so it could have stopped the removed voter n3, and
it could have given a new edge the id of the promoted e1; it now manages only `eN` learners and
counts voters' ids as taken (unit tests, red first). Plain removal (3 -> 2 voters) leaves a fresh
edge waiting for three voter records; the documented way to replace a voter (remove, then add)
ends with three.

## 2026-12-11: S28b dashboard process control and quorum tile
The admin view's Kill, Restart and Start buttons were disabled on the deployed cluster since the
demo video (ISSUE-432): `deploy.py` keyed the launchers by machine and gave nodes a `machine` field,
while the dashboard looked only for a `launcher` field or a single launcher. `cluster_json` now
writes `launcher` for every node and edge, and the dashboard falls back to `machine`, so an older
generated file works too. The regression test builds the file with the real `DeployPlan`, which is
what the earlier tests missed. Checking S28 against the dashboard found that the quorum tile used
the longest voter list any node reported, stale after a removal (ISSUE-433); it now uses the
leader's set, else the newest `config_index`. Role badges and the topology already came from each
node's STATUS, so a promoted edge and a removed voter show correctly.

## 2026-12-11: S29 experiment tools (before any svm run)
The plan's experiments needed tools that did not exist yet. A distant user is a client with
`sim_rtt_ms`: every request waits half of it before it is sent and half after the reply, outside
the request timeout, so a 200 ms setting never turns into a timeout by itself (CLI and load
generator `--sim-rtt-ms`). Voters in other regions get FAULT `delay_to` rules between them; the
fault layer delays one-way sends, so a voter round trip costs twice the rule. A remote edge gets
the rule towards the voters only: replies are not delayed, so each of its FETCH and READ_INDEX
requests waits once.

E1 needs to send a bid a chosen number of milliseconds before a deadline by the leader's clock,
and no reply carried a server time, so STATUS now reports `now_ms` and the client estimates the
offset with Cristian's method (shortest of five round trips), the way a countdown would. A bid is
late when its entry time is at or after the deadline (CONTRACTS 3.3), so the experiment measures
exactly the rule the state machine applies; each probe uses its own short auction, because an
accepted bid in the last 60 s extends the auction. E5 creates an auction with no bids, kills the
leader 400 ms before its deadline and only then starts the bidders; on a localhost cluster both
bids count and the feed shows `EXTENDED` with `reason: failover`. Two first test failures were the
tests' own: two concurrent bidders may outbid each other (`BID_TOO_LOW` is not late), and Windows
sleeps are about 15 ms coarse. `tools/measure.py e1|e2|e3|e5` drives these on svm; E2 applies the
delays again after each restarted voter (rules live in memory) and heals in a `finally`.

## 2026-12-12: S29 no-key baseline and a missed signature
The user approved the S29 runs as one sequence and asked for a baseline without the key: the old
numbers had no authentication, so a new sweep alone would mix the group-commit gain with the HMAC
cost. `deploy.py --no-key` builds a plan with no key path in any config, no `--key-file` for the
name server or the launchers, no key in cluster.json and no key copied; `down` still tries a signed
call first, because the launchers still running may come from a keyed deployment. Adding it showed
that `tools/measure.py` built its own launcher command line without the key (ISSUE-434), so every
restart after a failover run would have been refused on the keyed cluster. It now follows what the
last `deploy.py files/sync` wrote, and every saved row records `keyed`.

## 2026-12-12: S29 first svm run and ISSUE-435
SSH to melkki failed for a while (the host blocked the laptop after failed logins); it came back with
the same key. `deploy.py down` stopped the old cluster through the unsigned fallback, the old data
directories were moved aside (`~/bidraft/data-pre-s29`), and the current code was deployed with the
key. The first sweep showed group commit at work (about 450 bids/s at 32 workers against 195
before) and, at 64 workers, a 7 s leaderless gap. The leader stepped down under overload, and then
voters refused 18 vote requests as clock skew on NTP-synchronised machines: a request that waited
in a queue carried an old clock reading (ISSUE-435). Votes now refuse only a candidate that is
ahead; the leader-side check allows for half the round trip (D37). The pre-fix sweep rows are kept
apart in `results/raw/v1/sweep-pre-435.jsonl`, next to the v1.0 rows.

## 2026-12-12: S29 waits for the svm disks; report rewritten
After the ISSUE-435 fix the redeployed cluster could not create an auction: elections churned up to
term 8 with no clock refusals. A probe of 200 small writes with `fsync` on each machine explained it:
svm-11 had p50 882 ms and a maximum of 6.9 s, far above the 500-1000 ms election timeout, so
heartbeats waited behind disk flushes. The cluster was stopped (`deploy.py down`). Later probes the
same day were worse on all three machines (p95 0.75-1.6 s, a maximum of 4.3 s), against a few
milliseconds on 2 December, so the storage behind the VMs was overloaded; measuring then would only
have measured the disks. The S29 runs wait until the p95 is back near 20 ms. Meanwhile the report
was rewritten around the distributed-systems mechanisms (problem, mechanism, guarantee, cost), the
multi-region design of D36, and the key tests; its evaluation marks what still needs the new numbers.
The membership counterexample's source (Ongaro, raft-dev, 2015) was read and added to REFERENCES.
