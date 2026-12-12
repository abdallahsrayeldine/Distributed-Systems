# Issues and hurdles

Every bug, surprise or hurdle gets an entry. The rule is: **reproduce first, fix second.**
Each fixed issue must have a regression test named `test_issue_NNN_...` in `tests/regression/`;
a guard test (`tests/hygiene/test_issues_have_regression_tests.py`) fails CI if one is missing.

Entry template:

```
## ISSUE-NNN: short title
- Date found / by:
- Symptom:
- Root cause:
- Fix (commit):
- Regression test: tests/regression/test_issue_NNN_...py::test_name
- Status: open | fixed | wontfix (reason)
- Lesson:
```

Status values are parsed by the guard test, so keep the `- Status:` line exactly in this form.

## ISSUE-001: no Claude attribution trailer in git history
- Date found / by: 2026-12-02, assistant (conflict between a harness reminder and the brief)
- Symptom: Claude Code's automatic commit attribution would add a `Co-Authored-By: Claude` trailer, but the brief says everything is pushed as the user with no Claude attribution.
- Root cause: default attribution behaviour.
- Fix (commit): `.claude/settings.json` sets `attribution` to empty `commit` and `pr` strings (the form that works on every Claude Code version; `includeCoAuthoredBy` is deprecated and does not cover both). Scaffold commit.
- Regression test: tests/regression/test_issue_001_no_attribution_trailer.py::test_no_claude_trailer_in_history
- Status: fixed
- Lesson: instructions from the user override default tool behaviour; keep a test so it cannot creep back.

## ISSUE-002: mypy rejects `python_version = "3.8"`
- Date found / by: 2026-12-02, assistant while running `mypy` on the scaffold
- Symptom: `pyproject.toml: [mypy]: python_version: Python 3.8 is not supported (must be 3.10 or higher)`.
- Root cause: current mypy dropped 3.8 as a type-check target, while we must stay 3.8-compatible until the svm Python is known (D03).
- Fix (commit): removed `python_version` from the mypy config; ruff `target-version = "py38"` and the 3.8 CI job guard compatibility instead.
- Regression test: tests/regression/test_issue_002_mypy_config.py::test_mypy_python_version_not_pinned_below_supported
- Status: fixed
- Lesson: pinned tool targets rot; keep compatibility checks in the matrix, not in tool config.

## ISSUE-003: CI jobs fail when a selected marker has no tests yet
- Date found / by: 2026-12-02, advisor review after the first two pushes (before CI was observed)
- Symptom: `pytest -m multiprocess` (and `-m ui`) exits with code 5 ("no tests collected") because every test is deselected, so the CI job and `make ci` would be red.
- Root cause: the CI jobs were written ahead of the tests they will run.
- Fix (commit): the commands tolerate exit code 5 with a comment, until S3 (multiprocess) and S10 (ui) add tests; the regression test fails if a marker has no tests AND the command does not tolerate 5, so the tolerance is checked and the job cannot silently rot.
- Regression test: tests/regression/test_issue_003_empty_marker_jobs.py::test_single_marker_commands_tolerate_no_tests
- Status: fixed
- Lesson: observe the first CI run; add jobs together with the tests they run, or make them tolerant on purpose.

## ISSUE-006: `pkill -f <name>` over SSH kills its own shell
- Date found / by: 2026-12-02, assistant during S0b cleanup
- Symptom: `ssh host 'pkill -f porttest.py; rm ...'` exited 255 and the `rm` never ran, leaving files behind.
- Root cause: the remote shell's command line contains the pattern, so `pkill -f` matched and killed the shell itself.
- Fix (commit): cleanup redone without `pkill -f`. Design consequence: the per-machine launcher must find node processes by **pidfile** (and verify the command line of that pid), never by pattern matching.
- Regression test: tests/unit/launcher/test_kill_by_pidfile.py::test_killing_one_node_leaves_an_identically_started_node_alone (plus `test_a_recycled_pid_is_never_signalled`, Linux only)
- Status: wontfix (the one-off slip itself; the guard exists in the launcher tests: pidfile-based stop, identical command lines, recycled pids. Not named test_issue_006 because it is a design guard, not a bug in shipped code)
- Lesson: never match processes by name on shared machines; also never kill by pattern when other students' processes exist on the same host.

## ISSUE-005: UTF-8 BOM written by PowerShell broke pyproject.toml
- Date found / by: 2026-12-02, assistant while raising the Python floor with scripted edits
- Symptom: `pytest` aborted with `pyproject.toml: Invalid statement (at line 1, column 1)`; CI YAML, `CLAUDE.md` and `SPECS.md` had the same hidden byte.
- Root cause: Windows PowerShell 5.1 `Set-Content -Encoding utf8` prepends a byte-order mark.
- Fix (commit): BOM stripped from the four affected files; guard test fails on any BOM in a text file. Scripted edits now use the Edit/Write tools or `[System.IO.File]::WriteAllText` with `UTF8Encoding($false)`.
- Regression test: tests/regression/test_issue_005_no_utf8_bom.py::test_no_text_file_starts_with_a_bom
- Status: fixed
- Lesson: after any scripted rewrite, run the tests; avoid `Set-Content -Encoding utf8` on Windows PowerShell 5.1.

## ISSUE-004: pre-push hook could not run on the laptop
- Date found / by: 2026-12-02, advisor review
- Symptom: the hook called `make fast`, but Git for Windows has no `make`, and the system `python` has no pytest (it is in `.venv`).
- Root cause: hook written for Linux conventions without checking the actual environment.
- Fix (commit): hook uses `.venv/Scripts/python.exe` or `.venv/bin/python`, falls back to python3/python, and calls pytest directly.
- Regression test: tests/regression/test_issue_004_precommit_hook.py::test_hook_does_not_depend_on_make
- Status: fixed
- Lesson: a guardrail that does not run on the real machine is only a claim; prove it fires (see JOURNAL).

## ISSUE-101: a client request id could poison the leader's internal ids
- Date found / by: 2026-12-02, adversarial review of the state machine
- Symptom: a client PLACE_BID/DEPOSIT sent with `req_id = "close:<aid>"` (or `settle:<aid>:<n>`) was stored in the idempotency table first; the leader's real CLOSE/SETTLE then came back as a stored duplicate, changed nothing, and `auctions_due()` listed the auction for ever.
- Root cause: the idempotency table is keyed by req_id alone (D25) and the leader's own entries use reserved id shapes that clients could also send.
- Fix (commit): the state machine refuses reserved ids on foreign entry types with INVALID, not stored, so leader entries always reach their handler.
- Regression test: tests/regression/test_issue_101_reserved_req_id_poisoning.py
- Status: fixed
- Lesson: ids that the system generates must live in a namespace clients cannot write to.

## ISSUE-102: unguarded behaviour found by mutation testing of the state machine
- Date found / by: 2026-12-02, adversarial-tests reviewer
- Symptom: four mutants survived the first suite: overwriting `first_bid` on a repeat bid, ordering fallback candidates by username, treating `"increment": null` as INVALID, and dropping `payments`/`candidates`/`first_bid` from the digest. They change who is charged when the winner cannot pay, or hide a replica divergence from the checker.
- Root cause: tests asserted outcomes but not the candidate order or what the digest covers.
- Fix (commit): tests added that pass on the correct code and fail on each mutant.
- Regression test: tests/regression/test_issue_102_pin_candidate_order_and_digest.py
- Status: fixed
- Lesson: run a mutation pass on the code where a wrong answer costs someone money.

## ISSUE-301: deeply nested JSON crashed connection tasks
- Date found / by: 2026-12-02, transport reviewer
- Symptom: a line of 200000 `[` raised RecursionError out of `decode_line`, killing the server connection task and the client reader task; the line was not counted as malformed.
- Root cause: `json.loads` raises RecursionError, not ValueError.
- Fix (commit): `decode_line` maps it to MalformedMessage.
- Regression test: tests/regression/test_issue_301_deeply_nested_json.py
- Status: fixed
- Lesson: parse untrusted input behind one function that converts every failure to one error type.

## ISSUE-302: FAULT delay_to accepted absurd values
- Date found / by: 2026-12-02, transport reviewer
- Symptom: a 400-digit `ms` was accepted and then raised OverflowError on every send to that destination; large finite values blocked the destination queue.
- Root cause: no upper bound on delay and jitter.
- Fix (commit): values over a cap are rejected by the FAULT handler.
- Regression test: tests/regression/test_issue_302_fault_delay_cap.py
- Status: fixed
- Lesson: validate injected faults like any other input.

## ISSUE-303: unbounded handler tasks per connection
- Date found / by: 2026-12-02, transport reviewer
- Symptom: with `concurrent_async=True` a client flooding one connection grew the number of live handler tasks without limit.
- Root cause: the read loop never paused while handlers were waiting (for example for a Raft commit).
- Fix (commit): reading stops while `max_inflight_per_conn` handlers of that connection are running (TCP back-pressure).
- Regression test: tests/regression/test_issue_303_bounded_concurrent_handlers.py
- Status: fixed
- Lesson: every concurrency fan-out needs a bound.

## ISSUE-304: one unexpected error silently killed a destination's sender
- Date found / by: 2026-12-02, transport reviewer
- Symptom: a resolver returning a bad address made `open_connection` raise UnicodeError; the sender task ended, queued messages were never sent, no reconnect happened.
- Root cause: `_connect` caught only OSError/TimeoutError.
- Fix (commit): the sender logs the error, backs off and carries on.
- Regression test: tests/regression/test_issue_304_sender_survives_unexpected_error.py
- Status: fixed
- Lesson: background tasks must never die silently.

## ISSUE-305: NodeLog.log could raise
- Date found / by: 2026-12-02, observability reviewer
- Symptom: non-string dict keys, circular references or a disk error made `log()` raise into the caller.
- Root cause: `json.dumps(default=str)` does not cover those cases; OSError was unhandled.
- Fix (commit): `log()` never raises; failures are counted.
- Regression test: tests/regression/test_issue_305_nodelog_never_raises.py
- Status: fixed
- Lesson: logging must not be able to take a node down.

## ISSUE-306: a cut last log line corrupted the next event
- Date found / by: 2026-12-02, observability reviewer
- Symptom: after kill -9 mid-write, the restart event was appended to the fragment and both formed one invalid line; the checker and demo rely on restart events.
- Root cause: append mode without checking that the file ends in a newline.
- Fix (commit): `NodeLog` starts a new line when the existing file does not end with one.
- Regression test: tests/regression/test_issue_306_nodelog_partial_last_line.py
- Status: fixed
- Lesson: every reader of crash-written files must tolerate a torn tail, and every writer must repair it first.

## ISSUE-307: a reply without `type` never reached the requester
- Date found / by: 2026-12-02, transport reviewer
- Symptom: `Reply` wrote `{"ok": true}` but `PeerClient` dropped it as malformed, so `request()` timed out.
- Root cause: the two ends disagreed on what a valid message is.
- Fix (commit): `Reply` fills in a default type.
- Regression test: tests/regression/test_issue_307_reply_without_type.py
- Status: fixed
- Lesson: the sender must be at least as strict as the receiver.

## ISSUE-308: percentile off by one rank from float rounding
- Date found / by: 2026-12-02, metrics reviewer
- Symptom: `ceil(p / 100.0 * n)` gave rank 8 for p=7, n=100.
- Root cause: float product just above an integer.
- Fix (commit): rank computed with exact rational arithmetic.
- Regression test: tests/regression/test_issue_308_percentile_rank.py
- Status: fixed
- Lesson: the p50/p95 numbers in RESULTS.md must be computable exactly.

## ISSUE-401: a node restarted while the name server is down never started
- Date found / by: 2026-12-02, multiprocess test (kill the name server, kill the leader, restart the leader)
- Symptom: the restarted node waited for the name server for ever and never rejoined, so the "name server stopped" and "leader killed" demo steps could not be combined.
- Root cause: start-up always took the voter list from the name server; nothing was remembered from the previous run.
- Fix (commit): after a successful join the node saves the voter set and addresses in `<data_dir>/bootstrap.json`; on a restart it waits `bootstrap_wait_s` (3 s) for the name server and then uses the saved set. A node that never joined still waits, because it cannot know its peers. Heartbeats to the name server run for the whole life of the node, so it registers when the name server returns.
- Regression test: tests/regression/test_issue_401_restart_with_name_server_down.py
- Status: fixed
- Lesson: test failure combinations, not single failures; each demo step passing alone proves little.

## ISSUE-201: a pending pre-vote round survived contact with a live leader
- Date found / by: 2026-12-02, Raft reviewer
- Symptom: a follower that had sent pre-vote probes and then accepted APPEND_ENTRIES from a live leader kept `_prevoting`; a late grant started a real election, the term rose and the live leader stepped down (the disruption pre-vote, D26, exists to prevent).
- Root cause: `_prevoting` was only cleared by `_become_follower`, which a follower at the same term never calls.
- Fix (commit): accepting APPEND_ENTRIES from the leader of our term clears the pre-vote round.
- Regression test: tests/regression/test_issue_201_prevote_cancelled_by_live_leader.py
- Status: fixed
- Lesson: every path that proves a leader is alive must cancel every election-related state.

## ISSUE-202: a learner redeployed with an empty disk was never re-synced
- Date found / by: 2026-12-02, Raft reviewer
- Symptom: after an edge node came back with an empty log, the leader kept sending `prev = 21` and the learner kept rejecting; it stayed at index 0 for ever.
- Root cause: on a rejection the leader floors `next_index` at `match_index + 1`, and `match_index` only rises.
- Fix (commit): for learners (never counted in a quorum) the leader lowers `match_index` to the conflict hint. Voters keep the floor; a voter that loses its log is outside the Raft model.
- Regression test: tests/regression/test_issue_202_learner_with_wiped_log_is_resynced.py
- Status: fixed
- Lesson: edge nodes are cattle (the autoscaler starts and stops them), so they must recover from any local state.

## ISSUE-203: no test covered ignoring a stale granted vote
- Date found / by: 2026-12-02, Raft reviewer (mutation: deleting the `term < self.term` guard left all tests green)
- Symptom: none in the code, which was correct; the guard was unprotected.
- Root cause: no test fed a candidate a granted VOTE from an older term.
- Fix (commit): test added; it fails against the mutant.
- Regression test: tests/regression/test_issue_203_stale_granted_vote_is_ignored.py
- Status: fixed
- Lesson: mutate the safety guards of the election code and see whether any test notices.

## ISSUE-103: the maximum of a proxy bid was public
- Date found / by: 2026-12-02, lead, reading the builder's contract notes before wiring the dashboard
- Symptom: `get_auction` listed `value` for every bid and the BID event carried it, so a `MAX_BID` of 40 was visible to every watcher and could always be outbid by one, defeating proxy bidding (plan Section 6).
- Root cause: CONTRACTS 3.6 said "value" for every bid and the builder followed it literally; the secret nature of the maximum was not in the contract.
- Fix (commit): `Bid.public()` masks `value` for `MAX_BID`; the BID event does the same. The replicated state keeps the real maximum (settlement needs it), so digests and the checker are unaffected. CONTRACTS 3.6 updated; the CLI shows "hidden".
- Regression test: tests/regression/test_issue_103_proxy_maximum_is_not_public.py
- Status: fixed
- Lesson: when a builder reports a literal reading of the contract, ask whether the literal reading is what the product needs.

## ISSUE-501: FAULT rules set over the wire did not affect a node's outgoing traffic
- Date found / by: 2026-12-02, dashboard build (reviewing how the admin fault buttons reach the nodes)
- Symptom: after `FAULT drop_to n2` (or `delay_to`, or the outbound half of `partition`) STATUS showed the rule, but the node kept sending to n2 as before; only the inbound half of a partition worked, so the dashboard's fault buttons would have looked right while the network did not change.
- Root cause: `Node.start` created the `PeerClient` with the fault layer made in `__init__` and then replaced `self.faults` with a second layer for the server and STATUS. FAULT messages changed the second layer, the client kept consulting the first, empty one.
- Fix (commit): the layer is created first and the same instance is given to the client and the server.
- Regression test: tests/regression/test_issue_501_outbound_faults_not_applied.py
- Status: fixed
- Lesson: objects that must share one piece of state should be handed the same instance at construction; assert identity (`client._faults is node.faults`) as well as behaviour.

## ISSUE-402: throughput fell when going from one to two concurrent writers (resent entries)
- Date found / by: 2026-12-02, load sweep on the svm machines (1 worker 105 bids/s, p50 7 ms; 2 workers 48 bids/s, p50 38 ms; latency grew linearly with workers)
- Symptom: the more concurrent writers, the lower the throughput per writer and the higher the latency, far beyond what the disks and network explain.
- Root cause: `_send_append` always started at `next_index = match_index + 1`. While replies were pending, each new proposal resent every unacknowledged entry and each reply triggered another resend: about five AppendEntries per proposal locally and a quadratic number of entry copies under concurrency.
- Fix (commit): pipelining, the plan's P2 item. The leader advances `next_index` when it sends; a success reply never moves it back and only streams when unsent entries remain; a rejection still rewinds to the follower's `conflict_index`, which repairs lost messages. The Raft fuzz and partition scenarios pass unchanged.
- Regression test: tests/regression/test_issue_402_pipelined_replication.py
- Status: fixed
- Lesson: measure before declaring a design done; the correctness tests were green while the sweep showed a performance defect.

## ISSUE-403: `ctl start-edge` timed out against a healthy launcher
- Date found / by: 2026-12-02, lead, running the fan-out measurement on the svm machines
- Symptom: `ctl --port 47003 start-edge e1 47011` waited 15 s and failed with no reply and no pidfile, while `spawn`, `list` and `kill` worked against the same launcher. Starting an edge in-process (a direct `Launcher.start_edge` call, or a fresh `LauncherServer`) worked, so the server looked guilty for a long time; the launcher log showed nothing because the request never arrived.
- Root cause: the `start-edge` sub-command's positional `port` (the edge's port) and the global `--port` (the launcher's port) shared the argparse destination `port`. The positional value replaced the global, so ctl connected to 47011, where nothing listens.
- Fix (commit): the edge's port is stored as `edge_port`; the parser is built by `build_parser()` so tests can inspect it.
- Regression test: tests/regression/test_issue_403_ctl_start_edge_port_clash.py
- Status: fixed
- Lesson: when a call "hangs" on one path only, first check that it reaches the right address before debugging the server; the deployment tests exercised `Launcher` and `LauncherServer` but never the ctl argument parsing.

## ISSUE-502: the browser tests broke every asyncio test that ran after them
- Date found / by: 2026-12-02, dashboard build (first full-suite run with tests/ui included)
- Symptom: 123 tests in tests/unit (and later folders) failed with "asyncio.run() cannot be called from a running event loop" in the full run, but passed alone.
- Root cause: the `browser` fixture of tests/ui was session-scoped, so `sync_playwright()` stayed entered after the ui tests; Playwright's sync API keeps a running event loop on the main thread while it is active.
- Fix (commit): the fixture is module-scoped, so Playwright is stopped when the ui module ends.
- Regression test: tests/regression/test_issue_502_ui_browser_fixture_leaks_event_loop.py
- Status: fixed
- Lesson: a session fixture that owns an event loop or other thread-global state leaks into unrelated tests; run the whole suite, not only the new folder, before calling a slice done.

## ISSUE-404: a watcher whose replay was longer than its queue received nothing, silently
- Date found / by: 2026-12-02, lead, fan-out measurement on the svm machines (200 watchers, 0 events delivered, voters only and with edges; a bare probe with `since=0` also got 0 events while bids were committing)
- Symptom: after a few seconds of load a new `SUBSCRIBE since=0` stayed connected and delivered neither the history nor the live events; the client's reconnect loop kept hitting the same wall.
- Root cause: `Feed.subscribe` copied every buffered event after `since` into the watcher's bounded queue (10 000). On overflow it marked the watcher dead and returned without registering it and without closing the connection. The scenario tests ran with a short history, so the limit was never reached.
- Fix (commit): the replay is read lazily from the append-only buffer by the watcher's sender task (fixed range, yields every 256 events); live events go to the queue meanwhile and are drained after the replay, so order is kept and nothing is doubled. The load generator's watchers also start "from now" (`since` = their auctions' creation index) so the measurement is not the replay of old history. Known limit: the buffer is never trimmed (memory grows with the run; fine for the demo, noted in SPECS).
- Regression test: tests/regression/test_issue_404_feed_replay_longer_than_queue.py
- Status: fixed
- Lesson: every bounded buffer needs a test with more input than it holds; a "dead" subscriber must be visible (closed or counted), never a silent state.

## ISSUE-405: STATUS stalled the node for over a second and made the leader change every few seconds
- Date found / by: 2026-12-02, lead, failover measurement on the svm machines ("no ready leader found"; terms rose by 1-2 every few seconds on an idle cluster, two nodes reported LEADER at once; `status` took 21 s for three nodes)
- Symptom: after the load tests (29 000 bids in the log) every STATUS call, which the CLI, the dashboard (it polls) and the measurement tools all make, made the cluster elect a new leader.
- Root cause: `Node.status()` reported `state.digest()`, the SHA-256 of the canonical JSON of the whole state, computed synchronously on the event loop. It cost 1.1 s with 29 000 bids on the svm CPU, longer than the 0.5-1 s election timeout, so followers timed out while the leader was hashing and the leader missed its own heartbeats. It grew with the history, so tests with small states never saw it.
- Fix (commit): STATUS `digest` is now a running SHA-256 chain over the applied entries (O(1) per entry, rebuilt identically when a node replays its log after a restart); two nodes with equal `(applied, digest)` applied the same entries in the same order. The full-state digest remains available on request (`QUERY digest`) for the checker and tests.
- Regression test: tests/regression/test_issue_405_status_must_not_hash_the_whole_state.py
- Status: fixed
- Lesson: any request handler that is O(state) blocks Raft's timers; check every handler against a large state, and run the idle cluster for a minute after a load test to see whether it stays stable. Open follow-up: `QUERY auctions` returns every bid of every auction (3 MB at this size); paginate or summarise before the dashboard polls it against a long-running cluster.

## ISSUE-406: every CI job failed at `pip install -e ".[dev]"` once `results/` was committed
- Date found / by: 2026-12-02, lead, after the user reported CI failing for the last 15 commits (CI output is not readable by us: private repo, no `gh`; found by repeating the CI install in a fresh virtualenv)
- Symptom: the first step of every CI job failed with "Multiple top-level packages discovered in a flat-layout: ['bidraft', 'results']"; no test ever ran there. Locally everything was green because the package had been installed long before the second folder existed.
- Root cause: `pyproject.toml` had no package list, so setuptools tried automatic discovery, which refuses a repository with more than one top-level folder. `results/` (measurement data) arrived in commit a54db26; `deploy/` (generated configs) would have broken it too.
- Fix (commit): `[tool.setuptools.packages.find] include = ["bidraft*"]`; the regression test checks the setting, and the real install was verified in a fresh venv.
- Regression test: tests/regression/test_issue_406_pip_install_with_extra_top_level_folders.py
- Status: fixed
- Lesson: the CI result of the fix still has to be confirmed by the user. Our laptop and svm runs never exercise the install step. A "local CI mirror" must start from a fresh virtualenv, which is now the gate: create a new venv, `pip install -e ".[dev]"`, then ruff, mypy and pytest. Earlier red runs, if any, before a54db26 are unexplained until we can read a CI log; the user can paste the first failing step.

## ISSUE-407: mypy passed on the Windows laptop and failed on the Linux CI runner
- Date found / by: 2026-12-02, lead, after `gh` gave access to the CI logs (run history of 19 runs read)
- Symptom: the `lint-and-types` job failed with `bidraft/launcher/procs.py:70: error: Module has no attribute "CREATE_NEW_PROCESS_GROUP"` in every run from commit 7563ca9 to 221ac4e (8 runs), while mypy was green on the laptop.
- Root cause: `subprocess.CREATE_NEW_PROCESS_GROUP` exists only on Windows. mypy checks for the platform it runs on, and the guard was a module variable (`IS_WINDOWS`), which mypy cannot narrow on.
- Fix (commit): the guard is the literal `sys.platform == "win32"`. A regression test runs mypy for `--platform linux` and `--platform win32`.
- Regression test: tests/regression/test_issue_407_mypy_passes_on_every_platform.py
- Status: fixed
- Lesson: our local checks ran on one OS, CI on another; platform-dependent code needs the check for both. The earlier statement in ISSUE-406 that all CI jobs failed at the install step was only true for run c69cff4; the other failures had the causes in ISSUE-407 to ISSUE-409 and the early ones listed in the journal.

## ISSUE-408: the node's failover metric stayed empty when an election fitted between two ticks
- Date found / by: 2026-12-02, lead, from the CI log (`test_failover_measurement_sees_an_outage_and_a_new_leader`, `assert None is not None`, Python 3.10, two runs)
- Symptom: `METRICS.failover_ms` was None after a leader change on a fast machine; the load generator's failover measurement then reported no server-side time.
- Root cause: the stopwatch started only after a tick that saw "no leader". When the election completed between two ticks (a few milliseconds on localhost), no tick saw the gap.
- Fix (commit): `FailoverWatch` in `bidraft/metrics`: a leader that differs from the previous one counts as a failover even if no tick saw the gap, measured over the tick between the two observations.
- Regression test: tests/regression/test_issue_408_failover_missed_when_election_fits_in_one_tick.py
- Status: fixed
- Lesson: a test that passes on a slow laptop and fails on a fast runner points at a missing case, not at "flakiness"; read the assertion, not the retry button.

## ISSUE-409: a scenario test assumed the leader found a moment earlier is still the leader
- Date found / by: 2026-12-02, lead, from the CI log (`test_follower_redirects_and_leader_hint_is_followed`, `'n1' == 'n3'`, once)
- Symptom: the test failed once on the CI runner although the system behaved correctly.
- Root cause: it compared the answering node with the leader seen before the write; a re-election in between (likely on a loaded runner) changes the answer.
- Fix (commit): the test compares with the leader at the end and accepts the follower only if it became leader. The deterministic version of the race (leader stopped before the write) is the regression test.
- Regression test: tests/regression/test_issue_409_redirect_test_assumed_a_stable_leader.py
- Status: fixed
- Lesson: a value read from a live cluster is stale the moment it is read; assert on properties that hold whoever leads.

## ISSUE-410: the demo's checker step aborted on "file changed as we read it"
- Date found / by: 2026-12-02, lead, first rehearsal of `tools/demo.py` on the svm machines (it stopped right after the `kill` step)
- Symptom: `could not read the data of n1: tar: n1/events.jsonl: file changed as we read it` and the run ended without a result table.
- Root cause: the checker copies each voter's data directory with `tar` while the node is running; `tar` exits with status 1 when a file grows during the copy. The tool treated every non-zero status as fatal.
- Fix (commit): `tar_failed()` accepts status 0 and 1 (with data) and fails on 2 and above or an empty archive. The checker already tolerates a partly written last line (ISSUE-306).
- Regression test: tests/regression/test_issue_410_checker_copy_tolerates_files_changing.py
- Status: fixed
- Lesson: a rehearsal on the real machines finds what the localhost scenario cannot (live files, real ssh); the steps stay the same code, only the hooks differ.

## ISSUE-411: the demo's payment check was disturbed by auctions left over from an earlier run
- Date found / by: 2026-12-02, lead, second rehearsal on the svm machines (`close` failed: "bob was not charged once"; the cluster was correct)
- Symptom: a run started a minute after the previous one failed its `close` step; the other steps passed.
- Root cause: the step compares the buyer's and seller's balances before and after, assuming nobody else pays or is paid meanwhile. The previous run's last auction (same users) closed during the check.
- Fix (commit): the buyer and the seller of the checked auction are fresh users per run. The `edges` step also cancels its drain tasks (it printed "Task was destroyed but it is pending").
- Regression test: tests/regression/test_issue_411_demo_close_step_disturbed_by_earlier_run.py
- Status: fixed
- Lesson: exact-balance checks need users nobody else touches; back-to-back rehearsals are part of the test (the plan requires the demo to run twice).

## ISSUE-412: a node restarted for a bigger cluster started from its old, smaller voter set
- Date found / by: 2026-12-02, lead, first 5-voter deployment on the svm machines (status showed `voters [n1,n2,n3]` on n1 and n2 but `[n1..n5]` on n3, n4, n5; n4 and n5 stayed at commit 0 without a leader)
- Symptom: two different voter sets in one cluster. This is unsafe in Raft (two disjoint majorities are possible) and the new voters never joined.
- Root cause: `bootstrap.json` (ISSUE-401) from the earlier 3-voter run was used whenever the name server did not return `expected_voters` voters within `bootstrap_wait_s` (3 s). n1 and n2 started before n4 and n5 had registered.
- Fix (commit): a saved voter set is used only if its size equals `expected_voters`; otherwise it is ignored (event `saved_voter_set_ignored`) and the node waits for the name server.
- Regression test: tests/regression/test_issue_412_saved_voter_set_must_match_expected_voters.py
- Status: fixed
- Lesson: a cache that replaces an authority must be checked against the configuration it was taken under. Changing the voter count still means a fresh deployment (data directories of the old size are wiped by `deploy.py clean`), not a live reconfiguration (that is the P2 item).

## ISSUE-413: lint failed in CI only, because import sorting depended on a local folder
- Date found / by: 2026-12-02, lead, from the CI log of the `feat/demo` branch (`lint-and-types`: I001 in `tools/demo.py`)
- Symptom: ruff was clean locally and failed on the Linux runner on the same file.
- Root cause: `from deploy import collect_data` made ruff guess whether `deploy` is first- or third-party; the generated (git-ignored) `deploy/` folder exists on the laptop but not on the runner, so the guess, and the required sort order, differed.
- Fix (commit): `from tools.deploy import collect_data` and no extra `sys.path` entry.
- Regression test: tests/regression/test_issue_413_lint_must_not_depend_on_local_folders.py
- Status: fixed
- Lesson: results that depend on untracked local files are not reproducible; the fresh-clone gate (ci-gate-fresh-venv) should also run from a fresh checkout, not only a fresh venv.

## ISSUE-414: edge nodes that died stayed learners of the leader forever
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: after an edge node was stopped, the leader kept it in its learner set (and its load report), kept replicating to it and counted it when deciding how many edges to run.
- Root cause: the refresh loop only ever added learners from the name-server lookup; nothing removed those that had left it. `RaftNode.remove_learner` also left the node's entry in `peer_load`.
- Fix (commit): `Node.learn_lookup(records)` forgets edges absent from the lookup; `remove_learner` also clears `peer_load`.
- Regression test: tests/regression/test_issue_414_dead_edge_nodes_stay_learners_forever.py
- Status: fixed
- Lesson: every "add on discovery" path needs a matching "remove on disappearance" path, tested.

## ISSUE-415: the launcher used the node id as a path component without checking it
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: a request such as `spawn ../x` or an id with spaces or a slash made the launcher build a config, pid and data path outside its folders.
- Root cause: spawn, kill, restart, start-edge and stop-edge accepted any string as `node_id`.
- Fix (commit): `NODE_ID_RE` (a letter or digit, then up to 31 letters, digits, `_` or `-`) checked with `fullmatch` in `valid_node_id`; the five commands answer `{"ok": false, "code": "INVALID"}` otherwise.
- Regression test: tests/regression/test_issue_415_launcher_node_id_is_a_path_component.py
- Status: fixed
- Lesson: input from a socket is untrusted even on a course machine; validate names before they become paths.

## ISSUE-416: `deploy.py down` put names from a launcher reply into a shell command unquoted
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: a node name such as `n1; touch x` in the LIST reply would have run on the machine over ssh.
- Root cause: `ctl()` joined its arguments with spaces and `down` did not filter the names.
- Fix (commit): `ctl()` quotes every argument with `shlex.quote`; `down` uses only names accepted by `valid_node_id` (`safe_names`).
- Regression test: tests/regression/test_issue_416_deploy_quotes_remote_arguments.py
- Status: fixed
- Lesson: anything that crosses into a remote shell is quoted at the single place the command is built.

## ISSUE-417: a closed live-feed connection gave its slot back twice
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: after one client disconnected the stream counter was -1, so one client more than the cap (32) was accepted, and every later disconnect widened the gap.
- Root cause: `release()` (the `on_close` hook of the response) and the `finally` of `_event_stream` both decremented `_streams`.
- Fix (commit): only `release()` gives the slot back; the generator's `finally` just unsubscribes (idempotent).
- Regression test: tests/regression/test_issue_417_sse_stream_counter_released_twice.py
- Status: fixed
- Lesson: one owner per resource; when two cleanup paths exist, one must be the owner and the other must not touch the counter.

## ISSUE-418: the dashboard's name patterns accepted a trailing newline
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: a user name `alice\n` passed validation and was forwarded to the cluster.
- Root cause: patterns written `^...$` and used with `re.match`; `$` also matches before a final newline.
- Fix (commit): `fullmatch` everywhere in `bidraft/dashboard/validate.py`.
- Regression test: tests/regression/test_issue_418_dashboard_names_accept_a_trailing_newline.py
- Status: fixed
- Lesson: validate with `fullmatch`; `$` is not "end of string" in Python.

## ISSUE-419: a failed demo step left nodes down, a partition in place or the name server stopped
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: after an assertion failed inside `kill`, `partition`, `nsdown` or `quorum`, the next step (with `--keep-going`) or the next rehearsal started on a damaged cluster; the `kill` step also recorded the killed node only at its very end.
- Root cause: each step undid its injected failure only on its success path.
- Fix (commit): the steps record what they break in the environment (`down`, `faulted`, `ns_down`) through `kill_node` / `spawn_node`; `run_steps` calls `restore()` after a failed step and at the end of the run (starts nodes, starts the name server, heals faults; best effort, reported not raised).
- Regression test: tests/regression/test_issue_419_failed_demo_step_leaves_cluster_damaged.py
- Status: fixed
- Lesson: whoever injects a failure registers its undo in one place that the runner owns.

## ISSUE-420: the edges step passed on an old autoscaler entry
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: with an earlier successful edge start still in STATUS `recent` (the last ten actions), the step passed without its own load having caused anything.
- Root cause: the step accepted any successful `start` entry.
- Fix (commit): the step takes the set of (time, edge) starts before opening its watchers and passes only on a start that is not in that set (`started_edges`).
- Regression test: tests/regression/test_issue_420_edge_step_passed_on_old_autoscaler_entries.py
- Status: fixed
- Lesson: a check that can already be true before the action is not a check; take a baseline.

## ISSUE-421: the kill step checked the payment of a seller shared by every run
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: the exact balance check of the seller "kurt" could fail in a second rehearsal when an auction of the first run settled during the second.
- Root cause: the same cause as ISSUE-411, in the one step that had not been changed: a fixed seller name.
- Fix (commit): `fresh_user(env, "kurt")` gives a name with a per-run tag.
- Regression test: tests/regression/test_issue_421_kill_step_used_one_seller_in_every_run.py
- Status: fixed
- Lesson: when a bug class is fixed in one place, search for the others (grep for fixed user names in the steps).

## ISSUE-422: throughput counted failed requests
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: `committed_per_s` of the load generator included timeouts and UNAVAILABLE replies, so it overstated throughput exactly when the cluster struggled.
- Root cause: it divided the number of latency samples (one per reply) by the time.
- Fix (commit): it counts replies that carry a log index (accepted bids and bids the state machine refused, which are committed; timeouts and UNAVAILABLE have none). The earlier numbers in RESULTS.md came from runs without failures, where the two counts are equal.
- Regression test: tests/regression/test_issue_422_throughput_counted_failed_requests.py
- Status: fixed
- Lesson: name a metric for what it measures and count exactly that.

## ISSUE-423: a failover probe acknowledged by the dying leader counted as the recovery
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: the measured outage could be near zero if a probe started while the kill command was still in flight and the old leader acknowledged it.
- Root cause: probes qualified if they started after the time taken before the kill command was sent.
- Fix (commit): a probe qualifies only if it started after the kill command returned; the outage is still counted from before the command. RESULTS.md says the older rows may be low by the launcher round trip.
- Regression test: tests/regression/test_issue_423_failover_probe_acknowledged_by_the_dying_leader.py
- Status: fixed
- Lesson: when a measurement's start and its qualifying condition use the same timestamp, ask what can happen in between.

## ISSUE-424: a failed data copy ended the demo run without a result table
- Date found / by: 2026-12-02, independent pre-tag review, confirmed by two skeptic agents
- Symptom: if the copy of the nodes' data for the checker failed, the process exited in the middle of the run.
- Root cause: `collect_data` raises `SystemExit`; `run_steps` catches only assertion, connection, key and timeout errors.
- Fix (commit): `checker_over_ssh` turns it into an `AssertionError`, so the step fails and the table is printed.
- Regression test: tests/regression/test_issue_424_demo_checker_failure_aborted_the_run.py
- Status: fixed
- Lesson: library code called from a runner must not use process exit for errors it expects the caller to report.

## ISSUE-425: wrong median for an even number of runs
- Date found / by: 2026-12-02, independent pre-tag review (the 5-voter failover row)
- Symptom: RESULTS.md and the tool said 1153 ms for runs of 1120, 1129, 1153 and 1711 ms; the median is 1141 ms.
- Root cause: the tool took element `len // 2` of the sorted list (the upper middle value).
- Fix (commit): `median_ms` averages the two middle values; RESULTS.md corrected.
- Regression test: tests/regression/test_issue_425_median_of_an_even_number_of_runs.py
- Status: fixed
- Lesson: use a tested median, not an index.

## ISSUE-426: no pid-reuse protection on Windows
- Date found / by: 2026-12-02, independent pre-tag review
- Symptom: `start_token()` returns nothing on Windows, so a recycled pid is not detected there.
- Root cause: the token is read from `/proc` (Linux only).
- Fix (commit): none. The launcher runs only on the Linux svm machines (D20); on the laptop it is used only by tests that start throw-away processes.
- Regression test: tests/unit/launcher/test_kill_by_pidfile.py::test_a_recycled_pid_is_never_signalled (Linux only, as for ISSUE-006)
- Status: wontfix (the launcher is not deployed on Windows; the guard test runs on Linux in CI)
- Lesson: state the supported platform of a safety feature where it is defined.

## ISSUE-427: two client processes of one user could send the same request id
- Date found / by: 2026-12-11, design review after the presentation (reading `bidraft/cli/client.py`)
- Symptom: none observed; by construction, a second CLI command of the same user started in the same millisecond, or a multiple of 10^7 ms (about 2 h 47 min) after the first, sent the same request id, got the first command's stored answer back and was never applied, with no error.
- Root cause: ids were `user-(ms % 10^7)-seq` and every CLI command is a new process starting at seq 1; the replicated idempotency table is keyed by the id alone and never forgets.
- Fix (commit): client sessions (D35): ids `<user>.<16 random hex>#<seq>`, answers kept per session with `acked` and a 24 h expiry in log time; a write that may have been applied without an answer now ends `UNKNOWN` and can be resent with `--req-id`.
- Regression test: tests/regression/test_issue_427_request_ids_collide_for_one_user.py
- Status: fixed
- Lesson: an id that must be unique across processes needs a random part; time modulo a constant is not unique.

## ISSUE-428: ReadIndex counted an answer to a heartbeat sent before the read began
- Date found / by: 2026-12-11, the S23 scenario `test_fresh_reads_never_return_stale_data` (failed about one run in four while S25 was being gated)
- Symptom: a leader cut off from every peer sometimes still answered a fresh read instead of `UNAVAILABLE`.
- Root cause: log time has millisecond resolution. `read_index` used its start time as `since` and `leadership_confirmed_since` accepted answers to messages sent at or after it, so a regular heartbeat sent and answered in the same millisecond, just before the read began, confirmed the read. Linearizability needs the confirming round to start after the read index is noted.
- Fix (commit): rounds are numbered, not timed. The leader's message ids `<node>-<seq>` only grow and followers echo them as `reply_to`; `heartbeat_now` returns the number of the round's first message and `leadership_confirmed(round_id)` counts only answers to that message or later ones. A first attempt stamped the round at `max(now, last sent + 1)`; review showed that a burst of reads would push message times seconds ahead of the clock, skewing the clock-bound offsets (S21) and delaying heartbeats, so it was replaced before merging. Message times stay the real clock.
- Regression test: tests/regression/test_issue_428_read_index_counted_an_answer_sent_before_the_read.py
- Status: fixed
- Lesson: "after" in milliseconds is not "after"; order events with a value that is strictly increasing, not with a coarse clock.

## ISSUE-429: the dashboard UI test failed when a ticker time contained "40"
- Date found / by: 2026-12-11, CI `dashboard-ui` job on the S25 branch
- Symptom: `test_user_flow_deposit_create_bid_reject_proxy_and_live_update` failed with `'40' in ...` although no maximum was shown: the ticker line's time was `20:16:40`.
- Root cause: the test checked that the hidden maximum 40 never appears by searching the whole ticker text, which includes clock times.
- Fix (commit): the test removes `hh:mm[:ss]` times before searching (`tests/ui/text.without_times`). No product change.
- Regression test: tests/regression/test_issue_429_ticker_time_looked_like_the_hidden_maximum.py::test_times_are_removed_but_amounts_are_kept
- Status: fixed
- Lesson: when asserting that a number never appears in rendered text, remove other numbers (times, ids) first.

## ISSUE-430: an authentication test caught the builtin TimeoutError, which misses asyncio timeouts on 3.10
- Date found / by: 2026-12-11, CI `tests (3.10)` job on the S27 branch (3.12 passed)
- Symptom: three tests in `tests/unit/transport/test_auth_transport.py` failed on 3.10 with `asyncio.exceptions.TimeoutError` escaping `pytest.raises(TimeoutError)`.
- Root cause: on Python 3.11+ `asyncio.TimeoutError` is the builtin `TimeoutError`; on 3.10 it is a separate class. The laptop runs 3.12, so the tests passed locally. No product code caught the bare name.
- Fix (commit): the tests catch `asyncio.TimeoutError`; a hygiene test rejects a bare `TimeoutError` in any `except` or `pytest.raises` in `bidraft`, `tests` and `tools`.
- Regression test: tests/regression/test_issue_430_bare_timeout_error_misses_asyncio_timeouts_on_310.py::test_timeouts_are_caught_as_asyncio_timeout_error
- Status: fixed
- Lesson: the laptop's Python is newer than the svm machines' (D20); catch `asyncio.TimeoutError` and let the 3.10 CI job decide.

## ISSUE-431: a handler task cancelled before it started left its coroutine never awaited
- Date found / by: 2026-12-11, local full run on the S28 branch (a RuntimeWarning in `tests/scenarios/loadgen/test_loadgen.py::test_watchers_receive_every_accepted_bid_through_voters_and_edges`)
- Symptom: `RuntimeWarning: coroutine 'Node._handle_client' was never awaited` at node shutdown; the test still passed.
- Root cause: with `concurrent_async=True`, `MessageServer._spawn` wraps the handler coroutine in a task, and `stop()` cancels the connection's tasks. A task cancelled before its first step never runs its body, so the coroutine it holds is never awaited. The race existed before; S28 changed the timing enough to hit it.
- Fix (commit): a done callback closes the coroutine when its task was cancelled before it started.
- Regression test: tests/regression/test_issue_431_handler_cancelled_before_start_was_never_awaited.py::test_a_handler_cancelled_before_it_starts_is_closed
- Status: fixed
- Lesson: a coroutine handed to a task is only safe once the task has started; cancellation before that needs explicit cleanup.

## ISSUE-432: the dashboard's Kill, Restart and Start were disabled on the deployed cluster
- Date found / by: 2026-12-06, while recording the demo video (logged 2026-12-11, slice S28b; the user chose to fix it)
- Symptom: with the `cluster.json` that `tools/deploy.py` writes, the admin view greyed out Kill, Restart and Start for every node ("No launcher is configured for this node"); Isolate and Heal worked. DEMO_SCRIPT step 8 ("press Kill") did not work on svm.
- Root cause: `DeployPlan.cluster_json` keys launchers by machine alias and gives each node a `machine` field but no `launcher` field; `Backend.launcher_for` accepted only a `launcher` field or a single launcher, so with three launchers every node got none. The dashboard tests used a hand-written file with one launcher, so they never saw the generated layout.
- Fix (commit): `cluster_json` writes `launcher` (the machine alias) for every node and edge; `launcher_for` also falls back to the node's `machine`, so files generated before the fix work too.
- Regression test: tests/regression/test_issue_432_dashboard_kill_disabled_with_the_deployed_cluster_json.py
- Status: fixed
- Lesson: test a consumer against the file the real producer writes, not only a hand-made one.

## ISSUE-433: the dashboard's quorum tile used the longest voter list any node reported
- Date found / by: 2026-12-11, checking S28 (membership change) against the dashboard
- Symptom: after `REMOVE_VOTER` (3 -> 2 voters) a node that had not yet received the `CONFIG` entry still reported three voters, and the tile showed "needs 2 of 3" instead of "2 of 2".
- Root cause: `Backend._summarise` took the longest `voters` list, which was right only while the voter set could not change.
- Fix (commit): the voter set comes from the ready leader; without one, from the node with the highest `config_index` (STATUS, S28).
- Regression test: tests/regression/test_issue_433_dashboard_quorum_used_the_longest_voter_list.py
- Status: fixed
- Lesson: when a value becomes changeable, revisit every place that guessed it from "the biggest one seen".

## ISSUE-434: tools/measure.py sent launcher commands without the cluster key
- Date found / by: 2026-12-12, reading `tools/measure.py` while adding `deploy.py --no-key` for S29
- Symptom (would have been): on the keyed svm cluster, the first `spawn` after a failover run (and `start-edge` for the fan-out) is refused with `UNAUTHENTICATED`, so `measure.py failover` stops after its first kill and the fan-out runs without edges.
- Root cause: S27 signed launcher commands in `tools/deploy.py`, the dashboard, `demo/ops.py` and the load generator, but `measure.ctl` builds its own `bidraft.launcher.ctl` command line and was missed; no test covered it because measure.py was only run by hand on svm.
- Fix (commit): `measure.ctl` adds `--key-file conf/cluster.key` when the deployed cluster has a key; `measure.py` reads that from `deploy/generated/cluster.json` (what the last `deploy.py files/sync` wrote), so a `--no-key` deployment is called unsigned. Every saved row records `keyed`.
- Regression test: tests/regression/test_issue_434_measure_ctl_unsigned_on_a_keyed_cluster.py
- Status: fixed
- Lesson: when a cross-cutting rule (sign every control message) is added, grep for every place that builds the message by hand, including operator scripts that only run on the real machines.

## ISSUE-435: a vote request delayed in a queue was refused as clock skew
- Date found / by: 2026-12-12, the S29 write sweep on svm (64 closed-loop workers)
- Symptom: every one of the 64 workers got one `UNAVAILABLE` (10 s); the logs show 7 s without a leader and five failed election rounds (terms 2-7). STATUS counters: `clock_denials` 7 + 5 + 6 = 18 on the three voters, `clock_step_downs` 0. All three machines report NTP-synchronised clocks.
- Root cause: the first leader loss was an overload check-quorum step-down (the leader, n2, could not process heartbeat replies in time: `check_quorum_step_downs` 1). That part is the saturation limit of one leader. The gap was then made longer by the S21 clock bound: a voter refused a candidate when `|candidate clock_ms - own clock| > 1000`, and a vote request that waited over a second in an overloaded event loop carried an old reading, so a synchronised candidate looked more than a second slow. (Lease and log up-to-date refusals also occurred, as Raft intends.)
- Fix (commit): votes refuse only a candidate whose reading is ahead by more than the bound (delay never makes a reading look ahead, and a fast clock is the danger: it closes auctions early). The leader-side check stays two-sided but allows for Cristian's error, half the round trip, so a slow leader still steps down within one timeout (D37). Two clock scenarios were rewritten: a slow node may now win a vote but cannot keep leading.
- Regression test: tests/regression/test_issue_435_a_delayed_vote_request_looked_like_a_slow_clock.py
- Status: fixed
- Lesson: a timestamp carried in a one-way message measures clock offset plus delay; only the direction delay cannot produce is evidence of skew. Measuring under real overload found what the simulator, with its bounded delays, did not.

