# Deviations from the approved plan and from the brief

Each entry: where we differ, why, who decided, and the effect on the final report.
The approved plan is "BidRaft design plan (Group 25), revised", 1 Dec 2026.

| # | Date | Where | Plan / brief says | We do | Why | Decided by | Report impact |
|---|---|---|---|---|---|---|---|
| V01 | 2026-12-02 | Schedule (plan Sec. 8) | Messaging, logging, election by 22 Nov; replication, persistence, auction logic by 29 Nov; name server etc. by 4 Dec | Milestones are already past with no code, so priority order is the schedule. Demo date is not binding | The plan was submitted before the build started | User + assistant | Mention the compressed timeline honestly |
| V02 | 2026-12-02 | Name server priority (brief P1) | Name server and bootstrap in P1 | Moved to P0 | Raft start-up and demo step 1 depend on it | Assistant, confirmed by plan approval | None |
| V03 | 2026-12-02 | Name server protocol (plan Sec. 4: "DNS SRV query") | DNS SRV | JSON `LOOKUP` returning SRV-style records | Standard library only; wire format adds no insight | User (D07) | Describe as SRV-style, not real DNS |
| V04 | 2026-12-02 | Messages (plan Sec. 7) | Exact message set in the table | Table plus launcher messages (spawn / kill / restart) | Kill/restart from the dashboard needs a message path | User (D06) | List the extra messages in PROTOCOL.md |
| V05 | 2026-12-02 | Next-highest bidder price (plan Sec. 5.2) | Silent | The runner-up pays their own highest standing price | Gap in the plan | User (D09) | State it as a design decision |
| V06 | 2026-12-02 | Dashboard placement | Not specified in the plan | Runs on the laptop as a user program, not a node | Not counted as a node | User (D08) | None |
| V07 | 2026-12-02 | Anti-sniping entry (plan Sec. 6: each auction step is one log entry) | EXTEND is its own log entry | Deadline reset is computed inside `apply(BID)` and surfaced as an EXTENDED event; the EXTEND type is reserved | A separate EXTEND entry would let CLOSE slip in between BID and EXTEND | **Approved by user 2026-12-02** (IMPLEMENTATION_PLAN 4.2) | Explain in the report as an equivalent, race-free encoding |
| V08 | 2026-12-02 | Messages (plan Sec. 7) | Exact message set | Also LOG_TAIL and METRICS (read-only) for the admin dashboard | Dashboard needs recent log entries and metrics | **Approved by user 2026-12-02** | List in PROTOCOL.md |
| V09 | 2026-12-02 | Idempotency (plan Sec. 5.2: "the leader remembers") | Leader remembers request ids | The request-id table is part of the replicated state, so a new leader remembers too | Resends after a failover must not double-count | **Approved by user 2026-12-02** (IMPLEMENTATION_PLAN 4.1) | Same user-visible behaviour, stronger guarantee |
| V10 | 2026-12-02 | Machines (plan Sec. 3: svm-11, svm-11-2, svm-11-3) | Three svm machines | Third voter on `melkki` (or another host the user confirms) | The user says only two svm machines are usable | **WITHDRAWN 2026-12-02**: all three svm machines are reachable (D21); no substitution | None |
| V11 | 2026-12-02 | Messages (plan Sec. 7) | Exact message set | Also QUERY (read committed state from any node: auctions, auction, balance), used by the CLI and dashboard | Users need to list auctions and read balances without writing to the log | Assistant (autonomy mode, D24); to be shown in the report with V04/V08 | List in PROTOCOL.md (generated) |
