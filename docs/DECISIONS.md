# Decisions

Every decision that changes behaviour, architecture, the demo or the grade.
Format: date, question, choice, reason. Later entries never rewrite earlier ones;
a reversed decision gets a new row that points to the old one.

| # | Date | Question | Choice | Reason |
|---|---|---|---|---|
| D01 | 2026-12-02 | Demo date | Not binding for now; ask again before fixing the P0/P1 cut | User: "we have plenty of time" |
| D02 | 2026-12-02 | How do we reach the svm machines? | University SSH credentials, provided later. Key-based login set up by the user; the assistant never types or stores a password | Security; credentials stay with the user |
| D03 | 2026-12-02 | Python target on the svm machines | Python 3.8 and the standard library only until we have checked `python3 --version` and `pip install --user --dry-run` there. No `asyncio.TaskGroup`, `asyncio.timeout`, `match`, dataclass `slots` | The svm version is unknown; local Python is 3.12.10 |
| D04 | 2026-12-02 | Git identity | Repo-local config: `user.name=abdallahsrayeldine`, `user.email=srayeldine@gmail.com`. Global config untouched | User confirmed this email (it differs by one letter from the account email Claude Code had on file; it must match the email linked on GitHub) |
| D05 | 2026-12-02 | Commit attribution | No Claude trailer, no "Generated with" line; disabled in `.claude/settings.json` | Brief: everything is pushed as the user |
| D06 | 2026-12-02 | Process control for kill/restart | Per-machine launcher (small stdlib supervisor on each svm, started by hand once). It also serves START_EDGE/STOP_EDGE | Most reliable on a no-root machine; reuses the autoscaler's mechanism |
| D07 | 2026-12-02 | Name server protocol | JSON `LOOKUP` returning SRV-style records (priority, weight, port, target, TTL). Not the DNS wire protocol | Standard library only; wire format adds days and nothing to the Raft story. Described honestly as "SRV-style" |
| D08 | 2026-12-02 | Dashboard stack and host | Python asyncio backend + plain HTML/JS, SSE or WebSocket, no npm, running on the laptop | No Node on the laptop, no build step, no SSH tunnel if svm ports are reachable |
| D09 | 2026-12-02 | Price paid by the next-highest bidder when the winner cannot pay | Their own highest standing price | Plan is silent; this mirrors eBay's second-chance offer and is simple and deterministic |
| D10 | 2026-12-02 | Name server priority | Moved from P1 to P0 | Raft bootstrap and demo step 1 depend on it; static peer list in the config stays as fallback |
| D11 | 2026-12-02 | Defaults | Bid increment 1; unit "credits"; demo auctions 90-120 s; username-only identity | Short auctions make closing and anti-sniping visible; reversible |
| D12 | 2026-12-02 | Branching | ~~Commit straight to `main`~~ **Superseded by D17**; tag demo-ready points; `main` must always run | One main builder; CI is the guardrail |
| D13 | 2026-12-02 | Tests and CI | Tests for every module and feature; every issue gets a regression test named after its ID; GitHub Actions pipeline plus `make ci` and a pre-push hook | User request: never repeat a mistake |
| D14 | 2026-12-02 | Project record | `JOURNAL`, `SPECS`, `DEVIATIONS`, `ISSUES`, `DECISIONS`, `REFERENCES` kept in `docs/` and updated in the same commit as the change | User request: record everything |
| D15 | 2026-12-02 | What "exactly one winner" means for unsold auctions and fallbacks | One outcome per closed auction: (winner, price) or unsold; only the final winner is charged, once | Auctions with no bids or an exhausted fallback chain have zero winners; the checker needs a rule the state machine cannot break. **Approved by user 2026-12-02** |
| D16 | 2026-12-02 | Minority-side leader behaviour | Check-quorum: a leader that has not heard from a majority within one election timeout steps down and refuses bids | Implements plan Sec. 2 and Fig. 2 ("no majority: stay, refuse bids"); avoids two apparent leaders in the partition demo. **Approved by user 2026-12-02** |
| D17 | 2026-12-02 | How code reaches `main` | Short-lived branch per slice; merge (fast-forward) to `main` only after CI is green; supersedes D12. The user relays the CI result while the repo is private and the Actions API is unreadable (404) | User choice; makes CI a real gate rather than an after-the-fact report |
| D18 | 2026-12-02 | Tools | Enabled: Python Playwright (in the repo `.venv` only), fetching a frontend-design skill before S10 (exact name verified first), web research for REFERENCES.md. Nothing needing Node or root | User: "use all tool u want" |
| D19 | 2026-12-02 | Approval of V07, V08, V09, D15, D16 | All five approved | User answer at the Phase 1 checkpoint |