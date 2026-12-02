# BidRaft

A replicated online auction service built on our own Raft implementation
(Distributed Systems, University of Helsinki, Group 25).
Sellers create auctions with a deadline, bidders place bids (or a maximum for automatic
bidding), watchers follow auctions live. All servers agree on the order of every bid; there
is exactly one winner, charged exactly once, even if a server crashes mid-auction.

> Status: all P0 components and the edge nodes, load generator, dashboard and demo runner are
> built and tested; the cluster runs on the three svm machines. The design plan is the
> specification; see `docs/` (start with `DEMO_SCRIPT.md`, `RESULTS.md`, `OWNERSHIP.md`).

## Architecture (target)

```mermaid
flowchart LR
  U[Users: CLI and dashboard] -->|1 lookup| DNS[Name server]
  U -->|2 request| L
  subgraph raft["Raft group (svm-11, svm-11-2, svm-11-3)"]
    L[Leader] --> F1[Follower]
    L --> F2[Follower]
  end
  E[Edge nodes: copy log, no vote] -->|3 forward bids| L
  L -->|4 log and events| E
  L -.register, heartbeat.-> DNS
```

## Repository map
| Path | What it is |
|---|---|
| `bidraft/` | The system: one sub-package per component, each with its own README (added with the component) |
| `tests/` | `unit/`, `scenarios/` (simulated network), `regression/` (one test per issue), `hygiene/` (repo guards), `multiprocess/`, `ui/` |
| `docs/` | Project record: `DECISIONS`, `DEVIATIONS`, `ISSUES`, `JOURNAL`, `SPECS`, `REFERENCES`, `PROTOCOL`, `CONTRACTS`, `IMPLEMENTATION_PLAN`, and for the presentation `DEMO_SCRIPT`, `RESULTS`, `OWNERSHIP` |
| `tools/` | Operator and developer tools: `deploy.py` (svm deployment, tunnels, checker), `demo.py` (the demo steps), `measure.py` (measurements), `gen_protocol.py`, `install_hooks.py` (git hook) |
| `.github/workflows/ci.yml` | CI guardrails run on every push |

## Quickstart
```
python -m venv .venv
.venv/Scripts/python -m pip install -e ".[dev]"      # Linux/macOS: .venv/bin/python
.venv/Scripts/python -m pytest                       # all tests that can run locally
.venv/Scripts/python -m ruff check . && .venv/Scripts/python -m mypy
.venv/Scripts/python tools/install_hooks.py          # pre-push hook running the fast tests
```
Where `make` exists (Linux, the svm machines): `make test`, `make ci`, `make hooks` do the same.
`make` is not installed on the Windows laptop, so the commands above are the reference.

## Run it on the svm machines (from the laptop; SSH key login, no passwords)
```
python tools/deploy.py --demo sync && python tools/deploy.py --demo up   # --voters 4|5 optional
python tools/deploy.py tunnels                                           # keep open
python tools/demo.py --autoscale                                         # all demo steps + checker
python -m bidraft.dashboard --cluster deploy/generated/cluster.json      # http://127.0.0.1:8080/
python tools/deploy.py check                                             # invariant checker on the data
python tools/deploy.py down                                              # stop everything
```

## Working rules
- Every change comes with tests; every bug gets an entry in `docs/ISSUES.md` and a regression test.
- Anything that differs from the approved plan is written in `docs/DEVIATIONS.md`.
- Nodes use only the Python standard library.
