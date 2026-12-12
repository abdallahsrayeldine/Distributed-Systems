# BidRaft

A replicated online auction service on our own implementation of Raft
(Distributed Systems, University of Helsinki, Group 25).

Every write (create an auction, deposit, bid) is an entry in a replicated Raft log, so all
replicas agree on the order of bids, every closed auction has one winner, and the winner is
charged exactly once, also when the leader crashes or is partitioned away. On top of Raft:
pre-vote, check-quorum, client sessions (exactly-once requests), a clock-skew bound for deadlines,
a deadline extension after a failover, ReadIndex reads, group commit, edge nodes that pull the log,
zones with SRV-style load balancing, single-server membership change and HMAC message
authentication.

Nodes use only the Python standard library (Python 3.10 or newer).

## Layout

| Path | Content |
|---|---|
| `bidraft/raft/` | Raft: election, replication, membership change, storage |
| `bidraft/state_machine/` | The deterministic auction state machine (`apply(entry)`) |
| `bidraft/node/` | A node process: request gateway, leader duties, live feed, edge autoscaler |
| `bidraft/transport/` | JSON lines over TCP, HMAC authentication |
| `bidraft/naming/` | Name server (SRV-style records, bootstrap) |
| `bidraft/cli/`, `bidraft/dashboard/` | Command-line client and web dashboard |
| `bidraft/checker/` | Invariant checker over the nodes' logs |
| `bidraft/simulation/` | Deterministic simulated network for the Raft tests |
| `bidraft/faults/`, `bidraft/launcher/` | Fault injection, per-machine process launcher |
| `bidraft/loadgen/` | Load generator and measurements |
| `tests/` | `unit/`, `scenarios/` (simulator and localhost clusters), `regression/` (one test per fixed bug), `multiprocess/` (real processes), `ui/` (browser) |
| `tools/` | `local_cluster.py`, `deploy.py` (course machines), `demo.py`, `measure.py` |

## Install

```
python -m venv .venv
.venv/bin/python -m pip install -e ".[dev]"        # Windows: .venv\Scripts\python
```

The commands below use `python` for the virtual environment's interpreter.

## Run the tests

```
python -m pytest -m "not multiprocess and not ui"   # unit, scenario and regression tests
python -m pytest -m multiprocess                    # real node processes on localhost
python -m ruff check . && python -m mypy            # lint and type checks
```

Browser tests of the dashboard need `pip install -e ".[ui]"` and
`python -m playwright install chromium`, then `python -m pytest -m ui`.
CI runs all of these on Python 3.10 and 3.12 (`.github/workflows/ci.yml`).

## Run a cluster on one machine

```
python tools/local_cluster.py            # name server + 3 voters on 127.0.0.1; Ctrl+C stops them
```

In a second terminal:

```
python -m bidraft.cli --cluster run/local/cluster.json status
python -m bidraft.cli --cluster run/local/cluster.json --user sam   create "old lamp" 10 300
python -m bidraft.cli --cluster run/local/cluster.json --user alice deposit 100
python -m bidraft.cli --cluster run/local/cluster.json --user alice bid a1 --max 40
python -m bidraft.cli --cluster run/local/cluster.json --user bob   deposit 100
python -m bidraft.cli --cluster run/local/cluster.json --user bob   bid a1 20
python -m bidraft.cli --cluster run/local/cluster.json watch a1     # live feed, Ctrl+C to stop
python -m bidraft.cli --cluster run/local/cluster.json fault n1 partition --targets n2 n3   # isolate n1
python -m bidraft.cli --cluster run/local/cluster.json fault n1 heal
python -m bidraft.dashboard --cluster run/local/cluster.json        # http://127.0.0.1:8080/
python -m bidraft.checker run/local/data                            # check the invariants
```

To see a failover, partition the leader (its id is in `status`): the other two voters elect a new
leader within about a second and keep accepting bids; the old leader steps down and refuses writes.

## Run on the course machines

`tools/deploy.py` deploys over SSH (key login) to the three svm machines and opens SSH tunnels:

```
python tools/deploy.py sync && python tools/deploy.py up      # --voters 4|5 optional
python tools/deploy.py tunnels                                # keep open
python tools/demo.py                                          # the demo steps, with checks
python tools/deploy.py check                                  # invariant checker on their data
python tools/deploy.py down
```
