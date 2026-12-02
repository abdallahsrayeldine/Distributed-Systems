# Demo script

Written for the presenter(s) of Group 25. Each step says what to say, what to do, what the
audience sees, and what to do if it goes wrong. The same steps exist as code
(`tools/demo.py`, `bidraft/demo/steps.py`): if a step passes there it works here, so the first
fallback for any step is to run just that step by name.

## Before you start (once, 10 minutes before)
| Do | Command (from the repo root on the laptop) | You should see |
|---|---|---|
| Deploy the current code with the demo autoscaler | `python tools/deploy.py --demo sync` then `python tools/deploy.py --demo up` | three `launcher-started`, then four `"ok": true` spawn results |
| Open the SSH tunnels (leave this window open) | `python tools/deploy.py tunnels` | `tunnels open` |
| Start the dashboard | `python -m bidraft.dashboard --cluster deploy/generated/cluster.json --data-dir <a copy of the data, optional>` and open http://127.0.0.1:8080/ (auctions) and http://127.0.0.1:8080/admin (cluster) | three nodes, one LEADER |
| Dry run of every step | `python tools/demo.py --autoscale` | `RESULT` with every step `ok` (about 10 minutes) |
| Check the CLI | `python -m bidraft.cli --cluster deploy/generated/cluster.json status` | n1, n2, n3 ready, one LEADER |

Demo auctions are 75 s long because anti-sniping works in the last 60 s (V07); say so, it is a
feature, not a delay. Keep two terminals visible: the CLI and the dashboard admin view.

## Steps

### 1. Three servers start and elect a leader (`ready`)
- **Say**: three processes on three machines (svm-11, svm-11-2, svm-11-3) register at the name
  server, find each other, and elect one leader with our own Raft. Only the leader accepts bids.
- **Do**: show the admin view or `python -m bidraft.cli --cluster deploy/generated/cluster.json status`.
- **Expect**: three nodes `ready True`, one `LEADER`, the same term on all.
- **If it fails**: `python tools/deploy.py status` (launchers), then `down` and `up` again; wait 10 s.

### 2. Create an auction and bid (`bid`)
- **Do**: `... create "lamp" 10 75 --seller lena`, then `... --user alice bid <id> 12`, `... --user bob bid <id> 15`, then `... --user alice bid <id> 14`.
- **Expect**: bob leads at 15; the last bid is refused with `BID_TOO_LOW`. The dashboard countdown runs.
- **Say**: a bid is acknowledged only after a majority wrote it to disk.
- **If it fails**: `NOT_LEADER` or `UNAVAILABLE` in the first seconds after a change is normal: repeat the command.

### 3. Automatic bidding (`proxy`)
- **Do**: `... --user alice bid <id> --max 40`, then `... --user bob bid <id> 20`.
- **Expect**: alice still leads, the price is 21; the maximum is shown as "hidden" everywhere.
- **Say**: like eBay's proxy bidding; the secret maximum never leaves the replicated state except for settlement (ISSUE-103).

### 4. Live feed from every server (`feed`)
- **Do**: `... --entry n1 watch <id>`, `... --entry n2 watch <id>` in two terminals (`--entry` goes before the sub-command), then place a bid.
- **Expect**: both terminals print the same event with the same log index at the same time.
- **Say**: events are produced only from committed entries, so no watcher ever sees something that could be rolled back.

### 5. Two simultaneous bids (`race`)
- **Do**: in two terminals press Enter at the same time: `... --user carol bid <id> 20` and `... --user dave bid <id> 20` (or `python tools/demo.py --steps race`).
- **Expect**: exactly one is accepted, the other gets `BID_TOO_LOW`.
- **Say**: the leader's log order decides, so every server agrees on who was first.

### 6. Anti-sniping (`snipe`)
- **Do**: create a 70 s auction, wait until the dashboard shows under 60 s, bid.
- **Expect**: the countdown jumps back up to 60 s and an `EXTENDED` event appears.

### 7. Close and payment (`close`)
- **Do**: wait for the first auction (step 2) to reach zero.
- **Expect**: status `settled`, winner bob at 15, bob's balance is down 15, the seller's up 15, once.
- **Say**: the leader appends CLOSE and SETTLE with fixed ids, so a repeat after a crash changes nothing (V09).

### 8. Kill the leader before the deadline (`kill`)
- **Do**: create a 75 s auction and bid. Then `python -m bidraft.launcher.ctl --port 47003 kill --hard <leader>` on the leader's machine, or press **Kill** in the admin view (the dashboard uses the launcher). The scripted version: `python tools/demo.py --steps kill`.
- **Expect**: within about 2 s another node is LEADER (term +1); bids go through again; at the deadline the new leader closes and settles, once. Then run the checker: `python tools/deploy.py check` prints `OK: all invariants hold`.
- **Say**: Raft elects a new leader from the nodes that have all committed entries; nothing acknowledged is lost.
- **If it fails**: a re-election storm is not expected; run `status`; if two nodes say LEADER for more than 5 s, `tools/deploy.py down` and `up`, and say so honestly.

### 9. Restart the killed server (`restart`)
- **Do**: press **Restart** in the admin view or `python -m bidraft.launcher.ctl --port <launcher port> spawn <node>` (through the tunnel).
- **Expect**: the node rejoins as follower and applies the missing entries; `status` shows the same `applied` and digest on all nodes. Checker passes.

### 10. Partition (`partition`)
- **Do**: isolate the leader in the admin view, or `... fault <leader> partition --targets <other> <other>`; bid; then **heal** (`... fault <leader> heal`).
- **Expect**: the other two elect a new leader and keep accepting bids; the cut-off leader answers `NOT_LEADER` (check-quorum, D16) and no second leader exists in the same term; after healing it catches up. Checker passes.
- **Say**: this is the safety property: the side without a majority refuses bids.

### 11. Name server down, bidding continues (`nsdown`)
- **Do**: kill the name server through the launcher on svm-11 (`... ctl --port 47103 kill ns`, or `python tools/demo.py --steps nsdown`), bid, start it again (`spawn ns`).
- **Expect**: bids keep being accepted; the node status shows `name_server` `down`, then `ok` again after the restart.
- **Say**: the name server is only needed to find servers, never to run an auction.

### 12. Edge nodes (`edges`, needs `deploy.py --demo`)
- **Do**: open 10 watchers on one node (`python tools/demo.py --autoscale --steps edges`, or the dashboard) and watch the admin view.
- **Expect**: after about 5 s of high load the leader asks a launcher to start an edge node (`e1`); more load, more edges (up to 6); when the load stops they are stopped again.
- **Say**: edge nodes copy the log but do not vote, so the quorum stays 2 of 3 while many more watchers are served.
- **Honest note**: our measurement shows no latency benefit from edges in our setup (`docs/RESULTS.md` section 2), only that they work and cost nothing.

### 13. Four and five voters (`--voters`)
- **Do**: `python tools/deploy.py down`, `python tools/deploy.py clean` (the data directories of the old size must go, ISSUE-412), `python tools/deploy.py --demo --voters 5 sync`, `... up`, then `python tools/demo.py --voters 5 --autoscale --steps ready,kill` and kill a second voter by hand.
- **Expect**: five voters, quorum 3; with two voters down bidding continues; with three down it stops and resumes when one returns.
- **If it fails**: stay on 3 voters; say it is a config option (`expected_voters`) shown in the scenario tests.

## Rules for the presenters
- Always run the checker after a failure scenario and read the line `OK: all invariants hold` aloud.
- Do not type passwords anywhere: the SSH key login is set up once; if `ssh svm-11` asks for a password, stop and fix the key before presenting.
- Never kill processes by name on the course machines (`pkill -f`): use the launcher or `tools/deploy.py down`.
- After the demo: `python tools/deploy.py down` (and `clean` if the account must be left empty).
