"""Run the measurements of docs/RESULTS.md on the svm machines and keep the raw numbers.

Role: orchestrates `bidraft.loadgen` (which runs on svm-11, next to the cluster, so tunnel and
jump-host latency are not part of the numbers) through ssh keys only, saves every result as one
JSON line under `results/raw/`, and prints a markdown summary. Prerequisite: the cluster runs
(`tools/deploy.py sync && up`, preferably with `--no-autoscale`).

    python tools/measure.py sweep --levels 1,2,4,8,16,32 --duration 10
    python tools/measure.py fanout --watchers 200 --duration 15
    python tools/measure.py failover --runs 5
    python tools/measure.py e1 --rtts 0,100,200       # distant bidder (simulated round trip)
    python tools/measure.py e2 --delay-ms 50          # voters in three simulated regions
    python tools/measure.py e3 --delay-ms 50          # fresh vs fast reads at a remote edge
    python tools/measure.py e5 --runs 3               # leader killed just before a deadline
    python tools/measure.py report

E1-E5 are the experiments of docs/IMPROVEMENT_PLAN.md section 5 (S29); regions are simulated with
injected delay and every saved row says so. E4 is the plain sweep.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from bidraft.deploy import DeployPlan  # noqa: E402
from bidraft.deploy.plan import KEY_FILE, LAUNCHER_PORT  # noqa: E402

RAW = ROOT / "results" / "raw"
SSH = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15"]
CLUSTER = "conf/cluster-remote.json"
VOTERS = [3]            # voter count of the deployed cluster; stored in every saved row
GENERATED_CLUSTER = ROOT / "deploy" / "generated" / "cluster.json"   # what deploy.py wrote last


def deployed_keyed() -> bool:
    """True if the last `deploy.py files/sync` deployed with the cluster key (no `--no-key`)."""
    try:
        return "key_file" in json.loads(GENERATED_CLUSTER.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return True


def remote(alias: str, script: str, timeout: float = 900) -> str:
    """Run a snippet in ~/bidraft on a machine and return stdout (raises on failure)."""
    proc = subprocess.run([*SSH, alias, "cd ~/bidraft && " + script], capture_output=True,
                          text=True, timeout=timeout, check=False)
    if proc.returncode != 0:
        raise SystemExit("remote command failed: %s\n%s" % (script[:80], proc.stderr))
    return proc.stdout


def loadgen(plan: DeployPlan, *args: str) -> Any:
    """Run the load generator on svm-11 and parse its JSON output."""
    out = remote(plan.machines[0].alias, "PYTHONPATH=code %s -m bidraft.loadgen --cluster %s %s"
                 % (plan.python, CLUSTER, " ".join(args)))
    return json.loads(out)


def save(name: str, result: Any) -> None:
    """Append a result (or a list of results) as JSON lines to results/raw/<name>.jsonl."""
    RAW.mkdir(parents=True, exist_ok=True)
    rows = result if isinstance(result, list) else [result]
    with open(RAW / ("%s.jsonl" % name), "a", encoding="utf-8") as fh:
        for row in rows:
            stamp = time.strftime("%Y-%m-%dT%H:%M:%S")
            fh.write(json.dumps({"measured_at": stamp, "voters": VOTERS[0],
                                 "keyed": deployed_keyed(), **row}) + "\n")


def ctl(plan: DeployPlan, machine_alias: str, *args: str) -> str:
    """Launcher control on one machine, signed when the cluster has a key (ISSUE-434)."""
    key = "--key-file %s " % KEY_FILE if plan.keyed else ""
    return remote(machine_alias, "PYTHONPATH=code %s -m bidraft.launcher.ctl --port %d %s%s"
                  % (plan.python, LAUNCHER_PORT, key, " ".join(args)))


def cmd_sweep(plan: DeployPlan, args: argparse.Namespace) -> None:
    """Throughput and latency at growing concurrency."""
    rows = loadgen(plan, "sweep", "--levels", args.levels, "--duration", str(args.duration))
    save("sweep", rows)
    print_sweep(rows)


def cmd_fanout(plan: DeployPlan, args: argparse.Namespace) -> None:
    """Watcher fan-out through the voters only, then through voters plus three edge nodes."""
    rows = []
    for label, nodes in (("voters only", "n1,n2,n3"), ("voters + 3 edges", "n1,n2,n3,e1,e2,e3")):
        if "e1" in nodes:
            for n in (1, 2, 3):
                m = plan.edge_machine(n)
                ctl(plan, m.alias, "start-edge", "e%d" % n, str(plan.edge_port(n)))
            time.sleep(12)                       # edges register and catch up
        r = loadgen(plan, "--entry", "n1,n2,n3", "watch", "--nodes", nodes,
                    "--watchers", str(args.watchers), "--workers", str(args.workers),
                    "--duration", str(args.duration))
        r["label"] = label
        rows.append(r)
    for n in (1, 2, 3):
        ctl(plan, plan.edge_machine(n).alias, "stop-edge", "e%d" % n)
    save("fanout", rows)
    for r in rows:
        print("%-18s watchers %-4d event p50 %.1f ms p95 %.1f ms  bids/s %.1f  bid p95 %.1f ms"
              % (r["label"], r["watchers"], r["event_latency_ms"]["p50"],
                 r["event_latency_ms"]["p95"], r["bids"]["committed_per_s"],
                 r["bids"]["latency_ms"]["p95"]))


def cmd_failover(plan: DeployPlan, args: argparse.Namespace) -> None:
    """Kill the leader `runs` times; restart the killed node after each run."""
    rows = []
    for i in range(args.runs):
        r = loadgen(plan, "failover", "--warmup", "3")
        print("run %d: killed %s, new leader %s, outage %s ms (server %s ms)"
              % (i + 1, r["killed"], r["new_leader"], r["outage_ms"], r["server_failover_ms"]))
        rows.append(r)
        victim = next(mb for mb in plan.members if mb.node_id == r["killed"])
        ctl(plan, victim.machine.alias, "spawn", victim.node_id)
        time.sleep(8)                            # let it rejoin before the next kill
    save("failover", rows)
    outages = sorted(r["outage_ms"] for r in rows if r["outage_ms"] is not None)
    if outages:
        print("outage ms: min %d median %.0f max %d" % (outages[0], median_ms(outages),
                                                        outages[-1]))


def median_ms(values: list[int]) -> float:
    """Median of a list of milliseconds (the mean of the two middle values for an even count)."""
    ordered = sorted(values)
    mid = len(ordered) // 2
    return float(ordered[mid]) if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2


def print_sweep(rows: list[dict[str, Any]]) -> None:
    """Markdown table of a sweep."""
    print("| workers | bids/s | p50 ms | p95 ms | max ms |\n|---|---|---|---|---|")
    for r in rows:
        lat = r["latency_ms"]
        print("| %d | %.1f | %.1f | %.1f | %.1f |" % (r["workers"], r["committed_per_s"],
                                                      lat["p50"], lat["p95"], lat["max"]))


def voter_ids(plan: DeployPlan) -> str:
    """Comma separated voter ids of the deployed cluster."""
    return ",".join(mb.node_id for mb in plan.members)


def restart_killed(plan: DeployPlan, node_id: str) -> None:
    """Start a node killed by an experiment again and let it rejoin."""
    victim = next(mb for mb in plan.members if mb.node_id == node_id)
    ctl(plan, victim.machine.alias, "spawn", victim.node_id)
    time.sleep(8)


def cmd_e1(plan: DeployPlan, args: argparse.Namespace) -> None:
    """E1: a distant bidder (simulated round trip): bid latency and bids that arrive too late."""
    rows = []
    for rtt in [r for r in args.rtts.split(",") if r]:
        lat = loadgen(plan, "--sim-rtt-ms", rtt, "bids", "--workers", "1", "--duration", "8")
        probe = loadgen(plan, "--sim-rtt-ms", rtt, "deadline", "--margins", args.margins,
                        "--per-margin", str(args.per_margin))
        rows.append({"experiment": "E1", "sim_rtt_ms": float(rtt), "bids": lat,
                     "deadline": probe})
        late = ", ".join("%s ms: %s" % (r["margin_ms"], r["late_rate"]) for r in probe["rows"])
        print("rtt %s ms: bid p50 %.1f ms; late rate by margin: %s"
              % (rtt, lat["latency_ms"]["p50"], late))
    save("e1", rows)


def cmd_e2(plan: DeployPlan, args: argparse.Namespace) -> None:
    """E2: voters in one region (no delay) vs three simulated regions (delay between voters):
    commit latency (sweep) and failover. Delay rules live in memory, so they are applied again
    after a killed voter restarts; every rule is removed at the end."""
    voters = voter_ids(plan)
    rows = []
    try:
        for ms in (0, args.delay_ms):
            if ms:
                loadgen(plan, "delay", "--nodes", voters, "--ms", str(ms))
            sweep = loadgen(plan, "sweep", "--levels", args.levels, "--duration",
                            str(args.duration))
            fails = []
            for _ in range(args.runs):
                r = loadgen(plan, "failover", "--warmup", "3")
                fails.append(r)
                restart_killed(plan, r["killed"])
                if ms:
                    loadgen(plan, "delay", "--nodes", voters, "--ms", str(ms))
            rows.append({"experiment": "E2", "voter_delay_ms": ms,
                         "simulated": "regions simulated with FAULT delay_to between voters",
                         "sweep": sweep, "failover": fails})
            outages = [f["outage_ms"] for f in fails if f["outage_ms"] is not None]
            print("voter delay %d ms (round trip %d ms):" % (ms, 2 * ms))
            print_sweep(sweep)
            print("failover outages ms: %s" % outages)
    finally:
        loadgen(plan, "heal", "--nodes", voters)
    save("e2", rows)


def cmd_e3(plan: DeployPlan, args: argparse.Namespace) -> None:
    """E3: fast vs fresh reads at an edge, near and with a simulated distance to the voters."""
    voters = voter_ids(plan)
    m = plan.edge_machine(1)
    ctl(plan, m.alias, "start-edge", "e1", str(plan.edge_port(1)))
    time.sleep(12)                               # the edge registers and catches up
    rows = []
    try:
        for ms in (0, args.delay_ms):
            if ms:
                loadgen(plan, "delay", "--nodes", "e1", "--to", voters, "--ms", str(ms))
            r = loadgen(plan, "--entry", voters, "reads", "--edge", "e1", "--count",
                        str(args.count))
            rows.append({"experiment": "E3", "edge_delay_ms": ms, **r})
            print("edge delay %d ms: fast p50 %.1f ms (stale %s), fresh p50 %.1f ms (stale %s)"
                  % (ms, r["fast_ms"]["p50"], r["stale_fast_rate"], r["fresh_ms"]["p50"],
                     r["stale_fresh"]))
    finally:
        loadgen(plan, "heal", "--nodes", "e1")
        ctl(plan, m.alias, "stop-edge", "e1")
    save("e3", rows)


def cmd_e5(plan: DeployPlan, args: argparse.Namespace) -> None:
    """E5: the leader is killed just before a deadline; bids sent during the outage still count
    because the new leader's NOOP extends the auction (V14)."""
    rows = []
    for i in range(args.runs):
        r = loadgen(plan, "deadline-failover", "--lead-ms", str(args.lead_ms))
        r["experiment"] = "E5"
        rows.append(r)
        print("run %d: killed %s, valid %s, bids %s, late %s, failover extension %s"
              % (i + 1, r["killed"], r["valid"], r["bids_codes"], r["late"],
                 r["failover_extension"]))
        restart_killed(plan, r["killed"])
    save("e5", rows)


def cmd_report(_plan: DeployPlan, _args: argparse.Namespace) -> None:
    """Print markdown for everything saved so far."""
    for name in ("sweep", "fanout", "failover", "e1", "e2", "e3", "e5"):
        path = RAW / ("%s.jsonl" % name)
        if not path.exists():
            continue
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        print("\n### %s (%d rows)\n" % (name, len(rows)))
        if name == "sweep":
            print_sweep(rows)
        else:
            for r in rows:
                print("-", json.dumps(r)[:300])


def main() -> None:
    """Parse arguments and run."""
    p = argparse.ArgumentParser(description="BidRaft measurements on the svm machines")
    p.add_argument("--voters", type=int, default=3, choices=[3, 4, 5],
                   help="voter count the cluster was deployed with (recorded in the rows)")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("sweep")
    s.add_argument("--levels", default="1,2,4,8,16,32")
    s.add_argument("--duration", type=float, default=10)
    f = sub.add_parser("fanout")
    f.add_argument("--watchers", type=int, default=200)
    f.add_argument("--workers", type=int, default=4)
    f.add_argument("--duration", type=float, default=15)
    o = sub.add_parser("failover")
    o.add_argument("--runs", type=int, default=5)
    e1 = sub.add_parser("e1")
    e1.add_argument("--rtts", default="0,100,200")
    e1.add_argument("--margins", default="50,100,200,400")
    e1.add_argument("--per-margin", type=int, default=10)
    e2 = sub.add_parser("e2")
    e2.add_argument("--delay-ms", type=int, default=50)
    e2.add_argument("--levels", default="1,4,16")
    e2.add_argument("--duration", type=float, default=8)
    e2.add_argument("--runs", type=int, default=3)
    e3 = sub.add_parser("e3")
    e3.add_argument("--delay-ms", type=int, default=50)
    e3.add_argument("--count", type=int, default=100)
    e5 = sub.add_parser("e5")
    e5.add_argument("--runs", type=int, default=3)
    e5.add_argument("--lead-ms", type=int, default=400)
    sub.add_parser("report")
    args = p.parse_args()
    VOTERS[0] = args.voters
    plan = DeployPlan(voters=args.voters, keyed=deployed_keyed())
    {"sweep": cmd_sweep, "fanout": cmd_fanout, "failover": cmd_failover, "e1": cmd_e1,
     "e2": cmd_e2, "e3": cmd_e3, "e5": cmd_e5, "report": cmd_report}[args.cmd](plan, args)


if __name__ == "__main__":
    main()
