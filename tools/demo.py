"""Run the scripted demo against the deployed cluster from the laptop (through the SSH tunnels).

    python tools/deploy.py tunnels &               # keep the tunnels open
    python tools/demo.py                           # every step, checker after each failure step
    python tools/demo.py --steps ready,bid,kill    # chosen steps
    python tools/demo.py --autoscale               # include the edge-scaling step (cluster
                                                   # deployed with `deploy.py up --demo`)
Exit code 0 when every step passed. Needs only the SSH key setup of `tools/deploy.py`.
"""
from __future__ import annotations

import argparse
import asyncio
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from bidraft.checker.checks import check  # noqa: E402
from bidraft.checker.loader import load_run  # noqa: E402
from bidraft.cli.cluster import Cluster  # noqa: E402
from bidraft.demo import DemoEnv, run_steps  # noqa: E402
from bidraft.demo.ops import LauncherOps  # noqa: E402
from bidraft.deploy import DeployPlan  # noqa: E402
from bidraft.state_machine import AuctionState  # noqa: E402
from tools.deploy import collect_data  # noqa: E402


async def checker_over_ssh(plan: DeployPlan) -> str:
    """Copy the voters' data here and run the invariant checker; "" when all invariants hold."""
    def work() -> str:
        with tempfile.TemporaryDirectory(prefix="bidraft-demo-") as tmp:
            try:
                collect_data(plan, tmp)
            except SystemExit as exc:            # a failed copy fails the step, not the process
                raise AssertionError(str(exc)) from exc
            logs, commit = load_run(Path(tmp))
            report = check(logs, commit, None, AuctionState)
            return "" if report.ok else "; ".join(str(v) for v in report.violations)
    return await asyncio.get_running_loop().run_in_executor(None, work)


async def main_async(args: argparse.Namespace) -> int:
    """Build the environment and run the steps."""
    plan = DeployPlan(voters=args.voters)
    cluster = Cluster.load(Path(args.cluster))
    ops = LauncherOps(cluster)
    kill, spawn, stop_ns, start_ns = ops.hooks()
    voters = [mb.node_id for mb in plan.members]
    env = DemoEnv(cluster=cluster, voters=voters, kill=kill, spawn=spawn,
                  check=lambda: checker_over_ssh(plan), stop_ns=stop_ns, start_ns=start_ns,
                  auction_s=args.auction_s, autoscale=args.autoscale)
    names = args.steps.split(",") if args.steps else None
    try:
        results = await run_steps(env, names, keep_going=args.keep_going)
    finally:
        await ops.close()
    print("\nRESULT")
    for r in results:
        print("  %-10s %-6s %5.1f s  %s"
              % (r.name, "ok" if r.ok else "FAILED", r.seconds, r.detail))
    return 0 if results and all(r.ok for r in results) else 1


def main() -> None:
    """Parse arguments and run."""
    p = argparse.ArgumentParser(description="Run the BidRaft demo steps against the cluster")
    p.add_argument("--cluster", default=str(ROOT / "deploy" / "generated" / "cluster.json"))
    p.add_argument("--steps", help="comma-separated step names (default: all)")
    p.add_argument("--auction-s", type=float, default=75.0, help="length of demo auctions")
    p.add_argument("--voters", type=int, default=3, choices=[3, 4, 5],
                   help="how many voters the cluster was deployed with")
    p.add_argument("--keep-going", action="store_true", help="continue after a failed step")
    p.add_argument("--autoscale", action="store_true",
                   help="the cluster runs the demo autoscaler thresholds: include `edges`")
    sys.exit(asyncio.run(main_async(p.parse_args())))


if __name__ == "__main__":
    main()
