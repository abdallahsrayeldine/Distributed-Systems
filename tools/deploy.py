"""Deploy and operate BidRaft on the three svm machines from the laptop (keys only, no passwords).

Role: thin driver around ssh/scp using the aliases in the user's `~/.ssh/config` (BatchMode, so it
never prompts and never sees a password). All configuration comes from `bidraft.deploy.DeployPlan`.
Everything lives under `~/bidraft` on each machine; `clean` removes only that directory.

    python tools/deploy.py sync        # tar HEAD, copy to every machine, write the configs
    python tools/deploy.py up          # start launchers, then name server and voters
    python tools/deploy.py status      # launcher LIST of every machine
    python tools/deploy.py tunnels     # keep the SSH tunnels open (foreground, Ctrl+C to stop)
    python tools/deploy.py down        # kill nodes and launchers
    python tools/deploy.py check       # copy every node's data here and run the invariant checker
    python tools/deploy.py clean       # remove ~/bidraft (after `down`)
Add `--dry-run` to print the commands instead of running them, `--demo` for demo autoscale
thresholds (high 6 watchers, sustain 4 s).
"""
from __future__ import annotations

import argparse
import io
import json
import shlex
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from bidraft.deploy import DeployPlan, Machine  # noqa: E402
from bidraft.deploy.plan import KEY_FILE, LAUNCHER_PORT, zone_problems  # noqa: E402
from bidraft.launcher.launcher import valid_node_id  # noqa: E402
from bidraft.transport.auth import write_key  # noqa: E402

SSH = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15"]
DEMO_AUTOSCALE = {"high": 6, "low": 1, "sustain_s": 4, "cooldown_s": 6}
GENERATED = ROOT / "deploy" / "generated"
KEY = GENERATED / "cluster.key"     # git-ignored; created once, never overwritten


class Runner:
    """Runs (or prints) commands."""

    def __init__(self, dry_run: bool) -> None:
        """`dry_run` prints instead of running."""
        self.dry_run = dry_run

    def run(self, cmd: list[str], check: bool = True, quiet: bool = False) -> str:
        """Run a command and return stdout."""
        if self.dry_run:
            print("DRY-RUN:", " ".join(cmd))
            return ""
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if not quiet and proc.stdout.strip():
            print(proc.stdout.rstrip())
        if proc.returncode != 0:
            print(proc.stderr.rstrip(), file=sys.stderr)
            if check:
                raise SystemExit("command failed (%d): %s" % (proc.returncode, " ".join(cmd[:4])))
        return proc.stdout

    def remote(self, m: Machine, script: str, check: bool = True) -> str:
        """Run a shell snippet in `~/bidraft` on machine `m`."""
        return self.run([*SSH, m.alias, "cd ~/bidraft 2>/dev/null || exit 3; " + script],
                        check=check)


def ctl(plan: DeployPlan, *args: str, signed: bool | None = None) -> str:
    """The remote command line of the launcher control CLI: signed with the cluster key on a keyed
    plan, unless `signed=False` (used by `down` for a launcher started without a key)."""
    key = "--key-file %s " % KEY_FILE if (plan.keyed if signed is None else signed) else ""
    return "PYTHONPATH=code %s -m bidraft.launcher.ctl --port %d %s%s" % (
        plan.python, LAUNCHER_PORT, key, " ".join(shlex.quote(a) for a in args))


def listed_names(out: str) -> list[str] | None:
    """Node names in a launcher LIST reply printed by ctl, or None if it is not one."""
    try:
        return [str(n["node_id"]) for n in json.loads(out)["data"]["nodes"]]
    except (ValueError, KeyError, TypeError):
        return None


def safe_names(names: list[str]) -> list[str]:
    """Keep only plain node names: they come from a launcher reply and go into a shell command."""
    return [n for n in names if valid_node_id(n)]


def check_zones(plan: DeployPlan) -> None:
    """Refuse a layout where one zone holds a majority of voters; warn when losing one zone can
    still stop the cluster."""
    errors, warnings = zone_problems(plan.voter_zones())
    for w in warnings:
        print("warning:", w, file=sys.stderr)
    if errors:
        raise SystemExit("refusing this voter layout: " + "; ".join(errors))


def cmd_files(plan: DeployPlan) -> None:
    """Write the generated configs and cluster.json under deploy/generated/."""
    check_zones(plan)
    for m in plan.machines:
        out = GENERATED / m.alias
        out.mkdir(parents=True, exist_ok=True)
        for name, content in plan.files_for(m).items():
            (out / name).write_text(json.dumps(content, indent=2) + "\n", encoding="utf-8")
    (GENERATED / "cluster.json").write_text(json.dumps(plan.cluster_json(), indent=2) + "\n",
                                            encoding="utf-8")
    if plan.keyed:
        write_key(KEY)
        print("wrote", GENERATED, "(cluster key: %s, keep it private)" % KEY.name)
    else:
        print("wrote", GENERATED, "(no cluster key: --no-key baseline, nothing is signed)")


def cmd_sync(plan: DeployPlan, r: Runner) -> None:
    """Ship HEAD and the configs to every machine."""
    cmd_files(plan)
    with tempfile.TemporaryDirectory() as tmp:
        tar = Path(tmp) / "code.tar.gz"
        r.run(["git", "-C", str(ROOT), "archive", "--format=tar.gz", "-o", str(tar), "HEAD"])
        for m in plan.machines:
            r.run([*SSH, m.alias, "mkdir -p ~/bidraft/conf ~/bidraft/data ~/bidraft/run "
                   "&& rm -rf ~/bidraft/code && mkdir ~/bidraft/code"])
            scp = ["scp", "-q", "-o", "BatchMode=yes"]
            if not r.dry_run:
                r.run([*scp, str(tar), "%s:bidraft/code.tar.gz" % m.alias])
            r.remote(m, "tar xzf code.tar.gz -C code && rm code.tar.gz")
            for f in sorted((GENERATED / m.alias).iterdir()) if not r.dry_run else []:
                r.run([*scp, str(f), "%s:bidraft/conf/%s" % (m.alias, f.name)])
            if plan.keyed:
                # the key file exists with mode 600 before scp writes into it (never readable
                # by others)
                r.remote(m, "umask 077 && touch %s && chmod 600 %s" % (KEY_FILE, KEY_FILE))
                if not r.dry_run:
                    r.run([*scp, str(KEY), "%s:bidraft/%s" % (m.alias, KEY_FILE)])
                r.remote(m, "chmod 600 %s" % KEY_FILE)
            print("synced", m.alias)


START_LAUNCHER = (
    "mkdir -p run data; "
    "if [ -f run/launcher.pid ] && grep -q bidraft.launcher /proc/$(cat run/launcher.pid)/cmdline "
    "2>/dev/null; then echo launcher-already-running; else "
    "PYTHONPATH=code setsid nohup {py} -m bidraft.launcher --config conf/launcher.json "
    "--port {port} {key}"
    "> run/launcher.out 2>&1 < /dev/null & echo $! > run/launcher.pid; "
    "sleep 1; echo launcher-started; fi"
)
STOP_LAUNCHER = (
    "if [ -f run/launcher.pid ]; then pid=$(cat run/launcher.pid); "
    "if grep -q bidraft.launcher /proc/$pid/cmdline 2>/dev/null; then kill $pid; "
    "echo launcher-stopped; fi; rm -f run/launcher.pid; fi"
)


def cmd_up(plan: DeployPlan, r: Runner) -> None:
    """Start launchers, then the name server (svm-11) and the voters."""
    check_zones(plan)
    for m in plan.machines:
        r.remote(m, START_LAUNCHER.format(py=plan.python, port=LAUNCHER_PORT,
                                          key=launcher_key(plan)))
    r.remote(plan.ns_machine, ctl(plan, "spawn", "ns"))
    for mb in plan.members:
        r.remote(mb.machine, ctl(plan, "spawn", mb.node_id))


def launcher_key(plan: DeployPlan) -> str:
    """The launcher's key option (empty on a `--no-key` plan)."""
    return "--key-file %s " % KEY_FILE if plan.keyed else ""


def cmd_status(plan: DeployPlan, r: Runner) -> None:
    """Print what every launcher manages."""
    for m in plan.machines:
        print("==", m.alias)
        r.remote(m, ctl(plan, "list"), check=False)


def cmd_down(plan: DeployPlan, r: Runner) -> None:
    """Stop every managed process (edges included), then the launchers."""
    for m in plan.machines:
        signed = True
        # signed first whatever the plan says: the running launchers may come from a keyed
        # deployment even when this one is --no-key
        names = listed_names(r.remote(m, ctl(plan, "list", signed=True), check=False))
        if names is None:
            # a launcher (or ctl) started without a key: its replies are unsigned, so the
            # signed call fails; stop it once without the key
            signed = False
            names = listed_names(r.remote(m, ctl(plan, "list", signed=False), check=False))
        for name in safe_names(names or []):
            r.remote(m, ctl(plan, "kill", name, signed=signed), check=False)
        r.remote(m, STOP_LAUNCHER, check=False)


def cmd_clean(plan: DeployPlan, r: Runner) -> None:
    """Remove ~/bidraft (data too)."""
    for m in plan.machines:
        r.run([*SSH, m.alias, "rm -rf ~/bidraft"], check=False)
        print("cleaned", m.alias)


def tar_failed(returncode: int, data: bytes) -> bool:
    """True if a `tar` of a live data directory really failed (status 1 = a file grew: fine)."""
    return returncode > 1 or not data


def collect_data(plan: DeployPlan, dest: str) -> None:
    """Copy the data directory of every voter from its machine into `dest` (one folder each)."""
    for mb in plan.members:
        proc = subprocess.run([*SSH, mb.machine.alias,
                               "tar -C ~/bidraft/data -cf - %s" % mb.node_id],
                              capture_output=True, check=False)
        if tar_failed(proc.returncode, proc.stdout):
            raise SystemExit("could not read the data of %s: %s"
                             % (mb.node_id, proc.stderr.decode(errors="replace")[:200]))
        with tarfile.open(fileobj=io.BytesIO(proc.stdout)) as tar:
            tar.extractall(dest, filter="data")


def cmd_check(plan: DeployPlan, r: Runner) -> int:
    """Copy the data directory of every voter to the laptop and run the invariant checker."""
    with tempfile.TemporaryDirectory(prefix="bidraft-check-") as tmp:
        collect_data(plan, tmp)
        return subprocess.run([sys.executable, "-m", "bidraft.checker", tmp], cwd=ROOT,
                              check=False).returncode


def cmd_tunnels(plan: DeployPlan) -> None:
    """Hold all SSH tunnels open until Ctrl+C."""
    procs = [subprocess.Popen(plan.tunnel_command(m)) for m in plan.machines]
    print("tunnels open; use", GENERATED / "cluster.json", "(Ctrl+C to close)")
    try:
        for p in procs:
            p.wait()
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            p.terminate()


def main() -> None:
    """Parse arguments and run the chosen step."""
    p = argparse.ArgumentParser(description="Deploy BidRaft to the svm machines")
    p.add_argument("cmd", choices=["files", "sync", "up", "status", "tunnels", "down", "check",
                                   "clean"])
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--demo", action="store_true", help="demo autoscale thresholds")
    p.add_argument("--voters", type=int, default=3, choices=[3, 4, 5],
                   help="number of voters (4 and 5 add voters n4, n5 on the first machines)")
    p.add_argument("--no-autoscale", action="store_true",
                   help="disable the autoscaler (clean measurements)")
    p.add_argument("--no-key", action="store_true",
                   help="deploy without the cluster key (baseline measurement only: "
                        "nothing is signed)")
    args = p.parse_args()
    autoscale = DEMO_AUTOSCALE if args.demo else None
    if args.no_autoscale:
        autoscale = {"enabled": False}
    plan = DeployPlan(autoscale=autoscale, voters=args.voters, keyed=not args.no_key)
    runner = Runner(args.dry_run)
    if args.cmd == "files":
        cmd_files(plan)
    elif args.cmd == "sync":
        cmd_sync(plan, runner)
    elif args.cmd == "up":
        cmd_up(plan, runner)
    elif args.cmd == "status":
        cmd_status(plan, runner)
    elif args.cmd == "tunnels":
        cmd_tunnels(plan)
    elif args.cmd == "down":
        cmd_down(plan, runner)
    elif args.cmd == "check":
        sys.exit(cmd_check(plan, runner))
    else:
        cmd_clean(plan, runner)


if __name__ == "__main__":
    main()
