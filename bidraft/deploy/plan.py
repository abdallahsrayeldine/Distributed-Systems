"""The deployment plan: which process runs where, with which ports, configs and tunnels.

Layout on every svm machine (all relative to `~/bidraft`, the working directory of every process;
no root needed, ports only in 47001-47099, brief and D24):

    code/   the repository (a tar of `git archive HEAD`), put on PYTHONPATH
    conf/   generated configs: <node>.json, edge-template.json, launcher.json
    data/   one directory per node (Raft log, meta, events); local disk, never NFS
    run/    launcher pidfiles and process output

Ports per machine: node 47001, name server 47002 (svm-11 only), launcher 47003, edge node eN on
47010+N (placed on machine (N-1) mod 3, so a client can compute where an edge runs). The laptop
reaches everything through SSH tunnels: local port = 47100 + 100 * machine index + (remote - 47000),
e.g. n1 on svm-11 is 127.0.0.1:47101 and the launcher of svm-11-2 is 127.0.0.1:47203.

Zones (D35, S25): every node's config carries `zone` = the alias of its machine, so a zone is one
svm machine. The three VMs may share hardware, so this is a label for the placement rule, not a
proven independent failure domain. `zone_problems` checks a voter layout against it.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

NODE_PORT = 47001
NS_PORT = 47002
LAUNCHER_PORT = 47003
EDGE_PORT_BASE = 47010
TUNNEL_BASE = 47100
MAX_EDGES = 6
EXTRA_VOTER_PORT_BASE = 47020   # n4 -> 47021, n5 -> 47022 (4 and 5 voter runs)
MAX_VOTERS = 5


@dataclass(frozen=True)
class Machine:
    """One svm machine: its ssh alias (from the user's ssh config), address and voter id."""

    alias: str
    host: str
    index: int
    node_id: str


@dataclass(frozen=True)
class Member:
    """One voter process: its id, the machine it runs on and its port there."""

    node_id: str
    machine: Machine
    port: int


DEFAULT_MACHINES = (
    Machine("svm-11", "128.214.11.91", 0, "n1"),
    Machine("svm-11-2", "128.214.9.25", 1, "n2"),
    Machine("svm-11-3", "128.214.9.26", 2, "n3"),
)

RAFT = {"heartbeat_ms": 100, "election_timeout_min_ms": 500, "election_timeout_max_ms": 1000}


def zone_problems(voter_zones: Mapping[str, str]) -> tuple[list[str], list[str]]:
    """`(errors, warnings)` for a voter layout `{voter id: zone}` (D35, S25).

    Error: one zone holds a majority of the voters, so losing that zone always stops the
    cluster. Warning: losing some zone leaves fewer voters than a quorum (the 4-voter layout,
    zones 2/1/1), so one zone failure can still stop it. 3 voters 1/1/1 and 5 voters 2/2/1 pass.
    """
    errors: list[str] = []
    warnings: list[str] = []
    total = len(voter_zones)
    quorum = total // 2 + 1
    for zone, count in sorted(Counter(voter_zones.values()).items()):
        if count >= quorum:
            errors.append("zone %r holds %d of %d voters (a majority): losing it stops the "
                          "cluster" % (zone, count, total))
        elif total - count < quorum:
            warnings.append("losing zone %r (%d of %d voters) leaves %d, below the quorum of %d"
                            % (zone, count, total, total - count, quorum))
    return errors, warnings


class DeployPlan:
    """Everything derived from the machine list."""

    def __init__(self, machines: tuple[Machine, ...] = DEFAULT_MACHINES, python: str = "python3",
                 autoscale: dict[str, Any] | None = None, voters: int = 3) -> None:
        """`autoscale` overrides thresholds (the demo lowers `sustain_s` and `high`).

        `voters` is 3 (one per machine) up to 5: voters n4 and n5 run as additional processes
        on the first machines, on their own ports (the voter set is config-driven, D28).
        """
        if not len(machines) <= voters <= MAX_VOTERS:
            raise ValueError("voters must be between %d and %d" % (len(machines), MAX_VOTERS))
        self.machines = machines
        self.voters = voters
        self.members: list[Member] = [Member(m.node_id, m, NODE_PORT) for m in machines]
        for k in range(len(machines) + 1, voters + 1):
            self.members.append(Member("n%d" % k, machines[(k - 1 - len(machines)) % len(machines)],
                                       EXTRA_VOTER_PORT_BASE + k - len(machines)))
        self.python = python
        self.autoscale = autoscale or {}
        self.ns_machine = machines[0]

    # ------------------------------------------------------------------ ports

    def local_port(self, machine: Machine, remote_port: int) -> int:
        """Laptop-side tunnel port for `remote_port` on `machine`."""
        return TUNNEL_BASE + 100 * machine.index + (remote_port - 47000)

    def edge_machine(self, n: int) -> Machine:
        """Machine that hosts edge node `e<n>` (n starts at 1)."""
        return self.machines[(n - 1) % len(self.machines)]

    def edge_port(self, n: int) -> int:
        """Remote port of edge node `e<n>`."""
        return EDGE_PORT_BASE + n

    # ------------------------------------------------------------------ configs

    def voter_zones(self) -> dict[str, str]:
        """`{voter id: zone}` of this plan (zone = machine alias)."""
        return {mb.node_id: mb.machine.alias for mb in self.members}

    def members_on(self, machine: Machine) -> list[Member]:
        """The voter processes that run on `machine`."""
        return [mb for mb in self.members if mb.machine == machine]

    def _base(self, node_id: str, role: str, machine: Machine, port: int) -> dict[str, Any]:
        """Config keys common to voters and edge nodes."""
        return {
            "id": node_id, "role": role, "host": machine.host, "bind_host": "0.0.0.0",
            "port": port, "data_dir": "data/%s" % node_id,
            "name_server": {"host": self.ns_machine.host, "port": NS_PORT},
            "expected_voters": self.voters, "raft": dict(RAFT), "heartbeat_s": 2.0,
            "zone": machine.alias,
        }

    def node_config(self, who: Machine | Member) -> dict[str, Any]:
        """Voter config of a member (or the first voter of a machine); includes the autoscaler."""
        member = who if isinstance(who, Member) else self.members_on(who)[0]
        cfg = self._base(member.node_id, "voter", member.machine, member.port)
        autoscale: dict[str, Any] = {
            "enabled": True, "high": 50, "low": 5, "sustain_s": 20, "cooldown_s": 20,
            "max_edges": MAX_EDGES,
            "launchers": [{"host": m.host, "port": LAUNCHER_PORT} for m in self.machines],
            "edge_port_base": EDGE_PORT_BASE,
        }
        autoscale.update(self.autoscale)
        cfg["autoscale"] = autoscale
        return cfg

    def edge_template(self, machine: Machine) -> dict[str, Any]:
        """Template the launcher of `machine` starts edge nodes from (id, port, dir overridden)."""
        return self._base("e0", "edge", machine, 1)

    def launcher_config(self, machine: Machine) -> dict[str, Any]:
        """Launcher config: its voter, the name server (on svm-11) and the edge template."""
        env = {"PYTHONPATH": "code"}
        nodes: dict[str, Any] = {
            mb.node_id: {"argv": [self.python, "-m", "bidraft.node", "--config",
                                  "conf/%s.json" % mb.node_id], "env": env}
            for mb in self.members_on(machine)}
        if machine == self.ns_machine:
            nodes["ns"] = {"argv": [self.python, "-m", "bidraft.naming", "--host", "0.0.0.0",
                                    "--port", str(NS_PORT), "--heartbeat-interval", "2"],
                           "env": env}
        edge_argv = [self.python, "-m", "bidraft.node", "--config", "conf/edge-template.json",
                     "--id", "{node_id}", "--port", "{port}", "--data-dir", "data/{node_id}"]
        return {"run_dir": "../run", "nodes": nodes, "edge_argv": edge_argv,
                "edge_env": {"PYTHONPATH": "code"}}

    def files_for(self, machine: Machine) -> dict[str, dict[str, Any]]:
        """`{relative path under conf/: json content}` for one machine."""
        files = {"%s.json" % mb.node_id: self.node_config(mb) for mb in self.members_on(machine)}
        return {
            **files,
            "edge-template.json": self.edge_template(machine),
            "launcher.json": self.launcher_config(machine),
            "cluster-remote.json": self.cluster_json(tunnels=False),
        }

    # ------------------------------------------------------------------ laptop side

    def cluster_json(self, tunnels: bool = True) -> dict[str, Any]:
        """`cluster.json` for the CLI, dashboard and load generator.

        With `tunnels` (the laptop) every entry also carries its local tunnel address; without
        (a client running on an svm machine) the real addresses are used.
        """
        def entry(m: Machine, port: int, **extra: Any) -> dict[str, Any]:
            out: dict[str, Any] = {"host": m.host, "port": port, **extra}
            if tunnels:
                out["local"] = "127.0.0.1:%d" % self.local_port(m, port)
            return out

        nodes: dict[str, Any] = {mb.node_id: entry(mb.machine, mb.port, machine=mb.machine.alias)
                                 for mb in self.members}
        for n in range(1, MAX_EDGES + 1):
            m = self.edge_machine(n)
            nodes["e%d" % n] = entry(m, self.edge_port(n), edge=True, machine=m.alias)
        return {
            "nodes": nodes,
            "name_server": entry(self.ns_machine, NS_PORT),
            "launchers": {m.alias: entry(m, LAUNCHER_PORT) for m in self.machines},
        }

    def tunnel_forwards(self, machine: Machine) -> list[tuple[int, int]]:
        """`(local_port, remote_port)` pairs to forward to `machine` (127.0.0.1 on its side)."""
        remote = [mb.port for mb in self.members_on(machine)] + [LAUNCHER_PORT]
        if machine == self.ns_machine:
            remote.append(NS_PORT)
        remote += [self.edge_port(n) for n in range(1, MAX_EDGES + 1)
                   if self.edge_machine(n) == machine]
        return [(self.local_port(machine, r), r) for r in remote]

    def tunnel_command(self, machine: Machine) -> list[str]:
        """The ssh command that holds all tunnels to `machine` (uses the user's ssh config)."""
        cmd = ["ssh", "-N", "-o", "ExitOnForwardFailure=yes", "-o", "ServerAliveInterval=15",
               "-o", "BatchMode=yes"]
        for local, remote in self.tunnel_forwards(machine):
            cmd += ["-L", "127.0.0.1:%d:127.0.0.1:%d" % (local, remote)]
        return [*cmd, machine.alias]
