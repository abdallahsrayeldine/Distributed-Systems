"""The deployment plan: ports, configs and tunnels stay consistent with each other."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.deploy import DEFAULT_MACHINES, DeployPlan
from bidraft.launcher.launcher import Launcher
from bidraft.node.config import NodeConfig

pytestmark = pytest.mark.unit


def test_every_generated_node_config_is_valid_and_has_its_own_identity() -> None:
    plan = DeployPlan()
    ids = set()
    for m in plan.machines:
        cfg = NodeConfig.from_dict(plan.node_config(m))
        assert cfg.id == m.node_id and cfg.host == m.host and cfg.port == 47001
        assert cfg.expected_voters == 3 and cfg.name_server == {"host": "128.214.11.91",
                                                                "port": 47002}
        ids.add(cfg.id)
    assert ids == {"n1", "n2", "n3"}
    edge = NodeConfig.from_dict(plan.edge_template(plan.machines[1]))
    assert edge.is_edge


def test_ports_stay_inside_the_allowed_range_and_do_not_collide() -> None:
    plan = DeployPlan()
    for m in plan.machines:
        remote = [r for _l, r in plan.tunnel_forwards(m)]
        assert all(47001 <= r <= 47099 for r in remote) and len(set(remote)) == len(remote)
    locals_ = [local for m in plan.machines for local, _r in plan.tunnel_forwards(m)]
    assert len(set(locals_)) == len(locals_)
    assert plan.local_port(plan.machines[0], 47001) == 47101
    assert plan.local_port(plan.machines[1], 47003) == 47203


def test_edges_are_placed_round_robin_and_the_cluster_file_matches() -> None:
    plan = DeployPlan()
    assert [plan.edge_machine(n).alias for n in (1, 2, 3, 4)] == [
        "svm-11", "svm-11-2", "svm-11-3", "svm-11"]
    cluster = plan.cluster_json()
    c = Cluster(cluster["nodes"], cluster["name_server"], cluster["launchers"])
    assert c.resolve("n1") == ("127.0.0.1", 47101)
    assert c.resolve("e2") == ("127.0.0.1", 47212)       # edge 2 on svm-11-2, remote port 47012
    assert c.launcher_addr("svm-11-3") == ("127.0.0.1", 47303)
    assert c.name_server_addr() == ("127.0.0.1", 47102)
    json.dumps(cluster)                                   # serialisable


def test_remote_cluster_file_has_no_tunnel_addresses() -> None:
    remote = DeployPlan().cluster_json(tunnels=False)
    assert all("local" not in e for e in remote["nodes"].values())
    assert "local" not in remote["name_server"]
    assert Cluster(remote["nodes"]).resolve("n2") == ("128.214.9.25", 47001)


def test_launcher_config_starts_the_voter_and_only_svm11_runs_the_name_server() -> None:
    plan = DeployPlan()
    first, second = plan.launcher_config(plan.machines[0]), plan.launcher_config(plan.machines[1])
    assert set(first["nodes"]) == {"n1", "ns"} and set(second["nodes"]) == {"n2"}
    assert "{node_id}" in first["edge_argv"] and "{port}" in first["edge_argv"]
    assert first["nodes"]["n1"]["env"]["PYTHONPATH"] == "code"
    assert "-I" not in first["edge_argv"]                  # the package is not pip-installed there


def test_launcher_from_config_builds_edge_specs_with_the_pythonpath(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    plan = DeployPlan()
    conf = tmp_path / "conf"
    conf.mkdir()
    (conf / "launcher.json").write_text(json.dumps(plan.launcher_config(plan.machines[0])))
    launcher = Launcher.from_config(conf / "launcher.json")
    assert set(launcher.specs) == {"n1", "ns"} and launcher.run_dir.name == "run"
    started: list[Any] = []
    monkeypatch.setattr("bidraft.launcher.launcher.procs.spawn",
                        lambda spec, run_dir: started.append(spec) or 4242)
    assert launcher.start_edge("e1", 47011)["ok"]
    spec = started[0]
    assert spec.env == {"PYTHONPATH": "code"}
    assert spec.argv[spec.argv.index("--id") + 1] == "e1"
    assert spec.argv[spec.argv.index("--port") + 1] == "47011"
    assert spec.argv[spec.argv.index("--data-dir") + 1] == "data/e1"


def test_tunnel_command_uses_the_alias_and_never_a_password() -> None:
    plan = DeployPlan()
    cmd = plan.tunnel_command(plan.machines[0])
    assert cmd[0] == "ssh" and cmd[-1] == "svm-11" and "BatchMode=yes" in cmd
    assert "127.0.0.1:47101:127.0.0.1:47001" in cmd
    assert "-i" not in cmd and not any("pass" in part.lower() for part in cmd)


def test_default_machines_match_the_documented_hosts() -> None:
    assert [(m.alias, m.host) for m in DEFAULT_MACHINES] == [
        ("svm-11", "128.214.11.91"), ("svm-11-2", "128.214.9.25"), ("svm-11-3", "128.214.9.26")]


def test_five_voters_place_two_extra_voters_on_the_first_machines() -> None:
    plan = DeployPlan(voters=5)
    assert [m.node_id for m in plan.members] == ["n1", "n2", "n3", "n4", "n5"]
    n4, n5 = plan.members[3], plan.members[4]
    assert (n4.machine, n5.machine) == (plan.machines[0], plan.machines[1])
    assert (n4.port, n5.port) == (47021, 47022)
    for member in plan.members:
        cfg = NodeConfig.from_dict(plan.node_config(member))
        assert cfg.id == member.node_id and cfg.port == member.port
        assert cfg.expected_voters == 5 and cfg.role == "voter"


def test_extra_voters_get_a_config_file_a_launcher_entry_a_cluster_entry_and_a_tunnel() -> None:
    plan = DeployPlan(voters=4)
    first = plan.machines[0]
    assert "n4.json" in plan.files_for(first) and "n4.json" not in plan.files_for(plan.machines[1])
    assert set(plan.launcher_config(first)["nodes"]) == {"n1", "n4", "ns"}
    cluster = plan.cluster_json()
    assert cluster["nodes"]["n4"]["port"] == 47021 and cluster["nodes"]["n4"]["machine"] == "svm-11"
    assert cluster["nodes"]["n4"]["local"] == "127.0.0.1:47121"
    assert (47121, 47021) in plan.tunnel_forwards(first)


def test_three_voters_remain_the_default_and_other_counts_are_refused() -> None:
    assert [m.node_id for m in DeployPlan().members] == ["n1", "n2", "n3"]
    default = DeployPlan()
    assert NodeConfig.from_dict(default.node_config(default.members[0])).expected_voters == 3
    with pytest.raises(ValueError):
        DeployPlan(voters=2)
    with pytest.raises(ValueError):
        DeployPlan(voters=8)
