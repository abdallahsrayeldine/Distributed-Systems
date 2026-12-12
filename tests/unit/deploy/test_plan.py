"""The deployment plan: ports, configs and tunnels stay consistent with each other."""
from __future__ import annotations

import json
import re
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


# ------------------------------------------------------------------ zones (D35, S25)
def test_every_node_config_names_its_machine_as_zone() -> None:
    plan = DeployPlan(voters=5)
    for mb in plan.members:
        assert NodeConfig.from_dict(plan.node_config(mb)).zone == mb.machine.alias
    assert NodeConfig.from_dict(plan.edge_template(plan.machines[2])).zone == "svm-11-3"


def test_zone_rule_for_the_real_layouts() -> None:
    from bidraft.deploy.plan import zone_problems
    assert zone_problems(DeployPlan().voter_zones()) == ([], [])
    errors, warnings = zone_problems(DeployPlan(voters=4).voter_zones())
    assert errors == [] and len(warnings) == 1 and "svm-11'" in warnings[0]
    assert zone_problems(DeployPlan(voters=5).voter_zones()) == ([], [])


def test_a_zone_with_a_majority_of_voters_is_an_error() -> None:
    from bidraft.deploy.plan import zone_problems
    errors, _ = zone_problems({"n1": "a", "n2": "a", "n3": "b"})
    assert len(errors) == 1 and "majority" in errors[0]
    errors, _ = zone_problems({"n1": "a"})
    assert errors                      # one voter: its zone is the whole cluster


def test_deploy_refuses_a_bad_layout_and_warns_for_four_voters(capsys) -> None:
    from bidraft.deploy import Machine
    from tools.deploy import check_zones
    check_zones(DeployPlan(voters=4))
    assert "warning" in capsys.readouterr().err
    two = (Machine("a", "10.0.0.1", 0, "n1"), Machine("b", "10.0.0.2", 1, "n2"))
    with pytest.raises(SystemExit):
        check_zones(DeployPlan(machines=two, voters=3))


def test_every_process_gets_the_cluster_key_path_but_never_the_key() -> None:
    from bidraft.deploy.plan import KEY_FILE
    plan = DeployPlan()
    for m in plan.machines:
        for name, content in plan.files_for(m).items():
            text = json.dumps(content)
            if name.endswith(".json") and name.startswith(("n", "edge")):
                assert NodeConfig.from_dict(content).cluster_key_file == KEY_FILE, name
        ns = plan.launcher_config(m)["nodes"].get("ns")
        if ns is not None:
            assert ns["argv"][-2:] == ["--key-file", KEY_FILE]
        assert not re.search(r"[0-9a-f]{32}", text)      # no key material in any file
    assert plan.cluster_json()["key_file"] == "cluster.key"
    assert plan.cluster_json(tunnels=False)["key_file"] == "cluster.key"


def test_deploy_signs_launcher_commands_and_starts_launchers_with_the_key() -> None:
    import shlex

    from tools.deploy import START_LAUNCHER, ctl, launcher_key
    words = shlex.split(ctl(DeployPlan(), "spawn", "n1"))
    assert words[words.index("--key-file") + 1] == "conf/cluster.key"
    start = START_LAUNCHER.format(py="python3", port=1, key=launcher_key(DeployPlan()))
    assert "--key-file conf/cluster.key" in start


def test_cluster_file_key_paths_are_relative_to_the_file(tmp_path: Path) -> None:
    from bidraft.transport.auth import write_key
    write_key(tmp_path / "cluster.key")
    (tmp_path / "cluster.json").write_text(json.dumps(
        {"nodes": {"n1": {"host": "h", "port": 1}}, "key_file": "cluster.key"}),
        encoding="utf-8")
    c = Cluster.load(tmp_path / "cluster.json")
    assert Path(c.key_file or "") == tmp_path / "cluster.key"
    assert c.authenticator() is not None
    (tmp_path / "plain.json").write_text(json.dumps({"nodes": {}}), encoding="utf-8")
    assert Cluster.load(tmp_path / "plain.json").authenticator() is None


class FakeRunner:
    """Answers LIST like a launcher from before S27: only unsigned calls get a reply."""

    def __init__(self) -> None:
        """No commands yet."""
        self.scripts: list[str] = []

    def remote(self, m: Any, script: str, check: bool = True) -> str:
        """Record the command; reply to unsigned LIST only."""
        self.scripts.append(script)
        if script.endswith(" list") and "--key-file" not in script:
            return json.dumps({"ok": True, "data": {"nodes": [{"node_id": "n1"}]}})
        return "Traceback: TimeoutError"


def test_down_stops_a_launcher_from_before_s27_without_the_key() -> None:
    from tools.deploy import cmd_down
    plan = DeployPlan()
    r = FakeRunner()
    cmd_down(plan, r)                                     # type: ignore[arg-type]
    kills = [s for s in r.scripts if "launcher.ctl" in s and " kill " in s]
    assert len(kills) == len(plan.machines)
    assert all("--key-file" not in s and s.endswith("kill n1") for s in kills)


class RecordingRunner:
    """Records every command; answers nothing."""

    dry_run = True

    def __init__(self) -> None:
        self.scripts: list[str] = []

    def remote(self, m: Any, script: str, check: bool = True) -> str:
        self.scripts.append(script)
        return ""

    def run(self, cmd: list[str], check: bool = True, quiet: bool = False) -> str:
        self.scripts.append(" ".join(cmd))
        return ""


def test_a_no_key_plan_has_no_key_anywhere() -> None:
    plan = DeployPlan(keyed=False)
    for m in plan.machines:
        for name, content in plan.files_for(m).items():
            assert "key" not in json.dumps(content), name
    assert "key_file" not in plan.cluster_json()


def test_no_key_deploy_neither_copies_a_key_nor_signs(monkeypatch: pytest.MonkeyPatch,
                                                      tmp_path: Path) -> None:
    import tools.deploy as deploy
    monkeypatch.setattr(deploy, "GENERATED", tmp_path)
    monkeypatch.setattr(deploy, "KEY", tmp_path / "cluster.key")
    plan = DeployPlan(keyed=False, autoscale={"enabled": False})
    r = RecordingRunner()
    deploy.cmd_sync(plan, r)                              # type: ignore[arg-type]
    deploy.cmd_up(plan, r)                                # type: ignore[arg-type]
    assert not (tmp_path / "cluster.key").exists()
    assert r.scripts and not any("cluster.key" in s for s in r.scripts)


def test_down_signs_first_even_on_a_no_key_plan() -> None:
    from tools.deploy import cmd_down
    r = RecordingRunner()
    cmd_down(DeployPlan(keyed=False), r)                  # type: ignore[arg-type]
    lists = [s for s in r.scripts if s.endswith(" list")]
    assert "--key-file" in lists[0] and "--key-file" not in lists[1]
