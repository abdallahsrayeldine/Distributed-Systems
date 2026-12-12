"""`tools/measure.py` E1-E5 orchestration with a fake loadgen (no ssh), and the loadgen CLI."""
from __future__ import annotations

import argparse
from typing import Any

import pytest

import tools.measure as measure
from bidraft.deploy import DeployPlan
from bidraft.loadgen.__main__ import build_parser

pytestmark = pytest.mark.unit


class Fake:
    """Records loadgen and ctl calls and answers with canned results."""

    def __init__(self, fail_on: str | None = None) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.saved: dict[str, Any] = {}
        self.fail_on = fail_on

    def loadgen(self, _plan: DeployPlan, *args: str) -> Any:
        self.calls.append(("loadgen", *args))
        cmd = next(a for a in args if not a.startswith("-") and not a[0].isdigit()
                   and a not in ("n1,n2,n3", "e1"))
        if cmd == self.fail_on:
            raise SystemExit("remote command failed")
        lat = {"p50": 10.0, "p95": 12.0, "max": 20.0}
        if cmd == "sweep":
            return [{"workers": 1, "committed_per_s": 100.0, "latency_ms": lat}]
        if cmd == "failover":
            return {"killed": "n2", "new_leader": "n1", "outage_ms": 900,
                    "server_failover_ms": 10}
        if cmd == "reads":
            return {"fast_ms": lat, "fresh_ms": lat, "stale_fast_rate": 0.1, "stale_fresh": 0}
        if cmd == "deadline":
            return {"rows": [{"margin_ms": 50, "late_rate": 0.5}]}
        if cmd == "bids":
            return {"latency_ms": lat}
        if cmd == "deadline-failover":
            return {"killed": "n1", "valid": True, "bids_codes": {"accepted": 3}, "late": 0,
                    "failover_extension": True}
        return {"ok": True}

    def ctl(self, _plan: DeployPlan, alias: str, *args: str) -> str:
        self.calls.append(("ctl", alias, *args))
        return ""

    def save(self, name: str, rows: Any) -> None:
        self.saved[name] = rows


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> Fake:
    f = Fake()
    monkeypatch.setattr(measure, "loadgen", f.loadgen)
    monkeypatch.setattr(measure, "ctl", f.ctl)
    monkeypatch.setattr(measure, "save", f.save)
    monkeypatch.setattr(measure.time, "sleep", lambda _s: None)
    return f


def ns(**kw: Any) -> argparse.Namespace:
    return argparse.Namespace(**kw)


def test_e2_applies_delays_again_after_each_restart_and_heals_at_the_end(fake: Fake) -> None:
    measure.cmd_e2(DeployPlan(), ns(delay_ms=50, levels="1", duration=1, runs=2))
    delays = [c for c in fake.calls if c[:2] == ("loadgen", "delay")]
    assert len(delays) == 1 + 2              # once at the start, again after each restart
    assert all(c[-1] == "50" for c in delays)
    assert fake.calls[-1] == ("loadgen", "heal", "--nodes", "n1,n2,n3")
    spawns = [c for c in fake.calls if c[0] == "ctl" and c[2] == "spawn"]
    assert len(spawns) == 4                  # 2 runs without delay, 2 with
    assert [r["voter_delay_ms"] for r in fake.saved["e2"]] == [0, 50]


def test_e2_heals_even_when_a_run_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    f = Fake(fail_on="failover")
    monkeypatch.setattr(measure, "loadgen", f.loadgen)
    monkeypatch.setattr(measure, "ctl", f.ctl)
    monkeypatch.setattr(measure, "save", f.save)
    with pytest.raises(SystemExit):
        measure.cmd_e2(DeployPlan(), ns(delay_ms=50, levels="1", duration=1, runs=1))
    assert f.calls[-1] == ("loadgen", "heal", "--nodes", "n1,n2,n3")


def test_e3_starts_and_stops_the_edge_and_delays_only_its_sends(fake: Fake) -> None:
    measure.cmd_e3(DeployPlan(), ns(delay_ms=50, count=5))
    assert fake.calls[0][0] == "ctl" and fake.calls[0][2:4] == ("start-edge", "e1")
    assert ("loadgen", "delay", "--nodes", "e1", "--to", "n1,n2,n3", "--ms", "50") in fake.calls
    assert fake.calls[-2] == ("loadgen", "heal", "--nodes", "e1")
    assert fake.calls[-1][2:] == ("stop-edge", "e1")
    assert [r["edge_delay_ms"] for r in fake.saved["e3"]] == [0, 50]


def test_e1_and_e5_save_labelled_rows(fake: Fake) -> None:
    measure.cmd_e1(DeployPlan(), ns(rtts="0,200", margins="50", per_margin=1))
    assert [r["sim_rtt_ms"] for r in fake.saved["e1"]] == [0.0, 200.0]
    assert ("loadgen", "--sim-rtt-ms", "200", "deadline", "--margins", "50",
            "--per-margin", "1") in fake.calls
    measure.cmd_e5(DeployPlan(), ns(runs=2, lead_ms=400))
    assert len(fake.saved["e5"]) == 2 and fake.saved["e5"][0]["experiment"] == "E5"


def test_the_loadgen_cli_knows_the_experiment_commands() -> None:
    p = build_parser()
    a = p.parse_args(["--cluster", "c.json", "--sim-rtt-ms", "100", "deadline",
                      "--margins", "50,100"])
    assert a.cmd == "deadline" and a.sim_rtt_ms == 100.0 and a.margins == "50,100"
    a = p.parse_args(["--cluster", "c.json", "delay", "--nodes", "e1", "--to", "n1", "--ms", "5"])
    assert (a.nodes, a.to, a.ms) == ("e1", "n1", 5)
    for argv in (["heal", "--nodes", "n1"], ["reads", "--edge", "e1"],
                 ["deadline-failover", "--lead-ms", "300"]):
        assert p.parse_args(["--cluster", "c.json", *argv]).cmd == argv[0]
