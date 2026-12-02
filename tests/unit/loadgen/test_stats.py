"""Summary statistics of the load generator use exact nearest-rank percentiles."""
from __future__ import annotations

import pytest

from bidraft.loadgen.__main__ import build_parser
from bidraft.loadgen.stats import summarize

pytestmark = pytest.mark.unit


def test_summarize_exact_percentiles() -> None:
    s = summarize([float(i) for i in range(1, 101)])
    assert s["count"] == 100 and s["p50"] == 50.0 and s["p95"] == 95.0 and s["max"] == 100.0
    assert s["mean"] == 50.5


def test_summarize_empty_has_no_numbers() -> None:
    assert summarize([]) == {"count": 0, "p50": None, "p95": None, "max": None, "mean": None}


def test_command_line_shapes() -> None:
    p = build_parser()
    a = p.parse_args(["--cluster", "c.json", "sweep", "--levels", "1,2", "--duration", "3"])
    assert a.cmd == "sweep" and a.levels == "1,2"
    a = p.parse_args(["--cluster", "c.json", "watch", "--nodes", "n1,e1"])
    assert a.watchers == 100 and a.nodes == "n1,e1"
    with pytest.raises(SystemExit):
        p.parse_args(["--cluster", "c.json", "failover"])      # --launcher is required
