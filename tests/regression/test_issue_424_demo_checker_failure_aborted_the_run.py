"""ISSUE-424: a failed data copy for the checker ended the whole demo run without a RESULT table.

Found by the independent review. `collect_data` stops with `SystemExit` when an ssh/tar copy fails;
`checker_over_ssh` let it through, `run_steps` does not catch it, so the process exited in the
middle of the run. It is now an assertion error: the step fails, the run is reported.
"""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from bidraft.deploy import DeployPlan
from tools import demo

pytestmark = pytest.mark.regression


def test_a_failed_copy_fails_the_step_instead_of_exiting(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_a: Any, **_k: Any) -> None:
        raise SystemExit("could not read the data of svm-11")

    monkeypatch.setattr(demo, "collect_data", broken)
    with pytest.raises(AssertionError, match="could not read the data"):
        asyncio.run(demo.checker_over_ssh(DeployPlan()))
