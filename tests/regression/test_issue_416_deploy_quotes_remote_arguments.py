"""ISSUE-416: `deploy.py down` put names from a launcher's reply unquoted into an ssh command.

Found by the independent review. The names come back from the (unauthenticated) launcher LIST
reply and were joined into a remote shell command line, so a name like `n1; touch x` ran on the
machine. Arguments are now quoted and names that are not plain ids are skipped.
"""
from __future__ import annotations

import shlex

import pytest

from bidraft.deploy import DeployPlan
from tools.deploy import ctl, safe_names

pytestmark = pytest.mark.regression


def test_ctl_quotes_every_argument() -> None:
    cmd = ctl(DeployPlan(), "kill", "n1; touch /tmp/x")
    words = shlex.split(cmd)
    assert words[-2:] == ["kill", "n1; touch /tmp/x"], cmd
    assert "touch /tmp/x" not in cmd.replace("'n1; touch /tmp/x'", "")


def test_only_plain_names_are_used_by_down() -> None:
    assert safe_names(["n1", "ns", "e12", "n1; touch x", "../a", "$(id)"]) == ["n1", "ns", "e12"]
