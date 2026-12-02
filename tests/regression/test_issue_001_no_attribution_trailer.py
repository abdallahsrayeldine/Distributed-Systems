"""Regression for ISSUE-001: no Claude attribution anywhere in the git history.

The brief says every commit is authored by the user, with no `Co-Authored-By: Claude`
trailer and no "Generated with Claude Code" line. We check the settings that disable the
automatic attribution and scan every commit message.
"""
import json
import re

import pytest

from tests.conftest import ROOT, git_output

FORBIDDEN = re.compile(r"(?i)co-authored-by:.*(claude|anthropic)|generated with.*claude")


@pytest.mark.regression
def test_attribution_is_disabled_in_project_settings():
    settings = json.loads((ROOT / ".claude" / "settings.json").read_text(encoding="utf-8"))
    attribution = settings.get("attribution")
    assert attribution is False or attribution == {"commit": "", "pr": ""}, attribution


@pytest.mark.regression
def test_no_claude_trailer_in_history():
    messages = git_output("log", "--format=%B%x00")
    offenders = [m.strip().splitlines()[0] for m in messages.split("\0")
                 if FORBIDDEN.search(m)]
    assert not offenders, "commits with Claude attribution: " + "; ".join(offenders)
