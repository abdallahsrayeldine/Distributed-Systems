"""ISSUE-410: copying the data of a running node failed with "file changed as we read it".

`tar` exits with status 1 when a file grew while it was being read, which is normal for a node's
log and event files. The demo's checker step treated that as an error and aborted the rehearsal
right after the first failure scenario (rehearsal 1 on the svm machines). Only status 2 and
above (and an empty archive) is a real failure.
"""
from __future__ import annotations

import pytest

from tools.deploy import tar_failed

pytestmark = pytest.mark.regression


def test_files_changed_while_reading_is_not_a_failure() -> None:
    assert not tar_failed(0, b"x")
    assert not tar_failed(1, b"x")


def test_fatal_status_or_empty_archive_is_a_failure() -> None:
    assert tar_failed(2, b"x")
    assert tar_failed(1, b"")
    assert tar_failed(255, b"x")
