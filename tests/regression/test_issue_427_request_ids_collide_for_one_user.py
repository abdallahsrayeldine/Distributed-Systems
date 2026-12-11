"""ISSUE-427: two client processes of one user could send the same request id.

`UserClient` built ids as `user-(ms % 10^7)-seq`, and every CLI command is a new process that starts
at seq 1. Two commands of one user started in the same millisecond, or a multiple of 10^7 ms (about
2 h 47 min) apart, therefore sent the same id. The replicated idempotency table is keyed by the id
alone and never forgets, so the second command got the first one's stored answer and was never
applied, without any error.
"""
import asyncio

import pytest

from bidraft.cli import Cluster, UserClient

pytestmark = pytest.mark.unit


def _first_id(monkeypatch, now_s: float) -> str:
    monkeypatch.setattr("time.time", lambda: now_s)
    client = UserClient("alice", Cluster({"n": {"host": "127.0.0.1", "port": 1}}))
    try:
        return client.new_req_id()
    finally:
        asyncio.run(client.close())


def test_two_commands_in_the_same_millisecond_get_different_ids(monkeypatch):
    assert _first_id(monkeypatch, 1_765_000_000.123) != _first_id(monkeypatch, 1_765_000_000.123)


def test_two_commands_ten_thousand_seconds_apart_get_different_ids(monkeypatch):
    assert _first_id(monkeypatch, 1_765_000_000.123) != _first_id(monkeypatch, 1_765_010_000.123)
