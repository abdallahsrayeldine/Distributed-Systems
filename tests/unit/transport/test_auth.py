"""Unit tests of message authentication (D35, S27): signing, checking, key files."""
from __future__ import annotations

import os
import stat
from pathlib import Path

import pytest

from bidraft.transport.auth import AUTH_TYPES, Authenticator, load_key, new_key_hex, write_key

pytestmark = pytest.mark.unit

KEY = bytes(range(32))


def at(ms: int) -> Authenticator:
    """An authenticator whose clock is stuck at `ms`."""
    return Authenticator(KEY, clock_ms=lambda: ms)


def test_a_signed_message_verifies_and_the_original_is_not_changed() -> None:
    msg = {"type": "FAULT", "from": "dash", "req_id": "d-1", "action": "heal"}
    signed = at(1000).sign(msg)
    assert "auth" not in msg and set(signed["auth"]) == {"ts", "mac"}
    assert at(1000).verify(signed)
    assert at(1000).verify(at(1000).sign(signed))          # re-signing replaces the old MAC


def test_any_change_to_the_message_breaks_the_mac() -> None:
    signed = at(1000).sign({"type": "KILL", "from": "ctl", "req_id": "c-1", "node_id": "n1"})
    for field, value in (("node_id", "n2"), ("type", "LIST"), ("from", "x"), ("extra", 1)):
        assert not at(1000).verify({**signed, field: value}), field
    assert not at(1000).verify({**signed, "auth": {**signed["auth"], "ts": 1001}})


def test_another_key_or_a_missing_or_malformed_auth_is_refused() -> None:
    signed = at(1000).sign({"type": "LIST", "from": "ctl", "req_id": "c-1"})
    other = Authenticator(bytes(32), clock_ms=lambda: 1000)
    assert not other.verify(signed)
    bare = {k: v for k, v in signed.items() if k != "auth"}
    assert not at(1000).verify(bare)
    for bad in ("x", {"ts": "1000", "mac": "ab"}, {"ts": True, "mac": "ab"}, {"ts": 1000}):
        assert not at(1000).verify({**bare, "auth": bad}), bad


def test_messages_older_or_further_ahead_than_the_window_are_refused() -> None:
    signed = at(100_000).sign({"type": "FAULT", "from": "d", "req_id": "1", "action": "heal"})
    assert at(130_000).verify(signed) and at(70_000).verify(signed)
    assert not at(130_001).verify(signed)                  # replayed too late
    assert not at(69_999).verify(signed)                   # clock far ahead of ours


def test_only_node_and_control_types_require_a_mac() -> None:
    for t in ("APPEND_ENTRIES", "REQUEST_VOTE", "FETCH", "READ_INDEX", "FAULT", "REGISTER",
              "HEARTBEAT", "SPAWN", "KILL", "LIST", "ADD_VOTER", "REMOVE_VOTER"):
        assert Authenticator.required({"type": t}) and t in AUTH_TYPES
    for t in ("PLACE_BID", "QUERY", "STATUS", "LOG_TAIL", "SUBSCRIBE", "LOOKUP", "DEPOSIT"):
        assert not Authenticator.required({"type": t}), t


def test_key_files_are_created_once_private_and_validated(tmp_path: Path) -> None:
    path = write_key(tmp_path / "sub" / "cluster.key")
    first = load_key(path)
    assert len(first) == 32
    write_key(path)                                        # never overwrites a key in use
    assert load_key(path) == first
    if os.name == "posix":
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert len(new_key_hex()) == 64 and new_key_hex() != new_key_hex()
    (tmp_path / "short.key").write_text("abcd\n", encoding="ascii")
    (tmp_path / "text.key").write_text("not hex at all\n", encoding="ascii")
    for name in ("short.key", "text.key"):
        with pytest.raises(ValueError):
            load_key(tmp_path / name)


def test_from_file_without_a_path_means_no_authentication_and_repr_hides_the_key(
        tmp_path: Path) -> None:
    assert Authenticator.from_file(None) is None and Authenticator.from_file("") is None
    auth = Authenticator.from_file(write_key(tmp_path / "k"))
    assert auth is not None
    key_hex = (tmp_path / "k").read_text(encoding="ascii").strip()
    assert key_hex not in repr(auth) and "hidden" in repr(auth)


def test_a_message_with_number_keys_verifies_after_the_json_round_trip() -> None:
    import json
    msg = {"type": "STATUS_REPLY", "from": "n1", "req_id": "r", "by_index": {9: "a", 10: "b"},
           "mixed": {1: "x", "y": 2}, "pair": (1, 2)}
    signed = at(1000).sign(msg)
    received = json.loads(json.dumps(signed))
    assert at(1000).verify(received) and at(1000).verify(signed)
