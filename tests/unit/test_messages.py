"""Unit tests for bidraft.messages: examples validate, malformed messages are rejected."""
import pytest

from bidraft import messages

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("spec", messages.SPECS, ids=lambda s: s.type)
def test_every_example_is_valid_and_json_serialisable(spec):
    import json

    assert messages.validate(spec.example) is None
    assert json.loads(json.dumps(spec.example)) == spec.example
    assert spec.example["type"] == spec.type


def test_types_are_unique():
    assert len(messages.MESSAGE_TYPES) == len(set(messages.MESSAGE_TYPES))


@pytest.mark.parametrize(
    "bad",
    [
        "not a dict",
        {},
        {"type": "PLACE_BID", "from": "a"},
        {"type": "NOPE", "from": "a", "req_id": "1"},
        {"type": "PLACE_BID", "from": "a", "req_id": "1", "auction_id": "a1", "user": "a"},
        {"type": "PLACE_BID", "from": "a", "req_id": "1", "auction_id": "a1", "user": "a",
         "amount": 5, "max": 9},
        {"type": "DEPOSIT", "from": "a", "req_id": "1", "user": "a"},
        {"type": "VOTE", "from": "", "req_id": "1", "term": 1, "granted": True, "prevote": False},
    ],
)
def test_malformed_messages_are_rejected(bad):
    assert messages.validate(bad) is not None


def test_make_builds_and_checks():
    msg = messages.make("DEPOSIT", "alice", "r1", user="alice", amount=5)
    assert msg == {"type": "DEPOSIT", "from": "alice", "req_id": "r1", "user": "alice",
                   "amount": 5}
    with pytest.raises(ValueError):
        messages.make("DEPOSIT", "alice", "r1", user="alice")


def test_reply_sets_reply_to():
    req = messages.make("STATUS", "dash", "q1")
    rep = messages.reply(req, "RESULT", "n1", "n1-5", ok=True, code="OK", data={})
    assert rep["reply_to"] == "q1" and rep["type"] == "RESULT"
