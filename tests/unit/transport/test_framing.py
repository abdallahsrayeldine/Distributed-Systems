"""Tests of the wire framing: encode/decode round trip, size limit, malformed input.

Module role: guards the line format shared by server and client (SPECS: newline-delimited JSON).
"""
import json

import pytest

from bidraft.transport.framing import (
    MAX_LINE_BYTES,
    FrameTooLarge,
    MalformedMessage,
    decode_line,
    encode_message,
)

pytestmark = pytest.mark.unit


def test_round_trip_and_single_line():
    msg = {"type": "T", "from": "n1", "req_id": "r1", "text": "line1\nline2\r\n\"q\" é中"}
    data = encode_message(msg)
    assert data.endswith(b"\n")
    assert data.count(b"\n") == 1  # embedded newlines are escaped, framing stays unambiguous
    assert decode_line(data) == msg


def test_encode_is_compact_json():
    assert encode_message({"type": "T", "a": 1}) == b'{"type":"T","a":1}\n'


def test_oversize_message_rejected_at_the_limit():
    exactly = {"type": "T", "p": ""}
    overhead = len(encode_message(exactly)) - 1
    ok = {"type": "T", "p": "x" * (100 - overhead)}
    assert len(encode_message(ok, max_line_bytes=100)) == 101  # 100 bytes + newline
    with pytest.raises(FrameTooLarge):
        encode_message({"type": "T", "p": "x" * (101 - overhead)}, max_line_bytes=100)


def test_default_limit_is_one_mebibyte():
    assert MAX_LINE_BYTES == 1 << 20
    with pytest.raises(FrameTooLarge):
        encode_message({"type": "T", "p": "x" * MAX_LINE_BYTES})


def test_unserialisable_value_raises_type_error():
    with pytest.raises(TypeError):
        encode_message({"type": "T", "v": object()})


@pytest.mark.parametrize(
    "line",
    [
        b"not json\n",
        b"\xff\xfe\n",  # invalid UTF-8
        b"[1, 2, 3]\n",  # valid JSON but not an object
        b"42\n",
        b'{"from":"n1"}\n',  # no type
        b'{"type":5}\n',  # type is not a string
        b"{\"type\":\"T\"\n",  # truncated JSON
        b"\n",
    ],
)
def test_malformed_lines_are_rejected(line):
    with pytest.raises(MalformedMessage):
        decode_line(line)


def test_decode_accepts_line_without_newline_and_extra_fields():
    assert decode_line(json.dumps({"type": "T", "x": [1, {"y": None}]}).encode()) == {
        "type": "T",
        "x": [1, {"y": None}],
    }
