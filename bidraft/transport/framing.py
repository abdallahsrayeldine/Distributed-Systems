"""Wire framing: one JSON object per line, UTF-8, with a maximum line size.

Role: the only place that turns message dicts into bytes and back, so the server and the
client agree on the format (SPECS: "JSON over TCP, newline-delimited").

Where it sits in the flow: `PeerClient.send` / `Reply` call `encode_message`; the read loops
of `MessageServer` and `PeerClient` call `decode_line`. A line over `MAX_LINE_BYTES` is a
protocol violation (the sender is buggy or hostile): the receiver closes that connection
instead of buffering without bound.
"""
from __future__ import annotations

import json
from typing import Any

# 1 MiB. Largest legitimate message is an APPEND_ENTRIES batch of <= 64 small entries.
MAX_LINE_BYTES = 1 << 20


class FrameTooLarge(ValueError):
    """An encoded message is longer than the maximum line size."""


class MalformedMessage(ValueError):
    """A received line is not a JSON object with a string `type`."""


def encode_message(msg: dict[str, Any], max_line_bytes: int = MAX_LINE_BYTES) -> bytes:
    """Serialise `msg` to one newline-terminated line.

    json.dumps escapes control characters inside strings, so the payload never contains a raw
    newline and framing stays unambiguous. Raises FrameTooLarge when the line (without the
    newline) exceeds `max_line_bytes`, and TypeError for values that are not JSON-serialisable.
    """
    payload = json.dumps(msg, separators=(",", ":")).encode("utf-8")
    if len(payload) > max_line_bytes:
        raise FrameTooLarge(f"message of {len(payload)} bytes exceeds {max_line_bytes}")
    return payload + b"\n"


def decode_line(line: bytes) -> dict[str, Any]:
    """Parse one received line; raises MalformedMessage unless it is a JSON object with `type`."""
    try:
        obj = json.loads(line.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        # RecursionError is not a ValueError: a hostile line such as 200000 '[' makes json.loads
        # exceed the interpreter limit, and without this the read loop's task would die.
        raise MalformedMessage(f"not valid UTF-8 JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise MalformedMessage("message is not a JSON object")
    if not isinstance(obj.get("type"), str):
        raise MalformedMessage("message has no string 'type'")
    return obj
