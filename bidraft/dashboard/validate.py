"""Validation of what the browser sends to the dashboard API (pure functions, no I/O).

Role: the dashboard forwards user input to the nodes, so everything is checked here first and
only whitelisted fields are passed on. That also keeps a hostile body from colliding with the
parameters of `UserClient.write` (`type_`, `deadline_s`, `req_id`). Every function raises
`ValueError` with a message fit for the user and returns clean values otherwise; integers must
be real JSON integers (not booleans, not floats, not strings).
"""
from __future__ import annotations

import re
from typing import Any

from bidraft.faults.layer import ACTIONS, MAX_DELAY_MS

USER_RE = re.compile(r"^[A-Za-z0-9_.-]{1,32}$")
AUCTION_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
REQ_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
NODE_RE = re.compile(r"^[A-Za-z0-9_.-]{1,32}$")

WRITE_TYPES = ("CREATE_AUCTION", "DEPOSIT", "PLACE_BID")
MAX_AMOUNT = 10**9
MAX_DURATION_MS = 7 * 24 * 3600 * 1000
FAULT_ACTIONS = (*ACTIONS, "isolate", "heal_all")
PROC_ACTIONS = ("kill", "restart", "spawn", "list")


def integer(body: dict[str, Any], key: str, low: int, high: int, *,
            required: bool = True) -> int | None:
    """`body[key]` as an int within [low, high]."""
    if key not in body or body[key] is None:
        if required:
            raise ValueError("%s is required" % key)
        return None
    value = body[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("%s must be a whole number" % key)
    if not low <= value <= high:
        raise ValueError("%s must be between %d and %d" % (key, low, high))
    return value


def text(body: dict[str, Any], key: str, pattern: re.Pattern[str]) -> str:
    """`body[key]` as a string matching `pattern`."""
    value = body.get(key)
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise ValueError("%s is missing or has invalid characters" % key)
    return value


def user_name(body: dict[str, Any]) -> str:
    """The acting user: 1-32 letters, digits, `_`, `.` or `-` (there are no passwords)."""
    value = body.get("user")
    if not isinstance(value, str) or not USER_RE.fullmatch(value):
        raise ValueError("user must be 1-32 letters, digits, '_', '.' or '-'")
    return value


def request_id(body: dict[str, Any]) -> str | None:
    """Optional client-chosen request id (lets the browser resend a write safely)."""
    if body.get("req_id") is None:
        return None
    return text(body, "req_id", REQ_ID_RE)


def write_request(body: dict[str, Any]) -> tuple[str, str, dict[str, Any], str | None]:
    """Validate POST /api/write; returns `(user, message type, fields, req_id)`."""
    kind = body.get("type")
    if kind not in WRITE_TYPES:
        raise ValueError("type must be one of %s" % ", ".join(WRITE_TYPES))
    user = user_name(body)
    fields: dict[str, Any]
    if kind == "CREATE_AUCTION":
        item = body.get("item")
        if not isinstance(item, str) or not item.strip() or len(item.strip()) > 80 \
                or any(ord(c) < 32 for c in item):
            raise ValueError("item must be 1-80 characters of text")
        fields = {"seller": user, "item": item.strip(),
                  "start_price": integer(body, "start_price", 1, MAX_AMOUNT),
                  "duration_ms": integer(body, "duration_ms", 1000, MAX_DURATION_MS)}
        increment = integer(body, "increment", 1, MAX_AMOUNT, required=False)
        if increment is not None:
            fields["increment"] = increment
    elif kind == "DEPOSIT":
        fields = {"user": user, "amount": integer(body, "amount", 1, MAX_AMOUNT)}
    else:
        fields = {"auction_id": text(body, "auction_id", AUCTION_RE), "user": user}
        has_amount, has_max = body.get("amount") is not None, body.get("max") is not None
        if has_amount == has_max:
            raise ValueError("give exactly one of amount (fixed bid) or max (automatic bid)")
        key = "amount" if has_amount else "max"
        fields[key] = integer(body, key, 1, MAX_AMOUNT)
    return user, str(kind), fields, request_id(body)


def fault_request(body: dict[str, Any], nodes: list[str]) -> dict[str, Any]:
    """Validate POST /api/fault; returns `{node, action, targets, ms, jitter_ms}`."""
    action = body.get("action")
    if action not in FAULT_ACTIONS:
        raise ValueError("action must be one of %s" % ", ".join(FAULT_ACTIONS))
    node = body.get("node")
    if action == "heal_all":
        node = None
    elif not isinstance(node, str) or node not in nodes:
        raise ValueError("node must be one of %s" % ", ".join(nodes))
    targets = body.get("targets", [])
    if isinstance(body.get("target"), str):
        targets = [body["target"]]
    if not isinstance(targets, list) or not all(isinstance(t, str) for t in targets):
        raise ValueError("targets must be a list of node ids")
    if action == "isolate":
        targets = [n for n in nodes if n != node]
    for t in targets:
        if t not in nodes:
            raise ValueError("unknown target %r" % t)
        if t == node:
            raise ValueError("a node cannot be its own target")
    if len(set(targets)) != len(targets):
        raise ValueError("targets must be distinct")
    if action in ("drop_to", "drop_from", "delay_to", "partition", "isolate") and not targets:
        raise ValueError("%s needs at least one target" % action)
    ms = integer(body, "ms", 0, MAX_DELAY_MS, required=False) or 0
    jitter = integer(body, "jitter_ms", 0, MAX_DELAY_MS, required=False) or 0
    return {"node": node, "action": action, "targets": targets, "ms": ms, "jitter_ms": jitter}


def proc_request(body: dict[str, Any], nodes: list[str]) -> tuple[str, str | None]:
    """Validate POST /api/proc; returns `(action, node or None)`."""
    action = body.get("action")
    if action not in PROC_ACTIONS:
        raise ValueError("action must be one of %s" % ", ".join(PROC_ACTIONS))
    node = body.get("node")
    if action == "list" and node is None:
        return str(action), None
    if not isinstance(node, str) or node not in nodes:
        raise ValueError("node must be one of %s" % ", ".join(nodes))
    return str(action), node
