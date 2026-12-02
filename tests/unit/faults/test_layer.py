"""Unit tests of FaultLayer: rule semantics, FAULT message handling, counters, logging.

Module role: pins down the fault semantics the partition and slow-link demos rely on, with
no sockets involved (the transport integration is tested in tests/unit/transport).
"""
from __future__ import annotations

import json
import random
from typing import Any

import pytest

from bidraft.faults import FaultLayer

pytestmark = pytest.mark.unit

MSG = {"type": "APPEND_ENTRIES", "from": "n1", "req_id": "r"}


def fault(layer: FaultLayer, action: str, **kw: Any) -> dict[str, Any]:
    """Send a FAULT message to the layer and return the reply."""
    return layer.handle({"type": "FAULT", "from": "admin", "req_id": "f1", "action": action, **kw})


def test_fresh_layer_passes_everything():
    layer = FaultLayer()
    assert layer.on_send("n2", MSG) == 0.0
    assert layer.on_recv("n2", MSG) is True
    assert layer.active is False


def test_drop_to_only_affects_the_target_and_only_outgoing():
    layer = FaultLayer("n1")
    assert fault(layer, "drop_to", target="n2")["ok"]
    assert layer.on_send("n2", MSG) is None
    assert layer.on_send("n3", MSG) == 0.0
    assert layer.on_recv("n2", MSG) is True  # incoming is untouched


def test_drop_from_only_affects_the_source_and_only_incoming():
    layer = FaultLayer("n1")
    fault(layer, "drop_from", targets=["n2", "n3"])
    assert layer.on_recv("n2", MSG) is False
    assert layer.on_recv("n3", MSG) is False
    assert layer.on_recv("n4", MSG) is True
    assert layer.on_send("n2", MSG) == 0.0


def test_partition_is_both_directions_for_all_targets():
    layer = FaultLayer("n1")
    fault(layer, "partition", targets=["n2", "n3"])
    for n in ("n2", "n3"):
        assert layer.on_send(n, MSG) is None
        assert layer.on_recv(n, MSG) is False
    assert layer.on_send("n4", MSG) == 0.0
    assert layer.on_recv("n4", MSG) is True


def test_partition_rules_accumulate():
    layer = FaultLayer()
    fault(layer, "partition", targets=["n2"])
    fault(layer, "partition", targets=["n3"])
    assert layer.describe()["partition"] == ["n2", "n3"]


def test_heal_all_and_heal_targeted():
    layer = FaultLayer()
    fault(layer, "partition", targets=["n2", "n3"])
    fault(layer, "drop_to", target="n4")
    fault(layer, "delay_to", target="n4", ms=100)
    reply = fault(layer, "heal", targets=["n3", "n4"])
    assert reply["state"]["partition"] == ["n2"]
    assert reply["state"]["drop_to"] == [] and reply["state"]["delay_to"] == {}
    assert layer.on_send("n3", MSG) == 0.0 and layer.on_send("n2", MSG) is None
    fault(layer, "heal")
    assert layer.active is False
    assert layer.on_send("n2", MSG) == 0.0


def test_heal_keeps_counters():
    layer = FaultLayer()
    fault(layer, "drop_to", target="n2")
    layer.on_send("n2", MSG)
    fault(layer, "heal")
    assert layer.describe()["counters"]["dropped"] == 1


def test_delay_returns_seconds_and_applies_per_destination():
    layer = FaultLayer(rng=random.Random(0))
    fault(layer, "delay_to", target="n2", ms=250)
    assert layer.on_send("n2", MSG) == pytest.approx(0.25)
    assert layer.on_send("n3", MSG) == 0.0
    assert layer.on_recv("n2", MSG) is True  # delay is outgoing only


def test_delay_jitter_is_within_bounds_seeded_and_varies():
    layer = FaultLayer(rng=random.Random(42))
    fault(layer, "delay_to", target="n2", ms=100, jitter_ms=50)
    delays = [layer.on_send("n2", MSG) for _ in range(200)]
    assert all(d is not None and 0.100 <= d <= 0.150 for d in delays)
    assert len(set(delays)) > 100  # really random, not constant
    again = FaultLayer(rng=random.Random(42))
    fault(again, "delay_to", target="n2", ms=100, jitter_ms=50)
    assert [again.on_send("n2", MSG) for _ in range(200)] == delays  # deterministic by seed


def test_delay_zero_removes_the_rule():
    layer = FaultLayer()
    fault(layer, "delay_to", target="n2", ms=100)
    fault(layer, "delay_to", target="n2", ms=0, jitter_ms=0)
    assert layer.describe()["delay_to"] == {}
    assert layer.on_send("n2", MSG) == 0.0


def test_drop_takes_precedence_over_delay():
    layer = FaultLayer()
    fault(layer, "delay_to", target="n2", ms=100)
    fault(layer, "drop_to", target="n2")
    assert layer.on_send("n2", MSG) is None


def test_fault_messages_are_never_faulted():
    layer = FaultLayer("n1")
    fault(layer, "partition", targets=["admin"])
    fault(layer, "delay_to", target="admin", ms=500)
    for t in ("FAULT", "FAULT_REPLY"):
        m = {"type": t}
        assert layer.on_send("admin", m) == 0.0
        assert layer.on_recv("admin", m) is True
    assert layer.on_recv("admin", {"type": "BID"}) is False


def test_status_reply_and_describe_are_json_serialisable():
    layer = FaultLayer("n1")
    fault(layer, "partition", targets=["n2"])
    fault(layer, "delay_to", target="n3", ms=10, jitter_ms=5)
    layer.on_send("n2", MSG)
    reply = fault(layer, "status")
    assert reply["type"] == "FAULT_REPLY"
    assert reply["ok"] is True and reply["from"] == "n1" and reply["reply_to"] == "f1"
    assert reply["action"] == "status"
    json.dumps(reply)  # must not raise
    assert reply["state"] == layer.describe()
    assert reply["state"]["delay_to"] == {"n3": {"ms": 10, "jitter_ms": 5}}


def test_status_changes_nothing():
    layer = FaultLayer()
    fault(layer, "drop_to", target="n2")
    before = layer.describe()
    fault(layer, "status")
    assert layer.describe() == before


@pytest.mark.parametrize(
    "msg, fragment",
    [
        ({"action": "explode", "target": "n2"}, "unknown action"),
        ({"action": None}, "action must be a string"),
        ({"action": "drop_to"}, "needs target"),
        ({"action": "partition", "targets": []}, "needs target"),
        ({"action": "drop_to", "targets": "n2"}, "targets must be a list"),
        ({"action": "drop_to", "targets": [1]}, "non-empty strings"),
        ({"action": "drop_to", "target": ""}, "non-empty strings"),
        ({"action": "delay_to", "target": "n2", "ms": -5}, "non-negative"),
        ({"action": "delay_to", "target": "n2", "ms": "100"}, "non-negative"),
        ({"action": "delay_to", "target": "n2", "ms": 10, "jitter_ms": 1.5}, "non-negative"),
        ({"action": "delay_to", "target": "n2", "ms": True}, "non-negative"),
    ],
)
def test_invalid_fault_messages_are_rejected_without_state_change(msg, fragment):
    layer = FaultLayer("n1")
    fault(layer, "drop_to", target="keep")
    before = layer.describe()
    reply = layer.handle({"type": "FAULT", "req_id": "x", **msg})
    assert reply["ok"] is False and fragment in reply["error"]
    assert layer.describe() == before
    assert reply["reply_to"] == "x"


def test_handle_without_req_id_has_no_reply_to():
    reply = FaultLayer().handle({"type": "FAULT", "action": "status"})
    assert "reply_to" not in reply and reply["ok"] is True


def test_counters_by_rule_and_message_type():
    layer = FaultLayer()
    fault(layer, "drop_to", target="a")
    fault(layer, "drop_from", target="b")
    fault(layer, "partition", target="c")
    fault(layer, "delay_to", target="d", ms=1)
    layer.on_send("a", {"type": "X"})
    layer.on_send("a", {"type": "X"})
    layer.on_recv("b", {"type": "Y"})
    layer.on_send("c", {"type": "Y"})
    layer.on_recv("c", {"type": "Y"})
    layer.on_send("d", {"type": "Z"})
    c = layer.describe()["counters"]
    assert c["dropped"] == 5 and c["delayed"] == 1
    assert c["dropped_by_rule"] == {"drop_to": 2, "drop_from": 1, "partition": 2}
    assert c["dropped_by_type"] == {"X": 2, "Y": 3}
    assert c["delayed_by_type"] == {"Z": 1}


def test_every_injection_is_logged_with_details():
    events: list[tuple[str, dict[str, Any]]] = []
    layer = FaultLayer("n1", logger=lambda e, **f: events.append((e, f)))
    fault(layer, "partition", targets=["n3", "n2"])
    fault(layer, "delay_to", target="n4", ms=20, jitter_ms=5)
    layer.on_send("n2", MSG)
    layer.on_recv("n3", MSG)
    layer.on_send("n4", MSG)
    fault(layer, "bogus")
    names = [e for e, _ in events]
    assert names == ["fault_rule", "fault_rule", "fault_drop", "fault_drop", "fault_delay",
                     "fault_rejected"]
    assert events[0][1] == {"action": "partition", "targets": ["n2", "n3"], "ms": 0, "jitter_ms": 0}
    assert events[2][1]["direction"] == "send" and events[3][1]["direction"] == "recv"
    assert events[4][1]["peer"] == "n4" and 20 <= events[4][1]["delay_ms"] <= 25


def test_broken_logger_does_not_change_behaviour():
    def boom(event: str, **fields: Any) -> None:
        raise RuntimeError("disk full")

    layer = FaultLayer(logger=boom)
    fault(layer, "drop_to", target="n2")
    assert layer.on_send("n2", MSG) is None


def test_rules_are_not_shared_between_instances_or_persisted():
    first = FaultLayer()
    fault(first, "partition", targets=["n2"])
    restarted = FaultLayer()  # a restarted node starts healed (contract section 5)
    assert restarted.on_send("n2", MSG) == 0.0
