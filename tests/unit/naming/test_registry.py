"""Unit tests for naming.Registry: records, TTL cap, expiry after three missed heartbeats."""
import pytest

from bidraft.naming.registry import MAX_TTL_S, Registry, weight_for

pytestmark = pytest.mark.unit


def make() -> Registry:
    return Registry(heartbeat_interval_s=5.0)  # expiry = 15 s


def test_register_returns_srv_style_record():
    reg = make()
    rec = reg.register("n1", "voter", "10.0.0.1", 47001, now_ms=0)
    assert rec == {"node_id": "n1", "role": "voter", "host": "10.0.0.1", "port": 47001,
                   "priority": 0, "weight": 100, "ttl_s": 30, "zone": "", "load": 0.0}


def test_ttl_is_capped_at_60_seconds_and_floored_at_1():
    reg = make()
    assert reg.register("n1", "voter", "h", 1, 0, ttl_s=500)["ttl_s"] == MAX_TTL_S
    assert reg.register("n2", "voter", "h", 1, 0, ttl_s=0)["ttl_s"] == 1


@pytest.mark.parametrize("args", [
    ("n1", "leader", "h", 1), ("", "voter", "h", 1), ("n1", "voter", "", 1),
    ("n1", "voter", "h", 0), ("n1", "voter", "h", 70000),
])
def test_invalid_registrations_are_rejected(args):
    with pytest.raises(ValueError):
        make().register(*args, now_ms=0)


def test_node_missing_three_heartbeats_is_removed():
    reg = make()
    reg.register("n1", "voter", "h", 1, now_ms=0)
    assert reg.expire(15_000) == []            # exactly 3 intervals: still alive
    assert reg.expire(15_001) == ["n1"]        # more than 3 intervals: removed
    assert reg.lookup(15_001) == []


def test_heartbeat_keeps_node_alive_and_unknown_node_is_reported():
    reg = make()
    reg.register("n1", "voter", "h", 1, now_ms=0)
    assert reg.heartbeat("n1", 10_000) is True
    assert reg.lookup(24_000)                   # 14 s after the last heartbeat
    assert not reg.lookup(26_000)
    assert reg.heartbeat("n1", 26_000) is False  # expired: must register again
    assert reg.heartbeat("ghost", 0) is False


def test_lookup_filters_and_sorts():
    reg = make()
    reg.register("n2", "voter", "h2", 2, 0)
    reg.register("n1", "voter", "h1", 1, 0)
    reg.register("e1", "edge", "h3", 3, 0)
    assert [r["node_id"] for r in reg.lookup(0)] == ["e1", "n1", "n2"]
    assert [r["node_id"] for r in reg.lookup(0, role="voter")] == ["n1", "n2"]
    assert [r["node_id"] for r in reg.lookup(0, node_id="e1")] == ["e1"]


def test_reregistering_updates_the_address():
    reg = make()
    reg.register("n1", "voter", "old", 1, 0)
    reg.register("n1", "voter", "new", 2, 1)
    (rec,) = reg.lookup(1)
    assert (rec["host"], rec["port"]) == ("new", 2)


def test_remove():
    reg = make()
    reg.register("n1", "voter", "h", 1, 0)
    assert reg.remove("n1") is True and reg.remove("n1") is False


# ------------------------------------------------------------- zones and load (D35, S25)
def test_priority_follows_the_clients_zone():
    reg = make()
    reg.register("n1", "voter", "h1", 1, now_ms=0, zone="za")
    reg.register("n2", "voter", "h2", 2, now_ms=0, zone="zb")
    reg.register("n3", "voter", "h3", 3, now_ms=0)
    assert {r["node_id"]: r["priority"] for r in reg.lookup(0, zone="za")} == \
        {"n1": 0, "n2": 1, "n3": 1}
    assert {r["priority"] for r in reg.lookup(0)} == {0}          # no client zone: all equal
    assert {r["priority"] for r in reg.lookup(0, zone="")} == {0}
    assert reg.lookup(0, node_id="n2")[0]["zone"] == "zb"


def test_weight_falls_with_the_reported_load():
    assert [weight_for(x) for x in (0, 10, 30, 90, 10**9)] == [100, 50, 25, 10, 1]
    reg = make()
    reg.register("n1", "voter", "h1", 1, now_ms=0)
    assert reg.heartbeat("n1", 1, load=30)
    assert reg.lookup(1)[0]["weight"] == 25
    assert reg.heartbeat("n1", 2)                                  # no load: keeps the last one
    assert reg.lookup(2)[0]["weight"] == 25


@pytest.mark.parametrize("load", [-1, float("nan"), float("inf"), "3", True])
def test_bad_load_is_rejected(load):
    reg = make()
    reg.register("n1", "voter", "h1", 1, now_ms=0)
    with pytest.raises(ValueError):
        reg.heartbeat("n1", 1, load=load)


@pytest.mark.parametrize("zone", [3, None, "z" * 65])
def test_bad_zone_is_rejected(zone):
    with pytest.raises(ValueError):
        make().register("n1", "voter", "h1", 1, now_ms=0, zone=zone)
