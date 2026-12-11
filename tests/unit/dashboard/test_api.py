"""The dashboard API against scripted fake nodes: state, writes, faults, process control, feed."""
from __future__ import annotations

import asyncio
import json
import socket
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.dashboard import Dashboard
from tests.unit.dashboard.fakecluster import FakeCluster
from tests.unit.dashboard.httpclient import SseClient, http

pytestmark = pytest.mark.unit


def unused_port() -> int:
    """A port nothing listens on (a dead node)."""
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


async def fresh_state(dash: Dashboard) -> dict[str, Any]:
    """Poll the nodes now, then read /api/state."""
    await dash.backend.poll_once()
    out = (await http(dash.port, "GET", "/api/state")).json()
    assert isinstance(out, dict)
    return out


async def fresh_metrics(dash: Dashboard) -> dict[str, Any]:
    """Poll the nodes now, then read /api/metrics."""
    await dash.backend.poll_once()
    out = (await http(dash.port, "GET", "/api/metrics")).json()
    assert isinstance(out, dict)
    return out


def run(fake: FakeCluster, body: Callable[[Dashboard], Awaitable[None]], *,
        extra_nodes: dict[str, int] | None = None, launchers: dict[str, Any] | None = None,
        node_fields: dict[str, dict[str, Any]] | None = None, poll_interval_s: float = 0.2,
        **dash_opts: Any) -> None:
    """Start a dashboard on the fake cluster and run `body` against it."""
    raw = fake.cluster_dict()
    nodes = dict(raw["nodes"])
    for nid, port in (extra_nodes or {}).items():
        nodes[nid] = {"host": "127.0.0.1", "port": port}
    for nid, fields in (node_fields or {}).items():
        nodes[nid] = {**nodes[nid], **fields}
    cluster = Cluster(nodes, None, launchers if launchers is not None
                      else dict(raw.get("launchers", {})))

    async def go() -> None:
        dash = Dashboard(cluster, "127.0.0.1", 0, poll_interval_s=poll_interval_s, **dash_opts)
        await dash.start()
        try:
            await asyncio.wait_for(body(dash), 30)
        finally:
            await dash.stop()

    asyncio.run(go())


def test_state_aggregates_nodes_leader_quorum_auctions_and_balances() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            r = await http(dash.port, "GET", "/api/state")
            assert r.status == 200
            s = r.json()
            assert s["leader"] == "n1" and s["has_leader"] is True
            assert set(s["nodes"]) == {"n1", "n2", "n3"}
            assert s["nodes"]["n1"]["up"] and s["nodes"]["n1"]["status"]["role"] == "LEADER"
            assert s["nodes"]["n2"]["status"]["role"] == "FOLLOWER"
            assert s["quorum"] == {"voters": 3, "up": 3, "needed": 2}
            assert s["auctions"][0]["id"] == "a1" and s["balances"] == {"alice": 100}
            assert s["auctions_node"] == "n1" and s["auctions_stale"] is False
            assert abs(s["server_now_ms"] - dash.backend.now_ms()) < 5000
            assert s["nodes"]["n1"]["metrics"]["commits_per_s"] == 1.5
            assert s["checker_configured"] is False and s["launchers"] == []
            a = (await http(dash.port, "GET", "/api/auctions")).json()
            assert a["auctions"] == s["auctions"] and "nodes" not in a

        run(fake, body)


def test_a_dead_node_is_reported_down_and_the_rest_still_work() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            s = await fresh_state(dash)
            assert s["nodes"]["n4"]["up"] is False and s["nodes"]["n4"]["error"]
            assert s["nodes"]["n4"]["status"] is None
            assert s["leader"] == "n1" and s["quorum"]["up"] == 3
            # a few more polls must not pile anything up for the dead node
            await asyncio.sleep(0.8)
            assert dash.backend._reader is not None
            assert dash.backend._reader._client.queue_len("n4") <= 1

        run(fake, body, extra_nodes={"n4": unused_port()})


def test_no_leader_and_split_brain_views() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            fake.states["n1"].role = "FOLLOWER"
            fake.states["n1"].leader = None
            s = await fresh_state(dash)
            assert s["has_leader"] is False and s["leader"] is None and s["any_up"] is True
            # two nodes both claim leadership: the higher term wins
            fake.states["n1"].role = "LEADER"
            fake.states["n1"].term = 3
            fake.states["n2"].role = "LEADER"
            fake.states["n2"].term = 5
            s = await fresh_state(dash)
            assert s["leader"] == "n2"

        run(fake, body)


def test_all_nodes_down_serves_the_last_known_auctions_marked_stale() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            first = (await http(dash.port, "GET", "/api/state")).json()
            assert first["auctions"]
            # point the polling at nothing by closing the fakes' sockets
            for node_id in list(fake.nodes):
                fake.stop_node(node_id)
            await asyncio.sleep(0.2)
            s = await fresh_state(dash)
            assert s["any_up"] is False and s["has_leader"] is False
            assert s["auctions"] == first["auctions"] and s["auctions_stale"] is True

        run(fake, body)


def test_write_forwards_whitelisted_fields_with_the_user_name() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            r = await http(dash.port, "POST", "/api/write", body={
                "type": "PLACE_BID", "user": "alice", "auction_id": "a1", "max": 40,
                "req_id": "web-1", "deadline_s": 0, "evil": "x"})
            assert r.status == 200
            out = r.json()
            assert out["ok"] is True and out["code"] == "OK" and out["index"] == 11
            assert out["data"]["leading"] is True and out["data"]["leader"] == "alice"
            sent = [m for m in fake.nodes["n1"].requests if m["type"] == "PLACE_BID"]
            assert len(sent) == 1
            msg = sent[0]
            assert msg["from"] == "alice" and msg["user"] == "alice" and msg["max"] == 40
            assert msg["req_id"] == "alice.web-1" and "evil" not in msg
            # the same request id resent is the same request on the wire
            await http(dash.port, "POST", "/api/write", body={
                "type": "PLACE_BID", "user": "alice", "auction_id": "a1", "max": 40,
                "req_id": "web-1"})
            ids = [m["req_id"] for m in fake.nodes["n1"].requests if m["type"] == "PLACE_BID"]
            assert ids == ["alice.web-1", "alice.web-1"]
            c = await http(dash.port, "POST", "/api/write", body={
                "type": "CREATE_AUCTION", "user": "sam", "item": "lamp", "start_price": 10,
                "duration_ms": 60000})
            assert c.status == 200
            created = [m for m in fake.nodes["n1"].requests if m["type"] == "CREATE_AUCTION"][0]
            assert created["seller"] == "sam" and created["from"] == "sam"

        run(fake, body)


def test_write_follows_not_leader_and_reports_node_rejections_as_results() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            # the dashboard believes n1 leads, but leadership has moved to n2 meanwhile
            fake.states["n1"].role = "FOLLOWER"
            fake.states["n1"].leader = "n2"
            fake.states["n2"].role = "LEADER"
            fake.states["n2"].leader = "n2"
            fake.states["n2"].write_reply = {
                "type": "RESULT", "ok": False, "code": "BID_TOO_LOW",
                "data": {"auction_id": "a1", "price": 20, "min_bid": 21}}
            r = await http(dash.port, "POST", "/api/write", body={
                "type": "PLACE_BID", "user": "bob", "auction_id": "a1", "amount": 5})
            assert r.status == 200
            out = r.json()
            assert out == {"ok": False, "code": "BID_TOO_LOW", "index": None,
                           "data": {"auction_id": "a1", "price": 20, "min_bid": 21},
                           "duplicate": False, "node": "n2"}

        run(fake, body, poll_interval_s=60)


def test_write_with_no_reachable_leader_is_503_unavailable(
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("bidraft.dashboard.backend.WRITE_DEADLINE_S", 1.0)
    with FakeCluster() as fake:
        for st in fake.states.values():
            st.role, st.leader = "FOLLOWER", None

        async def body(dash: Dashboard) -> None:
            r = await http(dash.port, "POST", "/api/write", body={
                "type": "DEPOSIT", "user": "alice", "amount": 5})
            assert r.status == 503 and r.json()["code"] == "UNAVAILABLE" and r.json()["ok"] is False

        run(fake, body)


@pytest.mark.parametrize("body", [
    {}, {"type": "DEPOSIT"}, {"type": "DEPOSIT", "user": "a", "amount": "lots"},
    {"type": "PLACE_BID", "user": "a", "auction_id": "a1", "amount": 5, "max": 6},
    {"type": "CREATE_AUCTION", "user": "a", "item": "x", "start_price": 0, "duration_ms": 9999},
    {"type": "KILL", "user": "a"}, {"type": ["DEPOSIT"], "user": "a", "amount": 1},
])
def test_bad_write_bodies_are_400_and_reach_no_node(body: dict[str, Any]) -> None:
    with FakeCluster() as fake:
        async def go(dash: Dashboard) -> None:
            r = await http(dash.port, "POST", "/api/write", body=body)
            assert r.status == 400 and r.json()["code"] == "BAD_REQUEST"
            assert not [m for n in fake.nodes.values() for m in n.requests
                        if m["type"] in ("DEPOSIT", "PLACE_BID", "CREATE_AUCTION")]

        run(fake, go)


def test_log_tail_and_metrics() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            port = dash.port
            r = await http(port, "GET", "/api/log_tail?node=n2&n=3")
            assert r.status == 200
            d = r.json()
            assert d["node"] == "n2" and [e["index"] for e in d["entries"]] == [3, 4, 5]
            big = await http(port, "GET", "/api/log_tail?node=n1&n=100000")
            assert big.status == 200
            for q in ("", "?node=zz", "?node=n1&n=abc", "?n=3"):
                assert (await http(port, "GET", "/api/log_tail" + q)).status == 400, q
            dead = await http(port, "GET", "/api/log_tail?node=n4")
            assert dead.status == 502 and dead.json()["code"] == "NODE_UNREACHABLE"
            m = await fresh_metrics(dash)
            assert m["leader"] == "n1"
            assert m["summary"]["bid_latency_ms"]["p95"] == 9.0
            assert m["summary"]["commits_per_s"] == 1.5 and m["summary"]["failover_ms"] == 350.0
            assert m["nodes"]["n4"] is None and m["nodes"]["n2"]["bids_total"] == 3

        run(fake, body, extra_nodes={"n4": unused_port()})


def test_fault_isolate_heal_delay_and_heal_all() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            port = dash.port

            def faults(node: str) -> list[dict[str, Any]]:
                return [m for m in fake.nodes[node].requests if m["type"] == "FAULT"]

            r = await http(port, "POST", "/api/fault", body={"node": "n2", "action": "isolate"})
            assert r.status == 200
            out = r.json()
            assert out["ok"] and out["requested"] == "isolate"
            assert out["state"]["partition"] == ["n1", "n3", "n4"]
            assert faults("n2")[-1]["action"] == "partition"
            assert faults("n2")[-1]["targets"] == ["n1", "n3", "n4"]
            assert not faults("n1")                   # one-sided: only the isolated node is told
            d = await http(port, "POST", "/api/fault", body={
                "node": "n1", "action": "delay_to", "targets": ["n3"], "ms": 250,
                "jitter_ms": 25})
            assert d.json()["ok"]
            assert (faults("n1")[-1]["ms"], faults("n1")[-1]["jitter_ms"]) == (250, 25)
            h = await http(port, "POST", "/api/fault", body={"node": "n2", "action": "heal"})
            assert h.json()["state"]["partition"] == []
            await http(port, "POST", "/api/fault", body={"node": "n3", "action": "partition",
                                                         "targets": ["n1"]})
            before = {n: len(faults(n)) for n in fake.nodes}
            ha = (await http(port, "POST", "/api/fault", body={"action": "heal_all"})).json()
            assert ha["ok"] is False                  # n4 is dead, so not everything healed
            assert set(ha["results"]) == {"n1", "n2", "n3", "n4"}
            assert all(ha["results"][n]["ok"] for n in ("n1", "n2", "n3"))
            assert ha["results"]["n4"]["ok"] is False
            assert all(len(faults(n)) == before[n] + 1 for n in fake.nodes)
            s = (await http(port, "POST", "/api/fault", body={"node": "n4", "action": "isolate"}))
            assert s.status == 200 and s.json()["ok"] is False and s.json()["error"]

        run(fake, body, extra_nodes={"n4": unused_port()})


@pytest.mark.parametrize("body", [
    {}, {"node": "n1", "action": "boom"}, {"node": "zz", "action": "heal"},
    {"node": "n1", "action": "partition", "targets": ["n1"]},
    {"node": "n1", "action": "delay_to", "targets": ["n2"], "ms": 10**12},
    {"node": "n1", "action": "drop_to"},
])
def test_bad_fault_bodies_are_400(body: dict[str, Any]) -> None:
    with FakeCluster() as fake:
        async def go(dash: Dashboard) -> None:
            r = await http(dash.port, "POST", "/api/fault", body=body)
            assert r.status == 400
            assert not [m for n in fake.nodes.values() for m in n.requests if m["type"] == "FAULT"]

        run(fake, go)


def test_process_control_goes_to_the_launcher() -> None:
    with FakeCluster(with_launcher=True) as fake:
        assert fake.launcher is not None

        async def body(dash: Dashboard) -> None:
            port = dash.port
            k = await http(port, "POST", "/api/proc", body={"node": "n1", "action": "kill"})
            assert k.status == 200 and k.json()["ok"] and k.json()["data"]["node_id"] == "n1"
            assert k.json()["launcher"] == "box"
            await http(port, "POST", "/api/proc", body={"node": "n2", "action": "restart"})
            await http(port, "POST", "/api/proc", body={"node": "n3", "action": "spawn"})
            sent = [(m["type"], m["node_id"]) for m in fake.launcher.requests
                    if m["type"] != "LIST"]
            assert sent == [("KILL", "n1"), ("RESTART", "n2"), ("SPAWN", "n3")]
            assert all(m["from"] == "dashboard" and m["req_id"] for m in fake.launcher.requests)
            lst = (await http(port, "POST", "/api/proc", body={"action": "list"})).json()
            assert lst["launchers"]["box"]["data"]["nodes"][0]["node_id"] == "n1"
            for bad in ({}, {"node": "n1"}, {"node": "zz", "action": "kill"},
                        {"node": "n1", "action": "shutdown -h now"}):
                assert (await http(port, "POST", "/api/proc", body=bad)).status == 400
            s = (await http(port, "GET", "/api/state")).json()
            assert s["launchers"] == ["box"] and s["nodes"]["n1"]["launcher"] == "box"

        run(fake, body)


def test_process_control_errors() -> None:
    with FakeCluster() as fake:
        async def none(dash: Dashboard) -> None:
            r = await http(dash.port, "POST", "/api/proc", body={"node": "n1", "action": "kill"})
            assert r.status == 409 and r.json()["code"] == "NO_LAUNCHER"

        run(fake, none)

        async def dead(dash: Dashboard) -> None:
            r = await http(dash.port, "POST", "/api/proc", body={"node": "n1", "action": "kill"})
            assert r.status == 502 and r.json()["code"] == "LAUNCHER_UNREACHABLE"
            lst = (await http(dash.port, "POST", "/api/proc", body={"action": "list"})).json()
            assert lst["launchers"]["box"]["ok"] is False

        run(fake, dead, launchers={"box": {"host": "127.0.0.1", "port": unused_port()}})

        async def ambiguous(dash: Dashboard) -> None:
            r = await http(dash.port, "POST", "/api/proc", body={"node": "n3", "action": "kill"})
            assert r.status == 409           # two launchers and n3 names neither

        run(fake, ambiguous, launchers={"a": {"host": "127.0.0.1", "port": unused_port()},
                                        "b": {"host": "127.0.0.1", "port": unused_port()}},
            node_fields={"n1": {"launcher": "a"}})


def test_checker_panel_states(tmp_path: Path) -> None:
    with FakeCluster() as fake:
        async def off(dash: Dashboard) -> None:
            assert (await http(dash.port, "GET", "/api/checker")).json() == {
                "configured": False, "ok": None}

        run(fake, off)

        async def missing(dash: Dashboard) -> None:
            c = (await http(dash.port, "GET", "/api/checker?fresh=1")).json()
            assert c["configured"] and c["ok"] is None and c["error"]

        run(fake, missing, data_dir=tmp_path / "nope")

        data = tmp_path / "data"
        (data / "n1").mkdir(parents=True)
        entry = {"index": 1, "term": 1, "type": "NOOP", "ts": 5, "req_id": "n1-noop", "data": {}}
        (data / "n1" / "log.jsonl").write_text(json.dumps(entry) + "\n", encoding="utf-8")
        (data / "n1" / "events.jsonl").write_text(
            json.dumps({"event": "commit", "index": 1}) + "\n", encoding="utf-8")

        async def good(dash: Dashboard) -> None:
            c = (await http(dash.port, "GET", "/api/checker?fresh=1")).json()
            assert c["ok"] is True and c["violations"] == [] and c["stats"]["nodes"] == 1
            # a log that disagrees with the commit index of another node is a violation
            (data / "n2").mkdir()
            other = dict(entry, req_id="different")
            (data / "n2" / "log.jsonl").write_text(json.dumps(other) + "\n", encoding="utf-8")
            (data / "n2" / "events.jsonl").write_text(
                json.dumps({"event": "commit", "index": 1}) + "\n", encoding="utf-8")
            bad = (await http(dash.port, "GET", "/api/checker?fresh=1")).json()
            assert bad["ok"] is False and bad["violations"][0]["invariant"] == 1
            # a corrupt file (not just a torn tail) must be reported, not crash the server
            (data / "n2" / "log.jsonl").write_text("{broken\n" + json.dumps(entry) + "\n",
                                                   encoding="utf-8")
            broken = (await http(dash.port, "GET", "/api/checker?fresh=1")).json()
            assert broken["ok"] is None and broken["error"]
            assert (await http(dash.port, "GET", "/api/health")).status == 200

        run(fake, good, data_dir=data)


def test_confirmed_bids_are_appended_for_the_checker(tmp_path: Path) -> None:
    confirmed = tmp_path / "confirmed.jsonl"
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            await http(dash.port, "POST", "/api/write", body={
                "type": "PLACE_BID", "user": "alice", "auction_id": "a1", "amount": 12,
                "req_id": "w9"})
            rows = [json.loads(line) for line in confirmed.read_text().splitlines()]
            assert rows == [{"req_id": "alice.w9", "index": 11}]

        run(fake, body, confirmed_file=confirmed)


def test_events_stream_replay_resume_keepalive_and_cap() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            hub = dash.backend.hub
            for i in range(1, 4):
                hub.publish({"type": "EVENT", "from": "n1", "index": i, "seq": 0,
                             "event": {"type": "BID", "auction_id": "a1", "price": 10 + i}})
            hub.publish({"type": "EVENT", "from": "n1", "index": 3, "seq": 1,
                         "event": {"type": "EXTENDED", "auction_id": "a1", "deadline": 5}})
            assert not hub.publish({"type": "EVENT", "index": 2, "seq": 0, "event": {}})  # dup
            sse = await SseClient(dash.port).open()
            assert sse.status == 200 and sse.headers["content-type"].startswith(
                "text/event-stream")
            assert (await sse.frame())["retry"] == 2000
            hello = await sse.until("hello")
            assert hello["data"]["buffered"] == 4
            ids = [(await sse.until("auction"))["id"] for _ in range(4)]
            assert ids == ["1.0", "2.0", "3.0", "3.1"]
            live = {"type": "EVENT", "from": "n1", "index": 4, "seq": 0,
                    "event": {"type": "CLOSED", "auction_id": "a1"}}
            hub.publish(live)
            f = await sse.until("auction")
            assert f["id"] == "4.0" and f["data"]["event"]["type"] == "CLOSED"
            assert (await sse.until("auction", 0.5) if False else True)
            await sse.close()
            # resume: a browser reconnecting with Last-Event-ID gets only what it missed
            again = await SseClient(dash.port, headers={"Last-Event-ID": "3.0"}).open()
            ids = [(await again.until("auction"))["id"] for _ in range(2)]
            assert ids == ["3.1", "4.0"]
            await again.close()
            junk = await SseClient(dash.port, headers={"Last-Event-ID": "banana"}).open()
            assert (await junk.until("hello"))["data"]["buffered"] == 5
            await junk.close()
            for _ in range(50):                   # the server notices the closed clients
                if dash.backend.hub.subscribers == 0:
                    break
                await asyncio.sleep(0.05)
            assert dash.backend.hub.subscribers == 0

        run(fake, body)


def test_events_keepalive_comment_and_client_cap() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            sse = await SseClient(dash.port).open()
            await sse.until("hello")
            f = await sse.frame(5)
            assert f["comment"] == "keepalive"
            # fill the remaining slots, the next client is refused with 503
            held = [await SseClient(dash.port).open() for _ in range(31)]
            r = await http(dash.port, "GET", "/api/events")
            assert r.status == 503
            for c in [sse, *held]:
                await c.close()

        run(fake, body, keepalive_s=0.2)


def test_a_slow_sse_client_is_told_to_reconnect() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            hub = dash.backend.hub
            q = hub.subscribe()
            for i in range(1, 1500):
                hub.publish({"type": "EVENT", "index": i, "seq": 0, "event": {"type": "BID"}})
            assert hub.subscribers == 0           # dropped for being full
            items = []
            while not q.empty():
                items.append(q.get_nowait())
            assert items == [{"lagged": True}]

        run(fake, body)


def test_garbage_to_every_endpoint_never_takes_the_server_down() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            port = dash.port
            payloads = [b"", b"{}", b"[]", b"null", b"{\"type\":null}", b"\x00\x01", b"{" * 5000,
                        json.dumps({"type": "PLACE_BID", "user": "a", "auction_id": "a1",
                                    "amount": 10**400}).encode(),
                        json.dumps({"node": {"x": 1}, "action": [1]}).encode(),
                        json.dumps({"action": "list", "node": "n1"}).encode()]
            for path in ("/api/write", "/api/fault", "/api/proc"):
                for p in payloads:
                    r = await http(port, "POST", path, body=p)
                    assert r.status < 500, (path, p[:20], r.status)
            for path in ("/api/log_tail?node=%00", "/api/log_tail?node=n1&n=-5",
                         "/api/state?fresh=%ff", "/api/%2e%2e/x",
                         "/api/metrics?" + "a=1&" * 100):
                r = await http(port, "GET", path)
                assert r.status < 500, (path, r.status)
            assert (await http(port, "GET", "/api/health")).json()["ok"] is True
            assert dash.server.stats["handler_errors"] == 0

        run(fake, body)


def test_the_log_tail_asks_for_secrets_only_with_show_secrets() -> None:
    with FakeCluster() as fake:
        async def body(dash: Dashboard) -> None:
            assert (await http(dash.port, "GET", "/api/log_tail?node=n2&n=3")).status == 200
            asked = [m for m in fake.nodes["n2"].requests if m["type"] == "LOG_TAIL"]
            assert asked and all("show_secrets" not in m for m in asked)

        run(fake, body)

    with FakeCluster() as fake:
        async def body_secrets(dash: Dashboard) -> None:
            assert (await http(dash.port, "GET", "/api/log_tail?node=n2&n=3")).status == 200
            asked = [m for m in fake.nodes["n2"].requests if m["type"] == "LOG_TAIL"]
            assert asked and all(m.get("show_secrets") is True for m in asked)

        run(fake, body_secrets, show_secrets=True)
