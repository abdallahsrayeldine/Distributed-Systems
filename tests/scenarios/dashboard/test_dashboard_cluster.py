"""The dashboard API end to end against a real 3-node cluster (all in one event loop).

Covers: create, deposit, fixed and automatic bids and their rejection codes through POST
/api/write; the live feed over SSE (ordered, with the extension event); log tail and metrics;
the checker verdict; fault injection and healing (including isolating the leader, which also
proves outbound faults reach Raft traffic, ISSUE-501); process control through a launcher; and
the feed moving to another node when the one it follows is killed.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.dashboard import Dashboard
from tests.scenarios.dashboard.stack import InProcLauncher
from tests.scenarios.node.harness import LocalCluster
from tests.unit.dashboard.httpclient import SseClient, http

pytestmark = pytest.mark.scenario


@pytest.fixture(autouse=True)
def short_anti_snipe_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real window is 60 s (V07); scenarios that wait for a close need it short."""
    monkeypatch.setattr("bidraft.state_machine.state.ANTI_SNIPE_WINDOW_MS", 800)


@asynccontextmanager
async def environment(tmp: Path) -> AsyncIterator[tuple[LocalCluster, Dashboard]]:
    """3 nodes, an in-process launcher and a dashboard that checks the nodes' data directory."""
    cluster = LocalCluster(tmp)
    await cluster.start()
    await cluster.wait_leader()
    launcher = InProcLauncher(cluster)
    await launcher.start()
    described = cluster.cluster()
    described.launchers = {"inproc": {"host": "127.0.0.1", "port": launcher.server.bound_port}}
    dash = Dashboard(Cluster(described.nodes, None, described.launchers), "127.0.0.1", 0,
                     data_dir=cluster.data_root, poll_interval_s=0.2)
    await dash.start()
    try:
        yield cluster, dash
    finally:
        await dash.stop()
        await launcher.stop()
        await cluster.stop()


def scenario(tmp: Path, body: Callable[[LocalCluster, Dashboard], Awaitable[None]],
             limit: float = 90) -> None:
    """Run `body` inside a fresh environment with an overall time limit."""
    async def go() -> None:
        async with environment(tmp) as (cluster, dash):
            await body(cluster, dash)

    asyncio.run(asyncio.wait_for(go(), limit))


async def write(dash: Dashboard, **body: Any) -> dict[str, Any]:
    """POST /api/write and return the JSON answer."""
    out = (await http(dash.port, "POST", "/api/write", body=body)).json()
    assert isinstance(out, dict)
    return out


async def get(dash: Dashboard, path: str) -> Any:
    """GET a JSON endpoint."""
    r = await http(dash.port, "GET", path)
    assert r.status == 200, (path, r.status, r.body[:200])
    return r.json()


async def wait_state(dash: Dashboard, cond: Callable[[dict[str, Any]], bool], what: str,
                     timeout: float = 20.0) -> dict[str, Any]:
    """Poll /api/state until `cond(state)`."""
    end = asyncio.get_running_loop().time() + timeout
    while True:
        state = await get(dash, "/api/state?fresh=1")
        if cond(state):
            return state  # type: ignore[no-any-return]
        assert asyncio.get_running_loop().time() < end, "timed out waiting for %s" % what
        await asyncio.sleep(0.15)


def test_full_flow_feed_log_tail_metrics_and_checker(tmp_path: Path) -> None:
    async def body(cluster: LocalCluster, dash: Dashboard) -> None:
        sse = await SseClient(dash.port).open()
        await sse.until("hello")

        c = await write(dash, type="CREATE_AUCTION", user="sam", item="lamp", start_price=10,
                        duration_ms=2500)
        assert c["ok"] and c["code"] == "OK"
        aid = c["data"]["auction_id"]
        assert (await write(dash, type="DEPOSIT", user="alice", amount=100))["ok"]
        assert (await write(dash, type="DEPOSIT", user="bob", amount=100))["ok"]
        r1 = await write(dash, type="PLACE_BID", user="alice", auction_id=aid, max=40)
        assert r1["ok"] and r1["data"]["leading"] is True and r1["data"]["price"] == 10
        r2 = await write(dash, type="PLACE_BID", user="bob", auction_id=aid, amount=20)
        assert r2["ok"] and r2["data"]["leading"] is False and r2["data"]["price"] == 21
        assert r2["data"]["leader"] == "alice"
        low = await write(dash, type="PLACE_BID", user="bob", auction_id=aid, amount=5)
        assert low["ok"] is False and low["code"] == "BID_TOO_LOW"
        assert low["data"]["min_bid"] == 22
        seller = await write(dash, type="PLACE_BID", user="sam", auction_id=aid, amount=50)
        assert seller["code"] == "SELLER_CANNOT_BID"
        # a resend of the same request id is answered from the replicated table
        first = await write(dash, type="DEPOSIT", user="alice", amount=1, req_id="same-1")
        again = await write(dash, type="DEPOSIT", user="alice", amount=1, req_id="same-1")
        assert first["index"] == again["index"] and again["duplicate"] is True

        # the SSE feed carried the committed events in log order, without the secret maximum
        got: list[dict[str, Any]] = []
        while not any(f["data"]["event"]["type"] == "BID" and f["data"]["event"]["user"] == "bob"
                      for f in got):
            got.append(await sse.until("auction"))
        keys = [(f["data"]["index"], f["data"]["seq"]) for f in got]
        assert keys == sorted(keys) and len(set(keys)) == len(keys)
        types = [f["data"]["event"]["type"] for f in got]
        assert types[:3] == ["AUCTION_CREATED", "DEPOSIT", "DEPOSIT"]
        alice_bid = next(f for f in got if f["data"]["event"].get("user") == "alice"
                         and f["data"]["event"]["type"] == "BID")
        assert alice_bid["data"]["event"]["value"] is None            # maximum stays hidden

        # the auction closes and settles by itself; the state endpoint shows the outcome
        state = await wait_state(dash, lambda s: any(
            a["status"] == "settled" for a in s["auctions"]), "settlement", 30)
        auction = next(a for a in state["auctions"] if a["id"] == aid)
        assert auction["outcome"]["winner"] == "alice" and auction["outcome"]["price"] == 21
        assert state["balances"]["alice"] == 100 + 1 - 21 and state["balances"]["sam"] == 21
        assert state["has_leader"] and state["quorum"] == {"voters": 3, "up": 3, "needed": 2}
        seen_types = set()
        end = asyncio.get_running_loop().time() + 10
        while not {"CLOSED", "SETTLED"} <= seen_types and asyncio.get_running_loop().time() < end:
            seen_types.add((await sse.until("auction", 10))["data"]["event"]["type"])
        assert {"CLOSED", "SETTLED"} <= seen_types
        await sse.close()

        # log tail from every node, newest entries last, with the bids in them
        for node in cluster.voter_ids:
            tail = await get(dash, "/api/log_tail?node=%s&n=50" % node)
            kinds = [e["type"] for e in tail["entries"]]
            assert "MAX_BID" in kinds and "BID" in kinds and "SETTLE" in kinds
            indexes = [e["index"] for e in tail["entries"]]
            assert indexes == sorted(indexes)
        m = await get(dash, "/api/metrics?fresh=1")
        assert m["leader"] in cluster.voter_ids
        assert m["summary"]["bids_total"] >= 2 and m["summary"]["bid_latency_ms"]["count"] >= 2
        assert m["summary"]["bid_latency_ms"]["p95"] is not None

        # the checker verdict over the nodes' data directories
        verdict = await get(dash, "/api/checker?fresh=1")
        assert verdict["ok"] is True and verdict["violations"] == []
        assert verdict["stats"]["nodes"] == 3

    scenario(tmp_path, body)


def test_isolating_the_leader_through_the_api_moves_leadership_and_heal_restores_it(
        tmp_path: Path) -> None:
    async def body(cluster: LocalCluster, dash: Dashboard) -> None:
        state = await wait_state(dash, lambda s: s["has_leader"], "a leader")
        old = state["leader"]
        # a rule on one node only is enough to cut it off in both directions (ISSUE-501)
        out = (await http(dash.port, "POST", "/api/fault",
                          body={"node": old, "action": "isolate"})).json()
        assert out["ok"] and sorted(out["state"]["partition"]) == sorted(
            n for n in cluster.voter_ids if n != old)
        state = await wait_state(
            dash, lambda s: s["has_leader"] and s["leader"] != old, "a new leader", 30)
        new = state["leader"]
        assert state["nodes"][old]["status"]["faults"]["partition"]
        assert state["nodes"][new]["status"]["term"] > 1
        # the majority side keeps committing
        d = await write(dash, type="DEPOSIT", user="carol", amount=5)
        assert d["ok"] and d["node"] == new
        # the isolated node commits nothing meanwhile
        old_applied = state["nodes"][old]["status"]["applied"]
        assert old_applied < state["nodes"][new]["status"]["applied"]
        # heal: the old leader steps down, catches up and agrees with everyone
        healed = (await http(dash.port, "POST", "/api/fault", body={"action": "heal_all"})).json()
        assert healed["ok"]
        await wait_state(dash, lambda s: len({n["status"]["digest"] for n in s["nodes"].values()
                                              if n["up"]}) == 1
                         and s["nodes"][old]["status"]["applied"] == s["nodes"][new][
                             "status"]["applied"], "convergence after heal", 30)
        state = await get(dash, "/api/state?fresh=1")
        assert state["nodes"][old]["status"]["role"] == "FOLLOWER"
        assert (await get(dash, "/api/checker?fresh=1"))["ok"] is True

    scenario(tmp_path, body)


def test_delay_and_drop_rules_show_up_in_status_and_heal_clears_them(tmp_path: Path) -> None:
    async def body(cluster: LocalCluster, dash: Dashboard) -> None:
        await wait_state(dash, lambda s: s["has_leader"], "a leader")
        post = lambda b: http(dash.port, "POST", "/api/fault", body=b)    # noqa: E731
        assert (await post({"node": "n1", "action": "delay_to", "targets": ["n2"],
                            "ms": 30, "jitter_ms": 5})).json()["ok"]
        state = await wait_state(dash, lambda s: s["nodes"]["n1"]["status"]["faults"]["delay_to"],
                                 "the delay rule")
        assert state["nodes"]["n1"]["status"]["faults"]["delay_to"] == {
            "n2": {"ms": 30, "jitter_ms": 5}}
        bad = await post({"node": "n1", "action": "delay_to", "targets": ["n2"], "ms": 10**9})
        assert bad.status == 400
        assert (await post({"node": "n1", "action": "heal"})).json()["ok"]
        await wait_state(dash, lambda s: not s["nodes"]["n1"]["status"]["faults"]["delay_to"],
                         "the heal")

    scenario(tmp_path, body)


def test_process_control_and_the_feed_follows_a_surviving_node(tmp_path: Path) -> None:
    async def body(cluster: LocalCluster, dash: Dashboard) -> None:
        await wait_state(dash, lambda s: s["has_leader"], "a leader")
        sse = await SseClient(dash.port).open()
        await sse.until("hello")
        followed = dash.backend.hub.current
        assert followed in cluster.voter_ids
        # kill the node the feed follows (through the launcher message path)
        out = (await http(dash.port, "POST", "/api/proc",
                          body={"node": followed, "action": "kill"})).json()
        assert out["ok"] and out["launcher"] == "inproc"
        state = await wait_state(dash, lambda s: not s["nodes"][followed]["up"], "node down")
        assert state["nodes"][followed]["error"]
        await wait_state(dash, lambda s: s["has_leader"] and s["leader"] != followed,
                         "a leader among the survivors", 30)
        # the hub moves to a live node and new events keep arriving
        end = asyncio.get_running_loop().time() + 15
        while dash.backend.hub.current == followed:
            assert asyncio.get_running_loop().time() < end, "the feed never left the dead node"
            await asyncio.sleep(0.1)
        d = await write(dash, type="DEPOSIT", user="dora", amount=9)
        assert d["ok"]
        frame = await sse.until("auction", 15)
        while frame["data"]["event"].get("user") != "dora":
            frame = await sse.until("auction", 15)
        assert frame["data"]["event"]["balance"] == 9
        # restart it: it catches up and the cluster is whole again
        r = (await http(dash.port, "POST", "/api/proc",
                        body={"node": followed, "action": "spawn"})).json()
        assert r["ok"]
        state = await wait_state(dash, lambda s: s["nodes"][followed]["up"] and all(
            n["up"] and n["status"]["applied"] == s["applied"] for n in s["nodes"].values())
            and len({n["status"]["digest"] for n in s["nodes"].values()}) == 1,
            "the restarted node to catch up", 30)
        assert state["quorum"]["up"] == 3
        listing = (await http(dash.port, "POST", "/api/proc", body={"action": "list"})).json()
        assert all(n["running"] for n in listing["launchers"]["inproc"]["data"]["nodes"])
        await sse.close()
        assert (await get(dash, "/api/checker?fresh=1"))["ok"] is True

    scenario(tmp_path, body, 120)
