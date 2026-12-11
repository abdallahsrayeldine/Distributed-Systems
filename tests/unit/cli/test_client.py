"""UserClient: leader redirection, retry with the same request id, unavailable, watching."""
import asyncio

import pytest

from bidraft.cli import Cluster, UserClient
from tests.unit.cli.fakes import FakeNode, result

pytestmark = pytest.mark.unit


def test_write_follows_not_leader_to_the_leader_with_the_same_request_id():
    async def leader(msg, reply):
        await reply(result(index=7, data={"price": 11}))

    with FakeNode(leader) as b:
        async def follower(msg, reply):
            await reply({"type": "NOT_LEADER", "from": "a", "req_id": "x",
                         "leader": {"id": "B", **b.addr}})

        with FakeNode(follower) as a:
            cluster = Cluster({"A": a.addr})

            async def go():
                client = UserClient("alice", cluster)
                try:
                    return await client.write("PLACE_BID", auction_id="a1", user="alice", amount=5)
                finally:
                    await client.close()

            reply = asyncio.run(go())
            assert reply["ok"] and reply["index"] == 7
            assert a.requests[0]["req_id"] == b.requests[0]["req_id"]   # same id on both


def test_write_is_retried_after_a_commit_timeout_with_the_same_id():
    calls = []

    async def flaky(msg, reply):
        calls.append(msg["req_id"])
        if len(calls) == 1:
            await reply(result(False, "TIMEOUT"))
        else:
            await reply(result(index=3))

    with FakeNode(flaky) as node:
        async def go():
            client = UserClient("alice", Cluster({"n": node.addr}))
            try:
                return await client.write("DEPOSIT", user="alice", amount=5)
            finally:
                await client.close()

        reply = asyncio.run(go())
        assert reply["ok"] and len(calls) == 2 and calls[0] == calls[1]


def test_unreachable_first_node_is_skipped():
    async def ok(msg, reply):
        await reply(result(index=1))

    with FakeNode(ok) as node:
        cluster = Cluster({"dead": {"host": "127.0.0.1", "port": 1}, "live": node.addr})

        async def go():
            client = UserClient("alice", cluster, request_timeout_s=0.5)
            try:
                return await client.write("DEPOSIT", user="alice", amount=5)
            finally:
                await client.close()

        assert asyncio.run(go())["ok"]


def test_unavailable_after_the_deadline():
    async def go():
        client = UserClient("alice", Cluster({"dead": {"host": "127.0.0.1", "port": 1}}),
                            request_timeout_s=0.2)
        try:
            return await client.write("DEPOSIT", deadline_s=0.6, user="alice", amount=5)
        finally:
            await client.close()

    reply = asyncio.run(go())
    assert reply["ok"] is False and reply["code"] == "UNAVAILABLE"


def test_watch_orders_and_deduplicates_by_index_and_seq():
    sent = [(1, 0), (2, 0), (2, 1), (2, 1), (1, 0), (3, 0)]

    async def feed(msg, reply):
        if msg["type"] == "SUBSCRIBE":
            for index, seq in sent:
                await reply({"type": "EVENT", "from": "n", "req_id": "e-%d-%d" % (index, seq),
                             "index": index, "seq": seq, "event": {"type": "BID"}})

    with FakeNode(feed) as node:
        async def go():
            client = UserClient("w", Cluster({"n": node.addr}))
            got = []
            try:
                async for msg in client.watch("a1", "n"):
                    got.append((msg["index"], msg["seq"]))
                    if len(got) == 4:
                        break
            finally:
                await client.close()
            return got

        assert asyncio.run(asyncio.wait_for(go(), 5)) == [(1, 0), (2, 0), (2, 1), (3, 0)]
        assert node.requests[0]["auction_id"] == "a1" and node.requests[0]["since"] == 0


# ---------------------------------------------------------------- sessions (D35, ISSUE-427)

def _run_writes(node, writes, **client_kw):
    async def go():
        client = UserClient("alice", Cluster({"n": node.addr}), **client_kw)
        try:
            return [await client.write("DEPOSIT", user="alice", amount=1, **kw) for kw in writes]
        finally:
            await client.close()
    return asyncio.run(go())


def test_request_ids_are_session_ids_and_acked_follows_the_answers():
    async def ok(msg, reply):
        await reply(result(index=1))

    with FakeNode(ok) as node:
        _run_writes(node, [{}, {}])
    first, second = node.requests
    assert first["req_id"].startswith("alice.") and first["req_id"].endswith("#1")
    assert second["req_id"].endswith("#2")
    assert first["req_id"].rpartition("#")[0] == second["req_id"].rpartition("#")[0]
    assert first["acked"] == 1 and second["acked"] == 2


def test_written_but_unanswered_is_unknown_and_stays_waiting():
    async def silent_once(msg, reply):
        if msg["req_id"] != node.requests[0]["req_id"]:   # the first write is never answered
            await reply(result(index=2))

    with FakeNode(silent_once) as node:
        unknown, later = _run_writes(node, [{"deadline_s": 0.5}, {}], request_timeout_s=0.3)
    assert unknown["code"] == "UNKNOWN" and unknown["data"]["req_id"] == node.requests[0]["req_id"]
    assert later["ok"]
    assert node.requests[-1]["acked"] == 1          # still waiting for the first answer


def test_commit_timeout_until_the_deadline_is_unknown():
    async def timeout(msg, reply):
        await reply(result(False, "TIMEOUT"))

    with FakeNode(timeout) as node:
        (reply,) = _run_writes(node, [{"deadline_s": 0.3}])
    assert reply["code"] == "UNKNOWN"


def test_a_resend_with_an_id_from_another_process_carries_no_acked():
    async def ok(msg, reply):
        await reply(result(index=1))

    with FakeNode(ok) as node:
        _run_writes(node, [{"req_id": "alice.0000000000000000#1"}])
    assert node.requests[0]["req_id"] == "alice.0000000000000000#1"
    assert "acked" not in node.requests[0]
