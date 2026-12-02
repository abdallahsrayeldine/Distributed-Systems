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
