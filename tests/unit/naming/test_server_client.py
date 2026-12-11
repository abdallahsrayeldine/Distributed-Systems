"""Name server and client over real localhost sockets.

Covers the bootstrap flow of plan Section 4 (wait until three voters are listed), expiry of a
silent node, re-registration after the name server forgot a node, and the behaviour when the
name server is down.
"""
import asyncio

import pytest

from bidraft.naming import NameClient, NameServer

pytestmark = pytest.mark.unit


def run(coro):
    return asyncio.run(coro)


async def started(interval_s: float = 5.0) -> NameServer:
    server = NameServer("127.0.0.1", 0, heartbeat_interval_s=interval_s)
    await server.start()
    return server


def test_register_and_lookup_round_trip():
    async def scenario():
        server = await started()
        client = NameClient("n1", "127.0.0.1", server.bound_port)
        try:
            assert await client.register("n1", "voter", "127.0.0.1", 47001)
            records = await client.lookup("voter")
            assert [(r["node_id"], r["port"]) for r in records] == [("n1", 47001)]
            assert await client.lookup("edge") == []
        finally:
            await client.close()
            await server.stop()

    run(scenario())


def test_bootstrap_waits_until_three_voters_are_listed():
    async def scenario():
        server = await started()
        clients = [NameClient("n%d" % i, "127.0.0.1", server.bound_port) for i in (1, 2, 3)]
        try:
            waiter = asyncio.ensure_future(clients[0].wait_for_voters(3, poll_s=0.02,
                                                                      timeout_s=5))
            for i, c in enumerate(clients, 1):
                await c.register("n%d" % i, "voter", "127.0.0.1", 47000 + i)
                await asyncio.sleep(0.05)
                if i < 3:
                    assert not waiter.done()
            voters = await waiter
            assert [v["node_id"] for v in voters] == ["n1", "n2", "n3"]
        finally:
            for c in clients:
                await c.close()
            await server.stop()

    run(scenario())


def test_silent_node_is_removed_after_three_missed_heartbeats():
    async def scenario():
        server = await started(interval_s=0.05)   # expiry 0.15 s
        client = NameClient("n1", "127.0.0.1", server.bound_port)
        try:
            await client.register("n1", "voter", "127.0.0.1", 47001)
            await asyncio.sleep(0.5)
            assert await client.lookup("voter") == []
            assert await client.heartbeat("n1") is False   # forgotten: must re-register
        finally:
            await client.close()
            await server.stop()

    run(scenario())


def test_keep_alive_keeps_node_listed_and_reregisters_after_a_restart():
    async def scenario():
        server = await started(interval_s=0.05)
        client = NameClient("n1", "127.0.0.1", server.bound_port, timeout_s=0.5)
        stop = asyncio.Event()
        task = asyncio.ensure_future(client.keep_alive("n1", "voter", "127.0.0.1", 47001, 0.03,
                                                       stop))
        try:
            await asyncio.sleep(0.4)                      # longer than expiry: heartbeats work
            await client.register("n1", "voter", "127.0.0.1", 47001)
            assert len(await client.lookup("voter")) == 1
            server.registry.remove("n1")                  # name server "forgets" the node
            await asyncio.sleep(0.2)
            assert len(await client.lookup("voter")) == 1  # keep_alive re-registered it
        finally:
            stop.set()
            await task
            await client.close()
            await server.stop()

    run(scenario())


def test_invalid_and_unsupported_requests_get_a_result():
    async def scenario():
        server = await started()
        client = NameClient("x", "127.0.0.1", server.bound_port)
        try:
            bad = await client._ask("REGISTER", node_id="n1", role="boss", host="h", port=1)
            assert bad["ok"] is False and bad["code"] == "INVALID"
            other = await client._ask("STATUS")
            assert other["ok"] is False and other["code"] == "UNSUPPORTED"
        finally:
            await client.close()
            await server.stop()

    run(scenario())


def test_calls_fail_cleanly_when_the_name_server_is_down():
    async def scenario():
        server = await started()
        port = server.bound_port
        await server.stop()
        client = NameClient("n1", "127.0.0.1", port, timeout_s=0.3)
        try:
            with pytest.raises((asyncio.TimeoutError, ConnectionError)):
                await client.lookup("voter")
            with pytest.raises(asyncio.TimeoutError):
                await client.wait_for_voters(3, poll_s=0.05, timeout_s=0.4)
        finally:
            await client.close()

    run(scenario())


def test_zone_survives_a_name_server_that_forgot_the_node_and_load_sets_the_weight():
    """D35, S25: keep_alive re-registers with the zone, and heartbeats carry the load."""
    async def scenario():
        server = await started(interval_s=0.05)
        client = NameClient("n1", "127.0.0.1", server.bound_port, timeout_s=0.5)
        stop = asyncio.Event()
        task = asyncio.ensure_future(client.keep_alive(
            "n1", "voter", "127.0.0.1", 47001, 0.03, stop, zone="za", load=lambda: 10.0))
        try:
            assert await client.register("n1", "voter", "127.0.0.1", 47001, zone="za")
            await asyncio.sleep(0.1)
            server.registry.remove("n1")                  # name server "forgets" the node
            await asyncio.sleep(0.2)
            [rec] = await client.lookup("voter", zone="zb")
            assert rec["zone"] == "za" and rec["priority"] == 1 and rec["weight"] == 50
            [rec] = await client.lookup("voter", zone="za")
            assert rec["priority"] == 0
        finally:
            stop.set()
            await task
            await client.close()
            await server.stop()

    run(scenario())


def test_a_bad_load_or_zone_gets_invalid():
    async def scenario():
        server = await started()
        client = NameClient("n1", "127.0.0.1", server.bound_port)
        try:
            msg = {"type": "HEARTBEAT", "node_id": "n1", "load": -5}
            await client.register("n1", "voter", "127.0.0.1", 47001)
            reply = await client._ask(msg.pop("type"), **msg)
            assert reply["code"] == "INVALID"
            reply = await client._ask("REGISTER", node_id="n2", role="voter", host="h",
                                      port=1, zone=7)
            assert reply["code"] == "INVALID"
        finally:
            await client.close()
            await server.stop()

    run(scenario())


def test_with_a_key_only_signed_nodes_register_but_anyone_can_look_up(tmp_path):
    from bidraft.transport.auth import Authenticator, write_key
    auth = Authenticator.from_file(write_key(tmp_path / "cluster.key"))

    async def scenario():
        server = NameServer("127.0.0.1", 0, auth=auth)
        await server.start()
        node = NameClient("n1", "127.0.0.1", server.bound_port, auth=auth)
        stranger = NameClient("x", "127.0.0.1", server.bound_port)
        try:
            assert not await stranger.register("n9", "voter", "127.0.0.1", 47009)
            assert not await stranger.heartbeat("n9")
            assert await node.register("n1", "voter", "127.0.0.1", 47001)
            assert await node.heartbeat("n1")
            assert [r["node_id"] for r in await stranger.lookup("voter")] == ["n1"]
        finally:
            await node.close()
            await stranger.close()
            await server.stop()

    run(scenario())
