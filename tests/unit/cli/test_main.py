"""The `bidraft` command line end to end against a fake node."""
import json

import pytest

from bidraft.cli.main import main
from tests.unit.cli.fakes import FakeNode, result

pytestmark = pytest.mark.unit


async def scripted(msg, reply):
    kind = msg["type"]
    if kind in ("CREATE_AUCTION", "DEPOSIT", "PLACE_BID"):
        if kind == "PLACE_BID" and msg.get("amount") == 1:
            await reply(result(False, "BID_TOO_LOW", {"price": 10, "min_bid": 11}))
        else:
            await reply(result(index=5, data={"echo": kind}))
    elif kind == "QUERY" and msg["what"] == "auctions":
        await reply(result(data={"auctions": [{
            "id": "a1", "item": "lamp", "status": "open", "price": 10, "leader": None,
            "deadline": 99, "bids": [], "outcome": None}]}))
    elif kind == "QUERY" and msg["what"] == "balance":
        await reply(result(data={"balance": 42}))
    elif kind == "STATUS":
        await reply(result(data={"role": "LEADER", "term": 2, "commit": 9, "applied": 9,
                                 "load": 0, "ready": True, "leader": "n1"}))
    else:
        await reply(result(False, "UNSUPPORTED"))


def cli(node, *argv):
    return main(["--node", "127.0.0.1:%d" % node.port, *argv])


def test_create_deposit_bid_and_confirmed_file(tmp_path, capsys):
    confirmed = tmp_path / "confirmed.jsonl"
    with FakeNode(scripted) as node:
        base = ["--confirmed-file", str(confirmed), "--user", "alice"]
        assert main(["--node", "127.0.0.1:%d" % node.port, *base,
                     "create", "lamp", "10", "120"]) == 0
        assert main(["--node", "127.0.0.1:%d" % node.port, *base, "deposit", "50"]) == 0
        assert main(["--node", "127.0.0.1:%d" % node.port, *base,
                     "bid", "a1", "--max", "40"]) == 0
        sent = {m["type"]: m for m in node.requests}
        assert sent["CREATE_AUCTION"]["duration_ms"] == 120000
        assert sent["CREATE_AUCTION"]["seller"] == "alice"
        assert sent["PLACE_BID"]["max"] == 40 and "amount" not in sent["PLACE_BID"]
    lines = [json.loads(x) for x in confirmed.read_text().splitlines()]
    assert len(lines) == 3 and all(x["index"] == 5 and x["req_id"] for x in lines)
    assert "OK" in capsys.readouterr().out


def test_rejected_bid_exits_nonzero_and_shows_the_reason(capsys):
    with FakeNode(scripted) as node:
        assert cli(node, "bid", "a1", "1") == 1
    assert "BID_TOO_LOW" in capsys.readouterr().out


def test_bid_needs_exactly_one_of_amount_and_max(capsys):
    with FakeNode(scripted) as node:
        assert cli(node, "bid", "a1") == 2
        assert cli(node, "bid", "a1", "5", "--max", "9") == 2


def test_reads(capsys):
    with FakeNode(scripted) as node:
        assert cli(node, "auctions") == 0
        assert cli(node, "balance", "bob") == 0
        assert cli(node, "status") == 0
    out = capsys.readouterr().out
    assert "a1" in out and "bob: 42" in out and "LEADER" in out


def test_req_id_option_resends_with_that_id_and_unknown_tells_how(capsys):
    """D35: an UNKNOWN write names its id, and --req-id resends exactly that id."""
    async def silent(msg, reply):
        if msg["req_id"] == "alice.0000000000000000#1":
            await reply(result(index=5))

    with FakeNode(silent) as node:
        assert cli(node, "--user", "alice", "--req-id", "alice.0000000000000000#1",
                   "deposit", "5") == 0
        assert node.requests[-1]["req_id"] == "alice.0000000000000000#1"
    assert "OK" in capsys.readouterr().out


def test_unknown_outcome_prints_the_request_id_to_resend(monkeypatch, capsys):
    from bidraft.cli import client as client_mod

    async def fake_write(self, type_, deadline_s=15.0, req_id=None, **fields):
        return {"type": "RESULT", "ok": False, "code": "UNKNOWN", "req_id": "x#3",
                "data": {"error": "n1: TimeoutError", "req_id": "x#3"}}

    monkeypatch.setattr(client_mod.UserClient, "write", fake_write)
    assert main(["--node", "127.0.0.1:1", "deposit", "5"]) == 1
    out = capsys.readouterr().out
    assert "UNKNOWN" in out and "--req-id x#3" in out


def test_fresh_flag_asks_the_node_for_a_fresh_read(capsys):
    with FakeNode(scripted) as node:
        assert cli(node, "--fresh", "balance", "alice") == 0
        assert cli(node, "balance", "bob") == 0
    queries = [m for m in node.requests if m["type"] == "QUERY"]
    assert queries[0].get("fresh") is True and "fresh" not in queries[1]


def test_a_failed_fresh_read_is_reported(capsys):
    async def unavailable(msg, reply):
        await reply(result(False, "UNAVAILABLE", {"error": "no leader confirmed a read index"}))

    with FakeNode(unavailable) as node:
        assert cli(node, "--fresh", "auctions") == 1
    assert "UNAVAILABLE" in capsys.readouterr().out


def test_zone_without_a_name_server_falls_back_to_the_given_node(capsys):
    """D35, S25: `--zone` orders nodes by the name server's SRV records; with none it changes
    nothing."""
    with FakeNode(scripted) as node:
        assert cli(node, "--zone", "za", "balance", "bob") == 0
    assert "42" in capsys.readouterr().out


def test_sim_rtt_option_delays_every_request(capsys):
    import time
    with FakeNode(scripted) as node:
        t0 = time.monotonic()
        assert cli(node, "--sim-rtt-ms", "200", "balance") == 0
        assert time.monotonic() - t0 >= 0.18          # one request: half before, half after
    assert "42" in capsys.readouterr().out
