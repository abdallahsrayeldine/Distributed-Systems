"""Guard: docs/PROTOCOL.md is generated from bidraft/messages.py and has an example per message.

Why: the brief requires one JSON example per message; generating the file makes drift impossible,
and this test fails when someone edits a message without regenerating the document.
"""
import json
import re

from bidraft import messages
from tools.gen_protocol import TARGET, render


def test_protocol_doc_is_up_to_date():
    current = TARGET.read_text(encoding="utf-8").replace("\r\n", "\n")
    assert current == render(), "run: python tools/gen_protocol.py"


def test_every_message_type_has_a_valid_json_example_in_the_doc():
    text = TARGET.read_text(encoding="utf-8")
    blocks = re.findall(r"```json\n(.*?)\n```", text, re.S)
    documented = {json.loads(b)["type"] for b in blocks}
    assert documented == set(messages.MESSAGE_TYPES)


def test_plan_section_7_messages_are_all_present():
    plan = {
        "REQUEST_VOTE", "VOTE", "APPEND_ENTRIES", "APPEND_REPLY", "REGISTER", "HEARTBEAT",
        "LOOKUP", "CREATE_AUCTION", "DEPOSIT", "PLACE_BID", "RESULT", "SUBSCRIBE", "EVENT",
        "START_EDGE", "STOP_EDGE", "STATUS", "FAULT",
    }
    assert plan <= set(messages.MESSAGE_TYPES)
    assert not {"ELECTION", "ANSWER", "COORDINATOR"} & set(messages.MESSAGE_TYPES)
