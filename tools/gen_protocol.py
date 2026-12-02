"""Generate docs/PROTOCOL.md from bidraft/messages.py.

Role: documentation tooling. Run `python tools/gen_protocol.py` after changing a message;
`tests/hygiene/test_protocol_doc.py` fails if the committed file differs from this output.
"""
import json
from pathlib import Path

from bidraft import messages

ROOT = Path(__file__).resolve().parent.parent
TARGET = ROOT / "docs" / "PROTOCOL.md"

HEADER = """# Wire protocol

*Generated from `bidraft/messages.py` by `tools/gen_protocol.py`. Do not edit by hand.*

All messages are JSON, one object per line over TCP. Every message carries `type`, `from`
(sender id) and `req_id`; a reply also carries `reply_to` (the request's `req_id`). Raft messages
carry `term`. Times are integer milliseconds. The set follows plan Section 7; types marked with a
deviation id (see `DEVIATIONS.md`) are additions. The Bully messages (ELECTION, ANSWER,
COORDINATOR) are removed: Raft is the only election.

Replies to requests use `RESULT` (or `NOT_LEADER`); streaming updates use `EVENT`.
"""


def render() -> str:
    """Return the full text of PROTOCOL.md."""
    out = [HEADER]
    families: list[str] = []
    for spec in messages.SPECS:
        if spec.family not in families:
            families.append(spec.family)
    for family in families:
        out.append("\n## %s\n" % family)
        for spec in (s for s in messages.SPECS if s.family == family):
            tag = " (added: %s)" % spec.added if spec.added else ""
            out.append("\n### %s%s\n" % (spec.type, tag))
            out.append("%s From **%s** to **%s**.\n" % (spec.purpose, spec.sender, spec.receiver))
            if spec.required:
                out.append("Required fields: %s.\n" % ", ".join("`%s`" % f for f in spec.required))
            out.append("\n```json\n%s\n```\n" % json.dumps(spec.example, indent=2))
    return "".join(out)


def main() -> None:
    """Write docs/PROTOCOL.md."""
    TARGET.write_text(render(), encoding="utf-8", newline="\n")
    print("wrote", TARGET)


if __name__ == "__main__":
    main()
