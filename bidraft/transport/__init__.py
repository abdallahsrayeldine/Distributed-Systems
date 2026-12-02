"""Transport package: newline-delimited JSON over TCP (plan Section 5.5, slice S1).

Role: carries plain message dicts between nodes, clients and the dashboard backend, and
provides the hook points where the fault layer can drop or delay messages.
"""
from bidraft.transport.client import PeerClient
from bidraft.transport.framing import (
    MAX_LINE_BYTES,
    FrameTooLarge,
    MalformedMessage,
    decode_line,
    encode_message,
)
from bidraft.transport.server import MessageServer, Reply

__all__ = [
    "MAX_LINE_BYTES",
    "FrameTooLarge",
    "MalformedMessage",
    "MessageServer",
    "PeerClient",
    "Reply",
    "decode_line",
    "encode_message",
]
