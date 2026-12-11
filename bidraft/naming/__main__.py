"""Command line entry: `python -m bidraft.naming --port 47002`.

Role: starts the single name-server process (plan Section 3: one extra process, high port).
"""
import argparse
import asyncio

from bidraft.naming.server import run_forever
from bidraft.transport.auth import Authenticator


def main() -> None:
    """Parse arguments and run the name server until interrupted."""
    parser = argparse.ArgumentParser(description="BidRaft name server (SRV-style records)")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=47002)
    parser.add_argument("--heartbeat-interval", type=float, default=5.0,
                        help="seconds between node heartbeats; three missed removes a node")
    parser.add_argument("--key-file", default=None,
                        help="cluster key file: REGISTER and HEARTBEAT must be signed (D35)")
    args = parser.parse_args()
    try:
        asyncio.run(run_forever(args.host, args.port, args.heartbeat_interval,
                                Authenticator.from_file(args.key_file)))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
