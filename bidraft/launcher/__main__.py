"""Command line: `python -m bidraft.launcher --config launcher.json --port 47003`.

Role: starts the per-machine supervisor by hand once on each svm machine (and on the laptop in
the local multi-process mode).
"""
import argparse
import asyncio
from pathlib import Path

from bidraft.launcher.launcher import Launcher, run_forever
from bidraft.transport.auth import Authenticator


def main() -> None:
    """Parse arguments and serve until interrupted."""
    parser = argparse.ArgumentParser(description="BidRaft per-machine launcher")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=47003)
    parser.add_argument("--key-file", default=None,
                        help="cluster key file: every command must be signed (D35)")
    args = parser.parse_args()
    try:
        asyncio.run(run_forever(Launcher.from_config(args.config), args.host, args.port,
                                Authenticator.from_file(args.key_file)))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
