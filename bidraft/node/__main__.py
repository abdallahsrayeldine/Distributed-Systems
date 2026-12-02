"""Command line: `python -m bidraft.node --config node.json`.

Role: starts one voter or edge node process. Identity, address and peers come only from the
config file (never from the hostname). Stop it with SIGTERM or Ctrl+C.
"""
import argparse
import asyncio
from pathlib import Path

from bidraft.node.config import NodeConfig
from bidraft.node.node import Node


def main() -> None:
    """Parse arguments and run the node until it is stopped."""
    parser = argparse.ArgumentParser(description="BidRaft node (voter or edge)")
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    try:
        asyncio.run(Node(NodeConfig.load(args.config)).run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
