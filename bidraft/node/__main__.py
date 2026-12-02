"""Command line: `python -m bidraft.node --config node.json [--id e1 --port 47011 ...]`.

Role: starts one voter or edge node process. Identity, address and peers come only from the
config file (never from the hostname); `--id`, `--port`, `--role`, `--host` and `--data-dir`
override single fields so the launcher can start edge nodes from one template file. Stop it with
SIGTERM or Ctrl+C.
"""
import argparse
import asyncio
import json
from pathlib import Path

from bidraft.node.config import NodeConfig
from bidraft.node.node import Node


def build_config(args: argparse.Namespace) -> NodeConfig:
    """Read the config file and apply the command-line overrides."""
    raw = json.loads(Path(args.config).read_text(encoding="utf-8"))
    for key, value in (("id", args.id), ("port", args.port), ("role", args.role),
                       ("host", args.host), ("data_dir", args.data_dir)):
        if value is not None:
            raw[key] = value
    return NodeConfig.from_dict(raw)


def main() -> None:
    """Parse arguments and run the node until it is stopped."""
    parser = argparse.ArgumentParser(description="BidRaft node (voter or edge)")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--id")
    parser.add_argument("--port", type=int)
    parser.add_argument("--role", choices=["voter", "edge"])
    parser.add_argument("--host")
    parser.add_argument("--data-dir")
    args = parser.parse_args()
    try:
        asyncio.run(Node(build_config(args)).run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
