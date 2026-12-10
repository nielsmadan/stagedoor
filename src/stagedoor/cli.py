import argparse
import sys
from collections.abc import Sequence

from stagedoor import __version__

COMMANDS = {
    "serve": "hold the channel tokens, poll each channel and serve the socket",
    "relay": "carry inbound messages to agent sessions and replies back",
    "send": "send a message to a room",
    "status": "show the state of serve",
    "rooms": "list the configured rooms",
    "doctor": "check the configuration and connectivity",
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stagedoor", description="Channel gateway for an agent fleet."
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command")
    for name, summary in COMMANDS.items():
        commands.add_parser(name, help=summary, description=summary)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help(sys.stderr)
        return 2
    print(f"stagedoor {args.command}: not implemented", file=sys.stderr)
    return 2
