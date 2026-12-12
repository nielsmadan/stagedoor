import argparse
import asyncio
import json
import os
import shutil
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx

from stagedoor import __version__, relay, serve
from stagedoor.config import (
    CallboardBridge,
    Config,
    ConfigError,
    Room,
    merged_env,
)
from stagedoor.guards import is_int
from stagedoor.process import (
    EXIT_FAILED,
    EXIT_USAGE,
    configure_logging,
    load_config_or_report,
    say,
)
from stagedoor.protocol import BAD_REQUEST, UNKNOWN_ROOM, Client, ProtocolError, error_response
from stagedoor.telegram import TelegramClient, TelegramError
from stagedoor.timing import utc_now

COMMANDS = {
    "serve": "hold the channel tokens, poll each channel and serve the socket",
    "relay": "carry inbound messages to agent sessions and replies back",
    "send": "send a message to a room",
    "status": "show the state of serve",
    "rooms": "list the configured rooms",
    "doctor": "check the configuration and connectivity",
}

EXIT_UNKNOWN_ROOM = 3
EXIT_UNREACHABLE = 4


def read_stdin() -> str:
    if sys.stdin.isatty():
        say("reading the message from stdin; end with Ctrl-D")
    return sys.stdin.read()


def call_socket(path: Path, op: str, fields: dict[str, Any]) -> dict[str, Any]:
    return Client(path).call(op, **fields)


@dataclass(frozen=True)
class Deps:
    env: Mapping[str, str] = field(default_factory=lambda: dict(os.environ))
    stdin: Callable[[], str] = read_stdin
    clock: Callable[[], datetime] = utc_now
    read_text: Callable[[Path], str] = Path.read_text
    which: Callable[[str], str | None] = shutil.which
    make_client: Callable[[str, httpx.AsyncClient], Any] = TelegramClient
    call: Callable[[Path, str, dict[str, Any]], dict[str, Any]] = call_socket


def emit(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def add_common(sub: argparse.ArgumentParser, *, json_flag: bool) -> None:
    sub.add_argument("--config", type=Path, metavar="PATH", help="config file")
    if json_flag:
        sub.add_argument("--json", action="store_true", help="print machine-readable JSON")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stagedoor", description="Channel gateway for an agent fleet."
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command")
    for name, summary in COMMANDS.items():
        sub = commands.add_parser(name, help=summary, description=summary)
        if name in {"serve", "relay", "doctor"}:
            add_common(sub, json_flag=False)
        elif name in {"status", "rooms"}:
            add_common(sub, json_flag=True)
        elif name == "send":
            add_common(sub, json_flag=True)
            sub.add_argument("room", help="room name from the config")
            sub.add_argument("text", nargs="?", help="message text; read from stdin when omitted")
            sub.add_argument("--silent", action="store_true", help="send without a notification")
            sub.add_argument("--from", dest="sender", metavar="LABEL", help="sender label prefix")
            sub.add_argument("--reply-to", type=int, metavar="ID", help="inbound message id")
            sub.add_argument("--key", metavar="KEY", help="idempotency key")
    return parser


def load(args: argparse.Namespace, deps: Deps) -> Config | None:
    return load_config_or_report(args.config, deps.env)


def call_serve(
    config: Config, deps: Deps, op: str, fields: dict[str, Any]
) -> dict[str, Any] | ProtocolError | ConnectionError:
    try:
        return deps.call(config.socket, op, fields)
    except (ProtocolError, ConnectionError) as exc:
        return exc


def send_exit_code(error: ProtocolError) -> int:
    if error.code == UNKNOWN_ROOM:
        return EXIT_UNKNOWN_ROOM
    return EXIT_USAGE if error.code == BAD_REQUEST else EXIT_FAILED


def run_send(args: argparse.Namespace, deps: Deps) -> int:
    config = load(args, deps)
    if config is None:
        return EXIT_USAGE
    try:
        text = args.text if args.text is not None else deps.stdin()
    except UnicodeDecodeError:
        say("message text on stdin is not valid UTF-8")
        return EXIT_USAGE
    if not text.strip():
        say("message text is empty")
        return EXIT_USAGE
    fields = {
        "room": args.room,
        "text": text,
        "silent": args.silent,
        "sender": args.sender,
        "reply_to": args.reply_to,
        "client_key": args.key,
    }
    result = call_serve(config, deps, "send", {k: v for k, v in fields.items() if v is not None})
    if isinstance(result, ConnectionError):
        say(str(result))
        return EXIT_UNREACHABLE
    if isinstance(result, ProtocolError):
        return report_send_error(result, as_json=args.json)
    for warning in result.get("warnings", []):
        say(f"warning: {warning}")
    if args.json:
        emit(result)
    else:
        print(format_sent(result, args.room))
    return 0


def format_sent(result: Mapping[str, Any], requested_room: str) -> str:
    room = result.get("room", requested_room)
    if result.get("repeated"):
        return f"already sent {result['id']} to {room} (repeated --key; nothing sent)"
    return f"sent {result['id']} to {room}"


def report_send_error(error: ProtocolError, *, as_json: bool) -> int:
    retry = f" (retry after {error.retry_after:g}s)" if error.retry_after is not None else ""
    say(f"{error}{retry}")
    if as_json:
        emit(error_response(error))
    return send_exit_code(error)


def age(stamp: str | None, now: datetime) -> str:
    if stamp is None:
        return "never"
    then = datetime.fromisoformat(stamp)
    seconds = max(0, int((now - then).total_seconds()))
    return f"{seconds}s ago"


def format_status(status: Mapping[str, Any], now: datetime) -> str:
    lines = [f"serve {status['version']}"]
    for name, state in status["channels"].items():
        line = f"channel {name}: polled {age(state['last_poll_at'], now)}"
        if state["last_error"]:
            line += f"; last error {age(state['last_error_at'], now)}: {state['last_error']}"
        lines.append(line)
    lines.append(f"pending inbound: {status['pending_inbound']}")
    drops = [
        f"{channel}/{reason}={count}"
        for channel, reasons in status["drops_today"].items()
        for reason, count in sorted(reasons.items())
    ]
    lines.append(f"drops today: {', '.join(drops) if drops else 'none'}")
    problems = [f"{state}={count}" for state, count in sorted(status["outbound_problems"].items())]
    lines.append(f"outbound problems: {', '.join(problems) if problems else 'none'}")
    return "\n".join(lines)


def run_status(args: argparse.Namespace, deps: Deps) -> int:
    config = load(args, deps)
    if config is None:
        return EXIT_USAGE
    result = call_serve(config, deps, "status", {})
    if isinstance(result, ConnectionError | ProtocolError):
        say(str(result))
        return EXIT_FAILED
    if args.json:
        emit(result)
    else:
        print(format_status(result, deps.clock()))
    return 0


def room_json(room: Room) -> dict[str, Any]:
    return {
        "name": room.name,
        "channel": room.channel,
        "topic_id": room.topic_id,
        "bridge": None if room.bridge is None else room.bridge.kind,
    }


def run_rooms(args: argparse.Namespace, deps: Deps) -> int:
    config = load(args, deps)
    if config is None:
        return EXIT_USAGE
    rooms = [room_json(room) for room in config.rooms.values()]
    if args.json:
        emit(rooms)
        return 0
    for room in rooms:
        topic = "General" if room["topic_id"] is None else f"topic {room['topic_id']}"
        print(f"{room['name']}\t{room['channel']}\t{topic}\t{room['bridge'] or 'send-only'}")
    return 0


@dataclass
class Report:
    failed: bool = False

    def ok(self, what: str) -> None:
        print(f"ok    {what}")

    def fail(self, what: str, why: str) -> None:
        self.failed = True
        print(f"FAIL  {what}: {why}")


async def check_channel(report: Report, config: Config, name: str, token: str, deps: Deps) -> None:
    channel = config.channels[name]
    async with httpx.AsyncClient() as http:
        client = deps.make_client(token, http)
        try:
            me = await client.get_me()
            report.ok(f"channels.{name}: getMe answers as @{me.get('username', '?')}")
        except TelegramError as exc:
            report.fail(f"channels.{name}: getMe", str(exc))
            return
        await check_webhook(report, client, name)
        await check_admin(report, client, name, channel.chat_id, me.get("id"))


async def check_webhook(report: Report, client: Any, name: str) -> None:
    try:
        info = await client.get_webhook_info()
    except TelegramError as exc:
        report.fail(f"channels.{name}: getWebhookInfo", str(exc))
        return
    if info.get("url"):
        report.fail(f"channels.{name}: webhook", "a webhook is set, polling will 409")
    else:
        report.ok(f"channels.{name}: no webhook set")


async def check_admin(report: Report, client: Any, name: str, chat_id: int, bot_id: object) -> None:
    if not is_int(bot_id):
        report.fail(f"channels.{name}: administrator", "getMe returned no bot id")
        return
    try:
        member = await client.get_chat_member(chat_id, bot_id)
    except TelegramError as exc:
        report.fail(f"channels.{name}: getChatMember", str(exc))
        return
    status = member.get("status")
    if status == "administrator":
        report.ok(f"channels.{name}: bot is an administrator of the chat")
    else:
        report.fail(
            f"channels.{name}: administrator",
            f"bot is {status!r}, not administrator; privacy mode hides topic messages",
        )


def check_binaries(report: Report, config: Config, deps: Deps) -> None:
    if not any(isinstance(room.bridge, CallboardBridge) for room in config.rooms.values()):
        return
    for binary in (config.relay.callboard_bin, "bellhop"):
        if deps.which(binary):
            report.ok(f"{binary} found on PATH")
        else:
            report.fail(binary, "not found on PATH")


def check_channels(report: Report, config: Config, env: Mapping[str, str], deps: Deps) -> None:
    for name, channel in config.channels.items():
        token = env.get(channel.token_env)
        if token:
            report.ok(f"channels.{name}: {channel.token_env} is set")
            asyncio.run(check_channel(report, config, name, token, deps))
        else:
            report.fail(f"channels.{name}", f"environment variable {channel.token_env} is not set")


def check_serve(report: Report, config: Config, deps: Deps) -> None:
    result = call_serve(config, deps, "status", {})
    if isinstance(result, ConnectionError | ProtocolError):
        report.fail("serve", str(result))
    else:
        report.ok(f"serve answers status (version {result.get('version')})")


def run_doctor(args: argparse.Namespace, deps: Deps) -> int:
    configure_logging()
    report = Report()
    config = load(args, deps)
    if config is None:
        report.fail("config", "does not parse (see above)")
        return EXIT_FAILED
    report.ok("config parses")
    try:
        env = merged_env(config, deps.env, deps.read_text)
    except ConfigError as exc:
        report.fail("env file", str(exc))
    else:
        check_channels(report, config, env, deps)
    check_binaries(report, config, deps)
    check_serve(report, config, deps)
    return EXIT_FAILED if report.failed else 0


HANDLERS: dict[str, Callable[[argparse.Namespace, Deps], int]] = {
    "send": run_send,
    "status": run_status,
    "rooms": run_rooms,
    "doctor": run_doctor,
}


def main(argv: Sequence[str] | None = None, deps: Deps | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    deps = deps or Deps()
    if args.command is None:
        parser.print_help(sys.stderr)
        return EXIT_USAGE
    if args.command == "serve":
        return serve.main(args.config, deps.env)
    if args.command == "relay":
        return relay.main(args.config, deps.env)
    return HANDLERS[args.command](args, deps)
