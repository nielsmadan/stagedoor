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

from stagedoor import relay, serve
from stagedoor.build_version import cli_version
from stagedoor.config import (
    CallboardBridge,
    Config,
    ConfigError,
    Room,
    discussion_rooms,
    merged_env,
    relay_shares_socket,
)
from stagedoor.guards import is_int
from stagedoor.process import (
    EXIT_FAILED,
    EXIT_USAGE,
    configure_logging,
    load_config_or_report,
    say,
)
from stagedoor.protocol import (
    BAD_REQUEST,
    INTERNAL,
    RELAY_UNREACHABLE,
    UNKNOWN_ROOM,
    Client,
    ProtocolError,
    error_response,
)
from stagedoor.relay.discussions import discussion_bridge
from stagedoor.telegram import (
    CONTROL_TOPIC_ID,
    TOPIC_NAME_MAX,
    TelegramClient,
    TelegramError,
    TopicProbeState,
)
from stagedoor.timing import utc_now

COMMANDS = {
    "serve": "hold the channel tokens, poll each channel and serve the socket",
    "relay": "carry inbound messages to agent sessions and replies back",
    "send": "send a message to a room",
    "status": "show the state of serve",
    "rooms": "list the configured rooms",
    "create-topic": "create a Telegram forum topic for a room",
    "rename-topic": "rename a configured room's Telegram forum topic",
    "discussion": "open, show or close the temporary discussion of a room",
    "doctor": "check the configuration and connectivity",
}

DISCUSSION_ACTIONS = {
    "open": "open a discussion with some of the room's members",
    "status": "show the room's current or latest discussion",
    "close": "close a discussion and release its members",
}
RELAY_TIMEOUT = 180.0

EXIT_UNKNOWN_ROOM = 3
EXIT_UNREACHABLE = 4

SEND_EPILOG = """\
Formatting:
  Plain text is the default: bodies and --from labels stay literal. With --from,
  the sender label is emphasized in bold automatically (including relayed replies).

  With --markdown, the body is sent as Telegram rich Markdown (sendRichMessage),
  not MarkdownV2. Supports headings (# Title), bold (**bold**), lists (- item),
  tables (| col | val |), and collapsible details (<details><summary>More</summary>,
  blank line, content, blank line, </details>). Rich Markdown supports arbitrary
  HTML and media, so only pass --markdown for trusted formatted content; --from
  stays escaped and literal.
  Limits: 32768 characters and 500 blocks (longer plain text splits at 4096).
  If Telegram definitively rejects formatting, the original is sent once as
  plain text with a warning. See README for a full multi-line digest example.

Examples:
  stagedoor send ops '**Deploy complete** — 3 checks green' --markdown
  stagedoor send ops --from digest --markdown '# Digest'
"""


def read_stdin() -> str:
    if sys.stdin.isatty():
        say("reading the message from stdin; end with Ctrl-D")
    return sys.stdin.read()


def call_socket(path: Path, op: str, fields: dict[str, Any]) -> dict[str, Any]:
    return Client(path).call(op, **fields)


def call_relay_socket(path: Path, op: str, fields: dict[str, Any]) -> dict[str, Any]:
    return Client(path, RELAY_TIMEOUT, "relay").call(op, **fields)


@dataclass(frozen=True)
class Deps:
    env: Mapping[str, str] = field(default_factory=lambda: dict(os.environ))
    stdin: Callable[[], str] = read_stdin
    clock: Callable[[], datetime] = utc_now
    read_text: Callable[[Path], str] = Path.read_text
    which: Callable[[str], str | None] = shutil.which
    make_client: Callable[[str, httpx.AsyncClient], Any] = TelegramClient
    call: Callable[[Path, str, dict[str, Any]], dict[str, Any]] = call_socket
    call_relay: Callable[[Path, str, dict[str, Any]], dict[str, Any]] = call_relay_socket


def emit(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def add_common(sub: argparse.ArgumentParser, *, json_flag: bool) -> None:
    sub.add_argument("--config", type=Path, metavar="PATH", help="config file")
    if json_flag:
        sub.add_argument("--json", action="store_true", help="print machine-readable JSON")


def add_discussion_actions(sub: argparse.ArgumentParser) -> None:
    actions = sub.add_subparsers(dest="action", required=True)
    for name, summary in DISCUSSION_ACTIONS.items():
        action = actions.add_parser(name, help=summary, description=summary)
        add_common(action, json_flag=True)
        action.add_argument("room", help="room name from the config")
        if name == "open":
            action.add_argument(
                "--members",
                required=True,
                metavar="A,B",
                help="handles to invite, separated by commas, from the members of the room",
            )
        elif name == "close":
            action.add_argument("--id", required=True, help="the discussion ID that open printed")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stagedoor", description="Channel gateway for an agent fleet."
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {cli_version()}")
    commands = parser.add_subparsers(dest="command")
    for name, summary in COMMANDS.items():
        if name == "send":
            sub = commands.add_parser(
                name,
                help=summary,
                description=summary,
                epilog=SEND_EPILOG,
                formatter_class=argparse.RawDescriptionHelpFormatter,
            )
        else:
            sub = commands.add_parser(name, help=summary, description=summary)
        if name in {"serve", "relay", "doctor"}:
            add_common(sub, json_flag=False)
        elif name == "discussion":
            add_discussion_actions(sub)
        elif name == "rooms":
            add_common(sub, json_flag=True)
        elif name == "status":
            add_common(sub, json_flag=True)
            sub.add_argument(
                "--ids",
                action="store_true",
                help="include chat and sender IDs for the last dropped message",
            )
        elif name == "create-topic":
            add_common(sub, json_flag=True)
            sub.add_argument("room", help="room name (configured, or new with --channel)")
            sub.add_argument(
                "--title",
                metavar="TITLE",
                help="topic title in Telegram (defaults to the room name)",
            )
            sub.add_argument(
                "--channel",
                metavar="CHANNEL",
                help="channel name (required when the room is not configured)",
            )
        elif name == "rename-topic":
            add_common(sub, json_flag=True)
            sub.add_argument("room", help="configured room name")
            sub.add_argument(
                "--title",
                required=True,
                metavar="TITLE",
                help=f"new topic title in Telegram (1-{TOPIC_NAME_MAX} characters)",
            )
        elif name == "send":
            add_common(sub, json_flag=True)
            sub.add_argument("room", help="room name from the config")
            sub.add_argument("text", nargs="?", help="message text; read from stdin when omitted")
            sub.add_argument("--silent", action="store_true", help="send without a notification")
            sub.add_argument("--from", dest="sender", metavar="LABEL", help="sender label prefix")
            sub.add_argument("--reply-to", type=int, metavar="ID", help="inbound message id")
            sub.add_argument("--key", metavar="KEY", help="idempotency key")
            sub.add_argument(
                "--markdown",
                action="store_true",
                help="send body as Telegram rich Markdown (not MarkdownV2)",
            )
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
        **({"markdown": True} if args.markdown else {}),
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


def _format_drop(channel: str, reason: str, count: int, info: Any) -> str:
    base = f"{channel}/{reason}={count}"
    if not isinstance(info, Mapping):
        return base
    parts = [
        f"{label} {info[key]}"
        for key, label in (("chat_id", "chat"), ("topic_id", "topic"), ("sender_id", "sender"))
        if info.get(key) is not None
    ]
    return f"{base} (last {', '.join(parts)})" if parts else base


def format_status(status: Mapping[str, Any], now: datetime) -> str:
    lines = [f"serve {status['version']}"]
    for name, state in status["channels"].items():
        line = f"channel {name}: polled {age(state['last_poll_at'], now)}"
        if state["last_error"]:
            line += f"; last error {age(state['last_error_at'], now)}: {state['last_error']}"
        lines.append(line)
    lines.append(f"pending inbound: {status['pending_inbound']}")
    last_drops = status.get("last_drops_today")
    last_by_channel = last_drops if isinstance(last_drops, Mapping) else {}
    drops = [
        _format_drop(
            channel,
            reason,
            count,
            last_by_channel.get(channel, {}).get(reason)
            if isinstance(last_by_channel.get(channel), Mapping)
            else None,
        )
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
    fields: dict[str, Any] = {"include_ids": True} if args.ids else {}
    result = call_serve(config, deps, "status", fields)
    if isinstance(result, ConnectionError | ProtocolError):
        say(str(result))
        return EXIT_FAILED
    if args.json:
        emit(result)
    else:
        print(format_status(result, deps.clock()))
    return 0


def format_discussion(result: Mapping[str, Any]) -> str:
    found = result["discussion"]
    if found is None:
        return f"room {result['room']}: no discussion in the last 30 days"
    lines = [
        f"room {result['room']}: {'open' if result['active'] else 'not open'}",
        f"discussion {found['id']}: {found['state']}, group {found['group']}",
        f"members: {', '.join(found['members'])}",
    ]
    if found["expires_at"]:
        lines.append(f"closes at {found['expires_at']} unless somebody writes")
    if found["close_reason"]:
        lines.append(f"close reason: {found['close_reason']}")
    if found["error"]:
        lines.append(f"problem: {found['error']}")
    return "\n".join(lines)


def describe_unavailable(member: Mapping[str, Any]) -> str:
    until = f" until {member['until']}" if member["until"] else ""
    return f"{member['handle']} is {str(member['reason']).replace('_', ' ')}{until}"


def ask_relay(config: Config, deps: Deps, op: str, fields: dict[str, Any]) -> dict[str, Any]:
    if relay_shares_socket(config):
        raise ConnectionError("the relay has no socket of its own; set relay.socket")
    return deps.call_relay(config.relay.socket, op, fields)


def report_unreachable_relay(
    config: Config, args: argparse.Namespace, problem: ConnectionError
) -> int:
    try:
        discussion_bridge(config, args.room)
    except ProtocolError as exc:
        return report_send_error(exc, as_json=args.json)
    error = ProtocolError(RELAY_UNREACHABLE, str(problem), permanent=False)
    report_send_error(error, as_json=args.json)
    return EXIT_UNREACHABLE


def run_discussion(args: argparse.Namespace, deps: Deps) -> int:
    config = load(args, deps)
    if config is None:
        return EXIT_USAGE
    fields: dict[str, Any] = {"room": args.room}
    if args.action == "open":
        fields["members"] = [member.strip() for member in args.members.split(",")]
    elif args.action == "close":
        fields["id"] = args.id
    try:
        result = ask_relay(config, deps, f"discussion.{args.action}", fields)
    except ConnectionError as exc:
        return report_unreachable_relay(config, args, exc)
    except ProtocolError as exc:
        if exc.code == INTERNAL and args.action != "status":
            exc = ProtocolError(
                INTERNAL,
                f"{exc.message}; it may have been carried out, check with "
                f"`stagedoor discussion status {args.room}`",
                permanent=False,
            )
        return report_send_error(exc, as_json=args.json)
    warnings = [*result["warnings"], *map(describe_unavailable, result["unavailable"])]
    for warning in warnings:
        say(f"warning: {warning}")
    if args.json:
        emit(result)
    else:
        print(format_discussion(result))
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

    def warn(self, what: str, why: str) -> None:
        print(f"WARN  {what}: {why}")

    def fail(self, what: str, why: str) -> None:
        self.failed = True
        print(f"FAIL  {what}: {why}")


async def _probe_existing_topic(
    client: Any, chat_id: int, topic_id: int
) -> tuple[TopicProbeState, str | None]:
    try:
        chat = await client.get_chat(chat_id)
    except TelegramError as exc:
        return "unknown", str(exc)
    if chat.get("is_forum") is not True:
        return "unknown", "chat does not have topics enabled"
    control = await client.probe_forum_topic(chat_id, CONTROL_TOPIC_ID)
    if control.state != "lost":
        return "unknown", f"control probe inconclusive: {control.detail or control.state}"
    probe = await client.probe_forum_topic(chat_id, topic_id)
    return probe.state, probe.detail


def _resolve_topic_target(
    config: Config, room_name: str, channel_arg: str | None
) -> tuple[Room | None, str] | None:
    if not room_name.strip():
        say("room name must not be empty")
        return None
    room = config.rooms.get(room_name)
    if room is not None:
        if channel_arg is not None and channel_arg != room.channel:
            say(f"room {room.name!r} uses channel {room.channel!r}, not {channel_arg!r}")
            return None
        return room, room.channel
    if channel_arg is None:
        say(
            f"unknown room {room_name!r}; pass --channel to create a topic for an unconfigured room"
        )
        return None
    if channel_arg not in config.channels:
        say(f"unknown channel {channel_arg!r}")
        return None
    return None, channel_arg


@dataclass(frozen=True)
class _TopicInput:
    room: Room | None
    room_name: str
    channel_name: str
    chat_id: int
    token: str
    title: str


def _validate_topic_title(title: str) -> str | None:
    if not title.strip() or len(title) > TOPIC_NAME_MAX:
        say(f"topic title must be 1 to {TOPIC_NAME_MAX} characters")
        return None
    return title


def _resolve_channel_token(config: Config, channel_name: str, deps: Deps) -> tuple[int, str] | None:
    try:
        env = merged_env(config, deps.env, deps.read_text)
    except ConfigError as exc:
        say(str(exc))
        return None
    channel = config.channels[channel_name]
    token = env.get(channel.token_env)
    if not token:
        say(
            f"environment variable {channel.token_env} "
            f"(channels.{channel_name}.token_env) is not set"
        )
        return None
    return channel.chat_id, token


def _prepare_topic_input(args: argparse.Namespace, deps: Deps) -> _TopicInput | None:
    config = load(args, deps)
    if config is None:
        return None
    target = _resolve_topic_target(config, args.room, args.channel)
    if target is None:
        return None
    room, channel_name = target
    title = _validate_topic_title(args.title if args.title is not None else args.room)
    if title is None:
        return None
    creds = _resolve_channel_token(config, channel_name, deps)
    if creds is None:
        return None
    chat_id, token = creds
    return _TopicInput(
        room=room,
        room_name=args.room,
        channel_name=channel_name,
        chat_id=chat_id,
        token=token,
        title=title,
    )


def _report_topic_error(message: str, *, uncertain: bool, as_json: bool) -> int:
    say(message)
    if as_json:
        emit({"ok": False, "error": {"message": message, "uncertain": uncertain}})
    return EXIT_FAILED


async def _execute_create_topic(
    target: _TopicInput, deps: Deps
) -> tuple[dict[str, Any] | None, list[str], tuple[str, bool] | None]:
    warnings: list[str] = []
    async with httpx.AsyncClient() as http:
        client = deps.make_client(target.token, http)
        if target.room is not None and target.room.topic_id is not None:
            state, detail = await _probe_existing_topic(
                client, target.chat_id, target.room.topic_id
            )
            if state == "present":
                message = (
                    f"room {target.room.name!r} already has an existing topic "
                    f"({target.room.topic_id}); refusing to create another"
                )
                return None, warnings, (message, False)
            if state != "lost":
                warnings.append(
                    f"could not determine whether existing topic {target.room.topic_id} "
                    f"still exists ({detail}); proceeding"
                )
        try:
            created = await client.create_forum_topic(target.chat_id, target.title)
        except TelegramError as exc:
            if exc.sent is None:
                message = (
                    f"{exc}; the topic may have been created — check the chat before trying again"
                )
                return None, warnings, (message, True)
            return None, warnings, (str(exc), False)
    return created, warnings, None


def run_create_topic(args: argparse.Namespace, deps: Deps) -> int:
    configure_logging()
    target = _prepare_topic_input(args, deps)
    if target is None:
        return EXIT_USAGE
    created, warnings, error = asyncio.run(_execute_create_topic(target, deps))
    for warning in warnings:
        say(f"warning: {warning}")
    if error is not None:
        message, uncertain = error
        return _report_topic_error(message, uncertain=uncertain, as_json=args.json)
    assert created is not None  # noqa: S101 - set when error is None
    topic_id = created["message_thread_id"]
    config_line = f"topic_id = {topic_id}"
    if args.json:
        emit(
            {
                "ok": True,
                "room": target.room_name,
                "channel": target.channel_name,
                "title": target.title,
                "topic_id": topic_id,
                "config_line": config_line,
                "warnings": warnings,
            }
        )
    else:
        print(
            f"created topic {topic_id} for room {target.room_name} on channel {target.channel_name}"
        )
        print(f"add to [rooms.{target.room_name}]:")
        print(config_line)
    return 0


@dataclass(frozen=True)
class _RenameTopicInput:
    room_name: str
    channel_name: str
    chat_id: int
    topic_id: int
    token: str
    title: str


def _resolve_rename_topic_target(config: Config, room_name: str) -> tuple[Room, int] | None:
    if not room_name.strip():
        say("room name must not be empty")
        return None
    room = config.rooms.get(room_name)
    if room is None:
        say(f"unknown room {room_name!r}")
        return None
    if room.topic_id is None:
        say(f"room {room.name!r} uses the General topic and cannot be renamed")
        return None
    return room, room.topic_id


def _prepare_rename_topic_input(args: argparse.Namespace, deps: Deps) -> _RenameTopicInput | None:
    config = load(args, deps)
    if config is None:
        return None
    target = _resolve_rename_topic_target(config, args.room)
    if target is None:
        return None
    room, topic_id = target
    title = _validate_topic_title(args.title)
    if title is None:
        return None
    creds = _resolve_channel_token(config, room.channel, deps)
    if creds is None:
        return None
    chat_id, token = creds
    return _RenameTopicInput(
        room_name=room.name,
        channel_name=room.channel,
        chat_id=chat_id,
        topic_id=topic_id,
        token=token,
        title=title,
    )


async def _execute_rename_topic(target: _RenameTopicInput, deps: Deps) -> tuple[str, bool] | None:
    async with httpx.AsyncClient() as http:
        client = deps.make_client(target.token, http)
        try:
            await client.edit_forum_topic(target.chat_id, target.topic_id, target.title)
        except TelegramError as exc:
            if exc.sent is None:
                message = (
                    f"{exc}; the topic may have been renamed — check the chat before trying again"
                )
                return message, True
            return str(exc), False
    return None


def run_rename_topic(args: argparse.Namespace, deps: Deps) -> int:
    configure_logging()
    target = _prepare_rename_topic_input(args, deps)
    if target is None:
        return EXIT_USAGE
    error = asyncio.run(_execute_rename_topic(target, deps))
    if error is not None:
        message, uncertain = error
        return _report_topic_error(message, uncertain=uncertain, as_json=args.json)
    if args.json:
        emit(
            {
                "ok": True,
                "room": target.room_name,
                "channel": target.channel_name,
                "topic_id": target.topic_id,
                "title": target.title,
            }
        )
    else:
        print(
            f"renamed topic {target.topic_id} for room {target.room_name} "
            f"on channel {target.channel_name} to {target.title!r}"
        )
    return 0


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
        await check_topics(report, client, config, name, channel.chat_id)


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
        if member.get("can_manage_topics") is True:
            report.ok(f"channels.{name}: bot can manage topics")
        else:
            report.warn(
                f"channels.{name}: manage topics",
                "bot lacks can_manage_topics right; create-topic will fail",
            )
    else:
        report.fail(
            f"channels.{name}: administrator",
            f"bot is {status!r}, not administrator; privacy mode hides topic messages",
        )


async def check_topics(
    report: Report, client: Any, config: Config, name: str, chat_id: int
) -> None:
    rooms = [
        (room.name, room.topic_id)
        for room in config.rooms.values()
        if room.channel == name and room.topic_id is not None
    ]
    if not rooms:
        return
    try:
        chat = await client.get_chat(chat_id)
    except TelegramError as exc:
        report.fail(f"channels.{name}: getChat", str(exc))
        return
    if chat.get("is_forum") is not True:
        report.fail(f"channels.{name}: forum", "chat does not have topics enabled")
        return
    report.ok(f"channels.{name}: chat is a forum")
    control = await client.probe_forum_topic(chat_id, CONTROL_TOPIC_ID)
    if control.state != "lost":
        detail = control.detail or control.state
        report.warn(
            f"channels.{name}: topics",
            f"cannot check topics (control probe did not report missing topic: {detail})",
        )
        return
    for room_name, topic_id in rooms:
        probe = await client.probe_forum_topic(chat_id, topic_id)
        label = f"rooms.{room_name}: topic {topic_id}"
        if probe.state == "present":
            report.ok(f"{label} exists")
        elif probe.state == "lost":
            report.fail(label, "topic no longer exists (message thread not found)")
        else:
            report.warn(label, f"cannot tell whether topic exists ({probe.detail or probe.state})")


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


def check_relay(report: Report, config: Config, deps: Deps) -> None:
    room = next(iter(discussion_rooms(config.rooms)), None)
    if room is None:
        return
    try:
        ask_relay(config, deps, "discussion.status", {"room": room})
    except (ConnectionError, ProtocolError) as exc:
        report.fail("relay", str(exc))
    else:
        report.ok("relay answers discussion requests")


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
    check_relay(report, config, deps)
    return EXIT_FAILED if report.failed else 0


HANDLERS: dict[str, Callable[[argparse.Namespace, Deps], int]] = {
    "send": run_send,
    "status": run_status,
    "rooms": run_rooms,
    "create-topic": run_create_topic,
    "rename-topic": run_rename_topic,
    "discussion": run_discussion,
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
