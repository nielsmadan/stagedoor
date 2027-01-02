import itertools
import json
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from conftest import config_from, home_channel
from stagedoor.config import Config
from stagedoor.model import InboundMessage, inbound_to_json
from stagedoor.protocol import ProtocolError
from stagedoor.relay.context import RelayDeps
from stagedoor.relay.history import Paging
from stagedoor.relay.loop import Relay
from stagedoor.relay.runner import CompletedRun
from stagedoor.relay.state import RelayState
from stagedoor.timing import iso

START = datetime(2026, 12, 10, 14, 2, 0, tzinfo=UTC)


def config_data(root: Path) -> dict[str, Any]:
    return {
        "state_dir": str(root / "state"),
        "socket": "/nonexistent/stagedoor.sock",
        "channels": {"home": home_channel()},
        "rooms": {
            "ops": {
                "channel": "home",
                "topic_id": 3,
                "bridge": "callboard",
                "members": ["builder-1", "reviewer-1", "ghost"],
            },
            "lab": {"channel": "home", "topic_id": 4, "bridge": "callboard", "members": ["alice"]},
            "hooks": {
                "channel": "home",
                "topic_id": 9,
                "bridge": "command",
                "command": ["deliver-to", "{room}", "x{room}y"],
            },
            "alerts": {"channel": "home", "topic_id": 6},
        },
        "relay": {"callboard_handle": "telegram", "callboard_bin": "cb", "poll_seconds": 5},
    }


def reply_failures(path: Path) -> list[tuple[str, str, str]]:
    with closing(sqlite3.connect(path)) as conn:
        rows = conn.execute("SELECT callboard_message_id, error, at FROM reply_failures")
        return [(row[0], row[1], row[2]) for row in rows]


def make_config(root: Path, **overrides: Any) -> Config:
    return config_from({**config_data(root), **overrides}, root)


def ok_run(payload: Mapping[str, Any]) -> CompletedRun:
    return CompletedRun(0, json.dumps({"schema_version": 1, "status": "ok", **payload}), "", False)


def error_run(code: str, exit_code: int = 3, **extra: Any) -> CompletedRun:
    payload = {
        "schema_version": 1,
        "status": "error",
        "exit_code": exit_code,
        "error": {"code": code, "message": f"{code} happened"},
        **extra,
    }
    return CompletedRun(exit_code, json.dumps(payload), "", False)


@dataclass
class Call:
    argv: list[str]
    stdin: str | None
    env: Mapping[str, str] | None
    timeout: float


@dataclass
class FakeCallboard:
    participants: dict[str, str] = field(default_factory=dict)
    groups: dict[str, list[str]] = field(default_factory=dict)
    messages: list[dict[str, Any]] = field(default_factory=list)
    calls: list[Call] = field(default_factory=list)
    canned: dict[str, list[CompletedRun]] = field(default_factory=dict)
    commands: list[Call] = field(default_factory=list)
    command_results: list[CompletedRun] = field(default_factory=list)
    hide_threads: bool = False
    timeouts_after_post: int = 0
    counter: int = 0
    clock: Callable[[], datetime] | None = None
    away: dict[str, str | None] = field(default_factory=dict)
    creators: dict[str, tuple[str, str | None]] = field(default_factory=dict)

    def post(
        self, conversation: str, sender: str, body: str, parent: str | None = None
    ) -> dict[str, Any]:
        self.counter += 1
        message: dict[str, Any] = {
            "id": f"cb_{self.counter:012x}",
            "conversation_id": conversation,
            "sender": sender,
            "body": body,
            "parent_id": parent,
            "created_at": "2026-12-10T14:03:00Z" if self.clock is None else iso(self.clock()),
            "attachments": [],
            "unread_by": [],
        }
        self.messages.append(message)
        return message

    def group_messages(self, group: str) -> list[dict[str, Any]]:
        return [m for m in self.messages if m["conversation_id"] == f"group:{group}"]

    def calls_of(self, *words: str) -> list[Call]:
        return [c for c in self.calls if c.argv[1 : 1 + len(words)] == list(words)]

    def fail_next(self, command: str, run: CompletedRun) -> None:
        self.canned.setdefault(command, []).append(run)

    def __call__(
        self,
        argv: Sequence[str],
        *,
        stdin: str | None,
        env: Mapping[str, str] | None,
        timeout: float,
    ) -> CompletedRun:
        call = Call(list(argv), stdin, env, timeout)
        if argv[0] != "cb":
            self.commands.append(call)
            return (
                self.command_results.pop(0)
                if self.command_results
                else CompletedRun(0, "", "", False)
            )
        self.calls.append(call)
        args = [a for a in argv[1:] if a != "--json"]
        actor = None
        if "--as" in args:
            index = args.index("--as")
            actor = args[index + 1]
            del args[index : index + 2]
        command = args[0] if args[0] not in {"group"} else f"group {args[1]}"
        queue = self.canned.get(command)
        if queue:
            return queue.pop(0)
        rest = args[1:] if command == args[0] else args[2:]
        handler = getattr(self, "_" + command.replace(" ", "_"))
        result: CompletedRun = handler(actor, rest, stdin)
        return result

    def _flags(self, rest: list[str]) -> tuple[list[str], dict[str, str]]:
        positional: list[str] = []
        flags: dict[str, str] = {}
        index = 0
        while index < len(rest):
            if rest[index].startswith("--"):
                flags[rest[index]] = rest[index + 1]
                index += 2
            else:
                positional.append(rest[index])
                index += 1
        return positional, flags

    def _refusal(self, actor: str | None, group: str) -> CompletedRun | None:
        if group not in self.groups:
            return error_run("conversation_not_found")
        if actor not in self.groups[group]:
            return error_run("not_a_member")
        return None

    def _who(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        if actor not in self.participants:
            return error_run("unknown_handle")
        return ok_run(
            {
                "warnings": [],
                "you": actor,
                "participants": [
                    {"handle": h, "kind": k, "route": None, "away": self._away_of(h)}
                    for h, k in self.participants.items()
                ],
            }
        )

    def _away_of(self, handle: str) -> dict[str, Any] | None:
        if handle not in self.away:
            return None
        return {"handle": handle, "note": None, "ends_at": self.away[handle]}

    def _join(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        self.participants[rest[0]] = "human" if "--human" in rest else "agent"
        return ok_run({"warnings": [], "participant": {"handle": rest[0], "kind": "human"}})

    def _group_info(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        members = self.groups.get(rest[0])
        if members is None or actor not in members:
            return error_run("conversation_not_found")
        creator, description = self.creators.get(rest[0], (None, None))
        group = {
            "name": rest[0],
            "members": sorted(members),
            "created_by": creator,
            "description": description,
        }
        return ok_run({"warnings": [], "group": group})

    def _group_create(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        positional, flags = self._flags(rest)
        if "--members" not in flags:
            return error_run("usage", 2)
        members = [actor or "", *flags["--members"].split(",")]
        if any(m not in self.participants for m in members):
            return error_run("unknown_handle")
        if positional[0] in self.groups:
            return error_run("group_exists", 1)
        self.groups[positional[0]] = members
        self.creators[positional[0]] = (actor or "", flags.get("--description"))
        return ok_run({"warnings": [], "name": positional[0], "members": sorted(members)})

    def _group_add(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        group, handle = rest
        if handle not in self.participants:
            return error_run("unknown_handle")
        self.groups[group].append(handle)
        return ok_run({"warnings": [], "handle": handle, "added": True})

    def _group_remove(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        group, handle = rest
        refused = self._refusal(actor, group)
        if refused is not None:
            return refused
        if handle not in self.groups[group]:
            return error_run("not_a_member")
        self.groups[group].remove(handle)
        return ok_run({"warnings": [], "handle": handle, "group_deleted": False})

    def _group_send(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        group = rest[0]
        refused = self._refusal(actor, group)
        if refused is not None:
            return refused
        _, flags = self._flags(rest)
        message = self.post(f"group:{group}", actor or "", stdin or "", flags.get("--reply-to"))
        if self.timeouts_after_post:
            self.timeouts_after_post -= 1
            return CompletedRun(-9, "", "", True)
        mentioned = [m for m in self.groups[group] if f"@{m}" in (stdin or "").split()]
        receipts = [
            {"recipient": m, "ping": "hold" if m in self.away else "idle"} for m in mentioned
        ]
        away = [self._away_of(m) for m in mentioned if m in self.away]
        return ok_run({"warnings": [], "message": {**message, "receipts": receipts}, "away": away})

    def _history(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        positional, flags = self._flags(rest)
        refused = self._refusal(actor, positional[0].removeprefix("group:"))
        if refused is not None:
            return refused
        pool = [m for m in self.messages if m["conversation_id"] == positional[0]]
        ids = [m["id"] for m in pool]
        if "--replies-to" in flags:
            parents = {m["id"] for m in self.messages if m["sender"] == flags["--replies-to"]}
            pool = [m for m in pool if m["parent_id"] in parents]
        elif self.hide_threads:
            pool = [m for m in pool if m["parent_id"] is None]
        if "--from" in flags:
            pool = [m for m in pool if m["sender"] == flags["--from"]]
        limit = int(flags.get("--limit", "20"))
        for flag in ("--after", "--before"):
            if flag in flags and flags[flag] not in ids:
                return error_run("message_not_found")
        if "--after" in flags:
            pivot = ids.index(flags["--after"])
            later = [m for m in pool if ids.index(m["id"]) > pivot]
            page, more = later[:limit], len(later) > limit
        else:
            if "--before" in flags:
                pivot = ids.index(flags["--before"])
                pool = [m for m in pool if ids.index(m["id"]) < pivot]
            page, more = pool[-limit:], len(pool) > limit
        cleaned = [{k: v for k, v in m.items() if k != "unread_by"} for m in page]
        return ok_run({"warnings": [], "more": more, "messages": cleaned})

    def _inbox(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        unread = [m for m in self.messages if actor in m["unread_by"]]
        conversations = {
            m["conversation_id"]: {
                "ref": f"@{m['sender']}"
                if m["conversation_id"].startswith("dm:")
                else m["conversation_id"],
                "id": m["conversation_id"],
                "kind": m["conversation_id"].split(":")[0],
            }
            for m in unread
        }
        return ok_run({"warnings": [], "conversations": list(conversations.values())})

    def _read(self, actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        unread = [
            m
            for m in self.messages
            if actor in m["unread_by"] and m["sender"] == rest[0].removeprefix("@")
        ]
        for m in unread:
            m["unread_by"].remove(actor)
        return ok_run({"warnings": [], "messages": unread})


@dataclass
class FakeServe:
    pending: list[InboundMessage] = field(default_factory=list)
    acked: list[int] = field(default_factory=list)
    sends: list[dict[str, Any]] = field(default_factory=list)
    send_errors: list[BaseException] = field(default_factory=list)
    completed_keys: set[str] = field(default_factory=set)
    send_warnings: list[str] = field(default_factory=list)
    pending_calls: list[dict[str, Any]] = field(default_factory=list)
    down: int = 0

    def call(self, op: str, **fields: Any) -> dict[str, Any]:
        if self.down:
            self.down -= 1
            raise ConnectionError("serve is not reachable")
        if op == "inbound.pending":
            self.pending_calls.append(fields)
            waiting = [m for m in self.pending if m.id not in self.acked]
            return {
                "ok": True,
                "messages": [inbound_to_json(m) for m in waiting[: fields["limit"]]],
            }
        if op == "inbound.ack":
            fresh = [i for i in fields["ids"] if i not in self.acked]
            self.acked.extend(fresh)
            return {"ok": True, "acked": len(fresh)}
        assert op == "send"
        key = fields.get("client_key")
        if isinstance(key, str) and key in self.completed_keys:
            return {"ok": True, "id": 1, "warnings": []}
        self.sends.append(fields)
        if self.send_errors:
            raise self.send_errors.pop(0)
        if isinstance(key, str):
            self.completed_keys.add(key)
        return {
            "ok": True,
            "id": len(self.sends),
            "platform_message_ids": [900],
            "warnings": self.send_warnings,
        }


def transient(code: str = "busy") -> ProtocolError:
    return ProtocolError(code, "try later", permanent=False)


def permanent(code: str = "bad_request") -> ProtocolError:
    return ProtocolError(code, "no", permanent=True)


@dataclass
class Clock:
    now: datetime = START

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


@dataclass
class Harness:
    config: Config
    callboard: FakeCallboard
    serve: FakeServe
    clock: Clock
    state: RelayState
    sleeps: list[float]
    deps: RelayDeps
    relay: Relay

    @property
    def state_path(self) -> Path:
        return self.config.relay.state_dir / "relay.sqlite"


def harness(
    root: Path,
    callboard: FakeCallboard | None = None,
    paging: Paging | None = None,
    **overrides: Any,
) -> Harness:
    config = make_config(root, **overrides)
    board = callboard or FakeCallboard(
        participants={"builder-1": "agent", "reviewer-1": "agent", "alice": "human"}
    )
    serve = FakeServe()
    clock = Clock()
    sleeps: list[float] = []
    state = RelayState(config.relay.state_dir / "relay.sqlite")
    deps = RelayDeps(
        runner=board,
        serve=serve,
        clock=clock,
        sleep=sleeps.append,
        env={"PATH": "/bin", "TOKEN_HOME": "123456:relay-must-not-pass-this"},
        paging=paging or Paging(),
        new_id=(f"{n:08x}" for n in itertools.count(1)).__next__,
    )
    relay = Relay(config, state, deps, lambda: False)
    return Harness(config, board, serve, clock, state, sleeps, deps, relay)
