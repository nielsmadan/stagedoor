import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal, Protocol

from stagedoor.protocol import ProtocolError
from stagedoor.relay.context import Context
from stagedoor.relay.history import HistoryFailed, HistoryTooLong, Page
from stagedoor.relay.setup import GroupSetup, fixed_rooms, uses_callboard
from stagedoor.timing import iso

log = logging.getLogger(__name__)
WATERMARK_CALLS = 2

Verdict = Literal["forward", "skip", "stop"]


class Gate(Protocol):
    def check(self, message: Mapping[str, Any]) -> Verdict: ...
    def settled(self, message: Mapping[str, Any], *, sent: bool) -> None: ...
    def history_failed(self, problem: str, code: str | None) -> None: ...


@dataclass(frozen=True)
class Source:
    room: str
    group: str
    gate: Gate | None = None


def reply_fields(
    message: Mapping[str, Any], room: str, handle: str, reply_to: int | None
) -> dict[str, Any] | None:
    sender = message.get("sender")
    body = message.get("body")
    if sender == handle or not isinstance(body, str) or not body.strip():
        return None
    fields: dict[str, Any] = {
        "room": room,
        "text": body,
        "sender": str(sender),
        "client_key": f"cb:{message['id']}",
    }
    if reply_to is not None:
        fields["reply_to"] = reply_to
    return fields


class ReplyForwarder:
    def __init__(self, ctx: Context, setup: GroupSetup) -> None:
        self._ctx = ctx
        self._setup = setup
        self._state = ctx.state
        self._rooms = fixed_rooms(ctx.config)

    def run(self) -> None:
        for room, bridge in self._rooms:
            if self._ctx.stopping():
                return
            if self._setup.members(room.name) is not None:
                self.forward(Source(room.name, bridge.group))

    def forward(self, source: Source) -> bool:
        main = self._forward_stream(source, thread=False)
        if self._ctx.stopping():
            return False
        return self._forward_stream(source, thread=True) and main

    def _forward_stream(self, source: Source, *, thread: bool) -> bool:
        group = source.group
        get_cursor = self._state.thread_cursor if thread else self._state.cursor
        set_cursor = self._state.set_thread_cursor if thread else self._state.set_cursor
        budget = self._ctx.history.paging.max_pages
        watermark: str | None = None
        cursor = get_cursor(group).last_message_id
        try:
            if thread and cursor is None and budget > 1 and self._state.thread_scan(group) is None:
                watermark = self._ctx.history.latest(group)
                budget -= 1
            elif thread and cursor is not None and budget > WATERMARK_CALLS:
                sample = self._ctx.history.page(group, after=cursor)
                budget -= 1
                if sample.messages:
                    watermark = self._ctx.history.latest(group)
                    budget -= 1
            for _ in range(budget):
                cursor = get_cursor(group).last_message_id
                page = self._next_page(group, cursor, thread=thread, budget=budget)
                if self._ctx.stopping():
                    return False
                for message in page.messages:
                    if self._ctx.stopping():
                        return False
                    message_id = str(message["id"])
                    disposed = self._state.reply_disposed(group, message_id)
                    processed, terminal = (
                        (True, True)
                        if disposed
                        else self._process_message(source, message, thread=thread)
                    )
                    if not processed:
                        return False
                    self._state.checkpoint_reply(
                        group, message_id, thread=thread, terminal=terminal
                    )
                if not page.more or not page.messages:
                    if (
                        thread
                        and not page.messages
                        and watermark is not None
                        and self._state.thread_scan(group) is None
                    ):
                        set_cursor(group, watermark)
                    first_thread_scan = thread and cursor is None
                    return not first_thread_scan or (
                        not page.messages and self._state.thread_scan(group) is None
                    )
                watermark = None
        except HistoryFailed as exc:
            self._history_failed(source, cursor, exc, thread=thread)
        return False

    def _process_message(
        self, source: Source, message: Mapping[str, Any], *, thread: bool
    ) -> tuple[bool, bool]:
        sender, body = message.get("sender"), message.get("body")
        if sender == self._ctx.handle or not isinstance(body, str) or not body.strip():
            return True, False
        verdict = "forward" if source.gate is None else source.gate.check(message)
        if verdict != "forward":
            return verdict == "skip", False
        parent = message.get("parent_id")
        mapped = (
            self._state.inbound_for_message(parent, source.room)
            if isinstance(parent, str)
            else None
        )
        if (
            mapped is None
            and (thread or isinstance(parent, str))
            and self._hold_unmapped(source, str(message["id"]), thread=thread)
        ):
            return False, False
        if thread and mapped is None:
            return True, False
        result = self._forward(source.room, message, mapped)
        if result == "retry":
            return False, False
        if source.gate is not None:
            source.gate.settled(message, sent=result == "sent")
        return True, isinstance(parent, str)

    def _hold_unmapped(self, source: Source, message_id: str, *, thread: bool) -> bool:
        since = iso(self._ctx.deps.clock() - timedelta(minutes=10))
        if self._state.pending_post(source.room, since):
            return True
        if thread:
            log.warning("group %s: skipping unmapped reply %s", source.group, message_id)
        return False

    def _next_page(self, group: str, cursor: str | None, *, thread: bool, budget: int) -> Page:
        replies_to = self._ctx.handle if thread else None
        if cursor is not None:
            return self._ctx.history.page(group, after=cursor, replies_to=replies_to)
        if thread:
            return self._first_thread_page(group, budget)
        collected: list[Mapping[str, Any]] = []
        try:
            for page in self._ctx.history.backward(
                group, sender=None, quiet=True, replies_to=replies_to
            ):
                collected[:0] = page.messages
        except HistoryTooLong as exc:
            log.warning("%s", exc)
        return Page(collected, more=False)

    def _first_thread_page(self, group: str, budget: int) -> Page:
        oldest = self._state.thread_scan(group)
        for _ in range(budget):
            if self._ctx.stopping():
                return Page([], more=False)
            before = str(oldest["id"]) if oldest is not None else None
            page = self._ctx.history.page(group, before=before, replies_to=self._ctx.handle)
            if page.messages:
                oldest = {
                    key: page.messages[0].get(key)
                    for key in ("id", "sender", "body", "parent_id", "created_at")
                }
                self._state.set_thread_scan(group, oldest)
            if not page.more or not page.messages:
                return Page([] if oldest is None else [oldest], more=False)
        return Page([], more=False)

    def _history_failed(
        self, source: Source, cursor: str | None, exc: HistoryFailed, *, thread: bool
    ) -> None:
        group = source.group
        report = self._setup.report if source.gate is None else source.gate.history_failed
        if cursor is None and thread and exc.code == "message_not_found":
            self._state.clear_thread_scan(group)
            return
        if cursor is None or exc.code != "message_not_found":
            report(str(exc), exc.code)
            return
        log.error("group %s: reply cursor %s no longer exists; re-initializing", group, cursor)
        if thread:
            try:
                latest = self._ctx.history.latest(group, replies_to=self._ctx.handle)
            except HistoryFailed as latest_error:
                report(str(latest_error), latest_error.code)
                return
            self._state.set_thread_cursor(group, latest)
        else:
            self._setup.init_cursor(group)

    def _forward(
        self, room: str, message: Mapping[str, Any], reply_to: int | None
    ) -> Literal["sent", "refused", "retry"]:
        fields = reply_fields(message, room, self._ctx.handle, reply_to)
        if fields is None:
            return "sent"
        try:
            result = self._ctx.deps.serve.call("send", **fields)
        except ProtocolError as exc:
            if not exc.permanent:
                log.warning(
                    "reply %s for room %s: %s; retrying next round", message["id"], room, exc
                )
                return "retry"
            self._state.record_reply_failure(str(message["id"]), str(exc), self._ctx.now())
            log.error("reply %s for room %s skipped: %s", message["id"], room, exc)
            return "refused"
        warnings = result.get("warnings")
        for warning in warnings if isinstance(warnings, list) else []:
            log.warning("reply %s for room %s: %s", message["id"], room, warning)
        log.info(
            "reply %s forwarded to room %s as outbound #%s",
            message["id"],
            room,
            result.get("id"),
        )
        return "sent"


class DirectMessages:
    def __init__(self, ctx: Context, setup: GroupSetup) -> None:
        self._ctx = ctx
        self._setup = setup
        self._active = uses_callboard(ctx.config)

    def run(self) -> None:
        if not self._active:
            return
        callboard = self._ctx.callboard
        inbox = callboard.run(["inbox"], quiet=True)
        if not inbox.ok:
            self._setup.report(f"callboard inbox failed: {inbox.describe()}", inbox.code)
            return
        for conversation in inbox.items("conversations"):
            if conversation.get("kind") != "dm" or not isinstance(conversation.get("ref"), str):
                continue
            read = callboard.run(["read", conversation["ref"]])
            if not read.ok:
                log.warning("callboard read %s failed: %s", conversation["ref"], read.describe())
                continue
            for message in read.items("messages"):
                log.warning(
                    "ignored a direct message %s to %s from %s; the relay only relays groups",
                    message.get("id"),
                    self._ctx.handle,
                    message.get("sender"),
                )
