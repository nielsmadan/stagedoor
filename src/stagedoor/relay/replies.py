import logging
from collections.abc import Mapping
from typing import Any

from stagedoor.config import CallboardBridge, Room
from stagedoor.protocol import ProtocolError
from stagedoor.relay.context import Context
from stagedoor.relay.history import HistoryFailed, HistoryTooLong, Page
from stagedoor.relay.setup import GroupSetup, callboard_rooms

log = logging.getLogger(__name__)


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
        self._rooms = callboard_rooms(ctx.config)

    def run(self) -> None:
        for room, bridge in self._rooms:
            if self._ctx.stopping():
                return
            if self._setup.members(room.name) is not None:
                self._forward_room(room, bridge)

    def _forward_room(self, room: Room, bridge: CallboardBridge) -> None:
        for _ in range(self._ctx.history.paging.max_pages):
            cursor = self._state.cursor(bridge.group).last_message_id
            try:
                page = self._next_page(bridge.group, cursor)
            except HistoryFailed as exc:
                self._history_failed(bridge.group, cursor, exc)
                return
            for message in page.messages:
                if self._ctx.stopping() or not self._forward(room, message):
                    return
                self._state.set_cursor(bridge.group, str(message["id"]))
            if not page.more or not page.messages:
                return

    def _next_page(self, group: str, cursor: str | None) -> Page:
        if cursor is not None:
            return self._ctx.history.page(group, after=cursor)
        collected: list[Mapping[str, Any]] = []
        try:
            for page in self._ctx.history.backward(group, sender=None, quiet=True):
                collected[:0] = page.messages
        except HistoryTooLong as exc:
            log.warning("%s", exc)
        return Page(collected, more=False)

    def _history_failed(self, group: str, cursor: str | None, exc: HistoryFailed) -> None:
        if cursor is None or exc.code != "message_not_found":
            self._setup.report(str(exc), exc.code)
            return
        log.error("group %s: reply cursor %s no longer exists; re-initializing", group, cursor)
        self._setup.init_cursor(group)

    def _forward(self, room: Room, message: Mapping[str, Any]) -> bool:
        parent = message.get("parent_id")
        reply_to = self._state.inbound_for_message(parent) if isinstance(parent, str) else None
        fields = reply_fields(message, room.name, self._ctx.handle, reply_to)
        if fields is None:
            return True
        try:
            result = self._ctx.deps.serve.call("send", **fields)
        except ProtocolError as exc:
            if not exc.permanent:
                log.warning(
                    "reply %s for room %s: %s; retrying next round", message["id"], room.name, exc
                )
                return False
            self._state.record_reply_failure(str(message["id"]), str(exc), self._ctx.now())
            log.error("reply %s for room %s skipped: %s", message["id"], room.name, exc)
            return True
        warnings = result.get("warnings")
        for warning in warnings if isinstance(warnings, list) else []:
            log.warning("reply %s for room %s: %s", message["id"], room.name, warning)
        log.info(
            "reply %s forwarded to room %s as outbound #%s",
            message["id"],
            room.name,
            result.get("id"),
        )
        return True


class DirectMessages:
    def __init__(self, ctx: Context, setup: GroupSetup) -> None:
        self._ctx = ctx
        self._setup = setup
        self._active = bool(callboard_rooms(ctx.config))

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
