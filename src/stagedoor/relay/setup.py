import logging
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta

from stagedoor.config import CallboardBridge, Config, Room, discussion_rooms
from stagedoor.relay.bridges import CALLBOARD_TIMEOUT, SETUP_CODES
from stagedoor.relay.context import Context
from stagedoor.relay.history import HistoryError

log = logging.getLogger(__name__)

SETUP_INTERVAL = timedelta(minutes=5)
DISCUSSION_GROUP_RE = re.compile(r"Telegram room .+, discussion [0-9a-f]{8}", re.DOTALL)


class SetupRefused(Exception):
    pass


class CallboardError(Exception):
    pass


def discussion_description(discussion_id: str, room: str) -> str:
    return f"Telegram room {room}, discussion {discussion_id}"


def fixed_rooms(config: Config) -> list[tuple[Room, CallboardBridge]]:
    return [
        (room, room.bridge)
        for room in config.rooms.values()
        if isinstance(room.bridge, CallboardBridge) and not room.bridge.has_discussions
    ]


def uses_callboard(config: Config) -> bool:
    return bool(fixed_rooms(config) or discussion_rooms(config.rooms))


class GroupSetup:
    def __init__(self, ctx: Context) -> None:
        self._state = ctx.state
        self._cb = ctx.callboard
        self._history = ctx.history
        self._clock = ctx.deps.clock
        self._stopping = ctx.stopping
        self._rooms = fixed_rooms(ctx.config)
        self._active = uses_callboard(ctx.config) or bool(ctx.state.unfinished_discussions())
        self._handle = ctx.handle
        self._ready: dict[str, tuple[str, ...]] = {}
        self._due_at: datetime | None = None
        self._unusable: set[str] = set()

    def due(self) -> bool:
        return self._due_at is None or self._clock() >= self._due_at

    def soon(self) -> None:
        self._due_at = None

    def report(self, problem: str, code: str | None) -> None:
        log.warning("%s", problem)
        if code in SETUP_CODES:
            self.soon()

    def members(self, room: str) -> tuple[str, ...] | None:
        return self._ready.get(room)

    def run(self) -> None:
        self._due_at = self._clock() + SETUP_INTERVAL
        if not self._active:
            return
        try:
            handles = self.participants()
        except CallboardError as exc:
            log.warning("%s", exc)
            return
        for room, bridge in self._rooms:
            if self._stopping():
                return
            members = self._setup_room(room, bridge, handles)
            if members is None:
                self._ready.pop(room.name, None)
            else:
                self._ready[room.name] = members

    def init_cursor(self, group: str) -> bool:
        try:
            last = self._history.latest(group)
        except HistoryError as exc:
            log.warning("%s; reply cursor not initialized", exc)
            return False
        self._state.set_cursor(group, last)
        log.info("group %s: reply cursor initialized at %s", group, last or "the start")
        return True

    def init_cursors(self, group: str) -> bool:
        try:
            main = self._history.latest(group)
        except HistoryError as exc:
            log.warning("%s; reply cursor not initialized", exc)
            return False
        try:
            thread = self._history.latest(group, replies_to=self._handle)
        except HistoryError as exc:
            log.warning("%s; starting filtered history at the main boundary", exc)
            thread = main
        self._state.initialize_cursors(group, main, thread)
        return True

    def participants(self, timeout: float = CALLBOARD_TIMEOUT) -> dict[str, Mapping[str, object]]:
        who = self._cb.run(["who"], timeout=timeout)
        if not who.ok and who.code == "unknown_handle":
            joined = self._cb.join(timeout)
            if not joined.ok:
                raise CallboardError(
                    f"cannot join callboard as {self._handle}: {joined.describe()}"
                )
            log.info("joined callboard as human handle %s", self._handle)
            who = self._cb.run(["who"], timeout=timeout)
        if not who.ok:
            raise CallboardError(f"callboard who failed: {who.describe()}")
        found = {str(p.get("handle")): p for p in who.items("participants")}
        kind = found.get(self._handle, {}).get("kind")
        if kind is not None and kind != "human":
            raise SetupRefused(
                f"callboard handle {self._handle} is a {kind} handle; the relay needs a "
                "human handle (set relay.callboard_handle to an unused name)"
            )
        return found

    def _setup_room(
        self, room: Room, bridge: CallboardBridge, handles: Mapping[str, object]
    ) -> tuple[str, ...] | None:
        joined = tuple(m for m in bridge.members if m in handles)
        absent = [m for m in bridge.members if m not in handles]
        if absent:
            log.warning(
                "room %s: not joined to callboard, left out: %s", room.name, ", ".join(absent)
            )
        if self._state.has_discussion_group(bridge.group):
            self._refuse_discussion_group(room, bridge)
            return None
        info = self._cb.run(["group", "info", bridge.group])
        if not info.ok and info.code != "conversation_not_found":
            log.warning(
                "room %s: group info %s failed: %s", room.name, bridge.group, info.describe()
            )
            return self._ready.get(room.name)
        if info.ok and is_discussion_group(info.data):
            self._refuse_discussion_group(room, bridge)
            return None
        present = group_members(info.data) if info.ok else self._create_group(room, bridge, joined)
        if present is None:
            return None
        self._add_members(room, bridge, [m for m in joined if m not in present])
        if not self._state.cursor(bridge.group).initialized:
            if not self.init_cursors(bridge.group):
                return None
        elif not self._state.thread_cursor(bridge.group).initialized:
            self._state.set_thread_cursor(
                bridge.group, self._state.cursor(bridge.group).last_message_id
            )
        return joined

    def _create_group(
        self, room: Room, bridge: CallboardBridge, joined: Sequence[str]
    ) -> set[str] | None:
        if not joined:
            log.warning(
                "room %s: no member has joined callboard; group %s not created",
                room.name,
                bridge.group,
            )
            return None
        created = self._cb.run(
            [
                "group",
                "create",
                bridge.group,
                "--members",
                joined[0],
                "--description",
                f"Telegram room {room.name}",
            ]
        )
        if created.ok:
            log.info("room %s: created callboard group %s", room.name, bridge.group)
            members = created.data.get("members")
            return {str(m) for m in members} if isinstance(members, list) else {joined[0]}
        if created.code != "group_exists":
            log.error(
                "room %s: cannot create group %s: %s", room.name, bridge.group, created.describe()
            )
        else:
            self._complain_once(
                bridge.group,
                f"room {room.name}: callboard group {bridge.group} exists and {self._handle} "
                "is not a member; add it from a member's session",
            )
        return None

    def _refuse_discussion_group(self, room: Room, bridge: CallboardBridge) -> None:
        self._complain_once(
            bridge.group,
            f"room {room.name}: group {bridge.group} belongs to a discussion; "
            "set another group for this room",
        )

    def _complain_once(self, group: str, problem: str) -> None:
        if group not in self._unusable:
            self._unusable.add(group)
            log.error("%s", problem)

    def _add_members(self, room: Room, bridge: CallboardBridge, missing: Sequence[str]) -> None:
        for member in missing:
            added = self._cb.run(["group", "add", bridge.group, member])
            if added.ok:
                log.info("room %s: added %s to group %s", room.name, member, bridge.group)
            else:
                log.warning(
                    "room %s: cannot add %s to group %s: %s",
                    room.name,
                    member,
                    bridge.group,
                    added.describe(),
                )


def group_members(data: Mapping[str, object]) -> set[str]:
    group = data.get("group")
    members = group.get("members") if isinstance(group, Mapping) else None
    return {str(m) for m in members} if isinstance(members, list) else set()


def is_discussion_group(data: Mapping[str, object]) -> bool:
    group = data.get("group")
    description = group.get("description") if isinstance(group, Mapping) else None
    return isinstance(description, str) and bool(DISCUSSION_GROUP_RE.fullmatch(description))
