import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta

from stagedoor.config import CallboardBridge, Config, Room
from stagedoor.relay.bridges import SETUP_CODES
from stagedoor.relay.context import Context
from stagedoor.relay.history import HistoryError

log = logging.getLogger(__name__)

SETUP_INTERVAL = timedelta(minutes=5)


class SetupRefused(Exception):
    pass


def callboard_rooms(config: Config) -> list[tuple[Room, CallboardBridge]]:
    return [
        (room, room.bridge)
        for room in config.rooms.values()
        if isinstance(room.bridge, CallboardBridge)
    ]


class GroupSetup:
    def __init__(self, ctx: Context) -> None:
        self._state = ctx.state
        self._cb = ctx.callboard
        self._history = ctx.history
        self._clock = ctx.deps.clock
        self._stopping = ctx.stopping
        self._rooms = callboard_rooms(ctx.config)
        self._handle = ctx.handle
        self._ready: dict[str, tuple[str, ...]] = {}
        self._due_at: datetime | None = None
        self._unreachable: set[str] = set()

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
        if not self._rooms:
            return
        handles = self._ensure_handle()
        if handles is None:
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

    def _ensure_handle(self) -> set[str] | None:
        who = self._cb.run(["who"])
        if not who.ok and who.code == "unknown_handle":
            joined = self._cb.join()
            if not joined.ok:
                log.error("cannot join callboard as %s: %s", self._handle, joined.describe())
                return None
            log.info("joined callboard as human handle %s", self._handle)
            who = self._cb.run(["who"])
        if not who.ok:
            log.warning("callboard who failed: %s", who.describe())
            return None
        kinds = {str(p.get("handle")): p.get("kind") for p in who.items("participants")}
        kind = kinds.get(self._handle)
        if kind is not None and kind != "human":
            raise SetupRefused(
                f"callboard handle {self._handle} is a {kind} handle; the relay needs a "
                "human handle (set relay.callboard_handle to an unused name)"
            )
        return set(kinds)

    def _setup_room(
        self, room: Room, bridge: CallboardBridge, handles: set[str]
    ) -> tuple[str, ...] | None:
        joined = tuple(m for m in bridge.members if m in handles)
        absent = [m for m in bridge.members if m not in handles]
        if absent:
            log.warning(
                "room %s: not joined to callboard, left out: %s", room.name, ", ".join(absent)
            )
        info = self._cb.run(["group", "info", bridge.group])
        if not info.ok and info.code != "conversation_not_found":
            log.warning(
                "room %s: group info %s failed: %s", room.name, bridge.group, info.describe()
            )
            return self._ready.get(room.name)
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
        elif bridge.group not in self._unreachable:
            self._unreachable.add(bridge.group)
            log.error(
                "room %s: callboard group %s exists and %s is not a member; "
                "add it from a member's session",
                room.name,
                bridge.group,
                self._handle,
            )
        return None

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
