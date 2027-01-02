import logging
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any

from stagedoor.config import CallboardBridge, Config, discussion_rooms
from stagedoor.model import InboundMessage
from stagedoor.protocol import (
    CALLBOARD_FAILED,
    CLOSE_INCOMPLETE,
    DISCUSSION_OPEN,
    MEMBER_UNAVAILABLE,
    STALE_DISCUSSION,
    UNKNOWN_ROOM,
    ProtocolError,
    bad_request,
)
from stagedoor.relay.bridges import Envelope
from stagedoor.relay.context import Context
from stagedoor.relay.replies import ReplyForwarder, Source, Verdict
from stagedoor.relay.setup import (
    SETUP_INTERVAL,
    CallboardError,
    GroupSetup,
    SetupRefused,
    discussion_description,
    group_members,
)
from stagedoor.relay.state import CloseReason, Discussion, NewDiscussion
from stagedoor.timing import backoff, iso

log = logging.getLogger(__name__)

MANAGE_TIMEOUT = 15.0
CLEANUP_BUDGET = timedelta(minutes=1)
DRAIN_PASSES = 3
DRAIN_LIMIT = timedelta(minutes=15)
ROSTER_RETRY = timedelta(seconds=30)
CLEANUP_BACKOFF_MIN = 5.0
CLEANUP_BACKOFF_MAX = 300.0
LOST_GROUP = frozenset({"not_a_member", "conversation_not_found"})
NOTICES: dict[CloseReason, str] = {
    "idle": "Discussion closed: nobody wrote here for too long.",
    "roster_changed": "Discussion closed: the members of its callboard group changed.",
    "room_changed": "Discussion closed: the configuration of this room changed.",
}


class Incomplete(Exception):
    pass


class NotAdmitted(Exception):
    pass


@dataclass(frozen=True)
class RosterProblem:
    message: str
    final: bool


@dataclass
class Progress:
    check_at: datetime | None = None
    retry_at: datetime | None = None
    draining_since: datetime | None = None
    failures: int = 0


def discussion_bridge(config: Config, room: str) -> CallboardBridge:
    if not room:
        raise bad_request("room must be a non-empty string")
    if room not in config.rooms:
        raise ProtocolError(UNKNOWN_ROOM, f"unknown room {room!r}", permanent=True)
    bridge = discussion_rooms(config.rooms).get(room)
    if bridge is None:
        raise bad_request(f"room {room!r} has no discussion_idle_seconds")
    return bridge


def room_place(config: Config, name: str) -> tuple[int, int | None] | None:
    room = config.rooms.get(name)
    return None if room is None else (config.channels[room.channel].chat_id, room.topic_id)


def parse_members(value: object, allowed: Sequence[str]) -> tuple[str, ...]:
    if not isinstance(value, list) or not value or not all(isinstance(m, str) for m in value):
        raise bad_request("members must be a non-empty list of handles")
    members = tuple(value)
    if len(set(members)) != len(members):
        raise bad_request("members names a handle twice")
    refused = [member for member in members if member not in allowed]
    if refused:
        raise bad_request(f"not in the members of this room: {', '.join(map(repr, refused))}")
    return members


def deadline(discussion: Discussion) -> datetime:
    last = discussion.last_activity_at or discussion.created_at
    return datetime.fromisoformat(last) + timedelta(seconds=discussion.idle_seconds)


def event_time(value: object) -> datetime | None:
    try:
        moment = datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None
    return None if moment is None or moment.tzinfo is None else moment


def unavailable(
    members: Sequence[str], participants: Mapping[str, Mapping[str, object]]
) -> list[dict[str, Any]]:
    absent = [
        {"handle": member, "reason": "not_joined", "until": None}
        for member in members
        if member not in participants
    ]
    away = [
        {"handle": member, "reason": "away", "until": note.get("ends_at")}
        for member in members
        if isinstance(note := participants.get(member, {}).get("away"), Mapping)
    ]
    return absent + away


@dataclass(frozen=True)
class DiscussionGate:
    owner: "Discussions"
    discussion: Discussion

    def check(self, message: Mapping[str, Any]) -> Verdict:
        return self.owner.check_reply(self.discussion, message)

    def settled(self, message: Mapping[str, Any], *, sent: bool) -> None:
        self.owner.reply_settled(self.discussion, message, sent=sent)

    def history_failed(self, problem: str, code: str | None) -> None:
        self.owner.history_failed(self.discussion, problem, code)


class Discussions:
    def __init__(self, ctx: Context, setup: GroupSetup) -> None:
        self._ctx = ctx
        self._setup = setup
        bounded = replace(ctx, history=replace(ctx.history, timeout=MANAGE_TIMEOUT))
        self._replies = ReplyForwarder(bounded, setup)
        self._state = ctx.state
        self._clock = ctx.deps.clock
        self._rooms = discussion_rooms(ctx.config.rooms)
        self._progress: defaultdict[str, Progress] = defaultdict(Progress)

    def sweep(self) -> None:
        for discussion in self._state.unfinished_discussions():
            if self._ctx.stopping():
                return
            self._sweep_one(discussion)

    def _sweep_one(self, discussion: Discussion) -> None:
        if discussion.state == "opening":
            self._begin_close(discussion, "open_failed")
        current = self._close_if_over(self._reload(discussion))
        progress = self._progress[current.id]
        if current.state == "active" and self._is_due(progress.check_at):
            self.check_roster(current)
            current = self._reload(current)
        if current.state == "closing" and self._is_due(progress.retry_at):
            self._advance(current)

    def _is_due(self, at: datetime | None) -> bool:
        return at is None or self._clock() >= at

    def _reload(self, discussion: Discussion) -> Discussion:
        return self._state.discussion(discussion.id) or discussion

    def _close_if_over(self, discussion: Discussion) -> Discussion:
        if discussion.state != "active":
            return discussion
        ends = deadline(discussion)
        bridge = self._rooms.get(discussion.room)
        if self._clock() >= ends:
            self._begin_close(discussion, "idle", ends)
        elif (
            bridge is None
            or not set(discussion.members) <= set(bridge.members)
            or self._has_moved(discussion)
        ):
            self._begin_close(discussion, "room_changed")
        return self._reload(discussion)

    def _has_moved(self, discussion: Discussion) -> bool:
        place = (discussion.chat_id, discussion.topic_id)
        return room_place(self._ctx.config, discussion.room) != place

    def _begin_close(
        self, discussion: Discussion, reason: CloseReason, cutoff: datetime | None = None
    ) -> None:
        self._state.begin_close(
            discussion.id,
            reason,
            at=self._ctx.now(),
            cutoff_at=None if cutoff is None else iso(cutoff),
        )
        log.info("room %s: closing discussion %s (%s)", discussion.room, discussion.id, reason)

    def settle(self, room: str) -> Discussion | None:
        discussion = self._state.unfinished_discussion(room)
        return None if discussion is None else self._close_if_over(discussion)

    def admit(self, msg: InboundMessage, bound_to: str | None) -> Discussion:
        discussion = self.settle(msg.room)
        if bound_to is not None and (discussion is None or discussion.id != bound_to):
            raise NotAdmitted(f"its discussion {bound_to} is over")
        if discussion is None or discussion.state != "active":
            raise NotAdmitted("no discussion is open for it")
        opened = event_time(discussion.activated_at)
        sent, received = event_time(msg.sent_at), event_time(msg.received_at)
        if (
            opened is None
            or sent is None
            or received is None
            or sent <= opened
            or received <= opened
        ):
            raise NotAdmitted(
                f"sent at {msg.sent_at} and stored at {msg.received_at}, not after discussion "
                f"{discussion.id} opened at {discussion.activated_at}; if that is wrong, "
                "check this machine's clock"
            )
        self._state.admit(msg, discussion.id, self._activity_time(sent), self._ctx.now())
        return discussion

    def _activity_time(self, written: datetime) -> str:
        return iso(min(written, self._clock()))

    def check_roster(self, discussion: Discussion) -> RosterProblem | None:
        progress = self._progress[discussion.id]
        info = self._manage(["group", "info", discussion.group])
        lost = info.code in LOST_GROUP
        if not info.ok and not lost:
            progress.check_at = self._clock() + ROSTER_RETRY
            problem = f"cannot check the members of group {discussion.group}: {info.describe()}"
            self._setup.report(f"room {discussion.room}: {problem}", info.code)
            return RosterProblem(problem, final=False)
        members = group_members(info.data)
        if not lost and members == {*discussion.members, self._ctx.handle}:
            progress.check_at = self._clock() + SETUP_INTERVAL
            return None
        others = ", ".join(sorted(members - {self._ctx.handle})) or "nobody"
        log.error(
            "room %s: discussion %s must have %s, its group %s %s",
            discussion.room,
            discussion.id,
            ", ".join(sorted(discussion.members)),
            discussion.group,
            "is out of the relay's reach" if lost else f"has {others}",
        )
        self._begin_close(discussion, "roster_changed")
        return RosterProblem("the members of its callboard group changed", final=True)

    def forward(self) -> None:
        for room in self._rooms:
            if self._ctx.stopping():
                return
            discussion = self.settle(room)
            if discussion is not None and discussion.state == "active":
                self._replies.forward(self._source(discussion))

    def _source(self, discussion: Discussion) -> Source:
        return Source(discussion.room, discussion.group, DiscussionGate(self, discussion))

    def check_reply(self, discussion: Discussion, message: Mapping[str, Any]) -> Verdict:
        if message.get("sender") not in discussion.members:
            log.warning(
                "group %s: not forwarding %s from %s, who is not in the discussion",
                discussion.group,
                message.get("id"),
                message.get("sender"),
            )
            return "skip"
        if discussion.state == "active":
            current = self._close_if_over(self._reload(discussion))
            return "forward" if current.state == "active" else "stop"
        cutoff = event_time(discussion.cutoff_at)
        written = event_time(message.get("created_at"))
        if cutoff is None or (written is not None and written < cutoff):
            return "forward"
        log.warning(
            "group %s: not forwarding %s, written after the discussion ended",
            discussion.group,
            message.get("id"),
        )
        return "skip"

    def reply_settled(
        self, discussion: Discussion, message: Mapping[str, Any], *, sent: bool
    ) -> None:
        if not sent:
            self._state.count_lost_reply(discussion.id)
        written = event_time(message.get("created_at"))
        if written is not None:
            self._state.touch_discussion(discussion.id, self._activity_time(written))

    def history_failed(self, discussion: Discussion, problem: str, code: str | None) -> None:
        if code in LOST_GROUP:
            log.warning("%s", problem)
            self._progress[discussion.id].check_at = None
        else:
            self._setup.report(problem, code)

    def _manage(self, args: Sequence[str]) -> Envelope:
        return self._ctx.callboard.run(args, timeout=MANAGE_TIMEOUT)

    def _advance(self, discussion: Discussion) -> str | None:
        ends = self._clock() + CLEANUP_BUDGET
        try:
            problem = self._release(discussion, ends)
            if discussion.activated_at is not None:
                problem = self._finish(discussion, problem, ends)
        except ConnectionError as exc:
            self._progress[discussion.id].draining_since = None
            return self._retry_later(discussion, str(exc))
        except (Incomplete, ProtocolError) as exc:
            return self._retry_later(discussion, str(exc))
        self._state.finish_discussion(discussion.id, problem, self._ctx.now())
        self._progress.pop(discussion.id, None)
        log.info("room %s: discussion %s closed", discussion.room, discussion.id)
        return None

    def _retry_later(self, discussion: Discussion, problem: str) -> str:
        if self._ctx.stopping():
            return "the relay is stopping"
        progress = self._progress[discussion.id]
        delay = backoff(progress.failures, CLEANUP_BACKOFF_MIN, CLEANUP_BACKOFF_MAX)
        progress.failures += 1
        progress.retry_at = self._clock() + timedelta(seconds=delay)
        self._state.note_discussion_error(discussion.id, problem)
        log.warning(
            "room %s: discussion %s is not closed yet (%s); retrying in %.0f s",
            discussion.room,
            discussion.id,
            problem,
            delay,
        )
        return problem

    def _release(self, discussion: Discussion, ends: datetime) -> str | None:
        info = self._manage(["group", "info", discussion.group])
        if info.code in LOST_GROUP:
            if discussion.activated_at is None:
                return None
            return self._problem(
                discussion,
                f"the relay is not in group {discussion.group} and could not remove its members",
            )
        if not info.ok:
            raise Incomplete(f"group info failed: {info.describe()}")
        if discussion.activated_at is None and not self._is_ours(discussion, info):
            return self._problem(
                discussion, f"group {discussion.group} belongs to somebody else; left alone"
            )
        present = group_members(info.data)
        for member in discussion.members:
            if member not in present:
                continue
            if self._ctx.stopping() or self._clock() >= ends:
                raise Incomplete("its members are not all out of the group yet")
            removed = self._manage(["group", "remove", discussion.group, member])
            if not removed.ok:
                raise Incomplete(f"cannot remove {member}: {removed.describe()}")
        left = self._manage(["group", "info", discussion.group])
        if not left.ok:
            raise Incomplete(f"group info failed: {left.describe()}")
        remaining = group_members(left.data)
        staying = sorted(remaining & set(discussion.members))
        if staying:
            raise Incomplete(f"still in the group: {', '.join(staying)}")
        others = sorted(remaining - {self._ctx.handle})
        if others:
            log.warning(
                "group %s: %s did not belong to the discussion; left in the group",
                discussion.group,
                ", ".join(others),
            )
        return None

    @staticmethod
    def _problem(discussion: Discussion, problem: str) -> str:
        log.error("room %s: discussion %s: %s", discussion.room, discussion.id, problem)
        return problem

    def _is_ours(self, discussion: Discussion, info: Envelope) -> bool:
        group = info.data.get("group")
        return (
            isinstance(group, Mapping)
            and group.get("created_by") == self._ctx.handle
            and group.get("description") == discussion_description(discussion.id, discussion.room)
        )

    def _finish(self, discussion: Discussion, unreleased: str | None, ends: datetime) -> str | None:
        problems = [] if unreleased is None else [unreleased]
        if self._has_moved(discussion):
            problems.append(
                self._problem(
                    discussion,
                    "its last replies were not sent, because its room is gone or leads elsewhere; "
                    f"see group {discussion.group}",
                )
            )
            return "; ".join(problems)
        if self._clock() >= ends:
            raise Incomplete("its last replies are not in the topic yet")
        if unreleased is None and not self._drain(discussion, ends):
            if not self._gives_up(discussion):
                raise Incomplete("its last replies are not in the topic yet")
            problems.append(
                self._problem(
                    discussion,
                    f"some replies may be missing in the topic; see group {discussion.group}",
                )
            )
        lost = self._reload(discussion).lost_replies
        if lost:
            problems.append(f"replies refused for the topic: {lost}; see group {discussion.group}")
        self._announce(discussion)
        return "; ".join(problems) or None

    def _gives_up(self, discussion: Discussion) -> bool:
        if self._ctx.stopping():
            return False
        progress = self._progress[discussion.id]
        progress.draining_since = progress.draining_since or self._clock()
        return self._clock() >= progress.draining_since + DRAIN_LIMIT

    def _drain(self, discussion: Discussion, ends: datetime) -> bool:
        source = self._source(discussion)
        for _ in range(DRAIN_PASSES):
            before = self._cursors(discussion)
            if self._replies.forward(source):
                return True
            if self._cursors(discussion) == before or self._clock() >= ends:
                return False
        return False

    def _cursors(self, discussion: Discussion) -> tuple[str | None, str | None]:
        group = discussion.group
        return (
            self._state.cursor(group).last_message_id,
            self._state.thread_cursor(group).last_message_id,
        )

    def _announce(self, discussion: Discussion) -> None:
        text = None if discussion.close_reason is None else NOTICES.get(discussion.close_reason)
        if text is None:
            return
        try:
            self._notify(discussion.room, text, f"discussion-closed:{discussion.id}")
        except ProtocolError as exc:
            if not exc.permanent and not self._gives_up(discussion):
                raise
            log.warning("room %s: cannot post a notice: %s", discussion.room, exc)

    def _notify(self, room: str, text: str, key: str) -> None:
        self._ctx.deps.serve.call("send", room=room, text=text, client_key=key)

    def report_held(self, discussion: Discussion, held: Sequence[Mapping[str, Any]]) -> None:
        for away in held:
            if away.get("handle") in discussion.members:
                self._report_away(discussion, str(away["handle"]), away.get("ends_at"), "was not")

    def report_maybe_away(self, discussion: Discussion) -> None:
        if self._has_moved(discussion):
            return
        try:
            participants = self._participants()
        except CallboardError as exc:
            log.warning("room %s: %s", discussion.room, exc)
            return
        for member in unavailable(discussion.members, participants):
            if member["reason"] == "away":
                self._report_away(
                    discussion, member["handle"], member["until"], "may not have been"
                )

    def _report_away(self, discussion: Discussion, handle: str, until: object, rung: str) -> None:
        text = f"{handle} is away{f' until {until}' if until else ''} and {rung} rung."
        kind = "away" if rung == "was not" else "maybe-away"
        try:
            self._notify(discussion.room, text, f"discussion-{kind}:{discussion.id}:{handle}")
        except (ConnectionError, ProtocolError) as exc:
            log.warning("room %s: cannot post a notice: %s", discussion.room, exc)

    def handle(self, op: str, fields: Mapping[str, Any]) -> dict[str, Any]:
        handlers = {
            "discussion.open": (self._op_open, {"room", "members"}),
            "discussion.status": (self._op_status, {"room"}),
            "discussion.close": (self._op_close, {"room", "id"}),
        }
        if op not in handlers:
            raise bad_request(f"unknown op {op!r}")
        handler, allowed = handlers[op]
        unknown = sorted(set(fields) - allowed - {"op"})
        if unknown:
            raise bad_request(f"unknown field {unknown[0]!r}")
        room = fields.get("room")
        if not isinstance(room, str):
            raise bad_request("room must be a non-empty string")
        return handler(room, fields)

    def _require_known(self, room: str) -> None:
        if self._state.latest_discussion(room) is None:
            discussion_bridge(self._ctx.config, room)

    def _op_status(self, room: str, fields: Mapping[str, Any]) -> dict[str, Any]:
        self._require_known(room)
        self.settle(room)
        return self._view(room)

    def _op_open(self, room: str, fields: Mapping[str, Any]) -> dict[str, Any]:
        bridge = discussion_bridge(self._ctx.config, room)
        members = parse_members(fields.get("members"), bridge.members)
        self._require_free(room)
        try:
            participants = self._participants()
        except CallboardError as exc:
            raise self._callboard_failed(f"{exc}; nothing was opened") from None
        absent = [m for m in members if m not in participants]
        if absent:
            raise ProtocolError(
                MEMBER_UNAVAILABLE,
                f"not joined to callboard: {', '.join(absent)}; nothing was opened",
                permanent=False,
            )
        new = self._reserve(room, bridge, members)
        problem = self._create_group(new)
        if problem is not None:
            self._abandon(new.id)
            raise self._callboard_failed(f"{problem}; nothing was opened")
        self._state.activate_discussion(new.id, self._ctx.now())
        self._progress[new.id].check_at = self._clock() + SETUP_INTERVAL
        log.info("room %s: opened discussion %s: %s", room, new.id, ", ".join(members))
        return self._view(room, participants)

    def _reserve(
        self, room: str, bridge: CallboardBridge, members: tuple[str, ...]
    ) -> NewDiscussion:
        place, idle = room_place(self._ctx.config, room), bridge.discussion_idle_seconds
        if place is None or idle is None:
            raise bad_request(f"room {room!r} has no discussion_idle_seconds")
        discussion_id = self._ctx.deps.new_id()
        new = NewDiscussion(
            discussion_id, room, f"{bridge.group}-{discussion_id}", members, idle, *place
        )
        self._state.reserve_discussion(new, self._ctx.now())
        return new

    def _require_free(self, room: str) -> None:
        current = self.settle(room)
        if current is None:
            return
        if current.state == "active":
            raise ProtocolError(
                DISCUSSION_OPEN, f"discussion {current.id} is open in room {room}", permanent=False
            )
        self._complete(current, f"discussion {current.id} in room {room} is still closing")

    def _complete(self, discussion: Discussion, failure: str) -> None:
        if self._is_due(self._progress[discussion.id].retry_at):
            problem = self._advance(discussion)
        else:
            problem = self._reload(discussion).error or "waiting for the next try"
        if problem is None:
            return
        retry_at = self._progress[discussion.id].retry_at
        wait = None if retry_at is None else (retry_at - self._clock()).total_seconds()
        raise ProtocolError(
            CLOSE_INCOMPLETE,
            f"{failure}: {problem}; the relay keeps trying",
            permanent=False,
            retry_after=wait,
        )

    def _participants(self) -> dict[str, Mapping[str, object]]:
        try:
            return self._setup.participants(MANAGE_TIMEOUT)
        except SetupRefused as exc:
            raise CallboardError(str(exc)) from None

    @staticmethod
    def _callboard_failed(message: str) -> ProtocolError:
        return ProtocolError(CALLBOARD_FAILED, message, permanent=False)

    def _create_group(self, new: NewDiscussion) -> str | None:
        created = self._manage(
            [
                "group",
                "create",
                new.group,
                "--members",
                ",".join(new.members),
                "--description",
                discussion_description(new.id, new.room),
            ]
        )
        if not created.ok:
            return f"cannot create group {new.group}: {created.describe()}"
        present = created.data.get("members")
        expected = {*new.members, self._ctx.handle}
        if not isinstance(present, list) or set(present) != expected or created.data.get("open"):
            return f"group {new.group} did not get exactly the requested members"
        return None

    def _abandon(self, discussion_id: str) -> None:
        discussion = self._state.discussion(discussion_id)
        if discussion is not None:
            self._begin_close(discussion, "open_failed")
            self._advance(discussion)

    def _op_close(self, room: str, fields: Mapping[str, Any]) -> dict[str, Any]:
        self._require_known(room)
        discussion_id = fields.get("id")
        if not isinstance(discussion_id, str) or not discussion_id:
            raise bad_request("id must be a non-empty string")
        self.settle(room)
        latest = self._state.latest_discussion(room)
        if latest is None or latest.id != discussion_id:
            raise ProtocolError(
                STALE_DISCUSSION,
                f"{discussion_id!r} is not the latest discussion in room {room}; "
                "nothing was closed",
                permanent=True,
            )
        if latest.state == "active":
            self._begin_close(latest, "closed")
        closing = self._state.unfinished_discussion(room)
        if closing is not None:
            self._complete(
                closing, f"discussion {closing.id} takes no more messages but is not closed yet"
            )
        view = self._view(room)
        problem = self._reload(latest).error
        return view if problem is None else {**view, "warnings": [*view["warnings"], problem]}

    def _view(
        self, room: str, participants: Mapping[str, Mapping[str, object]] | None = None
    ) -> dict[str, Any]:
        found = self._state.latest_discussion(room)
        active = found is not None and found.state == "active"
        warnings: list[str] = []
        missing: list[dict[str, Any]] = []
        if found is not None and active:
            try:
                missing = unavailable(found.members, participants or self._participants())
            except CallboardError as exc:
                warnings.append(f"cannot tell who is unavailable: {exc}")
        return {
            "room": room,
            "active": active,
            "discussion": None if found is None else discussion_json(found),
            "unavailable": missing,
            "warnings": warnings,
        }


def discussion_json(discussion: Discussion) -> dict[str, Any]:
    return {
        "id": discussion.id,
        "group": discussion.group,
        "state": discussion.state,
        "members": list(discussion.members),
        "opened_at": discussion.activated_at,
        "last_activity_at": discussion.last_activity_at,
        "expires_at": iso(deadline(discussion)) if discussion.state == "active" else None,
        "closed_at": discussion.closed_at,
        "close_reason": discussion.close_reason,
        "error": discussion.error,
    }
