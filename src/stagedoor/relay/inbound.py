import logging
from collections.abc import Sequence
from dataclasses import replace
from datetime import timedelta
from typing import Literal

from stagedoor.config import CallboardBridge, CommandBridge, Config, Room
from stagedoor.model import InboundMessage, inbound_from_json
from stagedoor.protocol import MAX_PENDING_WAIT, ProtocolError
from stagedoor.relay.bridges import (
    COMMAND_TIMEOUT,
    SETUP_CODES,
    Outcome,
    callboard_body,
    callboard_outcome,
    command_argv,
    command_outcome,
    command_stdin,
    held_recipients,
)
from stagedoor.relay.context import Context
from stagedoor.relay.discussions import Discussions, NotAdmitted
from stagedoor.relay.history import HistoryError, HistoryFailed, marked_post
from stagedoor.relay.setup import GroupSetup
from stagedoor.relay.state import Delivery
from stagedoor.timing import backoff, iso

log = logging.getLogger(__name__)

MAX_ATTEMPTS = 5
RETRY_MIN = 5.0
RETRY_MAX = 300.0
PENDING_LIMIT = 50
NO_DISCUSSION = (
    "Nobody received this message: no discussion is open for it. If one is open now, send it again."
)

Step = Literal["deliver", "retry", "ack", "notify", "wait"]


def poll_wait(config: Config) -> float:
    return min(config.relay.poll_seconds, MAX_PENDING_WAIT)


def retry_delay(attempts: int) -> float:
    return backoff(max(attempts - 1, 0), RETRY_MIN, RETRY_MAX)


def delivery_step(row: Delivery | None, now: str) -> Step:
    if row is None:
        return "deliver"
    if row.state == "delivered":
        return "ack"
    if row.state == "failed":
        return "notify"
    if row.next_attempt_at is not None and row.next_attempt_at > now:
        return "wait"
    return "retry"


def gives_up(outcome: Outcome, attempts: int) -> bool:
    return outcome.kind == "permanent" or attempts >= MAX_ATTEMPTS


def has_discussions(room: Room | None) -> bool:
    return (
        room is not None
        and isinstance(room.bridge, CallboardBridge)
        and room.bridge.has_discussions
    )


def notice_text(msg: InboundMessage, room: Room | None, row: Delivery | None) -> str:
    never_posted = row is None or (row.discussion_id is None and not row.posted)
    if has_discussions(room) and never_posted:
        return NO_DISCUSSION
    bridge = None if room is None else room.bridge
    return f"Could not deliver #{msg.id} to {'a bridge' if bridge is None else bridge.kind}"


def is_stale(row: Delivery | None, msg: InboundMessage) -> bool:
    return row is not None and row.received_at not in {None, msg.received_at}


class InboundDelivery:
    def __init__(self, ctx: Context, setup: GroupSetup, discussions: Discussions) -> None:
        self._ctx = ctx
        self._setup = setup
        self._discussions = discussions
        self._state = ctx.state
        self._serve = ctx.deps.serve
        self._wait = poll_wait(ctx.config)

    def run(self) -> bool:
        result = self._serve.call("inbound.pending", wait=self._wait, limit=PENDING_LIMIT)
        raw = result.get("messages")
        messages = [inbound_from_json(m) for m in raw] if isinstance(raw, list) else []
        acks: list[int] = []
        acted = False
        held: set[str] = set()
        for msg in messages:
            if self._ctx.stopping():
                break
            row = self._discard_if_stale(msg, self._state.delivery(msg.id))
            step = delivery_step(row, self._ctx.now())
            if step == "wait":
                held.add(msg.room)
                continue
            if step in {"deliver", "retry"} and msg.room in held:
                continue
            if self._handle(msg, step, row):
                acks.append(msg.id)
                acted = True
            else:
                held.add(msg.room)
                acted = acted or step != "notify"
        if acks and not self._ctx.stopping():
            self._serve.call("inbound.ack", ids=acks)
            log.info("acked %d inbound message(s)", len(acks))
        return bool(messages) and not acted

    def _discard_if_stale(self, msg: InboundMessage, row: Delivery | None) -> Delivery | None:
        if not is_stale(row, msg):
            return row
        log.warning("inbound #%d: ignoring a delivery row left by an earlier serve store", msg.id)
        self._state.forget(msg.id)
        return None

    def _handle(self, msg: InboundMessage, step: Step, row: Delivery | None) -> bool:
        room = self._ctx.config.rooms.get(msg.room)
        if step == "ack":
            return True
        if step == "notify":
            return self._notice(msg, room)
        bridge = None if room is None else room.bridge
        if room is None or bridge is None:
            return self._failed(msg, room, row, Outcome("permanent", error="room has no bridge"))
        outcome = self._attempt(msg, room, bridge, row)
        if outcome.kind == "delivered":
            self._state.mark_delivered(msg.id, outcome.message_id, self._ctx.now())
            log.info(
                "inbound #%d delivered to room %s%s",
                msg.id,
                room.name,
                f" as {outcome.message_id}" if outcome.message_id else "",
            )
            return True
        if outcome.kind == "stopped":
            return False
        if outcome.needs_setup:
            self._setup.soon()
        return self._failed(msg, room, row, outcome)

    def _attempt(
        self,
        msg: InboundMessage,
        room: Room,
        bridge: CallboardBridge | CommandBridge,
        row: Delivery | None,
    ) -> Outcome:
        if row is not None and row.discussion_id is not None:
            return self._attempt_discussion(msg, room, row)
        if isinstance(bridge, CommandBridge):
            return self._run_command(msg, room, bridge)
        if bridge.has_discussions:
            recovered = self._recover(msg, bridge.group, row)
            return recovered or self._attempt_discussion(msg, room, row)
        recovered = self._recover(msg, bridge.group, row)
        if recovered is not None:
            return recovered
        members = self._setup.members(room.name)
        if members is None:
            return Outcome("transient", error="callboard group is not set up", needs_setup=True)
        return self._post(msg, room, bridge, members)

    def _attempt_discussion(self, msg: InboundMessage, room: Room, row: Delivery | None) -> Outcome:
        bound_to = None if row is None else row.discussion_id
        bound = None if bound_to is None else self._state.discussion(bound_to)
        if bound is not None:
            recovered = self._recover(msg, bound.group, row)
            if recovered is not None:
                if recovered.kind == "delivered":
                    self._discussions.report_maybe_away(bound)
                return recovered
        try:
            discussion = self._discussions.admit(msg, bound_to)
        except NotAdmitted as exc:
            return Outcome("permanent", error=str(exc), refused=True)
        problem = self._discussions.check_roster(discussion)
        if problem is not None:
            return Outcome("permanent" if problem.final else "transient", error=problem.message)
        bridge = CallboardBridge(discussion.members, discussion.group)
        outcome = self._post(msg, room, bridge, discussion.members)
        self._discussions.report_held(discussion, outcome.held)
        return outcome

    def _recover(self, msg: InboundMessage, group: str, row: Delivery | None) -> Outcome | None:
        if row is None or not row.posted:
            return None
        try:
            found = self._find_post(group, row.cursor_at_send, msg.id)
        except HistoryError as exc:
            if self._ctx.stopping():
                return Outcome("stopped")
            return Outcome("transient", error=str(exc), needs_setup=exc.code in SETUP_CODES)
        if found is not None:
            log.info("inbound #%d: already posted as %s; not posting again", msg.id, found)
            return Outcome("delivered", message_id=found)
        return Outcome("stopped") if self._ctx.stopping() else None

    def _run_command(self, msg: InboundMessage, room: Room, bridge: CommandBridge) -> Outcome:
        self._state.mark_sending(msg, None, self._ctx.now())
        run = self._ctx.deps.runner(
            command_argv(bridge, room),
            stdin=command_stdin(msg),
            env=self._ctx.deps.env,
            timeout=COMMAND_TIMEOUT,
        )
        return command_outcome(run)

    def _post(
        self, msg: InboundMessage, room: Room, bridge: CallboardBridge, members: Sequence[str]
    ) -> Outcome:
        cursor = self._state.cursor(bridge.group).last_message_id
        self._state.mark_sending(msg, cursor, self._ctx.now())
        envelope = self._ctx.callboard.run(
            ["group", "send", bridge.group], stdin=callboard_body(msg, room, bridge, members)
        )
        for warning in envelope.warnings:
            log.warning("inbound #%d: callboard: %s", msg.id, warning)
        return replace(callboard_outcome(envelope), held=held_recipients(envelope))

    def _find_post(self, group: str, after: str | None, inbound_id: int) -> str | None:
        history = self._ctx.history
        handle = self._ctx.handle
        if after is None:
            return marked_post(history.backward(group, sender=handle, quiet=False), inbound_id)
        try:
            return marked_post(
                history.forward(group, after, sender=handle, quiet=False), inbound_id
            )
        except HistoryFailed as exc:
            if exc.code != "message_not_found":
                raise
        log.warning("group %s: history anchor %s is gone; searching without it", group, after)
        return self._find_post(group, None, inbound_id)

    def _failed(
        self, msg: InboundMessage, room: Room | None, row: Delivery | None, outcome: Outcome
    ) -> bool:
        attempts = (0 if row is None else row.attempts) + 1
        now = self._ctx.deps.clock()
        if gives_up(outcome, attempts):
            self._state.mark_failed(msg, attempts, iso(now))
            log.log(
                logging.INFO if outcome.refused else logging.ERROR,
                "inbound #%d: delivery to room %s failed after %d attempt(s): %s",
                msg.id,
                msg.room,
                attempts,
                outcome.error,
            )
            return False if self._ctx.stopping() else self._notice(msg, room)
        delay = retry_delay(attempts)
        self._state.schedule_retry(msg, attempts, iso(now + timedelta(seconds=delay)), iso(now))
        log.warning(
            "inbound #%d: delivery to room %s failed (%s); retrying in %.0f s",
            msg.id,
            msg.room,
            outcome.error,
            delay,
        )
        return False

    def _notice(self, msg: InboundMessage, room: Room | None) -> bool:
        try:
            self._serve.call(
                "send",
                room=msg.room,
                text=notice_text(msg, room, self._state.delivery(msg.id)),
                reply_to=msg.id,
                client_key=f"relay-notice:{msg.id}",
            )
        except ProtocolError as exc:
            log.warning("inbound #%d: cannot post the failure notice: %s", msg.id, exc.message)
            if not exc.permanent:
                self._state.touch(msg.id, self._ctx.now())
            return exc.permanent
        return True
