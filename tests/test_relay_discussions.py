import logging
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from conftest import home_channel, inbound
from relay_fakes import (
    START,
    FakeCallboard,
    Harness,
    error_run,
    harness,
    ok_run,
    permanent,
    transient,
)
from stagedoor.model import InboundMessage
from stagedoor.protocol import ProtocolError
from stagedoor.relay.discussions import DRAIN_LIMIT, NOTICES
from stagedoor.relay.inbound import NO_DISCUSSION
from stagedoor.relay.loop import Relay
from stagedoor.relay.runner import CompletedRun
from stagedoor.relay.state import NewDiscussion, RelayState
from stagedoor.timing import iso

IDLE = 7200
ROOM = {
    "channel": "home",
    "topic_id": 5,
    "bridge": "callboard",
    "group": "desk",
    "members": ["ann", "bob", "cy"],
    "discussion_idle_seconds": IDLE,
}
FIXED = {"channel": "home", "topic_id": 3, "bridge": "callboard", "members": ["ann", "bob"]}


@pytest.fixture
def build(tmp_path: Path) -> Iterator[Callable[..., Harness]]:
    built: list[Harness] = []

    def make(root: Path = tmp_path, board: FakeCallboard | None = None, **rooms: Any) -> Harness:
        board = board or FakeCallboard(
            participants={"ann": "agent", "bob": "agent", "cy": "agent", "eve": "agent"}
        )
        h = harness(
            root,
            board,
            channels={"home": home_channel()},
            rooms=rooms or {"desk": ROOM, "ops": FIXED},
            relay={"callboard_bin": "cb", "socket": "/nonexistent/relay.sock"},
        )
        board.clock = h.clock
        built.append(h)
        return h

    yield make
    for item in built:
        item.state.close()


@pytest.fixture
def h(build: Callable[..., Harness]) -> Harness:
    made = build()
    made.relay.round()
    return made


def restart(h: Harness) -> None:
    h.state.close()
    h.state = RelayState(h.state_path)
    h.relay = Relay(h.config, h.state, h.deps, lambda: False)


def ask(h: Harness, op: str, **fields: Any) -> dict[str, Any]:
    return h.relay.discussions.handle(f"discussion.{op}", {"room": "desk", **fields})


def opened(h: Harness, *members: str) -> str:
    result: str = ask(h, "open", members=list(members or ("ann",)))["discussion"]["id"]
    h.clock.advance(1)
    return result


def refused(h: Harness, op: str, **fields: Any) -> ProtocolError:
    with pytest.raises(ProtocolError) as raised:
        ask(h, op, **fields)
    return raised.value


def write(h: Harness, id: int, text: str = "hello") -> InboundMessage:
    at = iso(h.clock())
    msg = replace(inbound(id, "desk", text), sent_at=at, received_at=at)
    h.serve.pending.append(msg)
    return msg


def topic(h: Harness) -> list[str]:
    return [s["text"] for s in h.serve.sends if s["room"] == "desk"]


def bodies(h: Harness, group: str) -> list[str]:
    return [m["body"] for m in h.callboard.group_messages(group) if m["sender"] == "telegram"]


def members(h: Harness, group: str) -> list[str]:
    return sorted(h.callboard.groups[group])


@pytest.mark.parametrize("roster", [["bob"], ["ann", "cy"]], ids=["one", "several"])
def test_a_discussion_reaches_and_mentions_exactly_its_roster(
    h: Harness, roster: list[str]
) -> None:
    result = ask(h, "open", members=roster)
    assert result == {
        "room": "desk",
        "active": True,
        "discussion": {
            "id": "00000001",
            "group": "desk-00000001",
            "state": "active",
            "members": roster,
            "opened_at": "2026-12-10T14:02:00Z",
            "last_activity_at": "2026-12-10T14:02:00Z",
            "expires_at": "2026-12-10T16:02:00Z",
            "closed_at": None,
            "close_reason": None,
            "error": None,
        },
        "unavailable": [],
        "warnings": [],
    }
    h.clock.advance(1)
    write(h, 7)
    h.relay.round()
    assert members(h, "desk-00000001") == sorted([*roster, "telegram"])
    [body] = bodies(h, "desk-00000001")
    assert body.split("\n")[0] == " ".join(f"@{m}" for m in roster)
    assert h.serve.acked == [7]


def test_replies_reach_the_topic_as_answers_to_the_message(h: Harness) -> None:
    opened(h, "ann", "bob")
    write(h, 7)
    h.relay.round()
    [post] = h.callboard.group_messages("desk-00000001")
    h.callboard.post("group:desk-00000001", "ann", "in a thread", post["id"])
    h.callboard.post("group:desk-00000001", "bob", "in the group")
    h.relay.round()
    assert [(s["text"], s["sender"], s.get("reply_to")) for s in h.serve.sends] == [
        ("in a thread", "ann", 7),
        ("in the group", "bob", None),
    ]


def test_an_opted_in_room_never_gets_its_configured_group_or_members(h: Harness) -> None:
    assert sorted(h.callboard.groups) == ["tg-ops"]
    assert members(h, "tg-ops") == ["ann", "bob", "telegram"]


def test_close_releases_the_roster_and_keeps_the_history(h: Harness) -> None:
    first = opened(h, "ann", "bob")
    write(h, 7, "secret plan")
    h.relay.round()
    h.callboard.post("group:desk-00000001", "ann", "last word")
    result = ask(h, "close", id=first)
    assert (result["active"], result["discussion"]["state"]) == (False, "closed")
    assert result["discussion"]["close_reason"] == "closed"
    assert members(h, "desk-00000001") == ["telegram"]
    assert len(h.callboard.group_messages("desk-00000001")) == 2
    assert topic(h) == ["last word"]


def test_the_next_discussion_shares_nothing_with_the_earlier_one(h: Harness) -> None:
    first = opened(h, "ann", "bob")
    write(h, 7, "secret plan")
    h.relay.round()
    ask(h, "close", id=first)
    second = opened(h, "cy")
    h.callboard.post("group:desk-00000001", "ann", "too late")
    write(h, 8, "another matter")
    h.relay.round()
    assert second != first
    assert members(h, "desk-00000002") == ["cy", "telegram"]
    [body] = bodies(h, "desk-00000002")
    assert "another matter" in body
    assert topic(h) == []


def test_a_message_outside_a_discussion_gets_one_notice_and_is_never_delivered(h: Harness) -> None:
    write(h, 7)
    h.relay.round()
    opened(h)
    h.relay.round()
    assert [(s["text"], s["reply_to"]) for s in h.serve.sends] == [(NO_DISCUSSION, 7)]
    assert h.serve.acked == [7]
    assert bodies(h, "desk-00000001") == []


def test_a_message_written_before_the_opening_is_not_delivered_afterwards(h: Harness) -> None:
    opened(h)
    late = replace(inbound(7, "desk"), sent_at=iso(START), received_at=iso(h.clock()))
    h.serve.pending.append(late)
    h.relay.round()
    assert topic(h) == [NO_DISCUSSION]
    assert bodies(h, "desk-00000001") == []


def test_a_message_waiting_for_a_retry_does_not_move_to_the_next_discussion(h: Harness) -> None:
    first = opened(h, "ann")
    write(h, 7)
    h.callboard.fail_next("group send", error_run("store_busy", 1))
    h.relay.round()
    ask(h, "close", id=first)
    opened(h, "bob")
    h.clock.advance(60)
    h.relay.round()
    assert bodies(h, "desk-00000002") == []
    assert topic(h) == ["Could not deliver #7 to callboard"]


def test_a_post_with_a_lost_answer_is_found_in_its_own_closed_group(h: Harness) -> None:
    first = opened(h, "ann")
    write(h, 7)
    h.callboard.timeouts_after_post = 1
    h.relay.round()
    ask(h, "close", id=first)
    opened(h, "bob")
    h.clock.advance(60)
    h.relay.round()
    assert h.serve.acked == [7]
    assert topic(h) == []
    assert bodies(h, "desk-00000002") == []


def test_it_closes_after_silence_without_any_message(h: Harness) -> None:
    opened(h)
    h.clock.advance(IDLE - 2)
    h.relay.round()
    assert ask(h, "status")["active"]
    h.clock.advance(1)
    h.relay.round()
    result = ask(h, "status")
    assert (result["active"], result["discussion"]["close_reason"]) == (False, "idle")
    assert members(h, "desk-00000001") == ["telegram"]
    assert topic(h) == [NOTICES["idle"]]


@pytest.mark.parametrize("direction", ["inbound", "reply"])
def test_activity_in_either_direction_extends_it_from_its_own_time(
    h: Harness, direction: str
) -> None:
    opened(h)
    h.clock.advance(3600)
    if direction == "inbound":
        write(h, 7)
    else:
        h.callboard.post("group:desk-00000001", "ann", "still here")
    written = h.clock()
    h.clock.advance(600)
    h.relay.round()
    found = ask(h, "status")["discussion"]
    assert found["last_activity_at"] == iso(written)
    assert found["expires_at"] == iso(written + timedelta(seconds=IDLE))


def test_it_expires_while_the_relay_is_down_and_late_traffic_does_not_revive_it(
    h: Harness,
) -> None:
    opened(h, "ann")
    h.clock.advance(IDLE - 60)
    h.callboard.post("group:desk-00000001", "ann", "in time")
    h.clock.advance(120)
    h.callboard.post("group:desk-00000001", "ann", "after the end")
    write(h, 7)
    restart(h)
    h.relay.round()
    assert ask(h, "status")["discussion"]["close_reason"] == "idle"
    assert topic(h) == ["in time", NOTICES["idle"], NO_DISCUSSION]
    assert bodies(h, "desk-00000001") == []


def test_an_expired_discussion_is_over_for_a_control_request_too(h: Harness) -> None:
    opened(h, "ann")
    h.clock.advance(IDLE)
    assert opened(h, "bob") == "00000002"
    assert members(h, "desk-00000001") == ["telegram"]


def test_an_active_discussion_survives_a_restart(h: Harness) -> None:
    opened(h, "ann")
    restart(h)
    write(h, 7)
    h.relay.round()
    assert len(bodies(h, "desk-00000001")) == 1


def test_a_second_open_is_refused_and_changes_nothing(h: Harness) -> None:
    first = opened(h, "ann")
    error = refused(h, "open", members=["bob"])
    assert (error.code, first in error.message) == ("discussion_open", True)
    assert ask(h, "status")["discussion"]["members"] == ["ann"]
    assert "desk-00000002" not in h.callboard.groups


def test_a_stale_close_is_refused_and_a_repeated_one_succeeds(h: Harness) -> None:
    first = opened(h, "ann")
    ask(h, "close", id=first)
    assert ask(h, "close", id=first)["discussion"]["state"] == "closed"
    opened(h, "bob")
    assert refused(h, "close", id=first).code == "stale_discussion"
    assert refused(h, "close", id="ffffffff").code == "stale_discussion"
    assert ask(h, "status")["active"]


def test_open_refuses_a_handle_that_has_not_joined(h: Harness) -> None:
    del h.callboard.participants["bob"]
    error = refused(h, "open", members=["ann", "bob"])
    assert error.code == "member_unavailable"
    assert error.message == "not joined to callboard: bob; nothing was opened"
    assert ask(h, "status")["discussion"] is None


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"members": ["ann", "eve"]}, "not in the members of this room: 'eve'"),
        ({"members": []}, "members must be a non-empty list of handles"),
        ({"members": ["ann", "ann"]}, "members names a handle twice"),
        ({"members": ["ann"], "room": "ops"}, "room 'ops' has no discussion_idle_seconds"),
        ({"members": ["ann"], "extra": 1}, "unknown field 'extra'"),
        ({"members": ["ann"], "room": 1}, "room must be a non-empty string"),
        ({"members": ["ann"], "room": ""}, "room must be a non-empty string"),
    ],
    ids=["not-allowed", "empty", "twice", "fixed-room", "extra-field", "room-type", "room-empty"],
)
def test_open_rejects_bad_requests(h: Harness, fields: dict[str, Any], message: str) -> None:
    error = refused(h, "open", **fields)
    assert (error.code, error.message) == ("bad_request", message)


def test_unknown_rooms_ops_and_ids_are_refused(h: Harness) -> None:
    assert refused(h, "status", room="nowhere").code == "unknown_room"
    assert refused(h, "pause").code == "bad_request"
    assert refused(h, "close", id="").code == "bad_request"


def test_an_away_member_is_named_to_the_opener_and_once_in_the_topic(h: Harness) -> None:
    h.callboard.away["bob"] = "2026-12-10T18:00:00Z"
    result = ask(h, "open", members=["ann", "bob"])
    assert result["active"]
    assert result["unavailable"] == [
        {"handle": "bob", "reason": "away", "until": "2026-12-10T18:00:00Z"}
    ]
    h.clock.advance(1)
    write(h, 7)
    write(h, 8)
    h.relay.round()
    assert topic(h) == ["bob is away until 2026-12-10T18:00:00Z and was not rung."]
    assert h.serve.acked == [7, 8]


def test_a_failing_away_notice_does_not_repeat_the_delivery(h: Harness) -> None:
    h.callboard.away["ann"] = None
    opened(h, "ann")
    write(h, 7)
    h.serve.send_errors = [transient()]
    h.relay.round()
    assert h.serve.acked == [7]


def test_status_says_when_callboard_cannot_tell_who_is_there(h: Harness) -> None:
    opened(h)
    h.callboard.fail_next("who", error_run("store_busy", 1))
    assert ask(h, "status")["warnings"] == [
        "cannot tell who is unavailable: callboard who failed: store_busy: store_busy happened"
    ]


def test_status_names_a_member_that_left_callboard(h: Harness) -> None:
    opened(h, "ann")
    del h.callboard.participants["ann"]
    assert ask(h, "status")["unavailable"] == [
        {"handle": "ann", "reason": "not_joined", "until": None}
    ]


def test_a_third_party_in_the_group_ends_the_discussion_before_the_next_post(h: Harness) -> None:
    opened(h, "ann")
    h.callboard.groups["desk-00000001"].append("eve")
    h.callboard.post("group:desk-00000001", "eve", "let me in")
    write(h, 7)
    h.relay.round()
    h.clock.advance(5)
    h.relay.round()
    assert bodies(h, "desk-00000001") == []
    assert members(h, "desk-00000001") == ["eve", "telegram"]
    assert topic(h) == ["Could not deliver #7 to callboard", NOTICES["roster_changed"]]


def test_a_member_that_left_ends_the_discussion_at_the_periodic_check(h: Harness) -> None:
    opened(h, "ann", "bob")
    h.callboard.groups["desk-00000001"].remove("bob")
    h.clock.advance(300)
    h.relay.round()
    assert ask(h, "status")["discussion"]["close_reason"] == "roster_changed"
    assert members(h, "desk-00000001") == ["telegram"]


def test_losing_the_group_ends_the_discussion_with_a_problem(h: Harness) -> None:
    opened(h, "ann")
    h.callboard.groups["desk-00000001"].remove("telegram")
    write(h, 7)
    h.relay.round()
    h.relay.round()
    found = ask(h, "status")["discussion"]
    assert found["state"] == "closed"
    assert found["error"] == (
        "the relay is not in group desk-00000001 and could not remove its members"
    )
    assert NOTICES["roster_changed"] in topic(h)


def test_a_failing_roster_check_retries_the_message(h: Harness) -> None:
    opened(h)
    write(h, 7)
    h.callboard.fail_next("group info", error_run("store_busy", 1))
    h.relay.round()
    assert h.serve.acked == []
    h.clock.advance(5)
    h.relay.round()
    assert h.serve.acked == [7]


def test_a_failed_opening_leaves_the_room_free(h: Harness) -> None:
    h.callboard.fail_next("group create", error_run("unknown_handle"))
    assert refused(h, "open", members=["ann"]).code == "callboard_failed"
    found = ask(h, "status")["discussion"]
    assert (found["state"], found["close_reason"]) == ("closed", "open_failed")
    assert opened(h, "ann") == "00000002"


def test_an_opening_whose_answer_was_lost_releases_the_group_it_made(h: Harness) -> None:
    board = h.callboard
    create = board._group_create

    def lost(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        create(actor, rest, stdin)
        return CompletedRun(-9, "", "", True)

    board._group_create = lost  # type: ignore[method-assign]
    assert refused(h, "open", members=["ann"]).code == "callboard_failed"
    assert members(h, "desk-00000001") == ["telegram"]


def test_a_group_of_somebody_else_with_the_same_name_is_left_alone(h: Harness) -> None:
    h.callboard.groups["desk-00000001"] = ["telegram", "ann"]
    assert refused(h, "open", members=["ann"]).code == "callboard_failed"
    assert members(h, "desk-00000001") == ["ann", "telegram"]
    assert ask(h, "status")["discussion"]["state"] == "closed"


def test_a_group_with_an_extra_member_is_not_used(h: Harness) -> None:
    create = h.callboard._group_create

    def widened(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        create(actor, rest, stdin)
        h.callboard.groups[rest[0]].append("eve")
        return ok_run({"name": rest[0], "members": h.callboard.groups[rest[0]]})

    h.callboard._group_create = widened  # type: ignore[method-assign]
    error = refused(h, "open", members=["ann"])
    assert "did not get exactly the requested members" in error.message
    assert members(h, "desk-00000001") == ["eve", "telegram"]


def test_a_crash_during_the_opening_is_cleaned_up_after_the_restart(h: Harness) -> None:
    left = NewDiscussion("0000000f", "desk", "desk-0000000f", ("ann",), IDLE, -100123, 5)
    h.state.reserve_discussion(left, h.relay._ctx.now())
    h.callboard.groups["desk-0000000f"] = ["telegram", "ann"]
    h.callboard.creators["desk-0000000f"] = ("telegram", "Telegram room desk, discussion 0000000f")
    restart(h)
    h.relay.round()
    assert members(h, "desk-0000000f") == ["telegram"]
    assert ask(h, "status")["discussion"]["close_reason"] == "open_failed"
    assert topic(h) == []


def test_a_member_that_cannot_be_removed_blocks_the_room_until_it_is(h: Harness) -> None:
    first = opened(h, "ann", "bob")
    for _ in range(2):
        h.callboard.fail_next("group remove", error_run("store_busy", 1))
    assert refused(h, "close", id=first).code == "close_incomplete"
    error = refused(h, "open", members=["cy"])
    assert (error.code, error.retry_after) == ("close_incomplete", 5.0)
    assert "still closing: cannot remove ann" in error.message
    result = ask(h, "status")
    assert (result["active"], result["discussion"]["state"]) == (False, "closing")
    assert "cannot remove ann" in result["discussion"]["error"]
    write(h, 7)
    restart(h)
    h.relay.round()
    assert topic(h) == [NO_DISCUSSION]
    h.clock.advance(5)
    h.relay.round()
    assert ask(h, "status")["discussion"]["state"] == "closed"
    assert members(h, "desk-00000001") == ["telegram"]


def test_the_last_replies_arrive_before_the_next_discussion_can_open(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.post("group:desk-00000001", "ann", "final answer")
    h.serve.send_errors = [transient(), *(ConnectionError("serve is down") for _ in range(2))]
    assert refused(h, "close", id=first).code == "close_incomplete"
    h.clock.advance(5)
    assert refused(h, "open", members=["bob"]).code == "close_incomplete"
    assert h.serve.completed_keys == set()
    h.clock.advance(10)
    opened(h, "bob")
    assert len(h.serve.completed_keys) == 1
    assert h.state.discussion(first).state == "closed"  # type: ignore[union-attr]


def test_replies_that_never_get_through_do_not_block_the_room_forever(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.post("group:desk-00000001", "ann", "final answer")
    h.serve.send_errors = [transient() for _ in range(20)]
    refused(h, "close", id=first)
    h.clock.advance(DRAIN_LIMIT.total_seconds())
    h.relay.round()
    found = ask(h, "status")["discussion"]
    assert found["state"] == "closed"
    assert found["error"] == "some replies may be missing in the topic; see group desk-00000001"


def test_a_closing_notice_that_is_refused_for_good_does_not_hold_the_room(h: Harness) -> None:
    opened(h)
    h.clock.advance(IDLE)
    h.serve.send_errors = [permanent()]
    h.relay.round()
    assert ask(h, "status")["discussion"]["state"] == "closed"


@pytest.mark.parametrize(
    "rooms",
    [
        {"ops": FIXED},
        {"desk": {**ROOM, "members": ["bob"]}},
        {"desk": {k: v for k, v in ROOM.items() if k != "discussion_idle_seconds"}},
    ],
    ids=["room-gone", "member-not-allowed", "mode-off"],
)
def test_a_configuration_change_closes_a_discussion_it_no_longer_covers(
    h: Harness, build: Callable[..., Harness], tmp_path: Path, rooms: dict[str, Any]
) -> None:
    opened(h, "ann")
    changed = build(tmp_path, h.callboard, **rooms)
    changed.relay.round()
    found = changed.state.discussion("00000001")
    assert found is not None
    assert (found.state, found.close_reason) == ("closed", "room_changed")
    assert members(changed, "desk-00000001") == ["telegram"]
    assert changed.relay.discussions.handle("discussion.status", {"room": "desk"})["discussion"]


def test_ordinary_rooms_keep_working_while_a_discussion_cannot_close(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.fail_next("group remove", error_run("store_busy", 1))
    refused(h, "close", id=first)
    h.serve.pending.append(inbound(9, "ops"))
    h.relay.round()
    assert h.serve.acked == [9]
    assert len(bodies(h, "tg-ops")) == 1


def test_old_discussions_are_pruned_with_their_cursors(h: Harness) -> None:
    first = opened(h)
    ask(h, "close", id=first)
    h.clock.advance(31 * 24 * 3600)
    h.relay.round()
    assert ask(h, "status")["discussion"] is None
    assert not h.state.cursor("desk-00000001").initialized


def test_the_handle_problem_is_reported_to_the_opener(h: Harness) -> None:
    h.callboard.participants["telegram"] = "agent"
    error = refused(h, "open", members=["ann"])
    assert error.code == "callboard_failed"
    assert "is a agent handle" in error.message


def test_replies_do_not_follow_a_room_to_another_topic(
    h: Harness, build: Callable[..., Harness], tmp_path: Path
) -> None:
    opened(h, "ann")
    h.callboard.post("group:desk-00000001", "ann", "for the old topic")
    moved = build(tmp_path, h.callboard, desk={**ROOM, "topic_id": 99})
    moved.relay.round()
    found = moved.state.discussion("00000001")
    assert found is not None
    assert (found.state, found.close_reason) == ("closed", "room_changed")
    assert "its last replies were not sent" in str(found.error)
    assert moved.serve.sends == []


def without_discussions() -> dict[str, Any]:
    return {k: v for k, v in ROOM.items() if k != "discussion_idle_seconds"}


@pytest.mark.parametrize("stored", [True, False], ids=["stored", "not-stored"])
def test_a_waiting_message_never_reaches_the_fixed_roster(
    h: Harness, build: Callable[..., Harness], tmp_path: Path, stored: bool
) -> None:
    opened(h, "ann")
    write(h, 7, "for ann only")
    if stored:
        h.callboard.timeouts_after_post = 1
    else:
        h.callboard.fail_next("group send", error_run("store_busy", 1))
    h.relay.round()
    fixed = build(tmp_path, h.callboard, desk=without_discussions())
    fixed.serve.pending = h.serve.pending
    fixed.clock.advance(60)
    fixed.relay.round()
    assert fixed.serve.acked == [7]
    assert bodies(fixed, "desk") == []
    assert ("Could not deliver #7 to callboard" in topic(fixed)) is not stored


def test_a_post_from_before_the_switch_is_found_in_the_fixed_group(
    build: Callable[..., Harness], tmp_path: Path
) -> None:
    fixed = build(desk=without_discussions())
    fixed.relay.round()
    write(fixed, 7)
    fixed.callboard.timeouts_after_post = 1
    fixed.relay.round()
    changed = build(tmp_path, fixed.callboard)
    changed.serve.pending = fixed.serve.pending
    changed.clock.advance(60)
    changed.relay.round()
    assert changed.serve.acked == [7]
    assert topic(changed) == []


@pytest.mark.parametrize("sign", ["record", "description"])
def test_a_fixed_room_never_takes_over_the_group_of_a_discussion(
    h: Harness, build: Callable[..., Harness], tmp_path: Path, sign: str
) -> None:
    ask(h, "close", id=opened(h, "ann"))
    if sign == "record":
        h.callboard.creators["desk-00000001"] = ("telegram", "changed by a member")
    else:
        h.state.prune("2100-01-01T00:00:00Z")
    fixed = build(tmp_path, h.callboard, ops={**FIXED, "group": "desk-00000001"})
    fixed.relay.round()
    assert members(fixed, "desk-00000001") == ["telegram"]


@pytest.mark.parametrize("late", [60, IDLE + 60], ids=["in-time", "after-the-end"])
def test_the_first_hidden_thread_reply_keeps_its_own_time(h: Harness, late: int) -> None:
    h.callboard.hide_threads = True
    opened(h, "ann")
    write(h, 7)
    h.relay.inbound.run()
    [post] = h.callboard.group_messages("desk-00000001")
    h.clock.advance(late)
    h.callboard.post("group:desk-00000001", "ann", "in a thread", post["id"])
    h.clock.advance(2 * IDLE)
    restart(h)
    h.relay.round()
    assert ("in a thread" in topic(h)) is (late < IDLE)


def test_a_configuration_change_does_not_hide_that_the_time_was_over(
    h: Harness, build: Callable[..., Harness], tmp_path: Path
) -> None:
    opened(h, "ann")
    h.clock.advance(IDLE + 60)
    h.callboard.post("group:desk-00000001", "ann", "too late")
    changed = build(tmp_path, h.callboard, desk={**ROOM, "members": ["bob"]})
    changed.clock.now = h.clock.now
    changed.relay.round()
    assert topic(changed) == [NOTICES["idle"]]


def test_the_time_runs_out_between_two_replies(h: Harness) -> None:
    opened(h, "ann")
    for text in ("one", "two"):
        h.callboard.post("group:desk-00000001", "ann", text)
    call = h.serve.call

    def slow(op: str, **fields: Any) -> dict[str, Any]:
        h.clock.advance(IDLE if fields.get("text") == "one" else 0)
        return call(op, **fields)

    h.serve.call = slow  # type: ignore[method-assign]
    h.relay.discussions.forward()
    assert topic(h) == ["one"]


def test_an_older_message_does_not_move_the_deadline_back(h: Harness) -> None:
    opened(h, "ann")
    older = write(h, 8)
    h.clock.advance(100)
    write(h, 7)
    newest = iso(h.clock())
    h.serve.pending.sort(key=lambda m: m.id)
    h.relay.round()
    assert older.id in h.serve.acked
    assert ask(h, "status")["discussion"]["last_activity_at"] == newest


def test_a_time_in_the_future_counts_as_now(h: Harness) -> None:
    opened(h, "ann")
    ahead = iso(h.clock() + timedelta(days=1))
    h.serve.pending.append(replace(inbound(7, "desk"), sent_at=ahead, received_at=ahead))
    h.relay.round()
    assert ask(h, "status")["discussion"]["last_activity_at"] == iso(h.clock())


def test_the_limit_for_the_last_replies_starts_with_the_first_try(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.post("group:desk-00000001", "ann", "final answer")
    h.callboard.fail_next("group remove", error_run("store_busy", 1))
    refused(h, "close", id=first)
    h.clock.advance(2 * DRAIN_LIMIT.total_seconds())
    h.serve.send_errors = [transient(), transient()]
    h.relay.round()
    assert ask(h, "status")["discussion"]["state"] == "closing"
    h.clock.advance(60)
    h.relay.round()
    assert ask(h, "status")["discussion"]["error"] is None
    assert len(h.serve.completed_keys) == 1


def test_a_stop_leaves_the_last_replies_for_the_next_start(h: Harness) -> None:
    stopping: list[bool] = []
    h.relay = Relay(h.config, h.state, h.deps, lambda: bool(stopping))
    first = opened(h, "ann")
    h.callboard.post("group:desk-00000001", "ann", "final answer")
    h.serve.send_errors = [transient(), transient()]
    refused(h, "close", id=first)
    h.clock.advance(2 * DRAIN_LIMIT.total_seconds())
    info = h.callboard._group_info

    def stopped(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        stopping.append(True)
        return info(actor, rest, stdin)

    h.callboard._group_info = stopped  # type: ignore[method-assign]
    h.relay.discussions.sweep()
    found = h.state.discussion(first)
    assert found is not None
    assert (found.state, found.error) == (
        "closing",
        "its last replies are not in the topic yet",
    )


def test_an_outage_of_serve_does_not_use_up_the_time_for_the_last_replies(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.post("group:desk-00000001", "ann", "final answer")
    h.serve.send_errors = [transient(), transient()]
    refused(h, "close", id=first)
    h.clock.advance(5)
    h.serve.down = 1
    h.relay.discussions.sweep()
    h.clock.advance(2 * DRAIN_LIMIT.total_seconds())
    h.serve.send_errors = [transient(), transient()]
    h.relay.discussions.sweep()
    assert ask(h, "status")["discussion"]["state"] == "closing"


@pytest.mark.parametrize("slow", ["group info", "history"])
def test_the_last_replies_wait_once_an_attempt_has_used_its_minute(h: Harness, slow: str) -> None:
    first = opened(h, "ann")
    for number in range(3):
        h.callboard.post("group:desk-00000001", "ann", str(number))
    name = "_" + slow.replace(" ", "_")
    original = getattr(h.callboard, name)

    def delayed(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        h.clock.advance(60)
        result: CompletedRun = original(actor, rest, stdin)
        return result

    h.serve.send_errors = [transient()] if slow == "history" else []
    setattr(h.callboard, name, delayed)
    assert refused(h, "close", id=first).code == "close_incomplete"
    assert len(h.serve.sends) == (1 if slow == "history" else 0)


def test_an_open_group_is_not_used(h: Harness) -> None:
    create = h.callboard._group_create

    def public(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        create(actor, rest, stdin)
        return ok_run({"members": h.callboard.groups[rest[0]], "open": True})

    h.callboard._group_create = public  # type: ignore[method-assign]
    assert refused(h, "open", members=["ann"]).code == "callboard_failed"
    assert members(h, "desk-00000001") == ["telegram"]


def test_a_close_names_the_replies_that_were_refused(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.post("group:desk-00000001", "ann", "final answer")
    h.serve.send_errors = [permanent()]
    result = ask(h, "close", id=first)
    problem = "replies refused for the topic: 1; see group desk-00000001"
    assert (result["discussion"]["error"], result["warnings"]) == (problem, [problem])


def test_a_close_warns_about_members_it_could_not_remove(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.groups["desk-00000001"].remove("telegram")
    assert ask(h, "close", id=first)["warnings"] == [
        "the relay is not in group desk-00000001 and could not remove its members"
    ]


def test_every_callboard_call_of_a_discussion_is_short(h: Harness) -> None:
    h.callboard.calls.clear()
    first = opened(h, "ann")
    ask(h, "status")
    ask(h, "close", id=first)
    assert {call.timeout for call in h.callboard.calls} == {15.0}


def test_repeated_requests_do_not_repeat_a_failing_cleanup(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.fail_next("group remove", error_run("store_busy", 1))
    for _ in range(5):
        assert refused(h, "close", id=first).code == "close_incomplete"
    assert len(h.callboard.calls_of("group", "remove")) == 1
    h.clock.advance(5)
    assert ask(h, "close", id=first)["discussion"]["state"] == "closed"


def test_slow_removals_leave_time_for_other_rooms(h: Harness) -> None:
    first = opened(h, "ann", "bob")
    remove = h.callboard._group_remove

    def slow(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        h.clock.advance(60)
        return remove(actor, rest, stdin)

    h.callboard._group_remove = slow  # type: ignore[method-assign]
    assert "not all out" in refused(h, "close", id=first).message
    assert members(h, "desk-00000001") == ["bob", "telegram"]
    h.clock.advance(5)
    assert "last replies" in refused(h, "close", id=first).message
    assert members(h, "desk-00000001") == ["telegram"]
    h.clock.advance(10)
    assert ask(h, "close", id=first)["discussion"]["state"] == "closed"


@pytest.mark.parametrize("call", [1, 2], ids=["before", "after"])
def test_an_unreadable_group_keeps_the_close_open(h: Harness, call: int) -> None:
    first = opened(h, "ann")
    info = h.callboard._group_info
    seen: list[int] = []

    def failing(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        seen.append(1)
        return error_run("store_busy", 1) if len(seen) == call else info(actor, rest, stdin)

    h.callboard._group_info = failing  # type: ignore[method-assign]
    assert "group info failed" in refused(h, "close", id=first).message


def test_a_removal_that_did_nothing_keeps_the_close_open(h: Harness) -> None:
    first = opened(h, "ann")
    h.callboard.fail_next("group remove", ok_run({"group_deleted": False}))
    assert "still in the group: ann" in refused(h, "close", id=first).message


def test_a_closing_notice_is_tried_again(h: Harness) -> None:
    opened(h)
    h.clock.advance(IDLE)
    h.serve.send_errors = [transient()]
    h.relay.round()
    assert ask(h, "status")["discussion"]["state"] == "closing"
    h.clock.advance(5)
    h.relay.round()
    assert ask(h, "status")["discussion"]["state"] == "closed"
    assert topic(h) == [NOTICES["idle"]] * 2


def test_a_failed_periodic_check_is_logged_and_repeated_soon(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    opened(h, "ann")
    h.callboard.groups["desk-00000001"].append("eve")
    h.clock.advance(300)
    h.callboard.fail_next("group info", error_run("store_busy", 1))
    h.relay.discussions.sweep()
    assert "cannot check the members of group desk-00000001" in caplog.text
    h.clock.advance(30)
    h.relay.discussions.sweep()
    assert ask(h, "status")["discussion"]["close_reason"] == "roster_changed"


def test_a_lost_group_ends_the_discussion_without_setting_up_other_rooms(h: Harness) -> None:
    opened(h, "ann")
    h.callboard.groups["desk-00000001"].remove("telegram")
    h.callboard.calls.clear()
    h.relay.round()
    h.relay.round()
    assert ask(h, "status")["discussion"]["close_reason"] == "roster_changed"
    assert h.callboard.calls_of("who") == []


def test_an_away_member_is_named_when_the_post_is_found_later(h: Harness) -> None:
    h.callboard.away["ann"] = None
    opened(h, "ann")
    write(h, 7)
    h.callboard.timeouts_after_post = 1
    h.relay.round()
    h.clock.advance(60)
    h.relay.round()
    assert topic(h) == ["ann is away and may not have been rung."]


@pytest.mark.parametrize("op", ["status", "close"])
def test_a_request_after_the_end_sees_the_end(h: Harness, op: str) -> None:
    first = opened(h, "ann")
    h.clock.advance(IDLE)
    fields = {"id": first} if op == "close" else {}
    result = ask(h, op, **fields)
    assert (result["active"], result["discussion"]["close_reason"]) == (False, "idle")


@pytest.mark.parametrize(
    "creator",
    [("ann", "Telegram room desk, discussion 00000001"), ("telegram", "something else")],
    ids=["other-creator", "other-description"],
)
def test_an_unconfirmed_group_needs_both_signs_of_ownership(
    h: Harness, creator: tuple[str, str]
) -> None:
    h.callboard.groups["desk-00000001"] = ["telegram", "ann"]
    h.callboard.creators["desk-00000001"] = creator
    refused(h, "open", members=["ann"])
    assert members(h, "desk-00000001") == ["ann", "telegram"]
    assert "belongs to somebody else" in ask(h, "status")["discussion"]["error"]


def test_a_clock_that_runs_ahead_is_named_in_the_log(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    opened(h, "ann")
    early = iso(START)
    h.serve.pending.append(replace(inbound(7, "desk"), sent_at=early, received_at=early))
    with caplog.at_level(logging.INFO):
        h.relay.round()
    assert "check this machine's clock" in caplog.text


def test_an_away_member_is_not_named_in_the_new_topic_of_a_moved_room(
    h: Harness, build: Callable[..., Harness], tmp_path: Path
) -> None:
    h.callboard.away["ann"] = None
    opened(h, "ann")
    write(h, 7)
    h.callboard.timeouts_after_post = 1
    h.relay.round()
    moved = build(tmp_path, h.callboard, desk={**ROOM, "topic_id": 99})
    moved.serve.pending = h.serve.pending
    moved.clock.advance(60)
    moved.relay.round()
    assert moved.serve.acked == [7]
    assert moved.serve.sends == []


def test_a_leftover_discussion_closes_without_any_callboard_room(
    h: Harness, build: Callable[..., Harness], tmp_path: Path
) -> None:
    opened(h, "ann")
    del h.callboard.participants["telegram"]
    h.callboard.fail_next("group info", error_run("unknown_handle"))
    bare = build(tmp_path, h.callboard, alerts={"channel": "home", "topic_id": 6})
    bare.relay.round()
    bare.clock.advance(5)
    bare.relay.round()
    assert h.callboard.participants["telegram"] == "human"
    assert bare.state.discussion("00000001").state == "closed"  # type: ignore[union-attr]


def test_a_fixed_room_does_not_create_a_deleted_discussion_group_again(
    h: Harness, build: Callable[..., Harness], tmp_path: Path
) -> None:
    ask(h, "close", id=opened(h, "ann"))
    del h.callboard.groups["desk-00000001"]
    fixed = build(tmp_path, h.callboard, ops={**FIXED, "group": "desk-00000001"})
    fixed.relay.round()
    assert "desk-00000001" not in h.callboard.groups
