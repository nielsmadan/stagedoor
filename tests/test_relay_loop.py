import logging
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from conftest import inbound
from relay_fakes import (
    FakeCallboard,
    Harness,
    error_run,
    harness,
    ok_run,
    permanent,
    reply_failures,
    transient,
)
from stagedoor.relay.history import Paging, history_args
from stagedoor.relay.inbound import MAX_ATTEMPTS, delivery_step, notice_text, retry_delay
from stagedoor.relay.loop import Relay, serve_backoff
from stagedoor.relay.replies import Source, reply_fields
from stagedoor.relay.runner import CompletedRun
from stagedoor.relay.state import Delivery, RelayState

OPS_BODY = (
    "@builder-1 @reviewer-1\n"
    "Telegram · ops · Alice · 14:02 UTC (#7):\n"
    "hello\n"
    "— reply in this group to answer on Telegram"
)


@pytest.fixture
def build(tmp_path: Path) -> Iterator[Callable[..., Harness]]:
    built: list[Harness] = []

    def make(callboard: FakeCallboard | None = None, paging: Paging | None = None) -> Harness:
        built.append(harness(tmp_path / str(len(built)), callboard, paging))
        return built[-1]

    yield make
    for item in built:
        item.state.close()


@pytest.fixture
def h(build: Callable[..., Harness]) -> Harness:
    return build()


def ready(h: Harness) -> None:
    h.relay.setup.run()
    h.callboard.calls.clear()


def delivery(state: str, **fields: object) -> Delivery:
    base: dict[str, object] = {
        "inbound_id": 1,
        "room": "ops",
        "state": state,
        "attempts": 1,
        "next_attempt_at": None,
        "callboard_message_id": None,
        "cursor_at_send": None,
        "posted": True,
        "recovery_started_at": None,
        "received_at": None,
        "discussion_id": None,
        "updated_at": "2026-12-10T14:00:00Z",
    }
    return Delivery(**{**base, **fields})  # type: ignore[arg-type]


def test_retry_delay_doubles_from_5_s_to_5_min() -> None:
    assert [retry_delay(n) for n in (1, 2, 3, 4, 7, 20)] == [5, 10, 20, 40, 300, 300]


def test_serve_backoff_doubles_from_5_s_to_60_s() -> None:
    assert [serve_backoff(n) for n in (0, 1, 2, 3, 4, 50)] == [5, 10, 20, 40, 60, 60]


def test_delivery_step_by_row_state() -> None:
    now = "2026-12-10T14:00:10Z"
    assert delivery_step(None, now) == "deliver"
    assert delivery_step(delivery("delivered"), now) == "ack"
    assert delivery_step(delivery("failed"), now) == "notify"
    assert delivery_step(delivery("sending"), now) == "retry"
    assert delivery_step(delivery("sending", next_attempt_at="2026-12-10T14:00:10Z"), now) == (
        "retry"
    )
    assert delivery_step(delivery("sending", next_attempt_at="2026-12-10T14:00:11Z"), now) == (
        "wait"
    )


def test_reply_fields_skip_own_and_empty_posts() -> None:
    own = {"id": "cb_1", "sender": "telegram", "body": "x"}
    empty = {"id": "cb_2", "sender": "alice", "body": "  \n"}
    assert reply_fields(own, "ops", "telegram", None) is None
    assert reply_fields(empty, "ops", "telegram", None) is None
    reply = {"id": "cb_3", "sender": "alice", "body": "on it"}
    assert reply_fields(reply, "ops", "telegram", 4) == {
        "room": "ops",
        "text": "on it",
        "sender": "alice",
        "client_key": "cb:cb_3",
        "reply_to": 4,
    }


def test_history_args() -> None:
    assert history_args("g", after="cb_1", sender="telegram") == [
        "history",
        "group:g",
        "--limit",
        "50",
        "--after",
        "cb_1",
        "--from",
        "telegram",
    ]
    assert history_args("g", before="cb_2")[-2:] == ["--before", "cb_2"]


def test_setup_creates_handle_and_group_adding_joined_members_one_by_one(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.relay.setup.run()
    board = h.callboard
    assert board.participants["telegram"] == "human"
    assert [c.argv for c in board.calls_of("join")] == [
        ["cb", "join", "telegram", "--human", "--json"]
    ]
    creates = [c.argv for c in board.calls_of("group", "create")]
    assert creates[0] == [
        "cb",
        "group",
        "create",
        "tg-ops",
        "--members",
        "builder-1",
        "--description",
        "Telegram room ops",
        "--as",
        "telegram",
        "--json",
    ]
    adds = [c.argv[3:5] for c in board.calls_of("group", "add")]
    assert adds == [["tg-ops", "reviewer-1"]]
    assert sorted(board.groups["tg-ops"]) == ["builder-1", "reviewer-1", "telegram"]
    assert sorted(board.groups["tg-lab"]) == ["alice", "telegram"]
    assert "room ops: not joined to callboard, left out: ghost" in caplog.text
    assert h.state.cursor("tg-ops").initialized
    assert h.state.cursor("tg-ops").last_message_id is None


def test_setup_adds_joined_members_missing_from_an_existing_group(h: Harness) -> None:
    board = h.callboard
    board.participants["telegram"] = "human"
    board.groups["tg-ops"] = ["telegram", "builder-1"]
    board.groups["tg-lab"] = ["telegram", "alice"]
    board.post("group:tg-ops", "builder-1", "earlier")
    h.relay.setup.run()
    assert board.calls_of("join") == []
    assert board.calls_of("group", "create") == []
    assert [c.argv[3:5] for c in board.calls_of("group", "add")] == [["tg-ops", "reviewer-1"]]
    assert h.state.cursor("tg-ops").last_message_id == "cb_000000000001"


def test_setup_refuses_an_agent_handle(h: Harness) -> None:
    h.callboard.participants["telegram"] = "agent"
    assert h.relay.run() == 2
    assert h.callboard.calls_of("group", "info") == []


def test_setup_without_any_joined_member_leaves_the_room_unready(
    build: Callable[..., Harness], caplog: pytest.LogCaptureFixture
) -> None:
    h = build(FakeCallboard(participants={"builder-1": "agent"}))
    h.relay.setup.run()
    assert "tg-lab" not in h.callboard.groups
    assert "room lab: no member has joined callboard; group tg-lab not created" in caplog.text
    h.serve.pending = [inbound(3, room="lab")]
    h.relay.inbound.run()
    row = h.state.delivery(3)
    assert row is not None
    assert (row.state, row.attempts) == ("sending", 1)


def test_setup_runs_again_every_five_minutes(h: Harness) -> None:
    h.callboard.participants["telegram"] = "human"
    h.relay.round()
    h.relay.round()
    assert len(h.callboard.calls_of("who")) == 1
    h.clock.advance(301)
    h.relay.round()
    assert len(h.callboard.calls_of("who")) == 2


def test_setup_reruns_after_not_a_member(h: Harness) -> None:
    h.callboard.participants["telegram"] = "human"
    h.relay.round()
    h.callboard.fail_next("group send", error_run("not_a_member"))
    h.serve.pending = [inbound(7)]
    h.relay.round()
    assert len(h.callboard.calls_of("who")) == 1
    h.relay.round()
    assert len(h.callboard.calls_of("who")) == 2


def test_setup_survives_callboard_failures(h: Harness, caplog: pytest.LogCaptureFixture) -> None:
    h.callboard.fail_next("who", CompletedRun(1, "boom", "trace", False))
    h.relay.setup.run()
    assert "callboard who failed: bad_output" in caplog.text
    h.relay.round()
    assert h.callboard.groups == {}
    h.clock.advance(301)
    h.relay.round()
    assert "tg-ops" in h.callboard.groups


def test_inbound_posts_the_exact_body_on_stdin_and_acks_after_delivery(h: Harness) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    [send] = h.callboard.calls_of("group", "send")
    assert send.argv == ["cb", "group", "send", "tg-ops", "--as", "telegram", "--json"]
    assert send.stdin == OPS_BODY
    assert send.env == {"PATH": "/bin"}
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.callboard_message_id) == ("delivered", "cb_000000000001")
    assert h.serve.acked == [7]


def test_the_ack_comes_after_the_row_is_delivered(h: Harness) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]
    states: list[str | None] = []
    ack = h.serve.call

    def spy(op: str, **fields: object) -> dict[str, object]:
        if op == "inbound.ack":
            row = h.state.delivery(7)
            states.append(None if row is None else row.state)
        return ack(op, **fields)

    h.serve.call = spy  # type: ignore[method-assign]
    h.relay.inbound.run()
    assert states == ["delivered"]


def test_a_stored_message_with_a_nonzero_exit_counts_as_delivered(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    ready(h)
    h.callboard.fail_next(
        "group send",
        error_run(
            "store_unavailable",
            1,
            message={"id": "cb_00000000abcd"},
            warnings=["ping builder-1 for cb_00000000abcd: bellhop not found on PATH"],
        ),
    )
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.callboard_message_id) == ("delivered", "cb_00000000abcd")
    assert h.serve.acked == [7]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert any("bellhop not found on PATH" in r.getMessage() for r in warnings)


def test_delivered_rows_are_acked_without_posting_again(h: Harness) -> None:
    ready(h)
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:00:00Z")
    h.state.mark_delivered(7, "cb_00000000abcd", "2026-12-10T14:00:00Z")
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert h.callboard.calls_of("group", "send") == []
    assert h.serve.acked == [7]


def test_crash_after_post_finds_the_marker_and_acks_without_reposting(h: Harness) -> None:
    ready(h)
    earlier = h.callboard.post("group:tg-ops", "builder-1", "before")
    h.state.set_cursor("tg-ops", earlier["id"])
    h.state.mark_sending(inbound(7), earlier["id"], "2026-12-10T14:00:00Z")
    posted = h.callboard.post("group:tg-ops", "telegram", OPS_BODY)
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert h.callboard.calls_of("group", "send") == []
    [search] = h.callboard.calls_of("history")
    assert search.argv[2:] == [
        "group:tg-ops",
        "--limit",
        "50",
        "--after",
        earlier["id"],
        "--from",
        "telegram",
        "--as",
        "telegram",
        "--json",
    ]
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.callboard_message_id) == ("delivered", posted["id"])
    assert h.serve.acked == [7]


def test_crash_before_post_reposts_when_the_marker_is_absent(h: Harness) -> None:
    ready(h)
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:00:00Z")
    h.callboard.post("group:tg-ops", "telegram", OPS_BODY.replace("(#7)", "(#70)"))
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    [send] = h.callboard.calls_of("group", "send")
    assert send.stdin == OPS_BODY
    assert h.serve.acked == [7]


def test_marker_search_pages_through_long_history(h: Harness) -> None:
    ready(h)
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:00:00Z")
    target = h.callboard.post("group:tg-ops", "telegram", OPS_BODY)
    for n in range(60):
        h.callboard.post(
            "group:tg-ops", "telegram", f"Telegram · ops · Bob · 14:03 UTC (#{n + 100}):"
        )
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert len(h.callboard.calls_of("history")) == 2
    row = h.state.delivery(7)
    assert row is not None
    assert row.callboard_message_id == target["id"]


def test_transient_failure_reschedules_only_that_message(h: Harness) -> None:
    ready(h)
    h.callboard.fail_next("group send", error_run("store_unavailable", 1))
    h.serve.pending = [inbound(7), inbound(8, room="lab")]
    h.relay.inbound.run()
    assert h.serve.acked == [8]
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.attempts, row.next_attempt_at) == ("sending", 1, "2026-12-10T14:02:05Z")
    assert h.relay.inbound.run() is True
    assert len(h.callboard.calls_of("group", "send")) == 2
    h.clock.advance(5)
    h.relay.inbound.run()
    assert h.serve.acked == [8, 7]
    assert len(h.callboard.calls_of("group", "send")) == 3


def test_permanent_failure_parks_the_delivery_and_posts_one_notice(h: Harness) -> None:
    ready(h)
    h.callboard.fail_next("group send", error_run("screening_rejected", 1))
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    row = h.state.delivery(7)
    assert row is not None
    assert row.state == "failed"
    assert h.serve.sends == [
        {
            "room": "ops",
            "text": "Could not deliver #7 to callboard",
            "reply_to": 7,
            "client_key": "relay-notice:7",
        }
    ]
    assert h.serve.acked == [7]


def test_failed_rows_still_pending_repeat_the_notice_idempotently_and_ack(h: Harness) -> None:
    ready(h)
    h.state.mark_failed(inbound(7), 5, "2026-12-10T14:00:00Z")
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert [s["client_key"] for s in h.serve.sends] == ["relay-notice:7"]
    assert h.serve.acked == [7]


def test_transient_failures_give_up_after_five_attempts(h: Harness) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]
    for _ in range(MAX_ATTEMPTS):
        h.callboard.fail_next("group send", error_run("store_unavailable", 1))
        h.callboard.fail_next("history", ok_run({"messages": [], "more": False}))
    for _ in range(MAX_ATTEMPTS):
        h.relay.inbound.run()
        h.clock.advance(400)
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.attempts) == ("failed", MAX_ATTEMPTS)
    assert [s["text"] for s in h.serve.sends] == ["Could not deliver #7 to callboard"]
    assert h.serve.acked == [7]


def test_notice_failure_is_logged(h: Harness, caplog: pytest.LogCaptureFixture) -> None:
    ready(h)
    h.callboard.fail_next("group send", error_run("usage", 2))
    h.serve.send_errors = [permanent("unknown_room")]
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert "inbound #7: cannot post the failure notice: no" in caplog.text
    assert h.serve.acked == [7]


def test_message_for_a_room_without_bridge_fails_permanently(h: Harness) -> None:
    ready(h)
    h.serve.pending = [inbound(7, room="alerts"), inbound(8, room="gone")]
    h.relay.inbound.run()
    assert [s["text"] for s in h.serve.sends] == [
        "Could not deliver #7 to a bridge",
        "Could not deliver #8 to a bridge",
    ]
    assert h.serve.acked == [7, 8]


def test_command_bridge_gets_json_on_stdin_and_room_substituted(h: Harness) -> None:
    h.serve.pending = [inbound(9, room="hooks", text="deploy")]
    h.relay.inbound.run()
    [call] = h.callboard.commands
    assert call.argv == ["deliver-to", "hooks", "xhooksy"]
    assert call.env == {"PATH": "/bin"}
    assert call.stdin is not None
    assert '"text": "deploy"' in call.stdin
    assert '"room": "hooks"' in call.stdin
    assert h.serve.acked == [9]


@pytest.mark.parametrize(
    ("room", "kind"), [("ops", "callboard"), ("hooks", "command"), ("alerts", "a bridge")]
)
def test_notice_names_the_bridge_kind(h: Harness, room: str, kind: str) -> None:
    text = notice_text(inbound(9, room=room), h.config.rooms[room], None)
    assert text == f"Could not deliver #9 to {kind}"


def test_command_bridge_nonzero_exit_is_retried(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.command_results = [CompletedRun(3, "", "nope\n", False)]
    h.serve.pending = [inbound(9, room="hooks")]
    h.relay.inbound.run()
    assert h.serve.acked == []
    assert "exit 3: nope" in caplog.text
    h.clock.advance(5)
    h.relay.inbound.run()
    assert len(h.callboard.commands) == 2
    assert h.serve.acked == [9]


def test_replies_are_forwarded_with_sender_key_and_mapped_reply_to(h: Harness) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    posted = h.callboard.group_messages("tg-ops")[0]
    reply = h.callboard.post("group:tg-ops", "builder-1", "on it", parent=posted["id"])
    loose = h.callboard.post("group:tg-ops", "reviewer-1", "me too", parent="cb_00000000ffff")
    h.relay.replies.run()
    assert len(h.serve.sends) == 2
    assert {s["client_key"]: s for s in h.serve.sends} == {
        f"cb:{reply['id']}": {
            "room": "ops",
            "text": "on it",
            "sender": "builder-1",
            "client_key": f"cb:{reply['id']}",
            "reply_to": 7,
        },
        f"cb:{loose['id']}": {
            "room": "ops",
            "text": "me too",
            "sender": "reviewer-1",
            "client_key": f"cb:{loose['id']}",
        },
    }
    assert h.state.cursor("tg-ops").last_message_id == loose["id"]
    polls = h.callboard.calls_of("history")
    assert all(c.env == {"PATH": "/bin", "CALLBOARD_TRACE": "off"} for c in polls)


def test_serve_warnings_on_a_reply_are_logged(h: Harness, caplog: pytest.LogCaptureFixture) -> None:
    ready(h)
    h.callboard.post("group:tg-ops", "builder-1", "hi")
    h.serve.send_warnings = ["reply_to #3 is unknown; sent without a reply"]
    h.relay.replies.run()
    assert "reply_to #3 is unknown" in caplog.text


def test_own_posts_advance_the_cursor_past_a_full_page(h: Harness) -> None:
    ready(h)
    first = h.callboard.post("group:tg-ops", "builder-1", "before")
    h.state.set_cursor("tg-ops", first["id"])
    for n in range(51):
        h.callboard.post("group:tg-ops", "telegram", f"post {n}")
    reply = h.callboard.post("group:tg-ops", "builder-1", "answer")
    h.relay.replies.run()
    assert [s["client_key"] for s in h.serve.sends] == [f"cb:{reply['id']}"]
    assert h.state.cursor("tg-ops").last_message_id == reply["id"]


def test_empty_group_initialization_then_first_reply_is_forwarded(h: Harness) -> None:
    ready(h)
    assert h.state.cursor("tg-ops").last_message_id is None
    reply = h.callboard.post("group:tg-ops", "builder-1", "first")
    h.relay.replies.run()
    assert [s["text"] for s in h.serve.sends] == ["first"]
    assert h.state.cursor("tg-ops").last_message_id == reply["id"]
    h.relay.replies.run()
    assert len(h.serve.sends) == 1


def test_initialized_cursor_skips_messages_from_before_setup(h: Harness) -> None:
    h.callboard.participants["telegram"] = "human"
    h.callboard.groups["tg-ops"] = ["telegram", "builder-1", "reviewer-1"]
    h.callboard.post("group:tg-ops", "builder-1", "old news")
    h.relay.setup.run()
    h.relay.replies.run()
    assert h.serve.sends == []


def test_transient_send_error_leaves_the_cursor(h: Harness) -> None:
    ready(h)
    first = h.callboard.post("group:tg-ops", "builder-1", "one")
    h.state.set_cursor("tg-ops", first["id"])
    second = h.callboard.post("group:tg-ops", "builder-1", "two")
    h.callboard.post("group:tg-ops", "builder-1", "three")
    h.serve.send_errors = [transient("send_failed")]
    h.relay.replies.run()
    assert h.state.cursor("tg-ops").last_message_id == first["id"]
    h.relay.replies.run()
    assert [s["client_key"] for s in h.serve.sends] == [
        f"cb:{second['id']}",
        f"cb:{second['id']}",
        "cb:cb_000000000003",
    ]


def test_permanent_send_error_is_recorded_and_skipped(h: Harness) -> None:
    ready(h)
    first = h.callboard.post("group:tg-ops", "builder-1", "one")
    second = h.callboard.post("group:tg-ops", "builder-1", "two")
    h.serve.send_errors = [permanent("send_uncertain")]
    h.relay.replies.run()
    assert reply_failures(h.state_path) == [
        (first["id"], "send_uncertain: no", "2026-12-10T14:02:00Z")
    ]
    assert h.state.cursor("tg-ops").last_message_id == second["id"]
    assert len(h.serve.sends) == 2


def test_missing_cursor_message_reinitializes(h: Harness, caplog: pytest.LogCaptureFixture) -> None:
    ready(h)
    h.callboard.post("group:tg-ops", "builder-1", "one")
    latest = h.callboard.post("group:tg-ops", "builder-1", "two")
    h.state.set_cursor("tg-ops", "cb_00000000dead")
    h.relay.replies.run()
    assert "reply cursor cb_00000000dead no longer exists" in caplog.text
    assert h.state.cursor("tg-ops").last_message_id == latest["id"]
    assert h.serve.sends == []


def test_history_failure_with_a_setup_code_schedules_setup(h: Harness) -> None:
    h.callboard.participants["telegram"] = "human"
    h.relay.round()
    h.callboard.post("group:tg-ops", "builder-1", "x")
    h.callboard.fail_next("history", error_run("not_a_member"))
    h.relay.replies.run()
    h.relay.round()
    assert len(h.callboard.calls_of("who")) == 2


def test_direct_messages_are_logged_once_and_marked_read(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    ready(h)
    dm = h.callboard.post("dm:alice:telegram", "alice", "psst")
    dm["unread_by"].append("telegram")
    h.relay.dms.run()
    h.relay.dms.run()
    lines = [r for r in caplog.records if "ignored a direct message" in r.getMessage()]
    assert len(lines) == 1
    assert lines[0].levelno == logging.WARNING
    assert dm["id"] in lines[0].getMessage()
    [inbox, *_] = h.callboard.calls_of("inbox")
    assert inbox.env is not None


def test_inbox_failure_is_logged(h: Harness, caplog: pytest.LogCaptureFixture) -> None:
    h.callboard.fail_next("inbox", error_run("unknown_handle"))
    h.relay.dms.run()
    assert "callboard inbox failed: unknown_handle" in caplog.text


def test_run_backs_off_while_serve_is_unreachable(h: Harness) -> None:
    h.serve.down = 3
    relay = Relay(h.config, h.state, h.deps, lambda: len(h.serve.pending_calls) >= 1)
    assert relay.run() == 0
    assert h.sleeps == [5, 10, 20]


def test_run_sleeps_when_every_pending_message_is_waiting(h: Harness) -> None:
    h.callboard.fail_next("group send", error_run("store_unavailable", 1))
    h.serve.pending = [inbound(7)]
    relay = Relay(h.config, h.state, h.deps, lambda: len(h.sleeps) >= 1)
    relay.run()
    assert h.sleeps == [5]
    assert len(h.serve.pending_calls) == 2
    assert h.serve.pending_calls[0] == {"wait": 5, "limit": 50}


def test_run_backs_off_on_a_serve_error(h: Harness, caplog: pytest.LogCaptureFixture) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]

    def failing_ack(op: str, **fields: object) -> dict[str, object]:
        if op == "inbound.ack":
            raise transient("internal")
        return original(op, **fields)

    original = h.serve.call
    h.serve.call = failing_ack  # type: ignore[method-assign]
    relay = Relay(h.config, h.state, h.deps, lambda: len(h.sleeps) >= 1)
    assert relay.run() == 0
    assert "serve answered internal: try later; retrying in 5 s" in caplog.text
    assert h.sleeps == [5]


def test_a_relay_without_callboard_rooms_never_runs_callboard(
    build: Callable[..., Harness],
) -> None:
    h = build()
    config = replace(h.config, rooms={"hooks": h.config.rooms["hooks"]})
    relay = Relay(config, h.state, h.deps, lambda: False)
    h.serve.pending = [inbound(9, room="hooks")]
    relay.round()
    assert h.callboard.calls == []
    assert h.serve.acked == [9]


def test_a_group_the_relay_cannot_join_is_reported_once_and_retried_every_five_minutes(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.participants["telegram"] = "human"
    h.callboard.groups["tg-ops"] = ["alice"]
    h.callboard.fail_next("group create", error_run("group_exists"))
    h.callboard.fail_next("group create", error_run("group_exists"))
    h.relay.round()
    h.relay.round()

    def ops_creates() -> int:
        return len([c for c in h.callboard.calls_of("group", "create") if "tg-ops" in c.argv])

    assert ops_creates() == 1
    h.clock.advance(301)
    h.relay.round()
    assert ops_creates() == 2
    assert caplog.text.count("room ops: callboard group tg-ops exists") == 1


def test_a_delivery_row_from_another_serve_store_is_ignored(h: Harness) -> None:
    ready(h)
    earlier_store = replace(inbound(7), received_at="2026-11-01T09:00:00Z")
    h.state.mark_sending(earlier_store, None, "2026-12-10T14:00:00Z")
    h.state.mark_delivered(7, "cb_old", "2026-12-10T14:00:00Z")
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    [send] = h.callboard.calls_of("group", "send")
    assert send.stdin == OPS_BODY
    row = h.state.delivery(7)
    assert row is not None
    assert (row.received_at, row.callboard_message_id) == (
        "2026-12-10T14:02:34Z",
        "cb_000000000001",
    )
    assert h.serve.acked == [7]


def test_a_failure_notice_that_fails_transiently_is_retried_before_the_ack(h: Harness) -> None:
    ready(h)
    h.callboard.fail_next("group send", error_run("usage", 2))
    h.serve.send_errors = [transient("busy")]
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert h.serve.acked == []
    h.relay.inbound.run()
    assert h.serve.acked == [7]
    assert [s["client_key"] for s in h.serve.sends] == ["relay-notice:7", "relay-notice:7"]


def test_a_room_that_failed_this_round_is_not_tried_again_until_the_next(h: Harness) -> None:
    ready(h)
    h.callboard.fail_next("group send", error_run("busy"))
    h.serve.pending = [inbound(7), inbound(8), inbound(9, room="lab")]
    h.relay.inbound.run()
    assert len(h.callboard.calls_of("group", "send")) == 2
    assert h.state.delivery(8) is None
    assert h.serve.acked == [9]


def test_a_marker_search_over_a_vanished_anchor_still_finds_the_post(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    ready(h)
    posted = h.callboard.post("group:tg-ops", "telegram", OPS_BODY)
    h.state.mark_sending(inbound(7), "cb_gone", "2026-12-10T14:00:00Z")
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert h.callboard.calls_of("group", "send") == []
    row = h.state.delivery(7)
    assert row is not None
    assert row.callboard_message_id == posted["id"]
    assert "history anchor cb_gone is gone; searching without it" in caplog.text


def test_a_marker_search_cut_short_by_the_page_limit_is_transient(
    build: Callable[..., Harness],
) -> None:
    h = build(paging=Paging(limit=1, max_pages=2))
    ready(h)
    for _ in range(3):
        h.callboard.post("group:tg-ops", "telegram", "other")
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:00:00Z")
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert h.callboard.calls_of("group", "send") == []
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.attempts) == ("sending", 1)


def body_texts(h: Harness, group: str = "tg-ops") -> list[str]:
    return [m["body"].split("\n")[2] for m in h.callboard.group_messages(group)]


def own_searches(h: Harness) -> list[list[str]]:
    return [c.argv for c in h.callboard.calls_of("history") if "--from" in c.argv]


def test_a_retry_after_a_failure_before_posting_posts_without_searching(
    build: Callable[..., Harness],
) -> None:
    h = build(paging=Paging(limit=1, max_pages=2))
    board = h.callboard
    board.participants["telegram"] = "human"
    board.groups["tg-ops"] = ["telegram", "builder-1", "reviewer-1"]
    board.groups["tg-lab"] = ["telegram", "alice"]
    for n in range(3):
        board.post("group:tg-ops", "telegram", f"Telegram · ops · Bob · 14:00 UTC (#{n + 100}):")
    board.fail_next("who", CompletedRun(1, "boom", "", False))
    h.serve.pending = [inbound(7)]
    h.relay.round()
    assert h.serve.acked == []
    h.clock.advance(5)
    h.relay.round()
    assert h.serve.acked == [7]
    assert board.group_messages("tg-ops")[-1]["body"] == OPS_BODY
    assert own_searches(h) == []


def test_a_later_message_waits_behind_an_earlier_one_of_its_room(h: Harness) -> None:
    ready(h)
    h.callboard.fail_next("group send", error_run("store_unavailable", 1))
    h.serve.pending = [inbound(7, text="first")]
    h.relay.inbound.run()
    h.serve.pending.append(inbound(8, text="second"))
    h.serve.pending.append(inbound(9, room="lab", text="elsewhere"))
    h.relay.inbound.run()
    assert h.serve.acked == [9]
    assert h.state.delivery(8) is None
    h.clock.advance(5)
    h.relay.inbound.run()
    assert body_texts(h) == ["first", "second"]
    assert h.serve.acked == [9, 7, 8]


def test_a_send_that_times_out_after_storing_the_post_is_not_posted_again(h: Harness) -> None:
    ready(h)
    earlier = h.callboard.post("group:tg-ops", "builder-1", "before")
    h.state.set_cursor("tg-ops", earlier["id"])
    h.callboard.timeouts_after_post = 1
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert h.serve.acked == []
    h.clock.advance(5)
    h.relay.inbound.run()
    [_, post] = h.callboard.group_messages("tg-ops")
    assert len(h.callboard.calls_of("group", "send")) == 1
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.callboard_message_id) == ("delivered", post["id"])
    assert h.serve.acked == [7]


def test_marker_search_from_an_anchor_pages_forward(h: Harness) -> None:
    ready(h)
    anchor = h.callboard.post("group:tg-ops", "builder-1", "before")
    h.state.mark_sending(inbound(7), anchor["id"], "2026-12-10T14:00:00Z")
    others = [
        h.callboard.post("group:tg-ops", "telegram", f"Telegram · ops · Bob · 14:03 UTC (#{n}):")
        for n in range(100, 150)
    ]
    target = h.callboard.post("group:tg-ops", "telegram", OPS_BODY)
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    first, second = own_searches(h)
    assert first[first.index("--after") + 1] == anchor["id"]
    assert second[second.index("--after") + 1] == others[-1]["id"]
    row = h.state.delivery(7)
    assert row is not None
    assert row.callboard_message_id == target["id"]


def test_a_stop_between_messages_defers_ack_until_restart(h: Harness) -> None:
    ready(h)
    h.serve.pending = [inbound(7), inbound(8)]

    def delivered_one() -> bool:
        row = h.state.delivery(7)
        return row is not None and row.state == "delivered"

    relay = Relay(h.config, h.state, h.deps, delivered_one)
    relay.round()
    assert h.serve.acked == []
    assert h.state.delivery(8) is None
    assert body_texts(h) == ["hello"]
    restarted = Relay(h.config, h.state, h.deps, lambda: False)
    restarted.setup.run()
    restarted.inbound.run()
    assert h.serve.acked == [7, 8]
    assert body_texts(h) == ["hello", "hello"]


def test_a_failed_join_leaves_every_room_unready(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.fail_next("join", error_run("store_unavailable", 1))
    h.relay.setup.run()
    assert "cannot join callboard as telegram: store_unavailable" in caplog.text
    assert h.callboard.groups == {}
    assert h.relay.setup.members("ops") is None


def test_a_member_that_cannot_be_added_is_logged_and_the_room_stays_ready(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.participants["telegram"] = "human"
    h.callboard.fail_next("group add", error_run("store_unavailable", 1))
    h.relay.setup.run()
    assert "room ops: cannot add reviewer-1 to group tg-ops: store_unavailable" in caplog.text
    assert h.relay.setup.members("ops") == ("builder-1", "reviewer-1")


def test_a_cursor_that_cannot_be_initialized_leaves_the_room_unready_until_next_setup(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.participants["telegram"] = "human"
    h.callboard.fail_next("history", error_run("store_unavailable", 1))
    h.relay.setup.run()
    assert "group tg-ops: history failed: store_unavailable" in caplog.text
    assert h.relay.setup.members("ops") is None
    assert h.state.cursor("tg-ops").initialized is False
    h.serve.pending = [inbound(7)]
    h.relay.round()
    h.clock.advance(5)
    h.relay.round()
    assert h.state.cursor("tg-ops").initialized is True
    assert h.serve.acked == [7]


def test_a_failed_group_info_keeps_the_last_known_readiness(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.participants["telegram"] = "human"
    h.callboard.fail_next("group info", error_run("store_unavailable", 1))
    h.relay.setup.run()
    assert "room ops: group info tg-ops failed: store_unavailable" in caplog.text
    assert h.relay.setup.members("ops") is None
    h.relay.setup.run()
    h.callboard.fail_next("group info", error_run("store_unavailable", 1))
    h.relay.setup.run()
    assert h.relay.setup.members("ops") == ("builder-1", "reviewer-1")


def test_a_group_that_cannot_be_created_is_reported_and_unready(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.participants["telegram"] = "human"
    h.callboard.fail_next("group create", error_run("store_unavailable", 1))
    h.relay.setup.run()
    assert "room ops: cannot create group tg-ops: store_unavailable" in caplog.text
    assert h.relay.setup.members("ops") is None
    assert h.relay.setup.members("lab") == ("alice",)


def test_a_reply_history_failure_without_a_setup_code_keeps_the_cursor_and_setup_time(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.participants["telegram"] = "human"
    h.relay.round()
    first = h.callboard.post("group:tg-ops", "builder-1", "one")
    h.state.set_cursor("tg-ops", first["id"])
    h.callboard.post("group:tg-ops", "builder-1", "two")
    h.callboard.fail_next("history", error_run("store_unavailable", 1))
    h.relay.replies.run()
    assert "group tg-ops: history failed: store_unavailable" in caplog.text
    assert h.state.cursor("tg-ops").last_message_id == first["id"]
    assert h.relay.setup.due() is False


def test_an_inbox_failure_with_a_setup_code_schedules_setup(h: Harness) -> None:
    h.callboard.participants["telegram"] = "human"
    h.relay.round()
    h.callboard.fail_next("inbox", error_run("unknown_handle"))
    h.relay.dms.run()
    assert h.relay.setup.due() is True


def test_a_failed_direct_message_read_is_logged(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    ready(h)
    dm = h.callboard.post("dm:alice:telegram", "alice", "psst")
    dm["unread_by"].append("telegram")
    h.callboard.fail_next("read", error_run("store_unavailable", 1))
    h.relay.dms.run()
    assert "callboard read @alice failed: store_unavailable" in caplog.text


def test_rounds_prune_finished_rows_older_than_30_days_once_a_day(h: Harness) -> None:
    old = "2026-11-01T00:00:00Z"
    h.state.mark_sending(inbound(1), None, old)
    h.state.mark_delivered(1, "cb_1", old)
    h.relay.round()
    assert h.state.delivery(1) is None
    h.state.mark_failed(inbound(2), 5, old)
    h.relay.round()
    assert h.state.delivery(2) is not None
    h.clock.advance(24 * 3600)
    h.relay.round()
    assert h.state.delivery(2) is None


def test_a_failed_row_whose_notice_is_still_unacked_survives_the_prune(h: Harness) -> None:
    ready(h)
    old = "2026-11-01T00:00:00Z"
    h.state.mark_failed(inbound(7), 5, old)
    h.serve.pending = [inbound(7)]
    h.serve.send_errors = [transient("busy")]
    h.relay.round()
    row = h.state.delivery(7)
    assert row is not None
    assert row.state == "failed"
    h.relay.round()
    assert h.serve.acked == [7]
    assert [c for c in h.callboard.calls if "send" in c.argv] == []


def test_a_stop_during_setup_ends_the_round_before_inbound(h: Harness) -> None:
    h.callboard.participants["telegram"] = "human"
    h.serve.pending = [inbound(7)]
    relay = Relay(h.config, h.state, h.deps, lambda: "tg-ops" in h.callboard.groups)
    assert relay.round() is False
    assert sorted(h.callboard.groups) == ["tg-ops"]
    assert h.serve.pending_calls == []


def test_a_stop_between_replies_keeps_the_cursor_at_the_last_forwarded_one(h: Harness) -> None:
    ready(h)
    first = h.callboard.post("group:tg-ops", "builder-1", "one")
    h.callboard.post("group:tg-ops", "builder-1", "two")
    relay = Relay(h.config, h.state, h.deps, lambda: len(h.serve.sends) >= 1)
    relay.round()
    assert [s["text"] for s in h.serve.sends] == ["one"]
    assert h.state.cursor("tg-ops").last_message_id == first["id"]


def test_a_marker_search_that_fails_with_a_setup_code_schedules_setup(h: Harness) -> None:
    ready(h)
    anchor = h.callboard.post("group:tg-ops", "builder-1", "before")
    h.state.mark_sending(inbound(7), anchor["id"], "2026-12-10T14:00:00Z")
    h.callboard.fail_next("history", error_run("not_a_member"))
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.attempts) == ("sending", 1)
    assert h.relay.setup.due() is True


def test_a_marker_search_from_an_anchor_cut_short_by_the_page_limit_is_transient(
    build: Callable[..., Harness],
) -> None:
    h = build(paging=Paging(limit=1, max_pages=2))
    ready(h)
    anchor = h.callboard.post("group:tg-ops", "builder-1", "before")
    for _ in range(3):
        h.callboard.post("group:tg-ops", "telegram", "other")
    h.state.mark_sending(inbound(7), anchor["id"], "2026-12-10T14:00:00Z")
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert len(own_searches(h)) == 2
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.attempts) == ("sending", 1)


def test_replies_in_a_group_empty_at_setup_forward_the_newest_pages_when_history_is_long(
    build: Callable[..., Harness], caplog: pytest.LogCaptureFixture
) -> None:
    h = build(paging=Paging(limit=1, max_pages=2))
    ready(h)
    for text in ("one", "two", "three"):
        h.callboard.post("group:tg-ops", "builder-1", text)
    h.relay.replies.run()
    assert "group tg-ops: history is longer than 2 pages" in caplog.text
    assert [s["text"] for s in h.serve.sends] == ["two", "three"]


def test_a_crash_before_posting_from_an_anchor_posts_once(h: Harness) -> None:
    ready(h)
    anchor = h.callboard.post("group:tg-ops", "builder-1", "before")
    h.state.mark_sending(inbound(7), anchor["id"], "2026-12-10T14:00:00Z")
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    assert [m["body"] for m in h.callboard.group_messages("tg-ops")] == ["before", OPS_BODY]
    assert h.serve.acked == [7]


def test_hidden_threads_are_filtered_and_paged_independently(build: Callable[..., Harness]) -> None:
    board = FakeCallboard(
        participants={"builder-1": "agent", "reviewer-1": "agent", "alice": "human"},
        hide_threads=True,
    )
    h = build(board, paging=Paging(limit=1, max_pages=2))
    ready(h)
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    parent = board.group_messages("tg-ops")[0]
    board.post("group:tg-ops", "builder-1", "main")
    reply1 = board.post("group:tg-ops", "builder-1", "one", parent=parent["id"])
    other = board.post("group:tg-ops", "reviewer-1", "other")
    board.post("group:tg-ops", "builder-1", "private", parent=other["id"])
    board.post("group:tg-ops", "telegram", "echo", parent=parent["id"])
    reply2 = board.post("group:tg-ops", "builder-1", "two", parent=parent["id"])
    for _ in range(6):
        h.relay.replies.run()
    assert [s["text"] for s in h.serve.sends] == ["main", "other", "one", "two"]
    assert [s["reply_to"] for s in h.serve.sends if "reply_to" in s] == [7, 7]
    assert h.state.thread_cursor("tg-ops").last_message_id == reply2["id"]
    assert h.state.thread_scan("tg-ops") is None
    assert h.state.cursor("tg-ops").last_message_id == other["id"]
    assert reply1["id"] != reply2["id"]


def test_pending_mapping_holds_filtered_stream_but_not_main_and_expires(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    h.callboard.hide_threads = True
    ready(h)
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:02:00Z")
    own = h.callboard.post("group:tg-ops", "telegram", "unmapped")
    h.callboard.post("group:tg-ops", "builder-1", "unknown reply", parent=own["id"])
    h.callboard.post("group:tg-ops", "builder-1", "main")
    h.relay.replies.run()
    assert [s["text"] for s in h.serve.sends] == ["main"]
    assert h.state.thread_cursor("tg-ops").last_message_id is None
    h.clock.advance(540)
    h.state.touch(7, "2026-12-10T14:11:00Z")
    h.clock.advance(61)
    h.relay.replies.run()
    assert [s["text"] for s in h.serve.sends] == ["main"]
    assert "skipping unmapped reply" in caplog.text
    assert h.state.thread_cursor("tg-ops").last_message_id is not None


def test_pending_parent_is_forwarded_after_mapping_recovery(h: Harness) -> None:
    h.callboard.hide_threads = True
    ready(h)
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:02:00Z")
    parent = h.callboard.post("group:tg-ops", "telegram", "recoverable")
    reply = h.callboard.post("group:tg-ops", "builder-1", "answer", parent=parent["id"])
    h.relay.replies.run()
    assert h.serve.sends == []
    h.state.mark_delivered(7, parent["id"], "2026-12-10T14:02:00Z")
    h.relay.replies.run()
    assert h.serve.sends == [
        {
            "room": "ops",
            "text": "answer",
            "sender": "builder-1",
            "client_key": f"cb:{reply['id']}",
            "reply_to": 7,
        }
    ]


def test_filtered_reply_after_crash_uses_same_deduplication_key(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    h.callboard.hide_threads = True
    ready(h)
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    parent = h.callboard.group_messages("tg-ops")[0]
    reply = h.callboard.post("group:tg-ops", "builder-1", "on it", parent=parent["id"])
    original_call = h.serve.call
    delivered: dict[str, dict[str, Any]] = {}

    def deduplicated(op: str, **fields: Any) -> dict[str, Any]:
        if op == "send" and fields["client_key"] in delivered:
            return {"ok": True, "id": 1, "warnings": []}
        result = original_call(op, **fields)
        if op == "send":
            delivered[fields["client_key"]] = fields
        return result

    monkeypatch.setattr(h.serve, "call", deduplicated)
    checkpoint = h.state.checkpoint_reply

    def crash(group: str, message_id: str, *, thread: bool, terminal: bool) -> None:
        if thread and terminal:
            raise RuntimeError("crash before checkpoint")
        checkpoint(group, message_id, thread=thread, terminal=terminal)

    monkeypatch.setattr(h.state, "checkpoint_reply", crash)
    with pytest.raises(RuntimeError, match="crash before checkpoint"):
        h.relay.replies.run()
    monkeypatch.setattr(h.state, "checkpoint_reply", checkpoint)
    restarted = Relay(h.config, h.state, h.deps, lambda: False)
    restarted.setup.run()
    restarted.replies.run()
    assert list(delivered) == [f"cb:{reply['id']}"]
    assert delivered[f"cb:{reply['id']}"]["reply_to"] == 7
    assert h.state.thread_cursor("tg-ops").last_message_id == reply["id"]


def test_legacy_history_waits_for_pending_parent_before_forwarding(h: Harness) -> None:
    ready(h)
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:02:00Z")
    parent = h.callboard.post("group:tg-ops", "telegram", "recoverable")
    reply = h.callboard.post("group:tg-ops", "builder-1", "answer", parent=parent["id"])
    h.relay.replies.run()
    assert h.serve.sends == []
    h.state.mark_delivered(7, parent["id"], "2026-12-10T14:02:00Z")
    h.relay.replies.run()
    assert h.serve.sends == [
        {
            "room": "ops",
            "text": "answer",
            "sender": "builder-1",
            "client_key": f"cb:{reply['id']}",
            "reply_to": 7,
        }
    ]


def test_legacy_history_keeps_replies_to_previous_relay_handle(h: Harness) -> None:
    ready(h)
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:02:00Z")
    parent = h.callboard.post("group:tg-ops", "old-relay", "old post")
    h.state.mark_delivered(7, parent["id"], "2026-12-10T14:02:00Z")
    reply = h.callboard.post("group:tg-ops", "builder-1", "answer", parent=parent["id"])
    h.relay.replies.run()
    assert [s for s in h.serve.sends if s["client_key"] == f"cb:{reply['id']}"] == [
        {
            "room": "ops",
            "text": "answer",
            "sender": "builder-1",
            "reply_to": 7,
            "client_key": f"cb:{reply['id']}",
        }
    ]


def test_unmapped_ignored_echo_does_not_hold_valid_reply(h: Harness) -> None:
    h.callboard.hide_threads = True
    ready(h)
    h.state.mark_sending(inbound(8), None, "2026-12-10T14:02:00Z")
    unknown = h.callboard.post("group:tg-ops", "telegram", "unknown")
    h.callboard.post("group:tg-ops", "telegram", "echo", parent=unknown["id"])
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:02:00Z")
    parent = h.callboard.post("group:tg-ops", "telegram", "known")
    h.state.mark_delivered(7, parent["id"], "2026-12-10T14:02:00Z")
    reply = h.callboard.post("group:tg-ops", "builder-1", "answer", parent=parent["id"])
    for _ in range(2):
        h.relay.replies.run()
    assert [s["client_key"] for s in h.serve.sends] == [f"cb:{reply['id']}"]


def test_quiet_filtered_stream_moves_safe_watermark(h: Harness) -> None:
    h.callboard.hide_threads = True
    ready(h)
    first = h.callboard.post("group:tg-ops", "builder-1", "ordinary")
    h.relay.replies.run()
    assert h.state.thread_cursor("tg-ops").last_message_id == first["id"]
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    parent = h.callboard.group_messages("tg-ops")[-1]
    reply = h.callboard.post("group:tg-ops", "builder-1", "answer", parent=parent["id"])
    h.relay.replies.run()
    assert h.serve.sends[-1]["client_key"] == f"cb:{reply['id']}"
    assert h.serve.sends[-1]["reply_to"] == 7


def test_stop_during_initial_thread_scan_does_not_checkpoint_watermark(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    h.callboard.hide_threads = True
    ready(h)
    h.callboard.post("group:tg-ops", "builder-1", "main")
    stopped = False
    relay = Relay(h.config, h.state, h.deps, lambda: stopped)
    relay.setup.run()
    original_next = relay.replies._next_page

    def interrupted(group: str, cursor: str | None, *, thread: bool, budget: int) -> Any:
        nonlocal stopped
        if thread:
            stopped = True
        return original_next(group, cursor, thread=thread, budget=budget)

    monkeypatch.setattr(relay.replies, "_next_page", interrupted)
    relay.replies.run()
    assert h.state.thread_cursor("tg-ops").last_message_id is None


def test_filtered_reply_to_other_room_mapping_is_not_forwarded(h: Harness) -> None:
    h.callboard.hide_threads = True
    ready(h)
    other = replace(inbound(7), room="lab")
    h.state.mark_sending(other, None, "2026-12-10T14:02:00Z")
    parent = h.callboard.post("group:tg-lab", "telegram", "other room")
    h.state.mark_delivered(7, parent["id"], "2026-12-10T14:02:00Z")
    h.callboard.post("group:tg-ops", "builder-1", "private", parent=parent["id"])
    h.relay.replies.run()
    assert h.serve.sends == []


@pytest.mark.parametrize(
    "payload",
    [
        {"more": False},
        {"messages": "bad", "more": False},
        {"messages": [{"body": "missing id"}], "more": False},
        {"messages": [{"id": ""}], "more": False},
        {"messages": [{"id": "cb_a", "sender": "alice", "parent_id": None}], "more": False},
        {
            "messages": [{"id": "cb_a", "sender": "alice", "body": "x", "parent_id": None}],
            "more": False,
        },
        {"messages": [{"id": "cb_a", "body": "x", "parent_id": None}], "more": False},
        {"messages": [{"id": "cb_a", "body": "x", "sender": "alice"}], "more": False},
        {
            "messages": [{"id": "cb_a", "body": "x", "sender": "alice", "parent_id": 9}],
            "more": False,
        },
        {"messages": [], "more": True},
    ],
)
def test_invalid_filtered_history_never_advances_watermark(
    h: Harness, monkeypatch: pytest.MonkeyPatch, payload: dict[str, Any]
) -> None:
    h.callboard.hide_threads = True
    ready(h)
    anchor = h.callboard.post("group:tg-ops", "builder-1", "anchor")
    h.state.set_thread_cursor("tg-ops", anchor["id"])
    h.callboard.post("group:tg-ops", "builder-1", "later")
    history = h.callboard._history

    def malformed(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        if "--replies-to" in rest:
            return ok_run(payload)
        return history(actor, rest, stdin)

    monkeypatch.setattr(h.callboard, "_history", malformed)
    h.relay.replies.run()
    assert h.state.thread_cursor("tg-ops").last_message_id == anchor["id"]


def test_stop_after_established_cursor_sample_starts_no_more_history(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    ready(h)
    anchor = h.callboard.post("group:tg-ops", "builder-1", "anchor")
    h.state.set_thread_cursor("tg-ops", anchor["id"])
    h.callboard.post("group:tg-ops", "builder-1", "later")
    stopped = False
    relay = Relay(h.config, h.state, h.deps, lambda: stopped)
    history = h.callboard._history

    def stop_after_sample(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        nonlocal stopped
        result = history(actor, rest, stdin)
        stopped = True
        return result

    monkeypatch.setattr(h.callboard, "_history", stop_after_sample)
    before = len(h.callboard.calls_of("history"))
    relay.replies._forward_stream(Source("ops", "tg-ops"), thread=True)
    assert len(h.callboard.calls_of("history")) - before == 1
    assert h.state.thread_cursor("tg-ops").last_message_id == anchor["id"]


def test_one_pending_recovery_window_does_not_restart_for_each_unmapped_reply(h: Harness) -> None:
    h.callboard.hide_threads = True
    ready(h)
    h.state.mark_sending(inbound(8), None, "2026-12-10T14:02:00Z")
    unknown = h.callboard.post("group:tg-ops", "telegram", "unknown")
    h.callboard.post("group:tg-ops", "builder-1", "unknown one", parent=unknown["id"])
    h.callboard.post("group:tg-ops", "builder-1", "unknown two", parent=unknown["id"])
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:02:00Z")
    parent = h.callboard.post("group:tg-ops", "telegram", "known")
    h.state.mark_delivered(7, parent["id"], "2026-12-10T14:02:00Z")
    reply = h.callboard.post("group:tg-ops", "builder-1", "answer", parent=parent["id"])
    h.relay.replies.run()
    assert h.serve.sends == []
    h.clock.advance(601)
    for _ in range(3):
        h.relay.replies.run()
    assert [s["client_key"] for s in h.serve.sends] == [f"cb:{reply['id']}"]


def test_filtered_setup_failure_keeps_room_ready_and_recovers_reply(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    h.callboard.hide_threads = True
    history = h.callboard._history
    failed = False

    def fail_first_filtered(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        nonlocal failed
        if "--replies-to" in rest and not failed:
            failed = True
            return error_run("store_unavailable")
        return history(actor, rest, stdin)

    monkeypatch.setattr(h.callboard, "_history", fail_first_filtered)
    h.relay.setup.run()
    assert h.state.cursor("tg-ops").initialized
    assert h.state.thread_cursor("tg-ops").initialized
    assert h.state.thread_cursor("tg-ops").last_message_id is None
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    [parent] = h.callboard.group_messages("tg-ops")
    reply = h.callboard.post("group:tg-ops", "builder-1", "on it", parent=parent["id"])
    h.callboard.post("group:tg-ops", "builder-1", "ordinary")
    h.relay.replies.run()
    assert h.serve.acked == [7]
    assert {s["client_key"] for s in h.serve.sends} == {
        f"cb:{reply['id']}",
        f"cb:{h.callboard.group_messages('tg-ops')[-1]['id']}",
    }
    assert next(s for s in h.serve.sends if s["client_key"] == f"cb:{reply['id']}")["reply_to"] == 7


def test_checkpointed_overlap_survives_expired_key_and_parent_mapping(h: Harness) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    parent = h.callboard.group_messages("tg-ops")[0]
    blocker = h.callboard.post("group:tg-ops", "builder-1", "blocked")
    reply = h.callboard.post("group:tg-ops", "builder-1", "on it", parent=parent["id"])
    h.serve.send_errors = [transient("busy")]
    h.relay.replies.run()
    assert h.state.cursor("tg-ops").last_message_id == parent["id"]
    assert h.state.thread_cursor("tg-ops").last_message_id == reply["id"]
    assert h.state.reply_disposed("tg-ops", reply["id"])
    h.state.forget(7)
    h.serve.completed_keys.clear()
    h.state.close()
    h.state = RelayState(h.state_path)
    restarted = Relay(h.config, h.state, h.deps, lambda: False)
    restarted.setup.run()
    restarted.replies.run()
    assert h.state.cursor("tg-ops").last_message_id == reply["id"]
    assert h.state.reply_disposed("tg-ops", reply["id"])
    assert [s["client_key"] for s in h.serve.sends].count(f"cb:{reply['id']}") == 1
    assert [s["client_key"] for s in h.serve.sends].count(f"cb:{blocker['id']}") == 2


def test_filtered_setup_fallback_examines_but_does_not_forward_unmapped_history(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    board = h.callboard
    board.hide_threads = True
    board.participants["telegram"] = "human"
    board.groups["tg-ops"] = ["telegram", "builder-1", "reviewer-1"]
    board.groups["tg-lab"] = ["telegram", "alice"]
    parent = board.post("group:tg-ops", "telegram", "old untracked post")
    old_reply = board.post("group:tg-ops", "builder-1", "old reply", parent=parent["id"])
    history = board._history
    failed = False

    def fail_first_filtered(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        nonlocal failed
        if "--replies-to" in rest and not failed:
            failed = True
            return error_run("store_unavailable")
        return history(actor, rest, stdin)

    monkeypatch.setattr(board, "_history", fail_first_filtered)
    h.relay.setup.run()
    assert h.state.thread_cursor("tg-ops").last_message_id == parent["id"]
    h.relay.replies.run()
    assert h.state.thread_cursor("tg-ops").last_message_id == old_reply["id"]
    assert h.serve.sends == []


def test_stop_during_cursor_repair_does_not_start_another_history(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    ready(h)
    h.state.set_thread_cursor("tg-ops", "cb_00000000dead")
    stopped = False
    relay = Relay(h.config, h.state, h.deps, lambda: stopped)
    history = h.callboard._history

    def stop_after_failure(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        nonlocal stopped
        result = history(actor, rest, stdin)
        stopped = True
        return result

    monkeypatch.setattr(h.callboard, "_history", stop_after_failure)
    before = len(h.callboard.calls_of("history"))
    relay.replies._forward_stream(Source("ops", "tg-ops"), thread=True)
    assert len(h.callboard.calls_of("history")) - before == 1
    assert h.state.thread_cursor("tg-ops").last_message_id == "cb_00000000dead"


def test_stop_during_inbound_recovery_does_not_consume_retry_or_ack(
    build: Callable[..., Harness], monkeypatch: pytest.MonkeyPatch
) -> None:
    h = build(paging=Paging(limit=1, max_pages=3))
    ready(h)
    msg = inbound(7)
    h.serve.pending = [msg]
    h.state.mark_sending(msg, None, "2026-12-10T14:02:00Z")
    h.state.schedule_retry(msg, 4, "2026-12-10T14:02:00Z", "2026-12-10T14:02:00Z")
    h.callboard.post("group:tg-ops", "telegram", "Telegram · ops · Alice · 14:02 UTC (#7):")
    h.callboard.post("group:tg-ops", "telegram", "another message")
    stopped = False
    relay = Relay(h.config, h.state, h.deps, lambda: stopped)
    relay.setup.run()
    history = h.callboard._history

    def stop_after_page(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        nonlocal stopped
        result = history(actor, rest, stdin)
        stopped = True
        return result

    monkeypatch.setattr(h.callboard, "_history", stop_after_page)
    relay.inbound.run()
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.attempts) == ("sending", 4)
    assert h.serve.acked == []
    assert h.serve.sends == []


def test_legacy_standalone_then_late_mapping_does_not_send_twice(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    ready(h)
    parent = h.callboard.post("group:tg-ops", "telegram", "not yet mapped")
    reply = h.callboard.post("group:tg-ops", "builder-1", "answer", parent=parent["id"])
    history = h.callboard._history

    def fail_filtered(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        if "--replies-to" in rest:
            return error_run("store_unavailable")
        return history(actor, rest, stdin)

    monkeypatch.setattr(h.callboard, "_history", fail_filtered)
    h.relay.replies.run()
    assert len(h.serve.sends) == 1
    assert h.serve.sends[0] == {
        "room": "ops",
        "text": "answer",
        "sender": "builder-1",
        "client_key": f"cb:{reply['id']}",
    }
    assert h.state.reply_disposed("tg-ops", reply["id"])
    h.state.mark_sending(inbound(7), None, "2026-12-10T14:02:00Z")
    h.state.mark_delivered(7, parent["id"], "2026-12-10T14:02:00Z")
    h.serve.completed_keys.clear()
    h.state.close()
    h.state = RelayState(h.state_path)
    monkeypatch.setattr(h.callboard, "_history", history)
    restarted = Relay(h.config, h.state, h.deps, lambda: False)
    restarted.setup.run()
    restarted.replies.run()
    assert len(h.serve.sends) == 1
    assert h.state.thread_cursor("tg-ops").last_message_id == reply["id"]


def test_disposition_survives_both_observations_and_visibility_change(h: Harness) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]
    h.relay.inbound.run()
    parent = h.callboard.group_messages("tg-ops")[0]
    reply = h.callboard.post("group:tg-ops", "builder-1", "on it", parent=parent["id"])
    h.relay.replies.run()
    assert h.state.cursor("tg-ops").last_message_id == reply["id"]
    assert h.state.thread_cursor("tg-ops").last_message_id == reply["id"]
    assert h.state.reply_disposed("tg-ops", reply["id"])
    h.callboard.hide_threads = True
    h.state.set_cursor("tg-ops", "cb_00000000dead")
    h.relay.replies.run()
    assert h.state.cursor("tg-ops").last_message_id == parent["id"]
    h.serve.completed_keys.clear()
    h.state.forget(7)
    h.callboard.hide_threads = False
    h.relay.replies.run()
    assert h.state.cursor("tg-ops").last_message_id == reply["id"]
    assert [s["client_key"] for s in h.serve.sends].count(f"cb:{reply['id']}") == 1
    assert h.state.reply_disposed("tg-ops", reply["id"])


def test_stop_during_permanent_rejection_parks_then_notifies_after_restart(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]
    stopped = False
    relay = Relay(h.config, h.state, h.deps, lambda: stopped)
    relay.setup.run()

    def reject(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        nonlocal stopped
        stopped = True
        return error_run("screening_rejected", 1)

    monkeypatch.setattr(h.callboard, "_group_send", reject)
    relay.inbound.run()
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.attempts) == ("failed", 1)
    assert h.serve.acked == []
    assert h.serve.sends == []
    assert len(h.callboard.calls_of("group", "send")) == 1
    h.state.close()
    h.state = RelayState(h.state_path)
    stopped = False
    restarted = Relay(h.config, h.state, h.deps, lambda: stopped)
    restarted.setup.run()
    restarted.inbound.run()
    assert len(h.callboard.calls_of("group", "send")) == 1
    assert [s["client_key"] for s in h.serve.sends] == ["relay-notice:7"]
    assert h.serve.acked == [7]


def test_stop_during_transient_send_preserves_attempt_and_backoff_after_restart(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    ready(h)
    h.serve.pending = [inbound(7)]
    stopped = False
    relay = Relay(h.config, h.state, h.deps, lambda: stopped)
    relay.setup.run()
    send = h.callboard._group_send

    def transient_send(actor: str | None, rest: list[str], stdin: str | None) -> CompletedRun:
        nonlocal stopped
        stopped = True
        return error_run("store_unavailable", 1)

    monkeypatch.setattr(h.callboard, "_group_send", transient_send)
    relay.inbound.run()
    row = h.state.delivery(7)
    assert row is not None
    assert (row.state, row.attempts, row.next_attempt_at) == ("sending", 1, "2026-12-10T14:02:05Z")
    assert h.serve.acked == []
    assert h.serve.sends == []
    h.state.close()
    h.state = RelayState(h.state_path)
    stopped = False
    monkeypatch.setattr(h.callboard, "_group_send", send)
    restarted = Relay(h.config, h.state, h.deps, lambda: stopped)
    restarted.setup.run()
    restarted.inbound.run()
    assert len(h.callboard.calls_of("group", "send")) == 1
    h.clock.advance(5)
    restarted.inbound.run()
    assert len(h.callboard.calls_of("group", "send")) == 2
    assert h.serve.acked == [7]
