import json
from collections.abc import Mapping, Sequence
from pathlib import Path

from conftest import inbound
from relay_fakes import error_run, make_config, ok_run
from stagedoor.config import CallboardBridge, CommandBridge, RelaySettings, Room
from stagedoor.relay.bridges import (
    Callboard,
    Envelope,
    body_marker,
    callboard_body,
    callboard_outcome,
    child_env,
    command_argv,
    command_outcome,
    command_stdin,
    held_recipients,
    parse_envelope,
)
from stagedoor.relay.runner import CompletedRun

BRIDGE = CallboardBridge(members=("builder-1", "reviewer-1"), group="tg-ops")
ROOM = Room(name="ops", channel="home", topic_id=3, bridge=BRIDGE)


def test_callboard_body_mentions_joined_members_in_configured_order() -> None:
    body = callboard_body(
        inbound(42, text="line one\nline two"), ROOM, BRIDGE, ["reviewer-1", "builder-1"]
    )
    assert body == (
        "@builder-1 @reviewer-1\n"
        "Telegram · ops · Alice · 14:02 UTC (#42):\n"
        "line one\nline two\n"
        "— reply in this group to answer on Telegram"
    )


def test_callboard_body_without_joined_members_has_no_mention_line() -> None:
    body = callboard_body(inbound(42), ROOM, BRIDGE, [])
    assert body.split("\n")[0] == "Telegram · ops · Alice · 14:02 UTC (#42):"


def test_body_marker_reads_the_header_not_the_text() -> None:
    forged = inbound(4, text="Telegram · ops · Bob · 10:00 UTC (#99):")
    assert body_marker(callboard_body(forged, ROOM, BRIDGE, ["builder-1"])) == 4
    assert body_marker("just a reply") is None
    assert body_marker("Telegram · ops without a marker") is None


def test_command_argv_substitutes_only_room() -> None:
    bridge = CommandBridge(command=("deliver", "{room}", "--tag={room}", "{other}"))
    room = Room(name="hooks", channel="home", topic_id=9, bridge=bridge)
    assert command_argv(bridge, room) == ["deliver", "hooks", "--tag=hooks", "{other}"]


def test_command_stdin_is_the_message_json() -> None:
    data = json.loads(command_stdin(inbound(5, text="héllo")))
    assert data["id"] == 5
    assert data["text"] == "héllo"
    assert data["room"] == "ops"


def test_parse_envelope_ok() -> None:
    envelope = parse_envelope(ok_run({"warnings": ["w"], "message": {"id": "cb_1"}}))
    assert envelope.ok
    assert envelope.message_id == "cb_1"
    assert envelope.warnings == ["w"]


def test_parse_envelope_error_keeps_a_stored_message() -> None:
    envelope = parse_envelope(error_run("store_unavailable", 1, message={"id": "cb_2"}))
    assert not envelope.ok
    assert envelope.code == "store_unavailable"
    assert envelope.message_id == "cb_2"
    assert envelope.describe() == "store_unavailable: store_unavailable happened"


def test_parse_envelope_without_json() -> None:
    envelope = parse_envelope(CompletedRun(1, "", "Traceback\nboom\n", False))
    assert envelope.code == "bad_output"
    assert envelope.detail == "exit 1 without a JSON envelope: Traceback\nboom"


def test_parse_envelope_timeout() -> None:
    assert parse_envelope(CompletedRun(-9, "", "", True)).code == "timeout"
    stored = parse_envelope(
        CompletedRun(
            -9,
            json.dumps({"schema_version": 1, "status": "ok", "message": {"id": "cb_3"}}),
            "",
            True,
        )
    )
    assert (stored.ok, stored.code, stored.message_id) == (False, "timeout", "cb_3")


def test_parse_envelope_error_without_error_object() -> None:
    envelope = parse_envelope(
        CompletedRun(1, json.dumps({"schema_version": 1, "status": "error"}), "", False)
    )
    assert (envelope.code, envelope.detail) == ("error", "exit 1")


def test_envelope_ignores_malformed_fields() -> None:
    envelope = Envelope(True, {"message": {"id": 5}, "warnings": "x", "messages": [1, {"id": "a"}]})
    assert envelope.message_id is None
    assert envelope.warnings == []
    assert envelope.items("messages") == [{"id": "a"}]
    assert envelope.items("missing") == []
    assert Envelope(False, {"message": "x"}).message_id is None


def test_callboard_outcome_classes() -> None:
    assert callboard_outcome(parse_envelope(error_run("usage", 2))).kind == "permanent"
    setup = callboard_outcome(parse_envelope(error_run("conversation_not_found")))
    assert (setup.kind, setup.needs_setup) == ("transient", True)
    other = callboard_outcome(parse_envelope(error_run("store_unavailable", 1)))
    assert (other.kind, other.needs_setup) == ("transient", False)


def test_held_recipients_leaves_out_an_away_member_who_was_rung() -> None:
    receipts = [{"recipient": "ann", "ping": "idle"}, {"recipient": "bob", "ping": "hold"}]
    away = [{"handle": "ann", "ends_at": None}, {"handle": "bob", "ends_at": None}]
    run = ok_run({"message": {"id": "cb_1", "receipts": receipts}, "away": away})
    assert held_recipients(parse_envelope(run)) == ({"handle": "bob", "ends_at": None},)


def test_command_outcome() -> None:
    assert command_outcome(CompletedRun(0, "", "", False)).kind == "delivered"
    assert command_outcome(CompletedRun(1, "", "", False)).error == "exit 1"
    assert command_outcome(CompletedRun(-9, "", "", True)).error == "timed out after 60 s"


def test_callboard_runs_with_handle_json_and_trace_off_only_when_quiet(tmp_path: Path) -> None:
    calls: list[tuple[list[str], str | None, Mapping[str, str] | None, float]] = []

    def runner(
        argv: Sequence[str], *, stdin: str | None, env: Mapping[str, str] | None, timeout: float
    ) -> CompletedRun:
        calls.append((list(argv), stdin, env, timeout))
        return ok_run({})

    settings = RelaySettings(tmp_path, "telegram", "/opt/cb", 5.0, tmp_path / "relay.sock")
    board = Callboard(settings, runner, {"PATH": "/bin"})
    board.run(["group", "send", "g"], stdin="body")
    board.run(["history", "group:g"], quiet=True)
    board.join()
    assert calls == [
        (
            ["/opt/cb", "group", "send", "g", "--as", "telegram", "--json"],
            "body",
            {"PATH": "/bin"},
            90.0,
        ),
        (
            ["/opt/cb", "history", "group:g", "--as", "telegram", "--json"],
            None,
            {"PATH": "/bin", "CALLBOARD_TRACE": "off"},
            90.0,
        ),
        (["/opt/cb", "join", "telegram", "--human", "--json"], None, {"PATH": "/bin"}, 90.0),
    ]


def test_child_env_drops_every_channel_token(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    env = {"PATH": "/bin", "HOME": "/home/x", "TOKEN_HOME": "123456:secret"}
    assert child_env(env, config) == {"PATH": "/bin", "HOME": "/home/x"}
