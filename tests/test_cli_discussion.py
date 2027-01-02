import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from stagedoor.cli import Deps, main
from stagedoor.protocol import ProtocolError

CONFIG = """
state_dir = "/nonexistent"

[channels.tg]
kind = "telegram"
token_env = "TG_TOKEN"
chat_id = -100123
allowed_user_ids = [1]

[rooms.desk]
channel = "tg"
topic_id = 7
bridge = "callboard"
group = "desk"
members = ["ann", "bob"]
discussion_idle_seconds = 7200

[rooms.ops]
channel = "tg"
bridge = "callboard"
members = ["ann"]
"""

FOUND = {
    "id": "0000000a",
    "group": "desk-0000000a",
    "state": "active",
    "members": ["ann", "bob"],
    "opened_at": "2026-12-10T14:02:00Z",
    "last_activity_at": "2026-12-10T14:02:00Z",
    "expires_at": "2026-12-10T16:02:00Z",
    "closed_at": None,
    "close_reason": None,
    "error": None,
}
ACTIVE = {
    "ok": True,
    "room": "desk",
    "active": True,
    "discussion": FOUND,
    "unavailable": [{"handle": "bob", "reason": "away", "until": "2026-12-10T18:00:00Z"}],
    "warnings": [],
}
CLOSED = {
    **ACTIVE,
    "active": False,
    "discussion": {
        **FOUND,
        "state": "closed",
        "expires_at": None,
        "close_reason": "idle",
        "error": "some replies may be missing",
    },
    "unavailable": [],
}
EMPTY = {**CLOSED, "discussion": None}

Run = Callable[..., tuple[int, str, str]]


class FakeRelay:
    def __init__(self) -> None:
        self.answer: dict[str, Any] | Exception = ACTIVE
        self.calls: list[tuple[Path, str, dict[str, Any]]] = []

    def __call__(self, path: Path, op: str, fields: dict[str, Any]) -> dict[str, Any]:
        self.calls.append((path, op, fields))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


@pytest.fixture
def fake() -> FakeRelay:
    return FakeRelay()


@pytest.fixture
def run(fake: FakeRelay, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Run:
    path = tmp_path / "config.toml"
    path.write_text(CONFIG)

    def call(*args: str) -> tuple[int, str, str]:
        deps = Deps(env={}, call_relay=fake)
        code = main(["discussion", *args, "--config", str(path)], deps)
        out = capsys.readouterr()
        return code, out.out, out.err

    return call


@pytest.mark.parametrize(
    ("args", "op", "fields"),
    [
        (["open", "desk", "--members", "ann, bob"], "open", {"members": ["ann", "bob"]}),
        (["status", "desk"], "status", {}),
        (["close", "desk", "--id", "0000000a"], "close", {"id": "0000000a"}),
    ],
    ids=["open", "status", "close"],
)
def test_each_action_asks_the_relay(
    run: Run, fake: FakeRelay, args: list[str], op: str, fields: dict[str, Any]
) -> None:
    code, out, _ = run(*args, "--json")
    assert code == 0
    assert json.loads(out) == ACTIVE
    assert fake.calls == [
        (Path("/nonexistent/relay/relay.sock"), f"discussion.{op}", {"room": "desk", **fields})
    ]


@pytest.mark.parametrize(
    ("answer", "lines"),
    [
        (
            ACTIVE,
            [
                "room desk: open",
                "discussion 0000000a: active, group desk-0000000a",
                "members: ann, bob",
                "closes at 2026-12-10T16:02:00Z unless somebody writes",
            ],
        ),
        (
            CLOSED,
            [
                "room desk: not open",
                "discussion 0000000a: closed, group desk-0000000a",
                "members: ann, bob",
                "close reason: idle",
                "problem: some replies may be missing",
            ],
        ),
        (EMPTY, ["room desk: no discussion in the last 30 days"]),
    ],
    ids=["open", "closed", "never"],
)
def test_the_text_output_says_whether_it_is_open(
    run: Run, fake: FakeRelay, answer: dict[str, Any], lines: list[str]
) -> None:
    fake.answer = answer
    code, out, _ = run("status", "desk")
    assert code == 0
    assert out.splitlines() == lines


def test_unavailable_members_are_a_warning(run: Run) -> None:
    _, _, err = run("open", "desk", "--members", "ann,bob")
    assert err == "stagedoor: warning: bob is away until 2026-12-10T18:00:00Z\n"


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (ProtocolError("discussion_open", "0000000a is open", permanent=False), 1),
        (ProtocolError("bad_request", "no", permanent=True), 2),
        (ConnectionError("relay is not reachable"), 4),
    ],
    ids=["refused", "usage", "unreachable"],
)
def test_failures_have_an_exit_code(run: Run, fake: FakeRelay, error: Exception, code: int) -> None:
    fake.answer = error
    got, out, err = run("status", "desk")
    assert (got, out) == (code, "")
    assert str(error) in err


@pytest.mark.parametrize(
    ("room", "code", "error"),
    [("nowhere", 3, "unknown_room"), ("ops", 2, "bad_request"), ("", 2, "bad_request")],
    ids=["unknown", "fixed", "empty"],
)
def test_a_room_without_discussions_is_named_even_without_a_relay(
    run: Run, fake: FakeRelay, room: str, code: int, error: str
) -> None:
    fake.answer = ConnectionError("relay is not reachable")
    got, out, _ = run("status", room, "--json")
    assert got == code
    assert json.loads(out)["error"]["code"] == error


def test_a_lost_answer_says_how_to_find_out(run: Run, fake: FakeRelay) -> None:
    fake.answer = ProtocolError("internal", "connection to relay lost", permanent=False)
    _, _, err = run("open", "desk", "--members", "ann")
    assert "may have been carried out, check with `stagedoor discussion status desk`" in err


def test_a_bad_config_is_a_usage_error(tmp_path: Path) -> None:
    missing = str(tmp_path / "missing.toml")
    assert main(["discussion", "status", "desk", "--config", missing], Deps(env={})) == 2


def test_an_unreachable_relay_is_an_error_object_too(run: Run, fake: FakeRelay) -> None:
    fake.answer = ConnectionError("relay is not reachable")
    code, out, _ = run("status", "desk", "--json")
    assert code == 4
    assert json.loads(out)["error"] == {
        "code": "relay_unreachable",
        "message": "relay is not reachable",
        "permanent": False,
        "retry_after": None,
    }


@pytest.mark.parametrize(
    ("answer", "line"),
    [
        (ACTIVE, "ok    relay answers discussion requests"),
        (ConnectionError("relay is not reachable"), "FAIL  relay: relay is not reachable"),
    ],
    ids=["running", "stopped"],
)
def test_doctor_asks_the_relay(
    fake: FakeRelay,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    answer: dict[str, Any] | Exception,
    line: str,
) -> None:
    fake.answer = answer
    path = tmp_path / "config.toml"
    path.write_text(CONFIG)
    main(["doctor", "--config", str(path)], Deps(env={}, call_relay=fake))
    assert line in capsys.readouterr().out.splitlines()


@pytest.mark.parametrize(
    ("command", "code"),
    [(["discussion", "status", "desk"], 4), (["doctor"], 1)],
    ids=["discussion", "doctor"],
)
def test_a_discussion_request_never_goes_to_serve(
    fake: FakeRelay,
    short_dir: Path,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
    code: int,
) -> None:
    path = short_dir / "config.toml"
    path.write_text(
        f'socket = "{short_dir}/a.sock"\n{CONFIG}\n[relay]\nsocket = "{short_dir}/A.sock"\n'
    )
    assert main([*command, "--config", str(path)], Deps(env={}, call_relay=fake)) == code
    assert "set relay.socket" in "".join(capsys.readouterr())
    assert fake.calls == []
