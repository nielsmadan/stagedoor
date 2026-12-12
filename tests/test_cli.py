import io
import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from stagedoor import __version__
from stagedoor.cli import Deps, main, read_stdin
from stagedoor.protocol import ProtocolError
from stagedoor.telegram import TelegramError


def test_version_output(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["--version"])
    assert raised.value.code == 0
    assert capsys.readouterr().out == f"stagedoor {__version__}\n"


def test_no_command_prints_help_and_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    assert "usage: stagedoor" in capsys.readouterr().err


def test_send_help_exits_0(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["send", "--help"])
    assert raised.value.code == 0
    assert "usage: stagedoor send" in capsys.readouterr().out


NEEDLE = "123456:SECRET-NEEDLE-VALUE"


class FakeTelegram:
    def __init__(
        self,
        *,
        webhook: str = "",
        status: str = "administrator",
        fail: str | None = None,
        bot_id: int | None = 99,
    ) -> None:
        self.bot_id = bot_id
        self.tokens: list[str] = []
        self.webhook = webhook
        self.status = status
        self.fail = fail

    async def get_me(self) -> dict[str, Any]:
        if self.fail == "getMe":
            raise TelegramError("telegram error 401: Unauthorized", status=401)
        return {"id": self.bot_id, "username": "stagedoor_test_bot"}

    async def get_webhook_info(self) -> dict[str, Any]:
        return {"url": self.webhook}

    async def get_chat_member(self, chat_id: int, user_id: int) -> dict[str, Any]:
        if self.fail == "getChatMember":
            raise TelegramError("telegram error 400: chat not found", status=400)
        assert (chat_id, user_id) == (-100123, 99)
        return {"status": self.status}


class FakeServe:
    def __init__(self, responses: dict[str, Any] | None = None) -> None:
        self.responses = responses or {}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, path: Path, op: str, fields: dict[str, Any]) -> dict[str, Any]:
        self.calls.append((op, fields))
        outcome = self.responses[op]
        if isinstance(outcome, Exception):
            raise outcome
        return {"ok": True, **outcome}


STATUS = {
    "version": "9.9",
    "channels": {
        "tg": {
            "update_offset": 5,
            "last_poll_at": "2026-12-11T10:00:00Z",
            "last_error": "boom",
            "last_error_at": "2026-12-11T09:59:00Z",
        }
    },
    "pending_inbound": 2,
    "drops_today": {"tg": {"unsupported:photo": 3}},
    "outbound_problems": {"uncertain": 1},
}
NOW = datetime(2026, 12, 11, 10, 0, 30, tzinfo=UTC)

CONFIG = """
env_file = "{env_file}"

[channels.tg]
kind = "telegram"
token_env = "TG_TOKEN"
chat_id = -100123
allowed_user_ids = [1]

[rooms.ops]
channel = "tg"
topic_id = 7
bridge = "callboard"
members = ["alice"]

[rooms.general]
channel = "tg"
"""


@pytest.fixture
def config_path(tmp_path: Path) -> Path:
    path = tmp_path / "config.toml"
    path.write_text(CONFIG.format(env_file=tmp_path / "env"))
    (tmp_path / "env").write_text(f"TG_TOKEN={NEEDLE}\n")
    return path


def make_deps(
    serve_fake: FakeServe,
    *,
    telegram: FakeTelegram | None = None,
    stdin: str | Callable[[], str] = "",
    which: Callable[[str], str | None] = lambda name: f"/bin/{name}",
    env: dict[str, str] | None = None,
) -> Deps:
    tg = telegram or FakeTelegram()

    def make_client(token: str, http: Any) -> FakeTelegram:
        tg.tokens.append(token)
        return tg

    return Deps(
        env=env or {},
        stdin=stdin if callable(stdin) else (lambda: stdin),
        clock=lambda: NOW,
        which=which,
        make_client=make_client,
        call=serve_fake,
    )


def run(capsys: pytest.CaptureFixture[str], argv: list[str], deps: Deps) -> tuple[int, str, str]:
    code = main(argv, deps)
    out = capsys.readouterr()
    assert NEEDLE not in out.out + out.err
    return code, out.out, out.err


SENT = {
    "id": 4,
    "room": "ops",
    "repeated": False,
    "platform_message_ids": [10],
    "warnings": ["reply target unknown"],
}


def test_send_text_prints_id_and_warnings(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    fake = FakeServe({"send": SENT})
    code, out, err = run(
        capsys,
        [
            "send",
            "ops",
            "hi",
            "--silent",
            "--from",
            "bot",
            "--reply-to",
            "3",
            "--key",
            "k1",
            "--config",
            str(config_path),
        ],
        make_deps(fake),
    )
    assert (code, out) == (0, "sent 4 to ops\n")
    assert err == "stagedoor: warning: reply target unknown\n"
    assert fake.calls == [
        (
            "send",
            {
                "room": "ops",
                "text": "hi",
                "silent": True,
                "sender": "bot",
                "reply_to": 3,
                "client_key": "k1",
            },
        )
    ]


@pytest.mark.parametrize(
    ("result", "line"),
    [
        (
            {**SENT, "room": "general", "repeated": True},
            "already sent 4 to general (repeated --key; nothing sent)",
        ),
        ({"id": 4, "platform_message_ids": [10]}, "sent 4 to ops"),
    ],
)
def test_send_text_names_result_room_and_repeat(
    capsys: pytest.CaptureFixture[str], config_path: Path, result: dict[str, Any], line: str
) -> None:
    code, out, _ = run(
        capsys,
        ["send", "ops", "hi", "--key", "k1", "--config", str(config_path)],
        make_deps(FakeServe({"send": result})),
    )
    assert (code, out) == (0, f"{line}\n")


def test_send_reads_stdin_when_text_omitted(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    fake = FakeServe({"send": SENT})
    code, _, _ = run(
        capsys, ["send", "ops", "--config", str(config_path)], make_deps(fake, stdin="from stdin\n")
    )
    assert code == 0
    assert fake.calls[0][1]["text"] == "from stdin\n"


def test_send_json_prints_response(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out, _ = run(
        capsys,
        ["send", "ops", "hi", "--json", "--config", str(config_path)],
        make_deps(FakeServe({"send": SENT})),
    )
    assert code == 0
    assert json.loads(out) == {"ok": True, **SENT}


def test_send_empty_text_is_usage(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    fake = FakeServe()
    code, _, err = run(
        capsys, ["send", "ops", "--config", str(config_path)], make_deps(fake, stdin="  \n")
    )
    assert (code, err) == (2, "stagedoor: message text is empty\n")
    assert fake.calls == []


def test_send_bad_config_is_usage(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    code, _, err = run(
        capsys,
        ["send", "ops", "hi", "--config", str(tmp_path / "nope.toml")],
        make_deps(FakeServe()),
    )
    assert code == 2
    assert err.startswith("stagedoor: cannot read config")


@pytest.mark.parametrize(
    ("error", "code", "expected_err"),
    [
        (ProtocolError("unknown_room", "no room x", permanent=True), 3, "unknown_room: no room x"),
        (
            ProtocolError("bad_request", "text is empty", permanent=True),
            2,
            "bad_request: text is empty",
        ),
        (ProtocolError("send_failed", "nope", permanent=True), 1, "send_failed: nope"),
        (ProtocolError("send_uncertain", "maybe", permanent=True), 1, "send_uncertain: maybe"),
        (
            ProtocolError("busy", "later", permanent=False, retry_after=2),
            1,
            "busy: later (retry after 2s)",
        ),
        (ConnectionError("serve is not reachable"), 4, "serve is not reachable"),
    ],
)
def test_send_error_exit_codes(
    capsys: pytest.CaptureFixture[str],
    config_path: Path,
    error: Exception,
    code: int,
    expected_err: str,
) -> None:
    got, out, err = run(
        capsys,
        ["send", "ops", "hi", "--config", str(config_path)],
        make_deps(FakeServe({"send": error})),
    )
    assert got == code
    assert out == ""
    assert err == f"stagedoor: {expected_err}\n"


def test_send_error_json_envelope(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    error = ProtocolError("send_failed", "slow down", permanent=False, retry_after=3)
    code, out, err = run(
        capsys,
        ["send", "ops", "hi", "--json", "--config", str(config_path)],
        make_deps(FakeServe({"send": error})),
    )
    assert code == 1
    assert json.loads(out)["error"] == {
        "code": "send_failed",
        "message": "slow down",
        "permanent": False,
        "retry_after": 3,
    }
    assert "retry after 3s" in err


def test_status_text(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out, _ = run(
        capsys, ["status", "--config", str(config_path)], make_deps(FakeServe({"status": STATUS}))
    )
    assert code == 0
    assert out.splitlines() == [
        "serve 9.9",
        "channel tg: polled 30s ago; last error 90s ago: boom",
        "pending inbound: 2",
        "drops today: tg/unsupported:photo=3",
        "outbound problems: uncertain=1",
    ]


def test_status_json(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out, _ = run(
        capsys,
        ["status", "--json", "--config", str(config_path)],
        make_deps(FakeServe({"status": STATUS})),
    )
    assert (code, json.loads(out)["pending_inbound"]) == (0, 2)


def test_status_empty_state_text(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    quiet = {
        **STATUS,
        "channels": {"tg": {"last_poll_at": None, "last_error": None, "last_error_at": None}},
        "drops_today": {},
        "outbound_problems": {},
    }
    _, out, _ = run(
        capsys, ["status", "--config", str(config_path)], make_deps(FakeServe({"status": quiet}))
    )
    assert out.splitlines()[1:] == [
        "channel tg: polled never",
        "pending inbound: 2",
        "drops today: none",
        "outbound problems: none",
    ]


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (ConnectionError("serve is not reachable"), "serve is not reachable"),
        (ProtocolError("internal", "x", permanent=False), "internal: x"),
    ],
)
def test_status_failure_exits_1(
    capsys: pytest.CaptureFixture[str], config_path: Path, error: Exception, expected: str
) -> None:
    code, _, err = run(
        capsys, ["status", "--config", str(config_path)], make_deps(FakeServe({"status": error}))
    )
    assert code == 1
    assert err == f"stagedoor: {expected}\n"


@pytest.mark.parametrize("command", ["status", "rooms"])
def test_read_commands_bad_config_is_usage(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, command: str
) -> None:
    code, out, err = run(
        capsys, [command, "--config", str(tmp_path / "nope.toml")], make_deps(FakeServe())
    )
    assert (code, out) == (2, "")
    assert err.startswith("stagedoor: cannot read config")


def test_send_non_utf8_stdin_is_usage(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    def bad_stdin() -> str:
        raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")

    fake = FakeServe()
    code, _, err = run(
        capsys,
        ["send", "ops", "--config", str(config_path)],
        make_deps(fake, stdin=bad_stdin),
    )
    assert (code, err) == (2, "stagedoor: message text on stdin is not valid UTF-8\n")
    assert fake.calls == []


def test_rooms_text_and_json_without_contacting_serve(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    fake = FakeServe()
    code, out, _ = run(capsys, ["rooms", "--config", str(config_path)], make_deps(fake))
    assert code == 0
    assert out.splitlines() == [
        "ops\ttg\ttopic 7\tcallboard",
        "general\ttg\tGeneral\tsend-only",
    ]
    _, out, _ = run(capsys, ["rooms", "--json", "--config", str(config_path)], make_deps(fake))
    assert json.loads(out)[0] == {
        "name": "ops",
        "channel": "tg",
        "topic_id": 7,
        "bridge": "callboard",
    }
    assert fake.calls == []


def doctor(
    capsys: pytest.CaptureFixture[str],
    config_path: Path,
    *,
    telegram: FakeTelegram | None = None,
    serve_outcome: Any = None,
    which: Callable[[str], str | None] = lambda name: f"/bin/{name}",
) -> tuple[int, str]:
    fake = FakeServe({"status": STATUS if serve_outcome is None else serve_outcome})
    code, out, _ = run(
        capsys,
        ["doctor", "--config", str(config_path)],
        make_deps(fake, telegram=telegram, which=which),
    )
    return code, out


def test_doctor_all_ok(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out = doctor(capsys, config_path)
    assert code == 0
    assert out.splitlines() == [
        "ok    config parses",
        "ok    channels.tg: TG_TOKEN is set",
        "ok    channels.tg: getMe answers as @stagedoor_test_bot",
        "ok    channels.tg: no webhook set",
        "ok    channels.tg: bot is an administrator of the chat",
        "ok    callboard found on PATH",
        "ok    bellhop found on PATH",
        "ok    serve answers status (version 9.9)",
    ]


def test_doctor_config_failure(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    code, out, _ = run(
        capsys, ["doctor", "--config", str(tmp_path / "nope.toml")], make_deps(FakeServe())
    )
    assert (code, out) == (1, "FAIL  config: does not parse (see above)\n")


def test_doctor_missing_token(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    config_path.parent.joinpath("env").write_text("")
    code, out = doctor(capsys, config_path)
    assert code == 1
    assert "FAIL  channels.tg: environment variable TG_TOKEN is not set" in out


def test_doctor_unreadable_env_file_still_runs_other_checks(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    config_path.parent.joinpath("env").unlink()
    code, out = doctor(capsys, config_path)
    assert code == 1
    lines = out.splitlines()
    assert lines[:2] == ["ok    config parses", lines[1]]
    assert lines[1].startswith("FAIL  env file: cannot read env file")
    assert lines[2:] == [
        "ok    callboard found on PATH",
        "ok    bellhop found on PATH",
        "ok    serve answers status (version 9.9)",
    ]


def test_doctor_non_utf8_env_file(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    config_path.parent.joinpath("env").write_bytes(b"TG_TOKEN=\xff\xfe\n")
    code, out = doctor(capsys, config_path)
    assert code == 1
    assert "FAIL  env file: env file" in out
    assert "is not valid UTF-8" in out


def test_doctor_passes_env_file_token_to_client(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram()
    code, _, _ = run(
        capsys,
        ["doctor", "--config", str(config_path)],
        make_deps(FakeServe({"status": STATUS}), telegram=tg),
    )
    assert (code, tg.tokens) == (0, [NEEDLE])


def test_doctor_environment_token_beats_env_file(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram()
    code, _, _ = run(
        capsys,
        ["doctor", "--config", str(config_path)],
        make_deps(FakeServe({"status": STATUS}), telegram=tg, env={"TG_TOKEN": "7:from-env"}),
    )
    assert (code, tg.tokens) == (0, ["7:from-env"])


def test_doctor_uses_configured_callboard_binary(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    config_path.write_text(config_path.read_text() + '\n[relay]\ncallboard_bin = "/opt/cb"\n')
    seen: list[str] = []

    def which(name: str) -> str | None:
        seen.append(name)
        return None if name == "/opt/cb" else f"/bin/{name}"

    code, out = doctor(capsys, config_path, which=which)
    assert code == 1
    assert seen == ["/opt/cb", "bellhop"]
    assert "FAIL  /opt/cb: not found on PATH" in out
    assert "ok    bellhop found on PATH" in out


def test_doctor_get_me_without_bot_id(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    code, out = doctor(capsys, config_path, telegram=FakeTelegram(bot_id=None))
    assert code == 1
    assert "FAIL  channels.tg: administrator: getMe returned no bot id" in out


def test_doctor_get_me_failure(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out = doctor(capsys, config_path, telegram=FakeTelegram(fail="getMe"))
    assert code == 1
    assert "FAIL  channels.tg: getMe: telegram error 401: Unauthorized" in out


def test_doctor_webhook_set(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out = doctor(capsys, config_path, telegram=FakeTelegram(webhook="https://x.example/h"))
    assert code == 1
    assert "FAIL  channels.tg: webhook: a webhook is set, polling will 409" in out
    assert "x.example" not in out


def test_doctor_bot_not_admin(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out = doctor(capsys, config_path, telegram=FakeTelegram(status="member"))
    assert code == 1
    assert "FAIL  channels.tg: administrator: bot is 'member'" in out


def test_doctor_get_chat_member_failure(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    code, out = doctor(capsys, config_path, telegram=FakeTelegram(fail="getChatMember"))
    assert code == 1
    assert "FAIL  channels.tg: getChatMember: telegram error 400: chat not found" in out


def test_doctor_missing_binary(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out = doctor(
        capsys, config_path, which=lambda name: None if name == "bellhop" else f"/bin/{name}"
    )
    assert code == 1
    assert "FAIL  bellhop: not found on PATH" in out
    assert "ok    callboard found on PATH" in out


def test_doctor_skips_binaries_without_callboard_room(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    text = config_path.read_text()
    config_path.write_text(text.replace('bridge = "callboard"\nmembers = ["alice"]', ""))
    code, out = doctor(capsys, config_path, which=lambda name: None)
    assert code == 0
    assert "bellhop found on PATH" not in out
    assert "ok    config parses" in out


def test_doctor_serve_unreachable(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out = doctor(capsys, config_path, serve_outcome=ConnectionError("serve is not reachable"))
    assert code == 1
    assert "FAIL  serve: serve is not reachable" in out


def test_doctor_serve_error(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out = doctor(
        capsys, config_path, serve_outcome=ProtocolError("internal", "bad", permanent=False)
    )
    assert code == 1
    assert "FAIL  serve: internal: bad" in out


def test_reading_stdin_from_a_terminal_says_so(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class Tty(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr("sys.stdin", Tty("typed\n"))
    assert read_stdin() == "typed\n"
    assert capsys.readouterr().err == "stagedoor: reading the message from stdin; end with Ctrl-D\n"


def test_reading_stdin_from_a_pipe_is_quiet(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO("piped\n"))
    assert read_stdin() == "piped\n"
    assert capsys.readouterr().err == ""
