import io
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from stagedoor import __version__, build_version
from stagedoor.cli import Deps, format_status, main, read_stdin
from stagedoor.config import load_config
from stagedoor.protocol import ProtocolError
from stagedoor.serve import status_response
from stagedoor.telegram import (
    CONTROL_TOPIC_ID,
    TelegramClient,
    TelegramError,
    TopicProbe,
)


def test_version_output(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["--version"])
    assert raised.value.code == 0
    assert capsys.readouterr().out == f"stagedoor {build_version.cli_version()}\n"


@pytest.mark.parametrize(
    ("metadata", "expected"),
    [
        ("commit=$Format:%H$\nrefs=$Format:%D$\n", __version__),
        (
            f"commit=3fbc43d59d061234567890abcdef1234567890ab\nrefs=tag: v{__version__}\n",
            __version__,
        ),
        (
            "commit=3fbc43d59d061234567890abcdef1234567890ab\nrefs=HEAD -> main\n",
            f"{__version__}+3fbc43d59d06",
        ),
    ],
)
def test_version_output_from_archive_metadata(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    metadata: str,
    expected: str,
) -> None:
    monkeypatch.setattr(build_version, "_read_archive_metadata", lambda: metadata)
    with pytest.raises(SystemExit) as raised:
        main(["--version"])
    assert raised.value.code == 0
    assert capsys.readouterr().out == f"stagedoor {expected}\n"


def test_no_command_prints_help_and_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    assert "usage: stagedoor" in capsys.readouterr().err


def test_send_help_exits_0(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["send", "--help"])
    assert raised.value.code == 0
    out = capsys.readouterr().out
    assert "usage: stagedoor send" in out
    assert "--markdown" in out
    assert "32768 characters and 500 blocks" in out
    assert "not MarkdownV2" in out
    assert "<details><summary>More</summary>" in out


NEEDLE = "123456:SECRET-NEEDLE-VALUE"


@dataclass
class FakeTelegram:
    webhook: str = ""
    status: str = "administrator"
    can_manage_topics: bool = True
    is_forum: bool = True
    existing_topics: set[int] = field(default_factory=lambda: {7})
    control_probe: TopicProbe | None = None
    probe_overrides: dict[int, TopicProbe] = field(default_factory=dict)
    create_result: dict[str, Any] = field(
        default_factory=lambda: {"message_thread_id": 42, "name": "ops"}
    )
    create_error: TelegramError | None = None
    edit_error: TelegramError | None = None
    fail: str | None = None
    bot_id: int | None = 99
    tokens: list[str] = field(default_factory=list)
    probed: list[tuple[int, int]] = field(default_factory=list)
    created: list[tuple[int, str]] = field(default_factory=list)
    edited: list[tuple[int, int, str]] = field(default_factory=list)
    get_chat_calls: list[int] = field(default_factory=list)

    async def get_me(self) -> dict[str, Any]:
        if self.fail == "getMe":
            raise TelegramError("telegram error 401: Unauthorized", status=401)
        return {"id": self.bot_id, "username": "stagedoor_test_bot"}

    async def get_chat(self, chat_id: int) -> dict[str, Any]:
        self.get_chat_calls.append(chat_id)
        if self.fail == "getChat":
            raise TelegramError("telegram request failed: ConnectError", sent=False)
        return {"id": chat_id, "type": "supergroup", "is_forum": self.is_forum}

    async def get_webhook_info(self) -> dict[str, Any]:
        return {"url": self.webhook}

    async def get_chat_member(self, chat_id: int, user_id: int) -> dict[str, Any]:
        if self.fail == "getChatMember":
            raise TelegramError("telegram error 400: chat not found", status=400)
        assert (chat_id, user_id) == (-100123, 99)
        member: dict[str, Any] = {"status": self.status}
        if self.status == "administrator":
            member["can_manage_topics"] = self.can_manage_topics
        return member

    async def probe_forum_topic(self, chat_id: int, topic_id: int) -> TopicProbe:
        self.probed.append((chat_id, topic_id))
        if topic_id == CONTROL_TOPIC_ID and self.control_probe is not None:
            return self.control_probe
        if topic_id in self.probe_overrides:
            return self.probe_overrides[topic_id]
        if topic_id in self.existing_topics:
            return TopicProbe("present", "telegram error 400: Bad Request: chat not found")
        return TopicProbe("lost", "telegram error 400: Bad Request: message thread not found")

    async def create_forum_topic(self, chat_id: int, name: str) -> dict[str, Any]:
        self.created.append((chat_id, name))
        if self.create_error is not None:
            raise self.create_error
        return {**self.create_result, "name": name}

    async def edit_forum_topic(self, chat_id: int, topic_id: int, name: str) -> None:
        self.edited.append((chat_id, topic_id, name))
        if self.edit_error is not None:
            raise self.edit_error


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


def test_send_markdown_passes_flag(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    fake = FakeServe({"send": SENT})
    code, out, _ = run(
        capsys,
        ["send", "ops", "# Hi", "--markdown", "--from", "digest", "--config", str(config_path)],
        make_deps(fake),
    )
    assert (code, out) == (0, "sent 4 to ops\n")
    assert fake.calls == [
        (
            "send",
            {
                "room": "ops",
                "text": "# Hi",
                "silent": False,
                "sender": "digest",
                "markdown": True,
            },
        )
    ]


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
    fake = FakeServe({"status": STATUS})
    code, out, _ = run(capsys, ["status", "--config", str(config_path)], make_deps(fake))
    assert code == 0
    assert fake.calls == [("status", {})]
    assert out.splitlines() == [
        "serve 9.9",
        "channel tg: polled 30s ago; last error 90s ago: boom",
        "pending inbound: 2",
        "drops today: tg/unsupported:photo=3",
        "outbound problems: uncertain=1",
    ]


def test_status_shows_last_drop_topic_and_requests_ids_only_with_flag(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    with_topics = {
        **STATUS,
        "drops_today": {"tg": {"unknown_room": 2, "edited": 1}},
        "last_drops_today": {
            "tg": {"unknown_room": {"topic_id": 42}, "edited": {"topic_id": None}}
        },
    }
    fake = FakeServe({"status": with_topics})
    code, out, _ = run(capsys, ["status", "--config", str(config_path)], make_deps(fake))
    assert code == 0
    assert fake.calls == [("status", {})]
    assert "drops today: tg/edited=1, tg/unknown_room=2 (last topic 42)" in out.splitlines()

    with_ids = {
        **STATUS,
        "drops_today": {"tg": {"unknown_chat": 1, "unknown_room": 2}},
        "last_drops_today": {
            "tg": {
                "unknown_chat": {"chat_id": -100999, "topic_id": None, "sender_id": 555},
                "unknown_room": {"chat_id": -100123, "topic_id": 42, "sender_id": 111},
            }
        },
    }
    fake_ids = FakeServe({"status": with_ids})
    code, out, _ = run(
        capsys, ["status", "--ids", "--config", str(config_path)], make_deps(fake_ids)
    )
    assert code == 0
    assert fake_ids.calls == [("status", {"include_ids": True})]
    assert (
        "drops today: tg/unknown_chat=1 (last chat -100999, sender 555), "
        "tg/unknown_room=2 (last chat -100123, topic 42, sender 111)" in out.splitlines()
    )


def test_status_response_keeps_legacy_keys_alongside_last_drops_today(
    config_path: Path,
) -> None:
    config = load_config(config_path, {})
    stored = {
        "channels": {
            "tg": {
                "update_offset": 5,
                "last_poll_at": "2026-12-11T10:00:00Z",
                "last_error": None,
                "last_error_at": None,
            }
        },
        "pending_inbound": 1,
        "drops": {"2026-12-11": {"tg": {"unsupported:photo": 3}}},
        "last_drops": {
            "2026-12-11": {
                "tg": {"unsupported:photo": {"chat_id": -100123, "topic_id": 7, "sender_id": 1}}
            }
        },
        "outbound_problems": {},
    }
    payload = status_response(stored, config, "2026-12-11")
    assert payload["drops_today"] == {"tg": {"unsupported:photo": 3}}
    assert payload["last_drops_today"] == {"tg": {"unsupported:photo": {"topic_id": 7}}}
    assert "last topic 7" in format_status(payload, NOW)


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
    tg = FakeTelegram()
    code, out = doctor(capsys, config_path, telegram=tg)
    assert code == 0
    assert tg.probed == [(-100123, CONTROL_TOPIC_ID), (-100123, 7)]
    assert out.splitlines() == [
        "ok    config parses",
        "ok    channels.tg: TG_TOKEN is set",
        "ok    channels.tg: getMe answers as @stagedoor_test_bot",
        "ok    channels.tg: no webhook set",
        "ok    channels.tg: bot is an administrator of the chat",
        "ok    channels.tg: bot can manage topics",
        "ok    channels.tg: chat is a forum",
        "ok    rooms.ops: topic 7 exists",
        "ok    callboard found on PATH",
        "ok    bellhop found on PATH",
        "ok    serve answers status (version 9.9)",
    ]


def test_doctor_missing_can_manage_topics_warns_without_failing(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    code, out = doctor(capsys, config_path, telegram=FakeTelegram(can_manage_topics=False))
    assert code == 0
    assert (
        "WARN  channels.tg: manage topics: bot lacks can_manage_topics right; create-topic will fail"
        in out
    )


def test_doctor_topic_lost_fails(capsys: pytest.CaptureFixture[str], config_path: Path) -> None:
    code, out = doctor(capsys, config_path, telegram=FakeTelegram(existing_topics=set()))
    assert code == 1
    assert "FAIL  rooms.ops: topic 7: topic no longer exists (message thread not found)" in out


def test_doctor_topic_network_failure_warns(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(
        probe_overrides={7: TopicProbe("unknown", "telegram request failed: ReadTimeout")}
    )
    code, out = doctor(capsys, config_path, telegram=tg)
    assert code == 0
    assert (
        "WARN  rooms.ops: topic 7: cannot tell whether topic exists "
        "(telegram request failed: ReadTimeout)" in out
    )


@pytest.mark.parametrize(
    "control",
    [
        TopicProbe("present", "telegram error 400: Bad Request: chat not found"),
        TopicProbe("unknown", "telegram request failed: ConnectError"),
    ],
)
def test_doctor_control_probe_inconclusive_warns_once_and_skips_rooms(
    capsys: pytest.CaptureFixture[str], config_path: Path, control: TopicProbe
) -> None:
    tg = FakeTelegram(control_probe=control, existing_topics=set())
    code, out = doctor(capsys, config_path, telegram=tg)
    assert code == 0
    assert tg.probed == [(-100123, CONTROL_TOPIC_ID)]
    assert "WARN  channels.tg: topics: cannot check topics" in out
    assert "rooms.ops" not in out


def test_doctor_non_forum_chat_fails_and_skips_rooms(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(is_forum=False)
    code, out = doctor(capsys, config_path, telegram=tg)
    assert code == 1
    assert "FAIL  channels.tg: forum: chat does not have topics enabled" in out
    assert tg.probed == []


def test_doctor_get_chat_failure_fails_and_skips_rooms(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(fail="getChat")
    code, out = doctor(capsys, config_path, telegram=tg)
    assert code == 1
    assert "FAIL  channels.tg: getChat: telegram request failed: ConnectError" in out
    assert tg.probed == []


def test_doctor_skips_topic_checks_for_general_only_channel(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    config_path.write_text(
        f'env_file = "{config_path.parent / "env"}"\n'
        "[channels.tg]\n"
        'kind = "telegram"\n'
        'token_env = "TG_TOKEN"\n'
        "chat_id = -100123\n"
        "allowed_user_ids = [1]\n"
        "[rooms.general]\n"
        'channel = "tg"\n'
    )
    tg = FakeTelegram()
    code, out = doctor(capsys, config_path, telegram=tg)
    assert code == 0
    assert tg.get_chat_calls == []
    assert tg.probed == []
    assert "chat is a forum" not in out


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


def test_create_topic_for_configured_room_with_lost_topic(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    before = config_path.read_text()
    tg = FakeTelegram(existing_topics=set(), create_result={"message_thread_id": 55})
    code, out, err = run(
        capsys,
        ["create-topic", "ops", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert (code, err) == (0, "")
    assert tg.created == [(-100123, "ops")]
    assert out.splitlines() == [
        "created topic 55 for room ops on channel tg",
        "add to [rooms.ops]:",
        "topic_id = 55",
    ]
    assert config_path.read_text() == before


def test_create_topic_for_configured_general_room_skips_probe(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(create_result={"message_thread_id": 88})
    code, out, err = run(
        capsys,
        ["create-topic", "general", "--channel", "tg", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert (code, err) == (0, "")
    assert tg.probed == []
    assert tg.created == [(-100123, "general")]
    assert "topic_id = 88" in out


def test_create_topic_for_new_room_with_channel_title_and_json(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    before = config_path.read_text()
    tg = FakeTelegram(create_result={"message_thread_id": 91})
    code, out, err = run(
        capsys,
        [
            "create-topic",
            "alerts",
            "--channel",
            "tg",
            "--title",
            "Alerts",
            "--json",
            "--config",
            str(config_path),
        ],
        make_deps(FakeServe(), telegram=tg),
    )
    assert (code, err) == (0, "")
    assert tg.probed == []
    assert tg.created == [(-100123, "Alerts")]
    assert json.loads(out) == {
        "ok": True,
        "room": "alerts",
        "channel": "tg",
        "title": "Alerts",
        "topic_id": 91,
        "config_line": "topic_id = 91",
        "warnings": [],
    }
    assert config_path.read_text() == before


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        (
            ["create-topic", "", "--channel", "tg", "--title", "Alerts"],
            "room name must not be empty",
        ),
        (
            ["create-topic", "   ", "--channel", "tg", "--title", "Alerts"],
            "room name must not be empty",
        ),
        (["create-topic", "alerts"], "unknown room 'alerts'; pass --channel"),
        (["create-topic", "ops", "--channel", "other"], "uses channel 'tg', not 'other'"),
        (["create-topic", "alerts", "--channel", "other"], "unknown channel 'other'"),
        (["create-topic", "ops", "--title", "   "], "topic title must be 1 to 128 characters"),
        (["create-topic", "ops", "--title", "x" * 129], "topic title must be 1 to 128 characters"),
    ],
)
def test_create_topic_usage_errors(
    capsys: pytest.CaptureFixture[str], config_path: Path, argv: list[str], expected: str
) -> None:
    tg = FakeTelegram()
    code, out, err = run(
        capsys, [*argv, "--config", str(config_path)], make_deps(FakeServe(), telegram=tg)
    )
    assert (code, out) == (2, "")
    assert expected in err
    assert tg.created == []


def test_create_topic_refuses_when_existing_topic_still_exists(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(existing_topics={7})
    code, out, err = run(
        capsys,
        ["create-topic", "ops", "--json", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert code == 1
    assert tg.created == []
    assert "already has an existing topic (7)" in err
    payload = json.loads(out)
    assert payload["ok"] is False
    assert payload["error"]["uncertain"] is False
    assert "existing topic (7)" in payload["error"]["message"]


def test_create_topic_warns_and_proceeds_when_existing_topic_inconclusive(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(
        control_probe=TopicProbe("unknown", "telegram request failed: ConnectError"),
        create_result={"message_thread_id": 77},
    )
    code, out, err = run(
        capsys,
        ["create-topic", "ops", "--json", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert code == 0
    assert "warning: could not determine whether existing topic 7 still exists" in err
    assert tg.created == [(-100123, "ops")]
    data = json.loads(out)
    assert data["topic_id"] == 77
    assert len(data["warnings"]) == 1


def test_create_topic_missing_right_fails_cleanly(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(
        existing_topics=set(),
        create_error=TelegramError(
            "telegram error 400: Bad Request: not enough rights to manage topics",
            status=400,
            sent=False,
        ),
    )
    code, out, err = run(
        capsys,
        ["create-topic", "ops", "--json", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert code == 1
    assert len(tg.created) == 1
    assert "not enough rights to manage topics" in err
    assert json.loads(out)["error"]["uncertain"] is False


def test_create_topic_uncertain_failure_does_not_retry_and_warns_may_exist(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(
        existing_topics=set(),
        create_error=TelegramError("telegram request failed: ReadTimeout", sent=None),
    )
    code, out, err = run(
        capsys,
        ["create-topic", "ops", "--json", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert code == 1
    assert len(tg.created) == 1
    assert "topic may have been created" in err
    assert "check the chat before trying again" in err
    payload = json.loads(out)
    assert payload["ok"] is False
    assert payload["error"]["uncertain"] is True


def test_create_topic_missing_token_or_env_file_is_usage(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    config_path.parent.joinpath("env").write_text("")
    code, _, err = run(
        capsys,
        ["create-topic", "ops", "--config", str(config_path)],
        make_deps(FakeServe()),
    )
    assert code == 2
    assert "TG_TOKEN" in err

    config_path.parent.joinpath("env").unlink()
    code, _, err = run(
        capsys,
        ["create-topic", "ops", "--config", str(config_path)],
        make_deps(FakeServe()),
    )
    assert code == 2
    assert "cannot read env file" in err


def test_create_topic_and_doctor_never_leak_token_with_real_client(
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    config_path: Path,
) -> None:
    real_async_client = httpx.AsyncClient
    mode = {"value": "error"}

    def handler(request: httpx.Request) -> httpx.Response:
        if mode["value"] == "error":
            raise httpx.ConnectError(f"boom {request.url}")
        method = request.url.path.rsplit("/", 1)[-1]
        if method == "getMe":
            return httpx.Response(200, json={"ok": True, "result": {"id": 99, "username": "bot"}})
        if method == "getWebhookInfo":
            return httpx.Response(200, json={"ok": True, "result": {"url": ""}})
        if method == "getChatMember":
            return httpx.Response(
                200,
                json={"ok": True, "result": {"status": "administrator", "can_manage_topics": True}},
            )
        if method == "getChat":
            return httpx.Response(
                200, json={"ok": True, "result": {"id": -100123, "is_forum": True}}
            )
        if method == "copyMessages":
            body = json.loads(request.content)
            desc = (
                "Bad Request: chat not found"
                if body["message_thread_id"] == 7
                else "Bad Request: message thread not found"
            )
            return httpx.Response(400, json={"ok": False, "error_code": 400, "description": desc})
        return httpx.Response(
            200, json={"ok": True, "result": {"message_thread_id": 55, "name": "alerts"}}
        )

    monkeypatch.setattr(
        "stagedoor.cli.httpx.AsyncClient",
        lambda: real_async_client(transport=httpx.MockTransport(handler)),
    )
    deps = Deps(
        env={},
        clock=lambda: NOW,
        which=lambda name: f"/bin/{name}",
        make_client=TelegramClient,
        call=FakeServe({"status": STATUS}),
    )
    with caplog.at_level("DEBUG"):
        code_create_err = main(
            ["create-topic", "alerts", "--channel", "tg", "--config", str(config_path)], deps
        )
        out_create_err = capsys.readouterr()
        code_doctor_err = main(["doctor", "--config", str(config_path)], deps)
        out_doctor_err = capsys.readouterr()

        mode["value"] = "ok"
        code_create_ok = main(
            ["create-topic", "alerts", "--channel", "tg", "--config", str(config_path)], deps
        )
        out_create_ok = capsys.readouterr()
        code_doctor_ok = main(["doctor", "--config", str(config_path)], deps)
        out_doctor_ok = capsys.readouterr()

    assert (code_create_err, code_doctor_err, code_create_ok, code_doctor_ok) == (1, 1, 0, 0)
    combined = (
        out_create_err.out
        + out_create_err.err
        + out_doctor_err.out
        + out_doctor_err.err
        + out_create_ok.out
        + out_create_ok.err
        + out_doctor_ok.out
        + out_doctor_ok.err
        + caplog.text
    )
    assert NEEDLE not in combined


def test_create_topic_bad_config_and_probe_edge_cases(
    capsys: pytest.CaptureFixture[str], config_path: Path, tmp_path: Path
) -> None:
    code, _, err = run(
        capsys,
        ["create-topic", "ops", "--config", str(tmp_path / "missing.toml")],
        make_deps(FakeServe()),
    )
    assert code == 2
    assert err.startswith("stagedoor: cannot read config")

    for tg in (
        FakeTelegram(fail="getChat", create_result={"message_thread_id": 61}),
        FakeTelegram(is_forum=False, create_result={"message_thread_id": 62}),
        FakeTelegram(
            probe_overrides={7: TopicProbe("unknown", "telegram error 500: boom")},
            create_result={"message_thread_id": 63},
        ),
    ):
        code, out, err = run(
            capsys,
            ["create-topic", "ops", "--config", str(config_path)],
            make_deps(FakeServe(), telegram=tg),
        )
        assert code == 0
        assert "warning: could not determine whether existing topic 7 still exists" in err
        assert f"topic_id = {tg.create_result['message_thread_id']}" in out


def test_status_ids_against_old_serve_exits_1(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    old_serve = FakeServe(
        {"status": ProtocolError("bad_request", "unknown field include_ids", permanent=True)}
    )
    code, out, err = run(
        capsys, ["status", "--ids", "--config", str(config_path)], make_deps(old_serve)
    )
    assert (code, out) == (1, "")
    assert err == "stagedoor: bad_request: unknown field include_ids\n"


def test_rename_topic_help_exits_0(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["rename-topic", "--help"])
    assert raised.value.code == 0
    assert "usage: stagedoor rename-topic" in capsys.readouterr().out


def test_rename_topic_success_plain_and_json(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    before = config_path.read_text()
    tg = FakeTelegram()
    code, out, err = run(
        capsys,
        ["rename-topic", "ops", "--title", "Operations", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert (code, err) == (0, "")
    assert tg.edited == [(-100123, 7, "Operations")]
    assert tg.created == []
    assert out == "renamed topic 7 for room ops on channel tg to 'Operations'\n"
    assert config_path.read_text() == before

    code, out, err = run(
        capsys,
        ["rename-topic", "ops", "--title", "x" * 128, "--json", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert (code, err) == (0, "")
    assert tg.edited == [(-100123, 7, "Operations"), (-100123, 7, "x" * 128)]
    assert json.loads(out) == {
        "ok": True,
        "room": "ops",
        "channel": "tg",
        "topic_id": 7,
        "title": "x" * 128,
    }
    assert config_path.read_text() == before


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        (["rename-topic", "", "--title", "Operations"], "room name must not be empty"),
        (["rename-topic", "   ", "--title", "Operations"], "room name must not be empty"),
        (["rename-topic", "alerts", "--title", "Operations"], "unknown room 'alerts'"),
        (
            ["rename-topic", "general", "--title", "Operations"],
            "room 'general' uses the General topic and cannot be renamed",
        ),
        (["rename-topic", "ops", "--title", ""], "topic title must be 1 to 128 characters"),
        (["rename-topic", "ops", "--title", "   "], "topic title must be 1 to 128 characters"),
        (["rename-topic", "ops", "--title", "x" * 129], "topic title must be 1 to 128 characters"),
    ],
)
def test_rename_topic_usage_errors(
    capsys: pytest.CaptureFixture[str], config_path: Path, argv: list[str], expected: str
) -> None:
    tg = FakeTelegram()
    code, out, err = run(
        capsys, [*argv, "--config", str(config_path)], make_deps(FakeServe(), telegram=tg)
    )
    assert (code, out) == (2, "")
    assert expected in err
    assert tg.edited == []
    assert tg.created == []


def test_rename_topic_refusal_fails_cleanly(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(
        edit_error=TelegramError(
            "telegram error 400: Bad Request: not enough rights to manage topics",
            status=400,
            sent=False,
        )
    )
    code, out, err = run(
        capsys,
        ["rename-topic", "ops", "--title", "Operations", "--json", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert code == 1
    assert tg.edited == [(-100123, 7, "Operations")]
    assert tg.created == []
    assert "not enough rights to manage topics" in err
    payload = json.loads(out)
    assert payload["ok"] is False
    assert payload["error"]["uncertain"] is False
    assert "not enough rights to manage topics" in payload["error"]["message"]


def test_rename_topic_uncertain_failure_does_not_retry_and_warns_may_have_renamed(
    capsys: pytest.CaptureFixture[str], config_path: Path
) -> None:
    tg = FakeTelegram(edit_error=TelegramError("telegram request failed: ReadTimeout", sent=None))
    code, out, err = run(
        capsys,
        ["rename-topic", "ops", "--title", "Operations", "--json", "--config", str(config_path)],
        make_deps(FakeServe(), telegram=tg),
    )
    assert code == 1
    assert tg.edited == [(-100123, 7, "Operations")]
    assert "topic may have been renamed" in err
    assert "check the chat before trying again" in err
    payload = json.loads(out)
    assert payload["ok"] is False
    assert payload["error"]["uncertain"] is True


def test_rename_topic_missing_config_token_or_env_file_is_usage(
    capsys: pytest.CaptureFixture[str], config_path: Path, tmp_path: Path
) -> None:
    code, _, err = run(
        capsys,
        [
            "rename-topic",
            "ops",
            "--title",
            "Operations",
            "--config",
            str(tmp_path / "missing.toml"),
        ],
        make_deps(FakeServe()),
    )
    assert code == 2
    assert err.startswith("stagedoor: cannot read config")

    config_path.parent.joinpath("env").write_text("")
    code, _, err = run(
        capsys,
        ["rename-topic", "ops", "--title", "Operations", "--config", str(config_path)],
        make_deps(FakeServe()),
    )
    assert code == 2
    assert "TG_TOKEN" in err

    config_path.parent.joinpath("env").unlink()
    code, _, err = run(
        capsys,
        ["rename-topic", "ops", "--title", "Operations", "--config", str(config_path)],
        make_deps(FakeServe()),
    )
    assert code == 2
    assert "cannot read env file" in err


def test_rename_topic_never_leaks_token_with_real_client(
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    config_path: Path,
) -> None:
    real_async_client = httpx.AsyncClient
    mode = {"value": "error"}

    def handler(request: httpx.Request) -> httpx.Response:
        if mode["value"] == "error":
            raise httpx.ConnectError(f"boom {request.url}")
        return httpx.Response(200, json={"ok": True, "result": True})

    monkeypatch.setattr(
        "stagedoor.cli.httpx.AsyncClient",
        lambda: real_async_client(transport=httpx.MockTransport(handler)),
    )
    deps = Deps(
        env={},
        clock=lambda: NOW,
        which=lambda name: f"/bin/{name}",
        make_client=TelegramClient,
        call=FakeServe({"status": STATUS}),
    )
    with caplog.at_level("DEBUG"):
        code_err = main(
            ["rename-topic", "ops", "--title", "Operations", "--config", str(config_path)], deps
        )
        out_err = capsys.readouterr()

        mode["value"] = "ok"
        code_ok = main(
            ["rename-topic", "ops", "--title", "Operations", "--config", str(config_path)], deps
        )
        out_ok = capsys.readouterr()

    assert (code_err, code_ok) == (1, 0)
    combined = out_err.out + out_err.err + out_ok.out + out_ok.err + caplog.text
    assert NEEDLE not in combined
