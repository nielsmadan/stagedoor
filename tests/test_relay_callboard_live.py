import json
import logging
import os
import shutil
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from conftest import inbound
from relay_fakes import Clock, FakeCallboard, FakeServe, make_config
from stagedoor.relay.bridges import Envelope, parse_envelope
from stagedoor.relay.context import RelayDeps
from stagedoor.relay.loop import Relay
from stagedoor.relay.runner import Runner, run_process
from stagedoor.relay.state import RelayState

CALLBOARD = shutil.which("callboard")

live_only = pytest.mark.skipif(CALLBOARD is None, reason="callboard is not on PATH")


@pytest.fixture
def isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for name in ("XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CONFIG_HOME"):
        monkeypatch.setenv(name, str(tmp_path / name.lower()))
    monkeypatch.delenv("CALLBOARD_AS", raising=False)
    return tmp_path


def cb(*args: str, stdin: str | None = None) -> dict[str, Any]:
    assert CALLBOARD is not None
    assert os.environ["XDG_DATA_HOME"].endswith("xdg_data_home")
    result = run_process([CALLBOARD, *args, "--json"], stdin=stdin, env=None, timeout=60)
    data: dict[str, Any] = json.loads(result.stdout)
    return data


@dataclass
class Live:
    relay: Relay
    serve: FakeServe
    state: RelayState


@pytest.fixture
def live(isolated: Path) -> Iterator[Live]:
    assert CALLBOARD is not None
    for handle in ("builder-1", "reviewer-1", "alice"):
        assert cb("join", handle, "--human")["status"] == "ok"
    assert (isolated / "xdg_data_home" / "callboard" / "callboard.sqlite").exists()
    config = make_config(
        isolated, relay={"callboard_handle": "telegram", "callboard_bin": CALLBOARD}
    )
    serve = FakeServe(pending=[inbound(7)])
    state = RelayState(isolated / "relay" / "relay.sqlite")
    deps = RelayDeps(
        runner=run_process, serve=serve, clock=Clock(), sleep=lambda _: None, env=dict(os.environ)
    )
    relay = Relay(config, state, deps, lambda: False)
    relay.setup.run()
    try:
        yield Live(relay, serve, state)
    finally:
        state.close()


def own_posts() -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = cb(
        "history", "group:tg-ops", "--from", "telegram", "--as", "telegram"
    )["messages"]
    return messages


@live_only
def test_setup_delivery_reply_crash_and_dms_against_real_callboard(
    live: Live, caplog: pytest.LogCaptureFixture
) -> None:
    info = cb("group", "info", "tg-ops", "--as", "telegram")
    assert info["group"]["members"] == ["builder-1", "reviewer-1", "telegram"]
    kinds = {p["handle"]: p["kind"] for p in cb("who", "--as", "telegram")["participants"]}
    assert kinds["telegram"] == "human"
    assert "left out: ghost" in "\n".join(r.getMessage() for r in caplog.get_records("setup"))

    live.relay.inbound.run()
    [post] = cb("history", "group:tg-ops", "--as", "telegram")["messages"]
    assert post["sender"] == "telegram"
    assert post["body"] == (
        "@builder-1 @reviewer-1\n"
        "Telegram · ops · Alice · 14:02 UTC (#7):\n"
        "hello\n"
        "— reply in this group to answer on Telegram"
    )
    assert live.serve.acked == [7]

    reply = cb("group", "send", "tg-ops", "on it", "--reply-to", post["id"], "--as", "builder-1")
    live.relay.replies.run()
    assert live.serve.sends == [
        {
            "room": "ops",
            "text": "on it",
            "sender": "builder-1",
            "client_key": f"cb:{reply['message']['id']}",
            "reply_to": 7,
        }
    ]
    assert live.state.thread_cursor("tg-ops").last_message_id == reply["message"]["id"]

    live.state.mark_sending(inbound(8), reply["message"]["id"], "2026-12-10T14:05:00Z")
    cb(
        "group",
        "send",
        "tg-ops",
        "--as",
        "telegram",
        stdin="Telegram · ops · Bob · 14:05 UTC (#8):",
    )
    live.serve.pending.append(inbound(8))
    live.relay.inbound.run()
    assert len(own_posts()) == 2
    assert live.serve.acked == [7, 8]

    cb("dm", "telegram", "psst", "--as", "alice")
    with caplog.at_level(logging.WARNING):
        live.relay.dms.run()
        live.relay.dms.run()
    assert caplog.text.count("ignored a direct message") == 1


Run = Callable[..., Envelope]


def runner_for(binary: str, runner: Runner) -> Run:
    def run(*args: str, stdin: str | None = None) -> Envelope:
        return parse_envelope(runner([binary, *args, "--json"], stdin=stdin, env=None, timeout=60))

    return run


def fake_backend() -> Run:
    return runner_for("cb", FakeCallboard())


def real_backend() -> Run:
    if CALLBOARD is None:
        pytest.skip("callboard is not on PATH")
    assert os.environ["XDG_DATA_HOME"].endswith("xdg_data_home")
    return runner_for(CALLBOARD, run_process)


def page(envelope: Envelope) -> tuple[list[str], bool]:
    assert envelope.ok, envelope.describe()
    return [m["body"] for m in envelope.items("messages")], envelope.data["more"]


@pytest.mark.parametrize("backend", [fake_backend, real_backend], ids=["fake", "callboard"])
def test_the_fake_callboard_answers_like_the_real_one(
    isolated: Path, backend: Callable[[], Run]
) -> None:
    run = backend()
    for handle in ("telegram", "alice", "builder-1", "outsider"):
        assert run("join", handle, "--human").ok
    if backend is real_backend:
        assert (isolated / "xdg_data_home" / "callboard" / "callboard.sqlite").exists()
    assert run("who", "--as", "nobody").code == "unknown_handle"
    assert run("group", "info", "tg-x", "--as", "telegram").code == "conversation_not_found"
    create = ["group", "create", "tg-x", "--members", "alice", "--as", "telegram"]
    assert run(*create, "--description", "d").data["members"] == ["alice", "telegram"]
    assert run(*create).code == "group_exists"
    assert run("group", "add", "tg-x", "builder-1", "--as", "telegram").ok
    assert run("group", "add", "tg-x", "zed", "--as", "telegram").code == "unknown_handle"
    info = run("group", "info", "tg-x", "--as", "telegram").data["group"]
    assert info["members"] == ["alice", "builder-1", "telegram"]
    assert run("group", "info", "tg-x", "--as", "outsider").code == "conversation_not_found"
    assert run("group", "send", "tg-x", "--as", "outsider", stdin="x").code == "not_a_member"
    missing = run("group", "send", "tg-y", "--as", "telegram", stdin="x")
    assert missing.code == "conversation_not_found"
    sent = [run("group", "send", "tg-x", "--as", "telegram", stdin=b) for b in ("1", "2", "3")]
    assert all(s.message_id is not None for s in sent)
    assert run("group", "send", "tg-x", "--as", "alice", stdin="4").ok
    ids = [s.message_id or "" for s in sent]
    history = ["history", "group:tg-x", "--as", "telegram", "--limit"]
    assert page(run(*history, "2")) == (["3", "4"], True)
    assert page(run(*history, "9")) == (["1", "2", "3", "4"], False)
    assert page(run(*history, "2", "--from", "telegram")) == (["2", "3"], True)
    assert page(run(*history, "1", "--after", ids[0])) == (["2"], True)
    assert page(run(*history, "2", "--after", ids[1])) == (["3", "4"], False)
    assert page(run(*history, "1", "--after", ids[0], "--from", "alice")) == (["4"], False)
    assert page(run(*history, "1", "--before", ids[2])) == (["2"], True)
    assert run(*history, "1", "--after", "cb_00000000dead").code == "message_not_found"
    assert run("history", "group:tg-x", "--as", "outsider").code == "not_a_member"
    reply = run("group", "send", "tg-x", "--reply-to", ids[0], "--as", "alice", stdin="thread")
    assert reply.ok
    assert page(run(*history, "1", "--after", ids[1], "--replies-to", "telegram")) == (
        ["thread"],
        False,
    )
