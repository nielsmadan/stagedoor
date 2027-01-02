import json
import logging
import os
import shutil
import sys
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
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
from stagedoor.timing import iso, utc_now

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
    created = run(*create, "--description", "d").data
    assert (created["members"], created.get("open", False)) == (["alice", "telegram"], False)
    assert {p["away"] for p in run("who", "--as", "telegram").items("participants")} == {None}
    assert run(*create).code == "group_exists"
    assert run("group", "add", "tg-x", "builder-1", "--as", "telegram").ok
    assert run("group", "add", "tg-x", "zed", "--as", "telegram").code == "unknown_handle"
    info = run("group", "info", "tg-x", "--as", "telegram").data["group"]
    assert info["members"] == ["alice", "builder-1", "telegram"]
    assert (info["created_by"], info["description"]) == ("telegram", "d")
    assert run("group", "info", "tg-x", "--as", "outsider").code == "conversation_not_found"
    assert run("group", "send", "tg-x", "--as", "outsider", stdin="x").code == "not_a_member"
    remove = ["group", "remove", "tg-x", "--as"]
    assert run("group", "add", "tg-x", "outsider", "--as", "telegram").ok
    assert run(*remove, "telegram", "outsider").data["group_deleted"] is False
    assert run(*remove, "telegram", "outsider").code == "not_a_member"
    assert run(*remove, "outsider", "alice").code == "not_a_member"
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


FAKE_BELLHOP = """#!{python}
import json, os, sys

args = sys.argv[1:]
text = sys.stdin.read() if args[0] == "send" else ""
with open(os.environ["FAKE_BELLHOP_LOG"], "a") as log:
    log.write(json.dumps({{"args": args, "text": text}}) + "\\n")
running, stopped = "ann", "bob"
session = {{"session_id": "s-ann", "harness": "claude", "title": running, "agent": running}}
agent = os.environ.get("FAKE_BELLHOP_AGENT")
bound = {{"state": "live", "session_id": "s-ann", "cause": "bind", "detail": None}}
message = {{"id": "bh_000000000001", "key": None, "state": "pending", "urgency": "idle",
           "degraded_from": None, "route": "launch", "detail": None, "sent_at": None,
           "confirmed_at": None, "created_at": "2026-12-10T14:02:00Z"}}
answers = {{
    "whoami": {{"session": {{**session, "session_id": f"s-{{agent}}", "title": agent, "agent": agent}}}},
    "sessions": {{"sessions": [{{**session, "cwd": "/", "phase": "idle", "reachable": True,
                               "observed_at": "2026-12-10T14:02:00Z", "route": "fake",
                               "reachability_checked": True, "reason": None, "pending": 0}}]}},
    "agents": {{"agents": [
        {{"agent": name, "harness": "claude", "configured": True, "waiting": 0,
          "binding": bound if name == running else None}} for name in (running, stopped, "cy")]}},
    "send": {{"message": message}},
    "status": {{"messages": [message]}},
    "settle": {{"messages": []}},
}}
print(json.dumps({{"schema_version": 1, "status": "ok", "warnings": [], **answers[args[0]]}}))
"""

DESK = {
    "channel": "home",
    "topic_id": 5,
    "bridge": "callboard",
    "group": "desk",
    "members": ["ann", "bob", "cy"],
    "discussion_idle_seconds": 7200,
}


@dataclass
class LiveDesk:
    relay: Relay
    serve: FakeServe
    clock: Clock
    rings: Path

    def ask(self, op: str, **fields: Any) -> dict[str, Any]:
        return self.relay.discussions.handle(f"discussion.{op}", {"room": "desk", **fields})

    def write(self, id: int, text: str) -> None:
        at = iso(self.clock())
        self.serve.pending.append(replace(inbound(id, "desk", text), sent_at=at, received_at=at))

    def rung(self) -> list[list[str]]:
        calls = [json.loads(line)["args"] for line in self.rings.read_text().splitlines()]
        return [a for a in calls if a[0] == "send" and a[a.index("--from") + 1] == "telegram"]


@pytest.fixture
def desk(isolated: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[LiveDesk]:
    assert CALLBOARD is not None
    fake = isolated / "bin" / "bellhop"
    fake.parent.mkdir()
    fake.write_text(FAKE_BELLHOP.format(python=sys.executable))
    fake.chmod(0o755)
    rings = isolated / "rings.jsonl"
    monkeypatch.setenv("PATH", f"{fake.parent}:{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_BELLHOP_LOG", str(rings))
    for handle in ("ann", "bob", "cy"):
        monkeypatch.setenv("FAKE_BELLHOP_AGENT", handle)
        assert cb("join", handle)["participant"]["route"] == handle
    config = make_config(
        isolated,
        rooms={"desk": DESK},
        relay={"callboard_bin": CALLBOARD, "socket": "/nonexistent/relay.sock"},
    )
    clock = Clock(utc_now())
    serve = FakeServe()
    state = RelayState(isolated / "relay" / "relay.sqlite")
    deps = RelayDeps(run_process, serve, clock, lambda _: None, dict(os.environ))
    made = LiveDesk(Relay(config, state, deps, lambda: False), serve, clock, rings)
    made.relay.round()
    yield made
    state.close()


@live_only
def test_discussions_against_real_callboard(desk: LiveDesk) -> None:
    first = desk.ask("open", members=["ann", "bob"])["discussion"]
    desk.clock.advance(2)
    desk.write(7, "the first matter")
    desk.relay.round()
    rung = desk.rung()
    assert sorted(args[1] for args in rung) == ["ann", "bob"]
    assert all("--wake" in args and "--or-hold" in args for args in rung)
    group = f"group:{first['group']}"
    [post] = cb("history", group, "--as", "bob")["messages"]
    cb("group", "send", first["group"], "on it", "--reply-to", post["id"], "--as", "bob")
    desk.relay.round()
    assert [(s["text"], s["sender"], s["reply_to"]) for s in desk.serve.sends] == [
        ("on it", "bob", 7)
    ]
    assert cb("history", group, "--as", "cy")["error"]["code"] == "not_a_member"

    assert desk.ask("close", id=first["id"])["discussion"]["state"] == "closed"
    late = cb("group", "send", first["group"], "too late", "--as", "bob")
    assert late["error"]["code"] == "not_a_member"
    assert post["id"] in [m["id"] for m in cb("history", group, "--as", "telegram")["messages"]]

    second = desk.ask("open", members=["cy"])["discussion"]
    desk.clock.advance(2)
    desk.write(8, "the second matter")
    desk.relay.round()
    assert [args[1] for args in desk.rung()[2:]] == ["cy"]
    [only] = cb("history", f"group:{second['group']}", "--as", "cy")["messages"]
    assert "the second matter" in only["body"]
    assert cb("history", group, "--as", "cy")["error"]["code"] == "not_a_member"
    assert cb("group", "info", second["group"], "--as", "cy")["group"]["members"] == [
        "cy",
        "telegram",
    ]


@live_only
def test_an_away_member_is_held_by_real_callboard_and_named(desk: LiveDesk) -> None:
    cb("away", "--for", "2h", "--as", "bob")
    result = desk.ask("open", members=["ann", "bob"])
    assert [(m["handle"], m["reason"]) for m in result["unavailable"]] == [("bob", "away")]
    desk.clock.advance(2)
    desk.write(7, "anyone?")
    desk.relay.round()
    levels = {args[1]: args[args.index("--urgency") + 1] for args in desk.rung()}
    assert levels == {"ann": "idle", "bob": "hold"}
    [notice] = desk.serve.sends
    assert notice["text"].startswith("bob is away until ")
