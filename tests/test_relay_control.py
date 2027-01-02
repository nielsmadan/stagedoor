import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest

from conftest import home_channel, toml_text
from relay_fakes import FakeCallboard, FakeServe
from stagedoor import cli, relay
from stagedoor.protocol import bad_request
from stagedoor.relay import RelayRuntime, control
from stagedoor.relay.control import Control
from stagedoor.relay.state import NewDiscussion, RelayState


@pytest.fixture
def path(short_dir: Path) -> Path:
    return short_dir / "relay.sock"


@pytest.fixture
def listening(path: Path) -> Iterator[Control]:
    made = Control(path)
    yield made
    made.close()


def echo(op: str, fields: Mapping[str, Any]) -> dict[str, Any]:
    if op == "refuse":
        raise bad_request("no")
    if op == "crash":
        raise RuntimeError("boom")
    return {"said": fields["text"]}


def connect(path: Path, data: bytes) -> socket.socket:
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(5)
    client.connect(str(path))
    client.sendall(data)
    return client


def test_the_socket_is_private_and_removed_on_close(path: Path) -> None:
    made = Control(path)
    assert path.stat().st_mode & 0o777 == 0o600
    made.close()
    assert not path.exists()


def test_a_socket_left_by_a_crash_is_replaced(path: Path) -> None:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stale:
        stale.bind(str(path))
    Control(path).close()


def test_a_regular_file_in_its_place_is_kept(path: Path) -> None:
    path.write_text("mine")
    with pytest.raises(OSError, match="in use"):
        Control(path)
    assert path.read_text() == "mine"


@pytest.mark.parametrize(
    ("request_line", "expected"),
    [
        (b'{"op":"echo","text":"hi"}\n', {"ok": True, "said": "hi"}),
        (b'{"op":"refuse"}\n', "bad_request"),
        (b'{"op":"crash"}\n', "internal"),
        (b'{"op":5}\n', "bad_request"),
        (b"nonsense\n", "bad_request"),
    ],
    ids=["ok", "refused", "crash", "op-type", "no-json"],
)
def test_it_answers_a_request(
    listening: Control, path: Path, request_line: bytes, expected: object
) -> None:
    with connect(path, request_line) as client:
        listening.answer(echo)
        answer = json.loads(client.makefile("rb").readline())
    assert (answer if answer["ok"] else answer["error"]["code"]) == expected


def test_a_request_whose_client_left_is_not_carried_out(listening: Control, path: Path) -> None:
    done: list[str] = []

    def record(op: str, fields: Mapping[str, Any]) -> dict[str, Any]:
        done.append(op)
        return {}

    connect(path, b'{"op":"open"}\n').close()
    with connect(path, b'{"op":"status"}\n'):
        listening.answer(record)
    assert done == ["status"]


def test_a_silent_client_holds_the_relay_only_briefly(
    path: Path,
) -> None:
    listening = Control(path, deadline=0.05)
    with (
        connect(path, b'{"op":') as first,
        connect(path, b'{"op":"echo","text":"hi"}\n') as second,
    ):
        listening.answer(echo)
        assert "within 0.05 s" in json.loads(first.makefile("rb").readline())["error"]["message"]
        assert json.loads(second.makefile("rb").readline())["said"] == "hi"
    listening.close()


def test_an_overlong_request_is_refused(
    listening: Control, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(control, "MAX_LINE", 100)
    with connect(path, b"x" * 200) as client:
        listening.answer(echo)
        assert "longer than" in json.loads(client.makefile("rb").readline())["error"]["message"]


def test_invalid_unicode_is_refused_and_does_not_stop_the_relay(
    listening: Control, path: Path
) -> None:
    with connect(path, b'{"op":"echo","text":"\\ud800"}\n') as client:
        listening.answer(echo)
        answer = json.loads(client.makefile("rb").readline())
    assert answer["error"]["code"] == "bad_request"


def test_a_client_that_leaves_during_its_request_does_not_stop_the_relay(
    listening: Control, path: Path
) -> None:
    client = connect(path, b'{"op":"open"}\n')

    def leave(op: str, fields: Mapping[str, Any]) -> dict[str, Any]:
        client.close()
        return {"text": "x" * 1_000_000}

    listening.answer(leave)
    with connect(path, b'{"op":"echo","text":"hi"}\n') as second:
        listening.answer(echo)
        assert json.loads(second.makefile("rb").readline())["said"] == "hi"


def test_requests_wait_for_the_next_start_once_the_relay_stops(
    listening: Control, path: Path
) -> None:
    done: list[str] = []

    def record(op: str, fields: Mapping[str, Any]) -> dict[str, Any]:
        done.append(op)
        return {}

    with connect(path, b'{"op":"one"}\n'), connect(path, b'{"op":"two"}\n'):
        listening.answer(record, lambda: bool(done))
    assert done == ["one"]


def test_a_waiting_client_ends_the_sleep(listening: Control, path: Path) -> None:
    shutdown = relay.Shutdown()
    shutdown.watch(listening.fileno())
    try:
        with connect(path, b"{}\n"):
            started = time.monotonic()
            shutdown.sleep(5.0)
            assert time.monotonic() - started < 4
    finally:
        shutdown.close()


def write_config(root: Path, sockets: Path) -> Path:
    path = root / "config.toml"
    desk = {
        "channel": "home",
        "topic_id": 5,
        "bridge": "callboard",
        "group": "desk",
        "members": ["ann", "bob"],
        "discussion_idle_seconds": 7200,
    }
    data = {
        "state_dir": str(root / "state"),
        "socket": str(sockets / "serve.sock"),
        "channels": {"home": home_channel()},
        "rooms": {"desk": desk},
        "relay": {
            "callboard_bin": "cb",
            "socket": str(sockets / "relay.sock"),
            "poll_seconds": 0.05,
        },
    }
    path.write_text(toml_text(data))
    return path


class ScriptedServe(FakeServe):
    script: Callable[[], None]

    def call(self, op: str, **fields: Any) -> dict[str, Any]:
        if op == "inbound.pending" and not self.pending_calls:
            threading.Thread(target=self.script, daemon=True).start()
        return super().call(op, **fields)


def test_the_command_controls_a_running_relay(tmp_path: Path, short_dir: Path) -> None:
    config = write_config(tmp_path, short_dir)
    board = FakeCallboard(participants={"ann": "agent", "bob": "agent"})
    serve = ScriptedServe()
    codes: list[int] = []

    def script() -> None:
        try:
            common = ["--config", str(config), "--json"]
            codes.append(cli.main(["discussion", "open", "desk", "--members", "ann", *common]))
            [group] = [name for name in board.groups if name.startswith("desk-")]
            id = group.removeprefix("desk-")
            codes.append(cli.main(["discussion", "status", "desk", *common]))
            codes.append(cli.main(["discussion", "close", "desk", "--id", id, *common]))
        finally:
            os.kill(os.getpid(), signal.SIGTERM)

    serve.script = script
    runtime = RelayRuntime(runner=board, make_serve=lambda _: serve)
    assert relay.main(config, {"HOME": str(tmp_path)}, runtime) == 0
    assert codes == [0, 0, 0]
    assert [m for name, m in board.groups.items() if name.startswith("desk-")] == [["telegram"]]
    assert not (short_dir / "relay.sock").exists()


def test_the_relay_does_not_start_without_its_socket(
    tmp_path: Path, short_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config = write_config(tmp_path, short_dir)
    (short_dir / "relay.sock").write_text("mine")
    assert relay.main(config, {"HOME": str(tmp_path)}) == 1
    assert "stagedoor: cannot listen on" in capsys.readouterr().err


@pytest.mark.parametrize("blocked", [False, True], ids=["free", "blocked"])
def test_a_leftover_discussion_is_reachable_without_any_discussion_room(
    tmp_path: Path, short_dir: Path, blocked: bool
) -> None:
    config = write_config(tmp_path, short_dir)
    config.write_text(config.read_text().replace("discussion_idle_seconds = 7200\n", ""))
    state = RelayState(tmp_path / "state" / "relay" / "relay.sqlite")
    left = NewDiscussion("0000000a", "desk", "desk-0000000a", ("ann",), 7200, -100123, 5)
    state.reserve_discussion(left, "2026-12-10T14:02:00Z")
    state.close()
    listened: list[bool] = []
    if blocked:
        (short_dir / "relay.sock").write_text("mine")

    def script() -> None:
        listened.append((short_dir / "relay.sock").is_socket())
        os.kill(os.getpid(), signal.SIGTERM)

    serve = ScriptedServe()
    serve.script = script
    runtime = RelayRuntime(
        runner=FakeCallboard(participants={"ann": "agent"}), make_serve=lambda _: serve
    )
    assert relay.main(config, {"HOME": str(tmp_path)}, runtime) == 0
    assert listened == [not blocked]


@pytest.mark.parametrize(
    ("name", "alias"),
    [
        ("relay.sock", None),
        ("relay.sock", "link/relay.sock"),
        ("relay.sock", "relay/Relay.sock"),
        ("r\u00e9lay.sock", "relay/re\u0301lay.sock"),
    ],
    ids=["default", "symlink", "case", "accent"],
)
def test_the_relay_leaves_the_socket_of_serve_alone(
    tmp_path: Path, short_dir: Path, name: str, alias: str | None
) -> None:
    relay_dir = short_dir / "relay"
    relay_dir.mkdir()
    settings: dict[str, Any] = {"state_dir": str(relay_dir), "callboard_bin": "cb"}
    (short_dir / "link").symlink_to(relay_dir)
    if alias:
        settings["socket"] = str(short_dir / alias)
    config = tmp_path / "config.toml"
    config.write_text(
        toml_text(
            {
                "socket": str(relay_dir / name),
                "channels": {"home": home_channel()},
                "relay": settings,
            }
        )
    )
    state = RelayState(relay_dir / "relay.sqlite")
    left = NewDiscussion("0000000a", "desk", "desk-0000000a", ("ann",), 7200, -100123, 5)
    state.reserve_discussion(left, "2026-12-10T14:02:00Z")
    state.close()
    serve = ScriptedServe()
    serve.script = lambda: os.kill(os.getpid(), signal.SIGTERM)
    runtime = RelayRuntime(
        runner=FakeCallboard(participants={"ann": "agent"}), make_serve=lambda _: serve
    )
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(relay_dir / name))
        listener.listen()
        assert relay.main(config, {"HOME": str(tmp_path)}, runtime) == 0
        connect(relay_dir / name, b"").close()
    state = RelayState(relay_dir / "relay.sqlite")
    assert state.unfinished_discussions() == []
    state.close()


def test_serve_never_loads_the_relay() -> None:
    code = (
        "import sys, stagedoor.serve;"
        "sys.exit(any(name.startswith('stagedoor.relay') for name in sys.modules))"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0
