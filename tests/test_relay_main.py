import fcntl
import json
import os
import select
import signal
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from conftest import inbound, toml_text
from relay_fakes import FakeCallboard, FakeServe, config_data
from stagedoor import cli, relay
from stagedoor.relay import RelayRuntime


def write_config(root: Path) -> Path:
    path = root / "config.toml"
    ops = {"channel": "home", "topic_id": 3, "bridge": "callboard", "members": ["builder-1"]}
    path.write_text(toml_text({**config_data(root), "rooms": {"ops": ops}}))
    return path


class StoppingServe(FakeServe):
    def call(self, op: str, **fields: Any) -> dict[str, Any]:
        result = super().call(op, **fields)
        if op == "inbound.ack":
            os.kill(os.getpid(), signal.SIGTERM)
        return result


def test_relay_runs_until_sigterm_and_restores_handlers(tmp_path: Path) -> None:
    board = FakeCallboard(participants={"builder-1": "agent"})
    serve = StoppingServe(pending=[inbound(7)])
    sockets: list[Path] = []

    def make_serve(path: Path) -> FakeServe:
        sockets.append(path)
        return serve

    before = signal.getsignal(signal.SIGTERM)
    runtime = RelayRuntime(runner=board, make_serve=make_serve)
    assert relay.main(write_config(tmp_path), {"HOME": str(tmp_path)}, runtime) == 0
    assert signal.getsignal(signal.SIGTERM) is before
    assert sockets == [Path("/nonexistent/stagedoor.sock")]
    assert serve.acked == [7]
    assert board.group_messages("tg-ops")[0]["sender"] == "telegram"
    assert (tmp_path / "state" / "relay" / "relay.sqlite").exists()


def isolated_env(root: Path) -> dict[str, str]:
    return {
        **os.environ,
        "HOME": str(root),
        "XDG_DATA_HOME": str(root / "xdg-data"),
        "XDG_CONFIG_HOME": str(root / "xdg-config"),
        "XDG_STATE_HOME": str(root / "xdg-state"),
        "XDG_CACHE_HOME": str(root / "xdg-cache"),
    }


def test_relay_exits_cleanly_on_a_burst_of_signals(tmp_path: Path, short_dir: Path) -> None:
    socket_path = short_dir / "serve.sock"
    path = tmp_path / "config.toml"
    hooks = {"channel": "home", "topic_id": 3, "bridge": "command", "command": ["true"]}
    config = {**config_data(tmp_path), "socket": str(socket_path), "rooms": {"hooks": hooks}}
    path.write_text(toml_text(config))
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        server.bind(str(socket_path))
        server.listen(1)
        server.settimeout(10)
        with subprocess.Popen(
            [sys.executable, "-m", "stagedoor", "relay", "--config", str(path)],
            stdin=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            env=isolated_env(tmp_path),
        ) as proc:
            stderr: str | None = None
            try:
                conn, _ = server.accept()
                conn.settimeout(10)
                with conn:
                    with conn.makefile("rb") as stream:
                        request = stream.readline()
                    assert request, "serve connection closed before inbound.pending"
                    assert json.loads(request)["op"] == "inbound.pending"
                    for _ in range(50):
                        proc.send_signal(signal.SIGTERM)
                    conn.sendall(b'{"ok":true,"messages":[]}\n')
                _, stderr = proc.communicate(timeout=10)
                assert proc.returncode == 0
                assert "relay stopped" in stderr
            except BaseException as exc:
                if proc.poll() is None:
                    proc.kill()
                if stderr is None:
                    _, stderr = proc.communicate(timeout=5)
                exc.add_note(f"relay returncode: {proc.returncode}")
                if stderr:
                    exc.add_note(f"relay stderr:\n{stderr.strip()}")
                raise


def test_shutdown_sleep_returns_on_wakeup_and_drains_pipe() -> None:
    shutdown = relay.Shutdown()
    try:
        os.write(shutdown.wakeup_fd, b"x" * 600)
        shutdown.sleep(60.0)
        assert select.select([shutdown._read], [], [], 0)[0] == []
        assert not shutdown.requested()
    finally:
        shutdown.close()


def test_relay_refuses_a_second_instance(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config = write_config(tmp_path)
    lock_dir = tmp_path / "state" / "relay"
    lock_dir.mkdir(parents=True)
    fd = os.open(lock_dir / "relay.lock", os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)
    try:
        assert relay.main(config, {"HOME": str(tmp_path)}) == 1
    finally:
        os.close(fd)
    assert "stagedoor: another relay is running" in capsys.readouterr().err


def test_relay_config_error_exits_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code = cli.main(["relay", "--config", str(tmp_path / "missing.toml")])
    assert code == 2
    assert "stagedoor: cannot read config" in capsys.readouterr().err
