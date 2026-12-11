import fcntl
import os
import signal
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


def test_relay_exits_cleanly_on_a_burst_of_signals(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    hooks = {"channel": "home", "topic_id": 3, "bridge": "command", "command": ["true"]}
    path.write_text(toml_text({**config_data(tmp_path), "rooms": {"hooks": hooks}}))
    with subprocess.Popen(
        [sys.executable, "-m", "stagedoor", "relay", "--config", str(path)],
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, "HOME": str(tmp_path)},
    ) as proc:
        try:
            assert proc.stderr is not None
            while "relay running" not in proc.stderr.readline():
                pass
            for _ in range(50):
                proc.send_signal(signal.SIGTERM)
            assert proc.wait(timeout=10) == 0
        finally:
            if proc.poll() is None:
                proc.kill()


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
