import contextlib
import os
import signal
import sys
import time
from pathlib import Path

from stagedoor.relay.runner import EXIT_NOT_RUN, run_process


def test_runner_passes_stdin_and_env() -> None:
    result = run_process(
        [sys.executable, "-c", "import os, sys; print(sys.stdin.read() + os.environ['X'])"],
        stdin="héllo ",
        env={**os.environ, "X": "world"},
        timeout=10,
    )
    assert (result.returncode, result.stdout, result.timed_out) == (0, "héllo world\n", False)


def test_runner_reports_exit_code_and_stderr() -> None:
    result = run_process(
        [sys.executable, "-c", "import sys; sys.stderr.write('bad'); sys.exit(3)"],
        stdin=None,
        env=None,
        timeout=10,
    )
    assert (result.returncode, result.stderr) == (3, "bad")


def test_runner_kills_the_process_group_on_timeout(tmp_path: Path) -> None:
    marker = tmp_path / "child.pid"
    script = (
        "import os, subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
        f"open({str(marker)!r} + '.tmp', 'w').write(str(child.pid))\n"
        f"os.replace({str(marker)!r} + '.tmp', {str(marker)!r})\n"
        "time.sleep(30)\n"
    )
    started = time.monotonic()
    result = run_process([sys.executable, "-c", script], stdin=None, env=None, timeout=2)
    assert result.timed_out
    assert time.monotonic() - started < 10
    assert marker.exists(), "the script never started its child"
    child = int(marker.read_text())
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            os.kill(child, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        raise AssertionError("the grandchild survived the timeout")


def test_runner_returns_when_a_detached_descendant_keeps_the_pipes_open(tmp_path: Path) -> None:
    marker = tmp_path / "daemon.pid"
    script = (
        "import os, subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(20)'],"
        " start_new_session=True)\n"
        f"open({str(marker)!r} + '.tmp', 'w').write(str(child.pid))\n"
        f"os.replace({str(marker)!r} + '.tmp', {str(marker)!r})\n"
        "time.sleep(30)\n"
    )
    try:
        started = time.monotonic()
        result = run_process(
            [sys.executable, "-c", script], stdin=None, env=None, timeout=2, kill_grace=0.5
        )
        assert result.timed_out
        assert time.monotonic() - started < 10
    finally:
        if marker.exists():
            with contextlib.suppress(ProcessLookupError):
                os.kill(int(marker.read_text()), signal.SIGKILL)


def test_runner_reports_a_missing_binary(tmp_path: Path) -> None:
    result = run_process([str(tmp_path / "absent")], stdin=None, env=None, timeout=1)
    assert result.returncode == EXIT_NOT_RUN
    assert result.stderr.startswith(f"cannot run {tmp_path / 'absent'}: ")
