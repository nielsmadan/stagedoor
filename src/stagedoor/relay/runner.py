import contextlib
import os
import signal
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

EXIT_NOT_RUN = 127
KILL_GRACE = 2.0


@dataclass(frozen=True)
class CompletedRun:
    returncode: int
    stdout: str
    stderr: str
    timed_out: bool


class Runner(Protocol):
    def __call__(
        self,
        argv: Sequence[str],
        *,
        stdin: str | None,
        env: Mapping[str, str] | None,
        timeout: float,
    ) -> CompletedRun: ...


def run_process(
    argv: Sequence[str],
    *,
    stdin: str | None,
    env: Mapping[str, str] | None,
    timeout: float,
    kill_grace: float = KILL_GRACE,
) -> CompletedRun:
    try:
        proc = subprocess.Popen(
            list(argv),
            stdin=subprocess.DEVNULL if stdin is None else subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=None if env is None else dict(env),
            start_new_session=True,
        )
    except OSError as exc:
        return CompletedRun(EXIT_NOT_RUN, "", f"cannot run {argv[0]}: {exc.strerror or exc}", False)
    try:
        stdout, stderr = proc.communicate(stdin, timeout=timeout)
    except subprocess.TimeoutExpired:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        try:
            stdout, stderr = proc.communicate(timeout=kill_grace)
        except subprocess.TimeoutExpired:
            # a descendant that left the process group still holds the pipes
            for pipe in (proc.stdout, proc.stderr):
                if pipe is not None:
                    pipe.close()
            stdout, stderr = "", ""
        return CompletedRun(proc.wait(), stdout, stderr, True)
    return CompletedRun(proc.returncode, stdout, stderr, False)
