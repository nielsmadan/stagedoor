import contextlib
import os
import select
import signal
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import FrameType

from stagedoor.config import Config, discussion_rooms, relay_shares_socket
from stagedoor.process import (
    EXIT_FAILED,
    EXIT_USAGE,
    acquire_lock,
    configure_logging,
    load_config_or_report,
    release_lock,
    say,
)
from stagedoor.protocol import Client
from stagedoor.relay.context import RelayDeps, ServeClient
from stagedoor.relay.control import Control
from stagedoor.relay.loop import Relay
from stagedoor.relay.runner import Runner, run_process
from stagedoor.relay.state import RelayState
from stagedoor.timing import utc_now


@dataclass(frozen=True)
class RelayRuntime:
    runner: Runner = run_process
    make_serve: Callable[[Path], ServeClient] = Client
    clock: Callable[[], datetime] = utc_now


def main(
    config_path: Path | None, env: Mapping[str, str], runtime: RelayRuntime | None = None
) -> int:
    runtime = runtime or RelayRuntime()
    configure_logging()
    config = load_config_or_report(config_path, env)
    if config is None:
        return EXIT_USAGE
    state_dir = config.relay.state_dir
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = acquire_lock(state_dir / "relay.lock")
    if lock is None:
        say("another relay is running")
        return EXIT_FAILED
    shutdown = Shutdown()
    signals = (signal.SIGTERM, signal.SIGINT)
    previous = {sig: signal.signal(sig, shutdown.on_signal) for sig in signals}
    previous_wakeup = signal.set_wakeup_fd(shutdown.wakeup_fd)
    control: Control | None = None
    try:
        state = RelayState(state_dir / "relay.sqlite")
        try:
            configured = bool(discussion_rooms(config.rooms))
            if configured or state.unfinished_discussions():
                try:
                    control = listen(config)
                except OSError as exc:
                    say(f"cannot listen on {config.relay.socket}: {exc.strerror or exc}")
                    if configured:
                        return EXIT_FAILED
                else:
                    shutdown.watch(control.fileno())
            deps = RelayDeps(
                runner=runtime.runner,
                serve=runtime.make_serve(config.socket),
                clock=runtime.clock,
                sleep=shutdown.sleep,
                env=env,
            )
            return Relay(config, state, deps, shutdown.requested, control).run()
        finally:
            state.close()
    finally:
        signal.set_wakeup_fd(previous_wakeup)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        if control is not None:
            control.close()
        shutdown.close()
        release_lock(lock)


def listen(config: Config) -> Control:
    if relay_shares_socket(config):
        raise OSError("serve uses this path; set relay.socket to another one")
    return Control(config.relay.socket)


class Shutdown:
    def __init__(self) -> None:
        self._requested = False
        self._watched: list[int] = []
        self._read, self.wakeup_fd = os.pipe()
        os.set_blocking(self._read, False)
        os.set_blocking(self.wakeup_fd, False)

    # A signal handler must not take a lock: a second signal arriving inside
    # threading.Event.set() deadlocks the main thread on the event's own lock.
    def on_signal(self, signum: int, frame: FrameType | None) -> None:
        self._requested = True

    def requested(self) -> bool:
        return self._requested

    def watch(self, fd: int) -> None:
        self._watched.append(fd)

    def sleep(self, seconds: float) -> None:
        if not self._requested:
            select.select([self._read, *self._watched], [], [], seconds)
        with contextlib.suppress(BlockingIOError):
            while os.read(self._read, 512):
                pass

    def close(self) -> None:
        os.close(self._read)
        os.close(self.wakeup_fd)
