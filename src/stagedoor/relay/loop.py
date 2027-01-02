import logging
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, timedelta

from stagedoor.config import Config
from stagedoor.process import EXIT_USAGE
from stagedoor.protocol import ProtocolError
from stagedoor.relay.bridges import Callboard, child_env
from stagedoor.relay.context import Context, RelayDeps
from stagedoor.relay.control import Control
from stagedoor.relay.discussions import Discussions
from stagedoor.relay.history import History
from stagedoor.relay.inbound import InboundDelivery, poll_wait
from stagedoor.relay.replies import DirectMessages, ReplyForwarder
from stagedoor.relay.setup import GroupSetup, SetupRefused
from stagedoor.relay.state import RelayState
from stagedoor.timing import backoff, iso

log = logging.getLogger(__name__)

SERVE_BACKOFF_MIN = 5.0
SERVE_BACKOFF_MAX = 60.0
RETENTION = timedelta(days=30)
PRUNE_INTERVAL = timedelta(days=1)


def serve_backoff(failures: int) -> float:
    return backoff(failures, SERVE_BACKOFF_MIN, SERVE_BACKOFF_MAX)


class Relay:
    def __init__(
        self,
        config: Config,
        state: RelayState,
        deps: RelayDeps,
        stopping: Callable[[], bool],
        control: Control | None = None,
    ) -> None:
        deps = replace(deps, env=child_env(deps.env, config))
        callboard = Callboard(config.relay, deps.runner, deps.env)
        ctx = Context(
            config, state, deps, callboard, History(callboard, deps.paging, stopping), stopping
        )
        self._ctx = ctx
        self.setup = GroupSetup(ctx)
        self.replies = ReplyForwarder(ctx, self.setup)
        self.discussions = Discussions(ctx, self.setup)
        self.inbound = InboundDelivery(ctx, self.setup, self.discussions)
        self._control = control
        self.dms = DirectMessages(ctx, self.setup)
        self._idle_wait = poll_wait(config)
        self._serve_failures = 0
        self._prune_at: datetime | None = None

    def run(self) -> int:
        log.info("relay running as callboard handle %s", self._ctx.handle)
        while not self._ctx.stopping():
            try:
                idle = self.round()
            except SetupRefused as exc:
                log.error("%s", exc)
                return EXIT_USAGE
            except ConnectionError as exc:
                self._back_off(f"serve is not reachable ({exc})")
                continue
            except ProtocolError as exc:
                self._back_off(f"serve answered {exc}")
                continue
            self._serve_failures = 0
            if idle and not self._ctx.stopping():
                self._ctx.deps.sleep(self._idle_wait)
        log.info("relay stopped")
        return 0

    def _back_off(self, reason: str) -> None:
        delay = serve_backoff(self._serve_failures)
        self._serve_failures += 1
        log.warning("%s; retrying in %.0f s", reason, delay)
        self._ctx.deps.sleep(delay)

    def round(self) -> bool:
        if self.setup.due():
            self.setup.run()
        self.discussions.sweep()
        if self._ctx.stopping():
            return False
        if self._control is not None:
            self._control.answer(self.discussions.handle, self._ctx.stopping)
            if self._ctx.stopping():
                return False
        idle = self.inbound.run()
        if self._ctx.stopping():
            return False
        self.replies.run()
        self.discussions.forward()
        if self._ctx.stopping():
            return False
        self.dms.run()
        self._prune()
        return idle

    def _prune(self) -> None:
        now = self._ctx.deps.clock()
        if self._prune_at is not None and now < self._prune_at:
            return
        self._prune_at = now + PRUNE_INTERVAL
        removed = self._ctx.state.prune(iso(now - RETENTION))
        if removed:
            log.info("pruned %d old relay row(s)", removed)
