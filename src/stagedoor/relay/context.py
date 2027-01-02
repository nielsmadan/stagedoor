import secrets
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

from stagedoor.config import DISCUSSION_ID_LENGTH, Config
from stagedoor.relay.bridges import Callboard
from stagedoor.relay.history import History, Paging
from stagedoor.relay.runner import Runner
from stagedoor.relay.state import RelayState
from stagedoor.timing import iso


def new_discussion_id() -> str:
    return secrets.token_hex(DISCUSSION_ID_LENGTH // 2)


class ServeClient(Protocol):
    def call(self, op: str, **fields: Any) -> dict[str, Any]: ...


@dataclass(frozen=True)
class RelayDeps:
    runner: Runner
    serve: ServeClient
    clock: Callable[[], datetime]
    sleep: Callable[[float], object]
    env: Mapping[str, str]
    paging: Paging = field(default_factory=Paging)
    new_id: Callable[[], str] = new_discussion_id


@dataclass(frozen=True)
class Context:
    config: Config
    state: RelayState
    deps: RelayDeps
    callboard: Callboard
    history: History
    stopping: Callable[[], bool]

    @property
    def handle(self) -> str:
        return self.callboard.handle

    def now(self) -> str:
        return iso(self.deps.clock())
