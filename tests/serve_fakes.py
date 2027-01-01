import asyncio
import socket
import time
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from conftest import config_from, fixture, home_channel, telegram_rooms
from stagedoor.config import Config
from stagedoor.protocol import Client, ProtocolError, decode
from stagedoor.serve import Runtime, TelegramAPI, serve
from stagedoor.telegram import TelegramError

TOKEN = "123456:FAKE-serve-token"  # noqa: S105 - fake fixture value
NOW = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)


def topic_text(update_id: int, message_id: int = 501, text: str = "hello") -> dict[str, Any]:
    update = fixture("topic_text")
    update["update_id"] = update_id
    update["message"]["message_id"] = message_id
    update["message"]["text"] = text
    return update


def config_data(root: Path) -> dict[str, Any]:
    return {
        "state_dir": str(root / "state"),
        "socket": str(root / "run" / "s.sock"),
        "channels": {"home": home_channel()},
        "rooms": telegram_rooms(),
    }


def serve_config(root: Path, **overrides: Any) -> Config:
    return config_from({**config_data(root), **overrides}, root)


Poll = list[dict[str, Any]] | BaseException
SendResult = int | TelegramError


@dataclass
class FakeTelegram:
    polls: asyncio.Queue[Poll] = field(default_factory=asyncio.Queue)
    offsets: list[int] = field(default_factory=list)
    sent: list[dict[str, Any]] = field(default_factory=list)
    methods: list[str] = field(default_factory=list)
    script: list[SendResult] = field(default_factory=list)
    gate: asyncio.Event | None = None
    next_id: int = 9000

    async def get_updates(self, offset: int) -> list[dict[str, Any]]:
        self.offsets.append(offset)
        item = await self.polls.get()
        if isinstance(item, BaseException):
            raise item
        return item

    async def _send(self, method: str, payload: Mapping[str, Any]) -> int:
        self.methods.append(method)
        self.sent.append(dict(payload))
        if self.gate is not None:
            await self.gate.wait()
        item = self.script.pop(0) if self.script else None
        if isinstance(item, TelegramError):
            raise item
        if item is None:
            self.next_id += 1
            return self.next_id
        return item

    async def send_message(self, payload: Mapping[str, Any]) -> int:
        return await self._send("sendMessage", payload)

    async def send_rich_message(self, payload: Mapping[str, Any]) -> int:
        return await self._send("sendRichMessage", payload)


@dataclass
class Sleeper:
    delays: list[float] = field(default_factory=list)
    hold: float | None = None

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
        await asyncio.sleep(delay if delay >= 3600 or delay == self.hold else 0)

    @property
    def retries(self) -> list[float]:
        return [d for d in self.delays if d < 3600]


def runtime_for(fake: FakeTelegram, sleeper: Sleeper) -> Runtime:
    def make_client(token: str, http: httpx.AsyncClient) -> TelegramAPI:
        assert token == TOKEN
        return fake

    return Runtime(clock=lambda: NOW, sleep=sleeper, make_client=make_client)


async def until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached")
        await asyncio.sleep(0.005)


@dataclass
class Harness:
    config: Config
    fake: FakeTelegram
    sleeper: Sleeper
    stop: asyncio.Event
    task: asyncio.Task[int]

    async def call(self, op: str, **fields: Any) -> dict[str, Any]:
        client = Client(self.config.socket, timeout=10)
        return await asyncio.to_thread(client.call, op, **fields)

    async def error(self, op: str, **fields: Any) -> ProtocolError:
        with pytest.raises(ProtocolError) as raised:
            await self.call(op, **fields)
        return raised.value

    async def raw(self, data: bytes) -> dict[str, Any]:
        def exchange() -> bytes:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(10)
                sock.connect(str(self.config.socket))
                with suppress(OSError):
                    sock.sendall(data)
                with sock.makefile("rb") as stream:
                    return stream.readline()

        return decode(await asyncio.to_thread(exchange))

    async def feed(self, updates: Poll) -> None:
        polls = len(self.fake.offsets)
        await self.fake.polls.put(updates)
        await until(lambda: len(self.fake.offsets) > polls)


@asynccontextmanager
async def running(
    config: Config, fake: FakeTelegram | None = None, sleeper: Sleeper | None = None
) -> AsyncIterator[Harness]:
    fake = fake or FakeTelegram()
    sleeper = sleeper or Sleeper()
    stop = asyncio.Event()
    task = asyncio.create_task(serve(config, {"home": TOKEN}, runtime_for(fake, sleeper), stop))
    await until(lambda: task.done() or config.socket.is_socket())
    await until(lambda: task.done() or len(fake.offsets) > 0)
    harness = Harness(config, fake, sleeper, stop, task)
    try:
        yield harness
    finally:
        stop.set()
        await task
    assert task.result() == 0
