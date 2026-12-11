import asyncio
import functools
import json
import logging
import shutil
import tempfile
from collections.abc import Callable, Coroutine, Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest

from stagedoor.config import Config, parse_config
from stagedoor.model import InboundMessage

FIXTURES = Path(__file__).parent / "fixtures" / "telegram"
CHAT = -1001234567890


def sync[**P](fn: Callable[P, Coroutine[Any, Any, None]]) -> Callable[P, None]:
    @functools.wraps(fn)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> None:
        asyncio.run(fn(*args, **kwargs))

    return wrapper


@pytest.fixture(autouse=True)
def restore_http_logger_levels() -> Iterator[None]:
    loggers = [logging.getLogger(name) for name in ("httpx", "httpcore")]
    levels = [logger.level for logger in loggers]
    yield
    for logger, level in zip(loggers, levels, strict=True):
        logger.setLevel(level)


@pytest.fixture
def short_dir() -> Iterator[Path]:
    path = Path(tempfile.mkdtemp(dir="/tmp"))
    yield path
    shutil.rmtree(path, ignore_errors=True)


def fixture(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((FIXTURES / f"{name}.json").read_text())
    return data


def home_channel() -> dict[str, Any]:
    return {
        "kind": "telegram",
        "token_env": "TOKEN_HOME",
        "chat_id": CHAT,
        "allowed_user_ids": [111111111],
    }


def telegram_rooms() -> dict[str, Any]:
    return {
        "ops": {"channel": "home", "topic_id": 3, "bridge": "callboard", "members": ["alice"]},
        "alerts": {"channel": "home", "topic_id": 6},
        "general": {"channel": "home", "bridge": "callboard", "members": ["alice"]},
    }


def config_from(data: Mapping[str, Any], root: Path) -> Config:
    return parse_config(data, base_dir=root, env={"HOME": str(root)})


def toml_text(data: Mapping[str, Any], table: str = "") -> str:
    scalars = [
        f"{key} = {json.dumps(value)}"
        for key, value in data.items()
        if not isinstance(value, Mapping)
    ]
    header = [f"[{table}]"] if table and scalars else []
    tables = [
        toml_text(value, f"{table}.{key}" if table else key)
        for key, value in data.items()
        if isinstance(value, Mapping)
    ]
    return "\n".join([*header, *scalars, "", *tables])


def inbound(id: int, room: str = "ops", text: str = "hello") -> InboundMessage:
    return InboundMessage(
        id=id,
        channel="home",
        room=room,
        sender_id=111111111,
        sender_name="Alice",
        text=text,
        platform_message_id=500 + id,
        sent_at="2026-12-10T14:02:33Z",
        received_at="2026-12-10T14:02:34Z",
    )
