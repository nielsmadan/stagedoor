import logging

import httpx
import pytest

from conftest import sync
from stagedoor.process import configure_logging
from stagedoor.telegram import TelegramClient

TOKEN = "123456:FAKE-logging-token"  # noqa: S105 - fake fixture value


async def fetch_updates() -> None:
    transport = httpx.MockTransport(
        lambda _request: httpx.Response(200, json={"ok": True, "result": []})
    )
    async with httpx.AsyncClient(transport=transport) as http:
        assert await TelegramClient(TOKEN, http).get_updates(0) == []


def reset_http_loggers() -> None:
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.NOTSET)


@sync
async def test_info_logging_of_the_http_client_shows_the_token_without_configure_logging(
    caplog: pytest.LogCaptureFixture,
) -> None:
    reset_http_loggers()
    caplog.set_level(logging.INFO)
    await fetch_updates()
    assert TOKEN in caplog.text


@sync
async def test_configure_logging_keeps_token_out_of_info_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    reset_http_loggers()
    caplog.set_level(logging.INFO)
    configure_logging()
    await fetch_updates()
    assert "HTTP Request" not in caplog.text
    assert TOKEN not in caplog.text
