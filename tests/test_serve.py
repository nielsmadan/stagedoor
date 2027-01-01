import asyncio
import os
import signal
import socket
import sqlite3
import stat
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import httpx
import pytest

from conftest import (
    CHAT,
    fixture,
    home_channel,
    inbound,
    sync,
    toml_text,
)
from serve_fakes import (
    NOW,
    TOKEN,
    FakeTelegram,
    Sleeper,
    running,
    runtime_for,
    serve_config,
    topic_text,
    until,
)
from stagedoor import __version__, cli
from stagedoor import serve as serve_module
from stagedoor.model import InboundMessage, OutboundRequest
from stagedoor.protocol import ProtocolError
from stagedoor.serve import (
    NOTICE_TEXT,
    Runtime,
    Server,
    TelegramAPI,
    channel_tokens,
    notice_key,
    parse_ack,
    parse_pending,
    parse_send,
    poll_delay,
    reply_target,
    send_failure,
    send_retry_delay,
    serve,
    status_response,
    stored_outcome,
)
from stagedoor.store import OutboundRecord, OutboundState, Store
from stagedoor.telegram import Accepted, TelegramError, Unsupported


def accepted_update() -> Accepted:
    room = serve_config(Path("/srv")).rooms["ops"]
    return Accepted(41, room, 111111111, "Alice", "hi", 501, "2026-10-01T00:00:00Z")


@sync
async def test_accepted_update_is_served_then_gone_after_ack(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([topic_text(41, text="hi there")])
        pending = await h.call("inbound.pending", wait=0, limit=10)
        [message] = pending["messages"]
        assert message == {
            "id": 1,
            "channel": "home",
            "room": "ops",
            "sender_id": 111111111,
            "sender_name": "Alice Example",
            "text": "hi there",
            "platform_message_id": 501,
            "sent_at": "2025-12-10T10:00:00Z",
            "received_at": "2026-12-10T10:00:00Z",
        }
        assert await h.call("inbound.ack", ids=[1, 7]) == {"ok": True, "acked": 1}
        assert (await h.call("inbound.pending"))["messages"] == []
        assert h.fake.offsets[-1] == 42


@sync
async def test_offset_persists_across_restart(short_dir: Path) -> None:
    config = serve_config(short_dir)
    async with running(config) as h:
        await h.feed([topic_text(41), topic_text(42, message_id=502)])
    second = FakeTelegram()
    async with running(config, second) as h:
        assert second.offsets == [43]
        assert len((await h.call("inbound.pending"))["messages"]) == 2


@sync
async def test_malformed_update_advances_offset(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([{"update_id": 70, "message": "not an object"}])
        assert h.fake.offsets[-1] == 71
        status = await h.call("status")
        assert status["drops_today"] == {"home": {"malformed": 1}}


@sync
async def test_update_that_raises_in_serve_is_dropped_as_malformed(
    short_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def explode(*_args: Any) -> Any:
        raise RuntimeError("classifier bug")

    monkeypatch.setattr(serve_module, "classify_update", explode)
    async with running(serve_config(short_dir)) as h:
        await h.feed([topic_text(80), topic_text(81)])
        assert h.fake.offsets[-1] == 82
        status = await h.call("status")
        assert status["drops_today"] == {"home": {"malformed": 2}}
        assert status["pending_inbound"] == 0


@sync
async def test_crashed_poller_is_restarted(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([{"no_update_id": True}])
        await until(lambda: len(h.fake.offsets) >= 2)
        assert h.sleeper.retries == [1.0]
        status = await h.call("status")
        assert status["channels"]["home"]["last_error"] == "poller crashed: TypeError"
        await h.feed([topic_text(90)])
        assert len((await h.call("inbound.pending"))["messages"]) == 1


@sync
async def test_repeated_poller_crashes_back_off_until_a_batch_completes(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        for _ in range(3):
            await h.feed([{"no_update_id": True}])
        assert h.sleeper.retries == [1.0, 2.0, 4.0]
        await h.feed([topic_text(90)])
        await h.feed([{"no_update_id": True}])
        assert h.sleeper.retries == [1.0, 2.0, 4.0, 1.0]


@sync
async def test_locked_store_leaves_update_to_be_polled_again(
    short_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = Store.record_inbound
    failures = [sqlite3.OperationalError("database is locked")]

    def locked_once(self: Store, *args: Any) -> InboundMessage:
        if failures:
            raise failures.pop()
        return original(self, *args)

    monkeypatch.setattr(Store, "record_inbound", locked_once)
    async with running(serve_config(short_dir)) as h:
        await h.feed([topic_text(41)])
        await h.feed([topic_text(41)])
        assert h.fake.offsets == [0, 0, 42]
        status = await h.call("status")
        assert (status["pending_inbound"], status["drops_today"]) == (1, {})


@sync
async def test_notice_failure_does_not_count_a_second_drop(
    short_dir: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def broken(*_args: Any) -> bool:
        raise RuntimeError("notice table gone")

    monkeypatch.setattr(Store, "claim_notice", broken)
    photo = fixture("photo")
    async with running(serve_config(short_dir)) as h:
        await h.feed([photo])
        assert h.fake.offsets[-1] == photo["update_id"] + 1
        assert (await h.call("status"))["drops_today"] == {"home": {"unsupported:photo": 1}}
    assert "could not send the text-only notice" in caplog.text


@sync
async def test_poll_errors_back_off_and_are_noted(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed(TelegramError("telegram error 502", status=502))
        await h.feed(TelegramError("telegram error 409: conflict", status=409))
        await until(lambda: len(h.sleeper.retries) >= 2)
        assert h.sleeper.retries == [1.0, 60.0]
        status = await h.call("status")
        assert status["channels"]["home"]["last_error"] == "telegram error 409: conflict"
        await h.feed([])
        status = await h.call("status")
        assert status["channels"]["home"]["last_error"] is None
        assert status["channels"]["home"]["last_poll_at"] == "2026-12-10T10:00:00Z"


@sync
async def test_unsupported_album_gets_one_notice(short_dir: Path) -> None:
    album = fixture("album_item")
    second = fixture("album_item")
    second["update_id"] = album["update_id"] + 1
    second["message"]["message_id"] = 502
    async with running(serve_config(short_dir)) as h:
        await h.feed([album, second])
        await until(lambda: len(h.fake.sent) >= 1)
        assert h.fake.sent == [
            {
                "chat_id": CHAT,
                "message_thread_id": 3,
                "text": NOTICE_TEXT,
                "reply_parameters": {"message_id": 501, "allow_sending_without_reply": True},
            }
        ]
        status = await h.call("status")
        assert status["drops_today"] == {"home": {"unsupported:photo": 2}}


@sync
async def test_failed_notice_is_logged_and_polling_continues(
    short_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    fake = FakeTelegram(script=[TelegramError("telegram error 403", status=403, sent=False)])
    async with running(serve_config(short_dir), fake) as h:
        await h.feed([fixture("photo")])
        await h.feed([topic_text(95)])
        assert len((await h.call("inbound.pending"))["messages"]) == 1
    assert "could not send the text-only notice" in caplog.text


@sync
async def test_dropped_updates_are_counted(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([fixture("foreign_chat"), fixture("send_only_room")])
        status = await h.call("status")
        assert status["drops_today"] == {"home": {"unknown_chat": 1, "send_only_room": 1}}


@sync
async def test_send_loud_and_silent(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        loud = await h.call("send", room="ops", text="deploy done")
        silent = await h.call("send", room="general", text="fyi", silent=True, sender="bot")
        assert loud == {
            "ok": True,
            "id": 1,
            "room": "ops",
            "repeated": False,
            "platform_message_ids": [9001],
            "warnings": [],
        }
        assert silent["platform_message_ids"] == [9002]
        assert h.fake.sent == [
            {"chat_id": CHAT, "message_thread_id": 3, "text": "deploy done"},
            {
                "chat_id": CHAT,
                "disable_notification": True,
                "text": "bot: fyi",
                "entities": [{"type": "bold", "offset": 0, "length": 4}],
            },
        ]
        assert h.fake.methods == ["sendMessage", "sendMessage"]


@sync
async def test_send_markdown_uses_send_rich_message_with_escaped_sender(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([topic_text(41, message_id=777)])
        result = await h.call(
            "send",
            room="ops",
            text="# Digest\n\n- **ok**",
            sender="agent_1 <bot>",
            silent=True,
            reply_to=1,
            markdown=True,
        )
        assert result["warnings"] == []
        assert result["platform_message_ids"] == [9001]
        assert h.fake.methods == ["sendRichMessage"]
        assert h.fake.sent == [
            {
                "chat_id": CHAT,
                "message_thread_id": 3,
                "disable_notification": True,
                "rich_message": {"markdown": "**agent\\_1 \\<bot\\>:**\n\n# Digest\n\n- **ok**"},
                "reply_parameters": {"message_id": 777, "allow_sending_without_reply": True},
            }
        ]


@sync
async def test_send_markdown_formatting_rejection_falls_back_once_to_plain_chunks(
    short_dir: Path,
) -> None:
    reject = TelegramError(
        "telegram error 400: Bad Request: can't parse rich message markdown",
        status=400,
        sent=False,
    )
    fake = FakeTelegram(script=[reject, 21, 22])
    text = "# Heading\n" + ("a" * 3900) + "\n" + ("b" * 1000)
    async with running(serve_config(short_dir), fake) as h:
        await h.feed([topic_text(41, message_id=777)])
        result = await h.call(
            "send",
            room="ops",
            text=text,
            sender="bot",
            silent=True,
            reply_to=1,
            client_key="md-fallback",
            markdown=True,
        )
        assert result["platform_message_ids"] == [21, 22]
        assert len(result["warnings"]) == 1
        assert "plain text" in result["warnings"][0]
        assert fake.methods == ["sendRichMessage", "sendMessage", "sendMessage"]
        assert all("rich_message" not in p and "entities" not in p for p in fake.sent[1:])
        assert fake.sent[1]["disable_notification"] is True
        assert fake.sent[1]["message_thread_id"] == 3
        assert fake.sent[1]["reply_parameters"]["message_id"] == 777
        assert "reply_parameters" not in fake.sent[2]
        assert "\n".join(p["text"] for p in fake.sent[1:]) == f"bot: {text}"
        again = await h.call("send", room="ops", text=text, client_key="md-fallback", markdown=True)
        assert again == {**result, "warnings": [], "repeated": True}
        assert len(fake.sent) == 3


@sync
async def test_send_plain_sender_does_not_fallback_on_message_too_long(short_dir: Path) -> None:
    too_long = TelegramError(
        "telegram error 400: Bad Request: message is too long", status=400, sent=False
    )
    fake = FakeTelegram(script=[too_long])
    async with running(serve_config(short_dir), fake) as h:
        error = await h.error("send", room="ops", text="🚀" * 2500, sender="alice")
        assert (error.code, error.permanent) == ("send_failed", True)
        assert fake.methods == ["sendMessage"]


@sync
async def test_send_markdown_fallback_does_not_fallback_twice(short_dir: Path) -> None:
    reject = TelegramError(
        "telegram error 400: Bad Request: invalid markdown", status=400, sent=False
    )
    reject_plain = TelegramError(
        "telegram error 400: Bad Request: message is too long", status=400, sent=False
    )
    fake = FakeTelegram(script=[reject, reject_plain])
    async with running(serve_config(short_dir), fake) as h:
        error = await h.error("send", room="ops", text="# hi", client_key="md-2x", markdown=True)
        assert (error.code, error.permanent) == ("send_failed", True)
        assert fake.methods == ["sendRichMessage", "sendMessage"]


@sync
async def test_send_plain_sender_entity_rejection_falls_back_without_entities(
    short_dir: Path,
) -> None:
    reject = TelegramError(
        "telegram error 400: Bad Request: can't parse entities: wrong entity",
        status=400,
        sent=False,
    )
    fake = FakeTelegram(script=[reject, 31])
    async with running(serve_config(short_dir), fake) as h:
        result = await h.call("send", room="ops", text="literal *text*", sender="alice")
        assert result["platform_message_ids"] == [31]
        assert len(result["warnings"]) == 1
        assert fake.methods == ["sendMessage", "sendMessage"]
        assert "entities" in fake.sent[0]
        assert "entities" not in fake.sent[1]
        assert fake.sent[1]["text"] == "alice: literal *text*"


@sync
async def test_send_markdown_fallback_partial_delivery_resumes_after_restart(
    short_dir: Path,
) -> None:
    reject = TelegramError(
        "telegram error 400: Bad Request: can't parse rich message", status=400, sent=False
    )
    limited = TelegramError("telegram error 429", status=429, retry_after=20, sent=False)
    config = serve_config(short_dir)
    first = FakeTelegram(script=[reject, 11, limited, limited])
    text = "a" * 4000 + "\n" + "b" * 1000
    async with running(config, first) as h:
        error = await h.error("send", room="ops", text=text, client_key="md-part", markdown=True)
        assert (error.code, error.permanent, error.retry_after) == ("send_failed", False, 20.0)
        assert first.methods == ["sendRichMessage", "sendMessage", "sendMessage", "sendMessage"]
        assert h.sleeper.retries == [20.0]
    second = FakeTelegram(script=[12])
    async with running(config, second) as h:
        result = await h.call("send", room="ops", text=text, client_key="md-part", markdown=True)
        assert result["platform_message_ids"] == [11, 12]
        assert result["repeated"] is False
        assert len(result["warnings"]) == 1
        assert second.methods == ["sendMessage"]
        assert second.sent[0]["text"][0] == "b"
        assert "entities" not in second.sent[0]


@sync
async def test_send_markdown_fallback_preserves_retry_budget(short_dir: Path) -> None:
    limited_rich = TelegramError("telegram error 429", status=429, retry_after=20, sent=False)
    reject = TelegramError(
        "telegram error 400: Bad Request: invalid markdown", status=400, sent=False
    )
    limited_plain = TelegramError("telegram error 429", status=429, retry_after=15, sent=False)
    fake = FakeTelegram(script=[limited_rich, reject, limited_plain])
    async with running(serve_config(short_dir), fake) as h:
        error = await h.error(
            "send", room="ops", text="# hi", client_key="md-budget", markdown=True
        )
        assert (error.code, error.permanent, error.retry_after) == ("send_failed", False, 15.0)
        assert fake.methods == ["sendRichMessage", "sendRichMessage", "sendMessage"]
        assert h.sleeper.retries == [20.0]
    store = Store(serve_config(short_dir).state_dir / "stagedoor.sqlite")
    record = store.outbound_by_key("md-budget")
    store.close()
    assert record is not None
    assert (record.state, record.fallback_plain, record.chunks_total) == ("retryable", True, 1)


@sync
async def test_send_markdown_fallback_chunk0_retryable_resumes_plain_directly(
    short_dir: Path,
) -> None:
    reject = TelegramError(
        "telegram error 400: Bad Request: can't parse rich message", status=400, sent=False
    )
    limited = TelegramError("telegram error 429", status=429, retry_after=40, sent=False)
    config = serve_config(short_dir)
    first = FakeTelegram(script=[reject, limited])
    text = "# Heading\n" + ("a" * 3900) + "\n" + ("b" * 1000)
    async with running(config, first) as h:
        error = await h.error("send", room="ops", text=text, client_key="md-c0", markdown=True)
        assert (error.code, error.permanent, error.retry_after) == ("send_failed", False, 40.0)
        assert first.methods == ["sendRichMessage", "sendMessage"]
    second = FakeTelegram(script=[41, 42])
    async with running(config, second) as h:
        result = await h.call("send", room="ops", text=text, client_key="md-c0", markdown=True)
        assert result["platform_message_ids"] == [41, 42]
        assert second.methods == ["sendMessage", "sendMessage"]
        assert all("rich_message" not in p and "entities" not in p for p in second.sent)


@pytest.mark.parametrize(
    ("exc", "expected_code"),
    [
        (
            TelegramError(
                "telegram error 400: Bad Request: chat not found", status=400, sent=False
            ),
            "send_failed",
        ),
        (
            TelegramError(
                "telegram error 400: Bad Request: message thread not found", status=400, sent=False
            ),
            "send_failed",
        ),
        (
            TelegramError(
                "telegram error 400: Bad Request: can't parse reply parameters",
                status=400,
                sent=False,
            ),
            "send_failed",
        ),
        (TelegramError("telegram error 401: Unauthorized", status=401, sent=False), "send_failed"),
        (TelegramError("telegram error 403: Forbidden", status=403, sent=False), "send_failed"),
        (TelegramError("telegram error 404: Not Found", status=404, sent=False), "send_failed"),
        (
            TelegramError(
                "telegram error 429: Too Many Requests", status=429, retry_after=40, sent=False
            ),
            "send_failed",
        ),
        (
            TelegramError("telegram error 500: Internal Server Error", status=500, sent=None),
            "send_uncertain",
        ),
        (
            TelegramError("telegram request failed: ReadTimeout", status=None, sent=None),
            "send_uncertain",
        ),
        (
            TelegramError(
                "telegram sendRichMessage result has no message_id", status=None, sent=None
            ),
            "send_uncertain",
        ),
    ],
)
@sync
async def test_send_markdown_does_not_fallback_on_non_formatting_errors(
    short_dir: Path, exc: TelegramError, expected_code: str
) -> None:
    fake = FakeTelegram(script=[exc])
    async with running(serve_config(short_dir), fake) as h:
        error = await h.error("send", room="ops", text="# hi", client_key="md-nofb", markdown=True)
        assert error.code == expected_code
        assert fake.methods == ["sendRichMessage"]


@sync
async def test_send_markdown_sender_overflow_warns_and_sends_plain_chunks(short_dir: Path) -> None:
    text = "a" * 32768
    async with running(serve_config(short_dir)) as h:
        result = await h.call("send", room="ops", text=text, sender="bot", markdown=True)
        assert len(result["platform_message_ids"]) == 9
        assert len(result["warnings"]) == 1
        assert "32768" in result["warnings"][0]
        assert all(method == "sendMessage" for method in h.fake.methods)
        assert "".join(p["text"] for p in h.fake.sent) == f"bot: {text}"
        assert h.fake.sent[0]["entities"] == [{"type": "bold", "offset": 0, "length": 4}]


@sync
async def test_legacy_v1_retryable_outbound_resumes_at_unsent_chunk(short_dir: Path) -> None:
    config = serve_config(short_dir)
    config.state_dir.mkdir(parents=True)
    store = Store(config.state_dir / "stagedoor.sqlite")
    text = "a" * 4000 + "\n" + "b" * 1000
    out_id = store.start_outbound(
        OutboundRequest(room="ops", text=text, sender="bot", client_key="legacy-r"), 2, "2026-12-10"
    )
    store.add_outbound_chunk(out_id, 501)
    store.finish_outbound(out_id, "retryable", "telegram error 429", "2026-12-10")
    store.close()
    conn = sqlite3.connect(config.state_dir / "stagedoor.sqlite")
    try:
        conn.execute("ALTER TABLE outbound DROP COLUMN markdown")
        conn.execute("ALTER TABLE outbound DROP COLUMN fallback_plain")
        conn.execute("PRAGMA user_version = 1")
        conn.commit()
    finally:
        conn.close()
    async with running(config) as h:
        result = await h.call("send", room="ops", text=text, sender="bot", client_key="legacy-r")
        assert result["platform_message_ids"] == [501, 9001]
        assert h.fake.methods == ["sendMessage"]
        assert h.fake.sent[0]["text"][0] == "b"
        assert "entities" not in h.fake.sent[0]


@sync
async def test_send_reply_to_inbound(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([topic_text(41, message_id=777)])
        result = await h.call("send", room="ops", text="ack", reply_to=1)
        assert result["warnings"] == []
        assert h.fake.sent[0]["reply_parameters"] == {
            "message_id": 777,
            "allow_sending_without_reply": True,
        }


@sync
async def test_send_reply_to_unknown_or_other_room_warns(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([topic_text(41)])
        unknown = await h.call("send", room="ops", text="a", reply_to=99)
        elsewhere = await h.call("send", room="general", text="b", reply_to=1)
        assert unknown["warnings"] == ["reply_to #99 is unknown; sent without a reply"]
        assert elsewhere["warnings"] == ["reply_to #1 is in room ops; sent without a reply"]
        assert [p.get("reply_parameters") for p in h.fake.sent] == [None, None]


@sync
async def test_send_validation_errors(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        unknown = await h.error("send", room="nowhere", text="hi")
        empty = await h.error("send", room="ops", text="  \n")
        huge = await h.error("send", room="ops", text="x" * 32769)
        assert (unknown.code, unknown.permanent) == ("unknown_room", True)
        assert (empty.code, empty.permanent) == ("bad_request", True)
        assert huge.code == "bad_request"
        assert h.fake.sent == []


@sync
async def test_client_key_replay_returns_stored_result(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        first = await h.call("send", room="ops", text="once", client_key="cb:5")
        again = await h.call("send", room="ops", text="once", client_key="cb:5")
        assert first["repeated"] is False
        assert again == {**first, "repeated": True}
        assert len(h.fake.sent) == 1


@sync
async def test_client_key_replay_names_the_room_it_went_to(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.call("send", room="ops", text="once", client_key="cb:5")
        again = await h.call("send", room="general", text="other", client_key="cb:5")
        assert (again["room"], again["repeated"]) == ("ops", True)
        assert [p["text"] for p in h.fake.sent] == ["once"]


@sync
async def test_retry_resumes_at_unsent_chunk(short_dir: Path) -> None:
    fake = FakeTelegram(
        script=[11, TelegramError("telegram request failed: ConnectError", sent=False), 12]
    )
    text = "a" * 4000 + "\n" + "b" * 1000
    async with running(serve_config(short_dir), fake) as h:
        result = await h.call("send", room="ops", text=text)
        assert result["platform_message_ids"] == [11, 12]
        assert [p["text"][0] for p in fake.sent] == ["a", "b", "b"]
        assert h.sleeper.retries == [1.0]


@sync
async def test_read_timeout_is_uncertain_and_not_retried(short_dir: Path) -> None:
    fake = FakeTelegram(script=[TelegramError("telegram request failed: ReadTimeout", sent=None)])
    async with running(serve_config(short_dir), fake) as h:
        error = await h.error("send", room="ops", text="maybe", client_key="k1")
        again = await h.error("send", room="ops", text="maybe", client_key="k1")
        assert (error.code, error.permanent) == ("send_uncertain", True)
        assert (again.code, again.permanent) == ("send_uncertain", True)
        assert len(fake.sent) == 1
        status = await h.call("status")
        assert status["outbound_problems"] == {"uncertain": 1}


@sync
async def test_internal_error_row_replays_as_send_uncertain(short_dir: Path) -> None:
    class Broken(FakeTelegram):
        async def send_message(self, payload: Mapping[str, Any]) -> int:
            raise RuntimeError("bug")

    broken = Broken()
    async with running(serve_config(short_dir), broken) as h:
        first = await h.error("send", room="ops", text="x", client_key="k9")
        again = await h.error("send", room="ops", text="x", client_key="k9")
        assert (first.code, first.permanent) == ("internal", False)
        assert (again.code, again.permanent) == ("send_uncertain", True)


@sync
async def test_rate_limit_beyond_budget_is_transient_and_replay_resumes(short_dir: Path) -> None:
    limited = TelegramError("telegram error 429", status=429, retry_after=20, sent=False)
    fake = FakeTelegram(script=[11, limited, limited, 12])
    text = "a" * 4000 + "\n" + "b" * 1000
    async with running(serve_config(short_dir), fake) as h:
        error = await h.error("send", room="ops", text=text, client_key="cb:7")
        assert (error.code, error.permanent, error.retry_after) == ("send_failed", False, 20.0)
        assert (await h.call("status"))["outbound_problems"] == {"retryable": 1}
        result = await h.call("send", room="ops", text="replayed body", client_key="cb:7")
        assert result == {
            "ok": True,
            "id": 1,
            "room": "ops",
            "repeated": False,
            "platform_message_ids": [11, 12],
            "warnings": [],
        }
        assert [p["text"][0] for p in fake.sent] == ["a", "b", "b", "b"]
        assert h.sleeper.retries == [20.0]
        assert (await h.call("status"))["outbound_problems"] == {}
        again = await h.call("send", room="ops", text=text, client_key="cb:7")
        assert again == {**result, "repeated": True}


@pytest.mark.parametrize(
    ("room", "chunks", "code"), [("gone", 1, "unknown_room"), ("ops", 2, "send_failed")]
)
@sync
async def test_retryable_row_that_no_longer_fits_the_config_fails(
    short_dir: Path, room: str, chunks: int, code: str
) -> None:
    config = serve_config(short_dir)
    config.state_dir.mkdir(parents=True)
    store = Store(config.state_dir / "stagedoor.sqlite")
    out_id = store.start_outbound(
        OutboundRequest(room=room, text="hi", client_key="k"), chunks, "2026-12-10T09:00:00Z"
    )
    store.finish_outbound(out_id, "retryable", "telegram error 429", "2026-12-10T09:00:01Z")
    store.close()
    async with running(config) as h:
        error = await h.error("send", room="ops", text="hi", client_key="k")
        again = await h.error("send", room="ops", text="hi", client_key="k")
        assert (error.code, error.permanent) == (code, True)
        assert (again.code, again.permanent) == ("send_failed", True)
        assert (await h.call("status"))["outbound_problems"] == {"failed": 1}
        assert h.fake.sent == []


@sync
async def test_concurrent_long_sends_to_one_room_do_not_interleave(
    short_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = Store.start_outbound
    starts: list[str] = []

    def counting(self: Store, req: OutboundRequest, chunks_total: int, at: str) -> int:
        starts.append(req.text[0])
        return original(self, req, chunks_total, at)

    monkeypatch.setattr(Store, "start_outbound", counting)
    fake = FakeTelegram(gate=asyncio.Event())
    async with running(serve_config(short_dir), fake) as h:
        first = asyncio.create_task(h.call("send", room="ops", text="a" * 4000 + "\n" + "a" * 1000))
        await until(lambda: len(fake.sent) == 1)
        second = asyncio.create_task(
            h.call("send", room="ops", text="b" * 4000 + "\n" + "b" * 1000)
        )
        await until(lambda: len(starts) == 2)
        assert fake.gate is not None
        fake.gate.set()
        await asyncio.gather(first, second)
        assert [p["text"][0] for p in fake.sent] == ["a", "a", "b", "b"]


@sync
async def test_client_error_is_permanent_and_not_retried(short_dir: Path) -> None:
    fake = FakeTelegram(script=[TelegramError("telegram error 400", status=400, sent=False)])
    async with running(serve_config(short_dir), fake) as h:
        error = await h.error("send", room="ops", text="bad", client_key="k")
        again = await h.error("send", room="ops", text="bad", client_key="k")
        assert (error.code, error.permanent) == ("send_failed", True)
        assert (again.code, again.permanent) == ("send_failed", True)
        assert len(fake.sent) == 1
        assert (await h.call("status"))["outbound_problems"] == {"failed": 1}


@sync
async def test_unexpected_send_error_is_internal_and_uncertain(short_dir: Path) -> None:
    class Broken(FakeTelegram):
        async def send_message(self, payload: Mapping[str, Any]) -> int:
            raise RuntimeError("bug")

    async with running(serve_config(short_dir), Broken()) as h:
        error = await h.error("send", room="ops", text="x")
        assert (error.code, error.permanent) == ("internal", False)
        assert (await h.call("status"))["outbound_problems"] == {"uncertain": 1}


@sync
async def test_status_reports_version_and_channels(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([topic_text(41)])
        status = await h.call("status")
    assert status == {
        "ok": True,
        "version": __version__,
        "channels": {
            "home": {
                "update_offset": 42,
                "last_poll_at": "2026-12-10T10:00:00Z",
                "last_error": None,
                "last_error_at": None,
            }
        },
        "pending_inbound": 1,
        "drops_today": {},
        "last_drops_today": {},
        "outbound_problems": {},
    }


@sync
async def test_status_last_drops_hides_ids_unless_requested(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        await h.feed([fixture("unknown_topic"), fixture("foreign_chat")])
        default = await h.call("status")
        assert default["drops_today"] == {"home": {"unknown_room": 1, "unknown_chat": 1}}
        assert default["last_drops_today"] == {
            "home": {
                "unknown_room": {"topic_id": 42},
                "unknown_chat": {"topic_id": None},
            }
        }
        with_ids = await h.call("status", include_ids=True)
        assert with_ids["last_drops_today"] == {
            "home": {
                "unknown_room": {"topic_id": 42, "chat_id": CHAT, "sender_id": 111111111},
                "unknown_chat": {
                    "topic_id": None,
                    "chat_id": -1009999999999,
                    "sender_id": 111111111,
                },
            }
        }


@sync
async def test_status_rejects_non_bool_include_ids(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        error = await h.error("status", include_ids="yes")
        assert (error.code, error.message) == ("bad_request", "include_ids must be a boolean")


@sync
async def test_empty_setup_serve_records_chat_and_sender_ids_on_drop(short_dir: Path) -> None:
    config = serve_config(
        short_dir,
        channels={"home": {**home_channel(), "chat_id": 0, "allowed_user_ids": []}},
        rooms={},
    )
    async with running(config) as h:
        await h.feed([fixture("unknown_topic")])
        default = await h.call("status")
        assert default["drops_today"] == {"home": {"unknown_chat": 1}}
        assert default["last_drops_today"] == {"home": {"unknown_chat": {"topic_id": 42}}}
        with_ids = await h.call("status", include_ids=True)
        assert with_ids["last_drops_today"] == {
            "home": {"unknown_chat": {"topic_id": 42, "chat_id": CHAT, "sender_id": 111111111}}
        }


@sync
async def test_bad_requests(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        unknown_op = await h.error("teleport")
        unknown_field = await h.error("status", verbose=True)
        assert unknown_op.code == "bad_request"
        assert unknown_field.message == "unknown field verbose"
        assert (await h.raw(b"{nope\n"))["error"]["code"] == "bad_request"
        assert (await h.raw(b"\n"))["error"]["message"] == "empty request"


@sync
async def test_oversized_line_is_bad_request(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        response = await h.raw(b'{"op": "status", "pad": "' + b"x" * (1024 * 1024 + 10) + b'"}\n')
        assert response["ok"] is False
        assert response["error"]["code"] == "bad_request"
        assert "longer than" in response["error"]["message"]


@sync
async def test_internal_error_is_transient(
    short_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(_self: Store) -> dict[str, Any]:
        raise RuntimeError("disk on fire")

    monkeypatch.setattr(Store, "status", broken)
    async with running(serve_config(short_dir)) as h:
        error = await h.error("status")
        assert (error.code, error.permanent) == ("internal", False)


@sync
async def test_pending_wakes_early_on_new_message(
    short_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = Store.pending_inbound
    calls: list[int] = []

    def counting(self: Store, limit: int) -> list[InboundMessage]:
        calls.append(limit)
        return original(self, limit)

    monkeypatch.setattr(Store, "pending_inbound", counting)
    async with running(serve_config(short_dir)) as h:
        started = time.monotonic()
        waiting = asyncio.create_task(h.call("inbound.pending", wait=30))
        await until(lambda: len(calls) == 1)
        await h.fake.polls.put([topic_text(41)])
        result = await waiting
        assert len(result["messages"]) == 1
        assert len(calls) == 2
        assert time.monotonic() - started < 5


@sync
async def test_pending_returns_after_wait_when_nothing_arrives(short_dir: Path) -> None:
    async with running(serve_config(short_dir)) as h:
        started = time.monotonic()
        result = await h.call("inbound.pending", wait=0.3)
        assert result["messages"] == []
        assert time.monotonic() - started >= 0.3


@sync
async def test_shutdown_wakes_pending_and_lets_sends_finish(short_dir: Path) -> None:
    fake = FakeTelegram(gate=asyncio.Event())
    async with running(serve_config(short_dir), fake) as h:
        waiting = asyncio.create_task(h.call("inbound.pending", wait=30))
        sending = asyncio.create_task(h.call("send", room="ops", text="late"))
        await until(lambda: len(fake.sent) == 1)
        h.stop.set()
        await until(lambda: not h.config.socket.exists())
        assert fake.gate is not None
        fake.gate.set()
        assert (await sending)["platform_message_ids"] == [9001]
        assert (await waiting)["messages"] == []
    assert not h.config.socket.exists()


@sync
async def test_shutdown_during_retry_wait_leaves_send_retryable(
    short_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(serve_module, "SHUTDOWN_GRACE", 0.1)
    limited = TelegramError("telegram error 429", status=429, retry_after=20, sent=False)
    config = serve_config(short_dir)
    fake = FakeTelegram(script=[limited])
    async with running(config, fake, Sleeper(hold=20.0)) as h:
        sending = asyncio.create_task(h.error("send", room="ops", text="later", client_key="k"))
        await until(lambda: 20.0 in h.sleeper.delays)
        h.stop.set()
        error = await sending
        assert (error.code, error.permanent) == ("internal", False)
    second = FakeTelegram()
    async with running(config, second) as h:
        assert (await h.call("status"))["outbound_problems"] == {"retryable": 1}
        result = await h.call("send", room="ops", text="later", client_key="k")
        assert result["platform_message_ids"] == [9001]
        assert [p["text"] for p in second.sent] == ["later"]


@sync
async def test_shutdown_while_waiting_for_room_lock_leaves_send_retryable(
    short_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(serve_module, "SHUTDOWN_GRACE", 0.1)
    original = Store.start_outbound
    starts: list[str] = []

    def counting(self: Store, req: OutboundRequest, chunks_total: int, at: str) -> int:
        starts.append(req.text)
        return original(self, req, chunks_total, at)

    monkeypatch.setattr(Store, "start_outbound", counting)
    config = serve_config(short_dir)
    fake = FakeTelegram(gate=asyncio.Event())
    async with running(config, fake) as h:
        first = asyncio.create_task(h.error("send", room="ops", text="held", client_key="a"))
        await until(lambda: len(fake.sent) == 1)
        second = asyncio.create_task(h.error("send", room="ops", text="queued", client_key="b"))
        await until(lambda: len(starts) == 2)
        h.stop.set()
        await asyncio.gather(first, second)
    assert [p["text"] for p in fake.sent] == ["held"]
    replay = FakeTelegram()
    async with running(config, replay) as h:
        status = await h.call("status")
        assert status["outbound_problems"] == {"interrupted": 1, "retryable": 1}
        result = await h.call("send", room="ops", text="queued", client_key="b")
        assert result["platform_message_ids"] == [9001]
        assert [p["text"] for p in replay.sent] == ["queued"]


@sync
async def test_second_serve_on_same_lock_exits_1(
    short_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config = serve_config(short_dir)
    async with running(config) as h:
        code = await serve(
            config, {"home": TOKEN}, runtime_for(FakeTelegram(), Sleeper()), asyncio.Event()
        )
        assert code == 1
        assert capsys.readouterr().err == "stagedoor: another serve is running\n"
        assert (await h.call("status"))["ok"] is True


@sync
async def test_socket_mode_and_private_parent(short_dir: Path) -> None:
    config = serve_config(short_dir, socket_mode="0660")
    async with running(config):
        assert stat.S_IMODE(config.socket.stat().st_mode) == 0o660
        assert stat.S_IMODE(config.socket.parent.stat().st_mode) == 0o700


@sync
async def test_existing_socket_dir_keeps_its_mode(short_dir: Path) -> None:
    config = serve_config(short_dir)
    config.socket.parent.mkdir(mode=0o755)
    async with running(config):
        assert stat.S_IMODE(config.socket.parent.stat().st_mode) == 0o755


@sync
async def test_leftover_socket_is_replaced(short_dir: Path) -> None:
    config = serve_config(short_dir)
    config.socket.parent.mkdir()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stale:
        stale.bind(str(config.socket))
    async with running(config) as h:
        assert (await h.call("status"))["ok"] is True


@sync
async def test_non_socket_at_socket_path_exits_1(
    short_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config = serve_config(short_dir)
    config.socket.parent.mkdir()
    config.socket.write_text("keep me")
    code = await serve(
        config, {"home": TOKEN}, runtime_for(FakeTelegram(), Sleeper()), asyncio.Event()
    )
    assert code == 1
    assert "is not a socket" in capsys.readouterr().err
    assert config.socket.read_text() == "keep me"


@sync
async def test_startup_marks_inflight_outbound_interrupted(short_dir: Path) -> None:
    config = serve_config(short_dir)
    config.state_dir.mkdir(parents=True)
    store = Store(config.state_dir / "stagedoor.sqlite")
    store.start_outbound(OutboundRequest(room="ops", text="hi", client_key="k"), 1, "2026-12-10")
    store.close()
    async with running(config) as h:
        error = await h.error("send", room="ops", text="hi", client_key="k")
        assert (error.code, error.permanent) == ("send_uncertain", True)
        assert (await h.call("status"))["outbound_problems"] == {"interrupted": 1}
        assert h.fake.sent == []


def write_config(root: Path, **top: str) -> Path:
    path = root / "config.toml"
    data = {
        "state_dir": str(root / "state"),
        "socket": str(root / "s.sock"),
        **top,
        "channels": {"home": home_channel()},
    }
    path.write_text(toml_text(data))
    return path


def test_missing_token_exits_2_without_values(
    short_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    env_file = short_dir / "secrets.env"
    env_file.write_text("OTHER_TOKEN=secret-value-123\n")
    path = write_config(short_dir, env_file=str(env_file))
    assert serve_module.main(path, {"HOME": str(short_dir), "OTHER": "env-secret-456"}) == 2
    err = capsys.readouterr().err
    assert err == (
        "stagedoor: environment variable TOKEN_HOME (channels.home.token_env) is not set\n"
    )


def test_bad_config_exits_2(short_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert serve_module.main(short_dir / "missing.toml", {"HOME": str(short_dir)}) == 2
    assert capsys.readouterr().err.startswith("stagedoor: cannot read config")


def test_sigterm_stops_serve_cleanly(short_dir: Path) -> None:
    path = write_config(short_dir)
    socket_path = short_dir / "s.sock"
    fake_holder: list[FakeTelegram] = []

    def make_client(token: str, http: httpx.AsyncClient) -> TelegramAPI:
        fake_holder.append(FakeTelegram())
        return fake_holder[0]

    def terminate_when_ready() -> None:
        deadline = time.monotonic() + 10
        while not socket_path.is_socket() and time.monotonic() < deadline:
            time.sleep(0.01)
        os.kill(os.getpid(), signal.SIGTERM)

    killer = threading.Thread(target=terminate_when_ready)
    killer.start()
    runtime = Runtime(clock=lambda: NOW, sleep=Sleeper(), make_client=make_client)
    code = serve_module.main(path, {"HOME": str(short_dir), "TOKEN_HOME": TOKEN}, runtime)
    killer.join()
    assert code == 0
    assert not socket_path.exists()
    assert len(fake_holder) == 1


def test_cli_serve_passes_config(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[Path | None, Mapping[str, str]]] = []

    def fake_main(config_path: Path | None, env: Mapping[str, str]) -> int:
        calls.append((config_path, env))
        return 0

    monkeypatch.setattr(serve_module, "main", fake_main)
    assert cli.main(["serve", "--config", "/etc/stagedoor.toml"]) == 0
    assert calls == [(Path("/etc/stagedoor.toml"), os.environ)]


def test_channel_tokens() -> None:
    config = serve_config(Path("/srv"))
    assert channel_tokens(config, {"TOKEN_HOME": TOKEN}) == {"home": TOKEN}


@pytest.mark.parametrize(
    ("failures", "error", "delay"),
    [
        (0, TelegramError("x", status=502), 1.0),
        (3, TelegramError("x", status=None), 8.0),
        (0, TelegramError("x", status=429, retry_after=7), 7.0),
        (4, TelegramError("x", status=429, retry_after=7), 16.0),
        (0, TelegramError("x", status=401), 60.0),
        (0, TelegramError("x", status=409), 60.0),
    ],
)
def test_poll_delay(failures: int, error: TelegramError, delay: float) -> None:
    assert poll_delay(failures, error) == delay


@pytest.mark.parametrize(
    ("error", "attempt", "waited", "delay"),
    [
        (TelegramError("x", sent=False), 0, 0.0, 1.0),
        (TelegramError("x", sent=False), 3, 15.0, 8.0),
        (TelegramError("x", sent=False), 4, 15.0, None),
        (TelegramError("x", status=429, retry_after=5, sent=False), 0, 0.0, 5.0),
        (TelegramError("x", status=429, retry_after=0, sent=False), 0, 0.0, 1.0),
        (TelegramError("x", status=429, retry_after=31, sent=False), 0, 0.0, None),
        (TelegramError("x", status=400, sent=False), 0, 0.0, None),
        (TelegramError("x", status=500, sent=None), 0, 0.0, None),
        (TelegramError("x", sent=None), 0, 0.0, None),
    ],
)
def test_send_retry_delay(
    error: TelegramError, attempt: int, waited: float, delay: float | None
) -> None:
    assert send_retry_delay(error, attempt, waited) == delay


@pytest.mark.parametrize(
    ("error", "state", "code", "permanent"),
    [
        (TelegramError("x", sent=None), "uncertain", "send_uncertain", True),
        (
            TelegramError("x", status=429, retry_after=3, sent=False),
            "retryable",
            "send_failed",
            False,
        ),
        (TelegramError("x", sent=False), "retryable", "send_failed", False),
        (TelegramError("x", status=403, sent=False), "failed", "send_failed", True),
    ],
)
def test_send_failure(error: TelegramError, state: str, code: str, permanent: bool) -> None:
    got_state, protocol_error = send_failure(error)
    assert (got_state, protocol_error.code, protocol_error.permanent) == (state, code, permanent)


def record(state: OutboundState, error: str | None = None) -> OutboundRecord:
    return OutboundRecord(
        id=4,
        client_key="k",
        room="ops",
        sender=None,
        text="hi",
        silent=False,
        reply_to=None,
        created_at="t",
        state=state,
        chunks_total=2,
        platform_message_ids=(5, 6),
        error=error,
        finished_at=None,
    )


def test_stored_outcome_sent() -> None:
    assert stored_outcome(record("sent")) == {
        "id": 4,
        "room": "ops",
        "repeated": True,
        "platform_message_ids": [5, 6],
    }


@pytest.mark.parametrize(
    ("state", "code", "permanent", "message"),
    [
        ("pending", "busy", False, "outbound #4 with this client_key is still sending"),
        ("failed", "send_failed", True, "outbound #4 with this client_key ended failed: boom"),
        (
            "uncertain",
            "send_uncertain",
            True,
            "outbound #4 with this client_key ended uncertain: boom",
        ),
        (
            "interrupted",
            "send_uncertain",
            True,
            "outbound #4 with this client_key ended interrupted: boom",
        ),
    ],
)
def test_stored_outcome_errors(
    state: OutboundState, code: str, permanent: bool, message: str
) -> None:
    with pytest.raises(ProtocolError) as raised:
        stored_outcome(record(state, "boom"))
    assert (raised.value.code, raised.value.permanent, raised.value.message) == (
        code,
        permanent,
        message,
    )


def test_reply_target() -> None:
    room = serve_config(Path("/srv")).rooms["ops"]
    assert reply_target(room, None, None) == (None, [])
    assert reply_target(room, 1, inbound(1, "ops")) == (501, [])
    assert reply_target(room, 1, inbound(1, "general"))[0] is None


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"text": "hi"}, "room must be a non-empty string"),
        ({"room": "ops"}, "text must be a string"),
        ({"room": "ops", "text": "hi", "silent": "yes"}, "silent must be a boolean"),
        ({"room": "ops", "text": "hi", "silent": 0}, "silent must be a boolean"),
        ({"room": "ops", "text": "hi", "markdown": "yes"}, "markdown must be a boolean"),
        ({"room": "ops", "text": "hi", "markdown": 1}, "markdown must be a boolean"),
        ({"room": "ops", "text": "hi", "reply_to": True}, "reply_to must be an integer"),
        ({"room": "ops", "text": "hi", "sender": ""}, "sender must be a non-empty string"),
        ({"room": "ops", "text": "hi", "client_key": 5}, "client_key must be a non-empty string"),
        ({"room": "ops", "text": "hi", "colour": "red"}, "unknown field colour"),
    ],
)
def test_parse_send_rejects(fields: dict[str, Any], message: str) -> None:
    with pytest.raises(ProtocolError, match=message) as raised:
        parse_send(fields)
    assert raised.value.code == "bad_request"


def test_parse_send_full() -> None:
    fields = {
        "op": "send",
        "room": "ops",
        "text": "hi",
        "silent": True,
        "sender": "bob",
        "reply_to": 3,
        "client_key": "k",
        "markdown": True,
    }
    req = parse_send(fields)
    assert (req.silent, req.sender, req.reply_to, req.client_key, req.markdown) == (
        True,
        "bob",
        3,
        "k",
        True,
    )
    assert parse_send({"room": "ops", "text": "hi", "silent": None}).silent is False
    assert parse_send({"room": "ops", "text": "hi", "markdown": None}).markdown is False


def test_parse_pending() -> None:
    assert parse_pending({}) == (0.0, 100)
    assert parse_pending({"wait": 60, "limit": 1}) == (60.0, 1)
    for fields in ({"wait": 61}, {"wait": -1}, {"wait": True}, {"limit": 0}, {"limit": 101}):
        with pytest.raises(ProtocolError):
            parse_pending(fields)


def test_parse_ack() -> None:
    assert parse_ack({"ids": [1, 2]}) == [1, 2]
    for fields in ({}, {"ids": [1, "2"]}, {"ids": [True]}):
        with pytest.raises(ProtocolError, match="ids must be a list of integers"):
            parse_ack(fields)


def test_status_response_picks_today() -> None:
    config = serve_config(Path("/srv"))
    stored = {
        "channels": {},
        "pending_inbound": 0,
        "drops": {"2026-12-09": {"home": {"edited": 1}}, "2026-12-10": {"home": {"edited": 2}}},
        "outbound_problems": {},
    }
    result = status_response(stored, config, "2026-12-10")
    assert result["drops_today"] == {"home": {"edited": 2}}
    assert result["channels"]["home"]["update_offset"] == 0


def test_notice_key() -> None:
    room = serve_config(Path("/srv")).rooms["ops"]
    assert notice_key(Unsupported(1, room, 501, "photo", "g1")) == "g1"
    assert notice_key(Unsupported(1, room, 501, "photo", None)) == "message:501"


@sync
async def test_daily_prune_removes_old_rows(short_dir: Path) -> None:
    config = serve_config(short_dir)
    store = Store(short_dir / "prune.sqlite")
    store.record_inbound("home", accepted_update(), "2026-10-01T00:00:00Z")
    store.ack_inbound([1], "2026-10-01T00:00:00Z")
    sleeps: list[float] = []

    async def sleep_once(delay: float) -> None:
        sleeps.append(delay)
        if len(sleeps) > 1:
            raise asyncio.CancelledError

    server = Server(config, store, {}, Runtime(clock=lambda: NOW, sleep=sleep_once))
    with pytest.raises(asyncio.CancelledError):
        await server._prune_daily()
    assert sleeps == [86400.0, 86400.0]
    assert store.inbound_by_id(1) is None
    store.close()
