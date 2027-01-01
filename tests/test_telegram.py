import json
import logging
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import httpx
import pytest

from conftest import config_from, fixture, home_channel, sync, telegram_rooms
from stagedoor.config import Config, TelegramChannel
from stagedoor.model import OutboundRequest
from stagedoor.telegram import (
    CONTENT_KINDS,
    CONTROL_TOPIC_ID,
    Accepted,
    Dropped,
    TelegramClient,
    TelegramError,
    TopicProbe,
    Unsupported,
    classify_update,
    send_message_payloads,
    split_text,
)

TOKEN = "123456:FAKE-token-for-tests"  # noqa: S105 - fake fixture value

CONFIG: Config = config_from(
    {"channels": {"home": home_channel()}, "rooms": telegram_rooms()}, Path("/etc/stagedoor")
)
CHANNEL: TelegramChannel = CONFIG.channels["home"]


def classify(update: Mapping[str, Any]) -> Any:
    return classify_update(update, CHANNEL, CONFIG)


@pytest.mark.parametrize(
    ("name", "room", "text"),
    [
        ("topic_text", "ops", "hello topic"),
        ("general_text", "general", "hello general"),
        ("general_reply_thread", "general", "reply in general"),
    ],
)
def test_accepted(name: str, room: str, text: str) -> None:
    result = classify(fixture(name))
    assert isinstance(result, Accepted)
    assert result.room.name == room
    assert result.text == text
    assert result.sender_id == 111111111
    assert result.sender_name == "Alice Example"
    assert result.message_id == 501
    assert result.sent_at == "2025-12-10T10:00:00Z"


@pytest.mark.parametrize(
    ("extra", "suffix"),
    [
        ({"forward_origin": {"type": "user"}}, " (forwarded)"),
        ({"forward_date": 1765360000}, " (forwarded)"),
        ({"via_bot": {"id": 5, "is_bot": True}}, " (via bot)"),
    ],
)
def test_forwarded_and_via_bot_messages_are_marked(extra: dict[str, Any], suffix: str) -> None:
    update = fixture("topic_text")
    update["message"].update(extra)
    assert classify(update).sender_name == "Alice Example" + suffix


def test_sender_name_fallbacks() -> None:
    update = fixture("topic_text")
    update["message"]["from"] = {"id": 111111111, "is_bot": False}
    assert classify(update).sender_name == "user 111111111"
    update["message"]["from"] = {"id": 111111111, "is_bot": False, "first_name": "Alice"}
    assert classify(update).sender_name == "Alice"


@pytest.mark.parametrize(
    ("name", "reason", "chat_id", "topic_id", "sender_id"),
    [
        ("edited", "edited", None, None, None),
        ("bot_sender", "bot_sender", -1001234567890, 3, 999999999),
        ("anonymous_admin", "anonymous_admin", -1001234567890, 3, 888888888),
        ("foreign_chat", "unknown_chat", -1009999999999, None, 111111111),
        ("unknown_topic", "unknown_room", -1001234567890, 42, 111111111),
        ("send_only_room", "send_only_room", -1001234567890, 6, 111111111),
        ("topic_created", "service", -1001234567890, 3, 111111111),
        ("topic_edited", "service", -1001234567890, 3, 111111111),
        ("new_member", "service", -1001234567890, None, 111111111),
    ],
)
def test_dropped(
    name: str, reason: str, chat_id: int | None, topic_id: int | None, sender_id: int | None
) -> None:
    result = classify(fixture(name))
    assert result == Dropped(
        update_id=result.update_id,
        reason=reason,
        chat_id=chat_id,
        topic_id=topic_id,
        sender_id=sender_id,
    )


def test_not_a_message() -> None:
    result = classify({"update_id": 5, "callback_query": {"id": "x"}})
    assert result == Dropped(5, "not_a_message", None, None, None)


def test_unknown_chat_wins_over_sender_checks() -> None:
    update = fixture("foreign_chat")
    update["message"]["from"] = {"id": 333333333, "is_bot": True, "first_name": "Eve"}
    assert classify(update).reason == "unknown_chat"


def test_sender_not_allowed_wins_over_unknown_room() -> None:
    update = fixture("unknown_topic")
    update["message"]["from"] = {"id": 333333333, "is_bot": False, "first_name": "Eve"}
    assert classify(update).reason == "sender_not_allowed"


def test_sender_not_allowed() -> None:
    update = fixture("topic_text")
    update["message"]["from"] = {"id": 333333333, "is_bot": False, "first_name": "Eve"}
    assert classify(update) == Dropped(1001, "sender_not_allowed", -1001234567890, 3, 333333333)


def test_missing_sender_is_not_allowed() -> None:
    update = fixture("topic_text")
    del update["message"]["from"]
    assert classify(update) == Dropped(1001, "sender_not_allowed", -1001234567890, 3, None)


def test_send_only_room_text() -> None:
    update = fixture("send_only_room")
    update["message"]["text"] = "hello"
    assert classify(update).reason == "send_only_room"


def test_unsupported_photo_and_album() -> None:
    photo = classify(fixture("photo"))
    assert isinstance(photo, Unsupported)
    assert (photo.kind, photo.media_group_id, photo.room.name) == ("photo", None, "ops")
    album = classify(fixture("album_item"))
    assert isinstance(album, Unsupported)
    assert album.media_group_id == "1234567890123"
    assert album.message_id == 501


@pytest.mark.parametrize("kind", CONTENT_KINDS)
def test_every_content_kind_is_unsupported(kind: str) -> None:
    update = fixture("topic_text")
    del update["message"]["text"]
    update["message"][kind] = {}
    result = classify(update)
    assert isinstance(result, Unsupported)
    assert result.kind == kind


def test_content_in_send_only_room_is_dropped() -> None:
    update = fixture("photo")
    update["message"]["message_thread_id"] = 6
    assert classify(update).reason == "send_only_room"


@pytest.mark.parametrize(
    "mutate",
    [
        lambda m: m.pop("chat"),
        lambda m: m.update(text=42),
        lambda m: m.pop("message_id"),
        lambda m: m.update(date="yesterday"),
        lambda m: m.update(date=10**30),
        lambda m: m.update(chat=None),
        lambda m: m.update(message_id="501"),
        lambda m: m.update(date=True),
        lambda m: m["from"].update(id="111111111"),
    ],
)
def test_malformed(mutate: Callable[[dict[str, Any]], object]) -> None:
    update = fixture("topic_text")
    mutate(update["message"])
    assert classify(update) == Dropped(1001, "malformed", None, None, None)


@pytest.mark.parametrize(
    ("text", "limit", "expected"),
    [
        ("", 4096, []),
        ("a" * 4096, 4096, ["a" * 4096]),
        ("a" * 4097, 4096, ["a" * 4096, "a"]),
        ("abc\ndef", 5, ["abc", "def"]),
        ("abcdefgh\nij", 5, ["abcde", "fgh", "ij"]),
        ("\nabcdef", 3, ["\nab", "cde", "f"]),
        ("ab\n\ncd", 4, ["ab\n", "cd"]),
        ("\n\nabc", 3, ["abc"]),
        ("a\n\n\n\nb", 3, ["a\n\n", "\nb"]),
        ("  \n ", 4096, []),
    ],
)
def test_split_text(text: str, limit: int, expected: list[str]) -> None:
    assert split_text(text, limit) == expected


def test_split_text_long_line_without_newline() -> None:
    chunks = split_text("x" * 10000)
    assert [len(c) for c in chunks] == [4096, 4096, 1808]


def test_split_text_prefers_last_newline() -> None:
    text = "a" * 3000 + "\n" + "b" * 3000 + "\n" + "c" * 100
    chunks = split_text(text)
    assert chunks == ["a" * 3000, "b" * 3000 + "\n" + "c" * 100]


def test_split_text_never_empty_and_lossless() -> None:
    text = ("line\n" * 2000) + "tail"
    chunks = split_text(text, 100)
    assert all(chunks)
    assert all(len(c) <= 100 for c in chunks)
    assert "\n".join(chunks) == text


def test_split_text_never_whitespace_only() -> None:
    assert all(c.strip() for c in split_text("a" + "\n" * 50 + "b", 5))


def test_split_text_rejects_bad_limit() -> None:
    with pytest.raises(ValueError, match="limit"):
        split_text("a", 0)


def room(name: str) -> Any:
    return CONFIG.rooms[name]


def test_payload_loud_topic() -> None:
    req = OutboundRequest(room="ops", text="hi")
    assert send_message_payloads(CHANNEL, room("ops"), req, None) == [
        {"chat_id": -1001234567890, "message_thread_id": 3, "text": "hi"}
    ]


def test_payload_silent_general() -> None:
    req = OutboundRequest(room="general", text="hi", silent=True)
    assert send_message_payloads(CHANNEL, room("general"), req, None) == [
        {"chat_id": -1001234567890, "disable_notification": True, "text": "hi"}
    ]


def test_payload_reply_on_first_chunk_only() -> None:
    req = OutboundRequest(room="ops", text="a" * 5000, sender="bot")
    payloads = send_message_payloads(CHANNEL, room("ops"), req, 77)
    assert len(payloads) == 2
    assert payloads[0]["reply_parameters"] == {
        "message_id": 77,
        "allow_sending_without_reply": True,
    }
    assert "reply_parameters" not in payloads[1]
    assert payloads[0]["text"].startswith("bot: aaa")


def test_payload_prefix_pushes_over_limit() -> None:
    req = OutboundRequest(room="ops", text="a" * 4096, sender="bot")
    payloads = send_message_payloads(CHANNEL, room("ops"), req, None)
    assert [len(p["text"]) for p in payloads] == [4096, 5]
    assert "".join(p["text"] for p in payloads) == "bot: " + "a" * 4096


def test_payload_empty_text_has_no_payloads() -> None:
    req = OutboundRequest(room="ops", text="")
    assert send_message_payloads(CHANNEL, room("ops"), req, 5) == []


Handler = Callable[[httpx.Request], httpx.Response]


def client_for(handler: Handler) -> tuple[TelegramClient, httpx.AsyncClient]:
    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return TelegramClient(TOKEN, http), http


def ok(result: Any) -> httpx.Response:
    return httpx.Response(200, json={"ok": True, "result": result})


@sync
async def test_send_message_success() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return ok({"message_id": 88})

    client, http = client_for(handler)
    async with http:
        assert await client.send_message({"chat_id": 1, "text": "hi"}) == 88
    assert str(seen[0].url) == f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    assert json.loads(seen[0].content) == {"chat_id": 1, "text": "hi"}


@sync
async def test_get_updates_request_and_result() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return ok([{"update_id": 9}])

    client, http = client_for(handler)
    async with http:
        assert await client.get_updates(9) == [{"update_id": 9}]
    payload = json.loads(seen[0].content)
    assert payload == {"offset": 9, "timeout": 50, "allowed_updates": ["message"]}
    assert seen[0].extensions["timeout"]["read"] > payload["timeout"]


@sync
async def test_simple_methods() -> None:
    methods: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        methods.append(request.url.path.rsplit("/", 1)[-1])
        return ok({"id": 1})

    client, http = client_for(handler)
    async with http:
        assert await client.get_me() == {"id": 1}
        assert await client.get_chat(-100) == {"id": 1}
        assert await client.get_chat_member(-100, 5) == {"id": 1}
        assert await client.get_webhook_info() == {"id": 1}
    assert methods == ["getMe", "getChat", "getChatMember", "getWebhookInfo"]


@sync
async def test_create_forum_topic_success() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return ok({"message_thread_id": 42, "name": "alerts", "icon_color": 7322096})

    client, http = client_for(handler)
    async with http:
        result = await client.create_forum_topic(-100123, "alerts")
    assert result["message_thread_id"] == 42
    assert str(seen[0].url) == f"https://api.telegram.org/bot{TOKEN}/createForumTopic"
    assert json.loads(seen[0].content) == {"chat_id": -100123, "name": "alerts"}


@sync
async def test_create_forum_topic_missing_right_and_bad_result() -> None:
    body = {
        "ok": False,
        "error_code": 400,
        "description": "Bad Request: not enough rights to manage topics",
    }
    client, http = client_for(lambda _r: httpx.Response(400, json=body))
    async with http:
        with pytest.raises(TelegramError) as missing:
            await client.create_forum_topic(-100123, "alerts")
    assert (missing.value.status, missing.value.sent) == (400, False)
    assert "not enough rights" in str(missing.value)
    assert_token_absent(missing.value)

    bad_client, bad_http = client_for(lambda _r: ok({"name": "alerts"}))
    async with bad_http:
        with pytest.raises(TelegramError) as malformed:
            await bad_client.create_forum_topic(-100123, "alerts")
    assert malformed.value.sent is None
    assert_token_absent(malformed.value)


@sync
async def test_create_forum_topic_transport_error_hides_token() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout(f"timeout on {request.url}")

    client, http = client_for(handler)
    async with http:
        with pytest.raises(TelegramError) as info:
            await client.create_forum_topic(-100123, "alerts")
    assert (info.value.status, info.value.sent) == (None, None)
    assert_token_absent(info.value)


@sync
async def test_edit_forum_topic_posts_exact_payload() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return ok(True)

    client, http = client_for(handler)
    async with http:
        await client.edit_forum_topic(-100123, 7, "Ops Renamed")

    assert len(seen) == 1
    assert str(seen[0].url) == f"https://api.telegram.org/bot{TOKEN}/editForumTopic"
    assert json.loads(seen[0].content) == {
        "chat_id": -100123,
        "message_thread_id": 7,
        "name": "Ops Renamed",
    }


@pytest.mark.parametrize("result", [False, None, 1, {"ok": True}])
@sync
async def test_edit_forum_topic_rejects_non_true_result_as_uncertain(result: Any) -> None:
    client, http = client_for(lambda _request: ok(result))
    async with http:
        with pytest.raises(TelegramError) as info:
            await client.edit_forum_topic(-100123, 7, "Ops Renamed")
    assert info.value.sent is None
    assert_token_absent(info.value)


@sync
async def test_edit_forum_topic_refusal_and_uncertain_errors() -> None:
    refusal = httpx.Response(
        400,
        json={
            "ok": False,
            "error_code": 400,
            "description": "Bad Request: not enough rights to manage topics",
        },
    )
    client, http = client_for(lambda _request: refusal)
    async with http:
        with pytest.raises(TelegramError) as refused:
            await client.edit_forum_topic(-100123, 7, "Ops Renamed")
    assert (refused.value.status, refused.value.sent) == (400, False)
    assert_token_absent(refused.value)

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout(f"timed out {request.url}")

    client, http = client_for(timeout_handler)
    async with http:
        with pytest.raises(TelegramError) as uncertain:
            await client.edit_forum_topic(-100123, 7, "Ops Renamed")
    assert (uncertain.value.status, uncertain.value.sent) == (None, None)
    assert_token_absent(uncertain.value)


@sync
async def test_probe_forum_topic_pins_exact_payload_and_classifies_responses() -> None:
    seen: list[httpx.Request] = []
    responses = [
        httpx.Response(
            400,
            json={
                "ok": False,
                "error_code": 400,
                "description": "Bad Request: message thread not found",
            },
        ),
        httpx.Response(
            400,
            json={"ok": False, "error_code": 400, "description": "Bad Request: chat not found"},
        ),
        httpx.Response(
            429,
            json={
                "ok": False,
                "error_code": 429,
                "description": "Too Many Requests",
                "parameters": {"retry_after": 5},
            },
        ),
        ok([{"message_id": 99}]),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return responses.pop(0)

    client, http = client_for(handler)
    async with http:
        lost = await client.probe_forum_topic(-100123, CONTROL_TOPIC_ID)
        present = await client.probe_forum_topic(-100123, 7)
        limited = await client.probe_forum_topic(-100123, 8)
        unexpected_ok = await client.probe_forum_topic(-100123, 9)

    assert lost.state == "lost"
    assert present.state == "present"
    assert limited.state == "unknown"
    assert unexpected_ok == TopicProbe("unknown", "unexpected ok response from copyMessages probe")
    assert str(seen[1].url) == f"https://api.telegram.org/bot{TOKEN}/copyMessages"
    assert json.loads(seen[1].content) == {
        "chat_id": -100123,
        "message_thread_id": 7,
        "from_chat_id": 0,
        "message_ids": [1],
    }


@sync
async def test_probe_forum_topic_network_error_is_unknown_without_token() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"failed {request.url}")

    client, http = client_for(handler)
    async with http:
        probe = await client.probe_forum_topic(-100123, 7)
    assert probe.state == "unknown"
    assert probe.detail is not None
    assert "ConnectError" in probe.detail
    assert TOKEN not in probe.detail


def failing(response: httpx.Response) -> TelegramClient:
    client, _ = client_for(lambda _request: response)
    return client


async def raised(client: TelegramClient) -> TelegramError:
    with pytest.raises(TelegramError) as info:
        await client.send_message({"chat_id": 1, "text": "x"})
    return info.value


def assert_token_absent(exc: BaseException) -> None:
    assert TOKEN not in str(exc)
    assert TOKEN not in repr(exc)
    assert all(TOKEN not in str(a) for a in exc.args)
    assert exc.__cause__ is None
    assert exc.__context__ is None


@sync
async def test_rate_limited() -> None:
    body = {
        "ok": False,
        "error_code": 429,
        "description": "Too Many Requests: retry after 7",
        "parameters": {"retry_after": 7},
    }
    exc = await raised(failing(httpx.Response(429, json=body)))
    assert (exc.status, exc.retry_after, exc.sent) == (429, 7.0, False)
    assert_token_absent(exc)


@sync
async def test_bad_request() -> None:
    body = {"ok": False, "error_code": 400, "description": "Bad Request: chat not found"}
    exc = await raised(failing(httpx.Response(400, json=body)))
    assert (exc.status, exc.retry_after, exc.sent) == (400, None, False)
    assert "chat not found" in str(exc)
    assert_token_absent(exc)


@sync
async def test_server_error_is_uncertain() -> None:
    body = {"ok": False, "error_code": 500, "description": "Internal Server Error"}
    exc = await raised(failing(httpx.Response(500, json=body)))
    assert (exc.status, exc.sent) == (500, None)
    assert_token_absent(exc)


@sync
async def test_non_json_error_body() -> None:
    exc = await raised(failing(httpx.Response(502, text="<html>bad gateway</html>")))
    assert (exc.status, exc.sent) == (502, None)
    assert "HTTP 502" in str(exc)


@sync
async def test_ok_false_on_200() -> None:
    exc = await raised(failing(httpx.Response(200, json={"ok": False})))
    assert exc.status == 200
    assert exc.sent is None


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, text="not json"),
        httpx.Response(200, json=["ok"]),
        httpx.Response(200, json={"description": "no ok field"}),
        httpx.Response(302, text=""),
        httpx.Response(403, text="<html>proxy</html>"),
        httpx.Response(400, json={"ok": False, "description": "no error_code"}),
    ],
)
@sync
async def test_ambiguous_responses_are_uncertain(response: httpx.Response) -> None:
    assert (await raised(failing(response))).sent is None


@sync
async def test_ok_with_bad_result_is_uncertain() -> None:
    for result in (None, {}, {"message_id": "5"}, [1]):
        assert (await raised(failing(ok(result)))).sent is None


@sync
async def test_retry_after_bool_ignored() -> None:
    body = {"ok": False, "error_code": 429, "parameters": {"retry_after": True}}
    assert (await raised(failing(httpx.Response(429, json=body)))).retry_after is None


@sync
async def test_get_updates_and_simple_reject_wrong_shapes() -> None:
    client, http = client_for(lambda _request: ok({"a": 1}))
    async with http:
        with pytest.raises(TelegramError):
            await client.get_updates(0)
    client, http = client_for(lambda _request: ok(None))
    async with http:
        with pytest.raises(TelegramError):
            await client.get_me()


@sync
async def test_ok_false_through_other_methods() -> None:
    body = {"ok": False, "error_code": 401, "description": "Unauthorized"}
    client, http = client_for(lambda _request: httpx.Response(401, json=body))
    async with http:
        with pytest.raises(TelegramError) as polled:
            await client.get_updates(0)
        with pytest.raises(TelegramError) as simple:
            await client.get_me()
    assert (polled.value.status, simple.value.status) == (401, 401)


@sync
async def test_invalid_url_does_not_leak_token() -> None:
    bad_token = "123456:bad\ntoken"  # noqa: S105 - fake fixture value
    http = httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: ok({})))
    async with http:
        with pytest.raises(TelegramError) as info:
            await TelegramClient(bad_token, http).get_me()
    assert info.value.sent is None
    assert "bad" not in str(info.value)
    assert info.value.__cause__ is None
    assert info.value.__context__ is None


@pytest.mark.parametrize(
    ("error", "sent"),
    [
        (httpx.ConnectError("boom"), False),
        (httpx.ConnectTimeout("boom"), False),
        (httpx.PoolTimeout("boom"), False),
        (httpx.WriteError("boom"), None),
        (httpx.ReadTimeout("boom"), None),
        (httpx.RemoteProtocolError("boom"), None),
    ],
)
@sync
async def test_transport_errors(error: httpx.HTTPError, sent: bool | None) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise type(error)(f"failed for {request.url}")

    client, _ = client_for(handler)
    exc = await raised(client)
    assert exc.sent is sent
    assert exc.status is None
    assert_token_absent(exc)


@pytest.mark.parametrize(("level", "leaks"), [(logging.INFO, True), (logging.WARNING, False)])
@sync
async def test_httpx_logging_level_controls_token_leak(
    caplog: pytest.LogCaptureFixture, level: int, leaks: bool
) -> None:
    client, http = client_for(lambda _request: ok({"message_id": 1}))
    with caplog.at_level(level, logger="httpx"):
        async with http:
            await client.send_message({"chat_id": 1, "text": "x"})
    assert (TOKEN in caplog.text) is leaks
