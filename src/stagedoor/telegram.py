import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

import httpx

from stagedoor.config import Config, Room, TelegramChannel, room_for
from stagedoor.guards import is_int, is_number
from stagedoor.model import OutboundRequest
from stagedoor.timing import iso

API_BASE = "https://api.telegram.org"
MESSAGE_LIMIT = 4096
RICH_MESSAGE_LIMIT = 32768
RICH_SENDER_ESCAPE_CHARS = frozenset("\\*_~`[]<>&$|=^")
ENTITY_ERROR_PHRASES: tuple[str, ...] = (
    "can't parse entities",
    "cannot parse entities",
    "failed to parse entities",
    "invalid entity",
    "bad entity",
    "wrong entity",
    "entity bounds",
    "entities_too_long",
)
RICH_ERROR_PHRASES: tuple[str, ...] = (
    "can't parse rich message",
    "cannot parse rich message",
    "can't parse rich_message",
    "cannot parse rich_message",
    "can't parse markdown",
    "cannot parse markdown",
    "can't parse html",
    "cannot parse html",
    "failed to parse rich message",
    "failed to parse rich_message",
    "failed to parse markdown",
    "failed to parse html",
    "invalid markdown",
    "invalid html",
    "invalid rich message",
    "invalid rich_message",
    "unsupported start tag",
    "unsupported end tag",
    "unsupported tag",
    "unsupported block",
    "unclosed tag",
    "unexpected end tag",
    "too many blocks",
    "rich message is invalid",
    "rich message is too long",
    "rich_message_invalid",
    "rich_message_markdown_invalid",
    "rich_message_too_big",
    "rich_message_too_long",
    "message is too long",
    "message_too_long",
)
ENTITY_END_ERROR_RE = re.compile(r"can(?:'t|not) find end of [^\n]*entity")
TOPIC_NAME_MAX = 128
CONTROL_TOPIC_ID = 2_147_483_647
PROBE_FROM_CHAT_ID = 0
PROBE_MESSAGE_IDS: tuple[int, ...] = (1,)
CONNECT_TIMEOUT = 10.0
SEND_READ_TIMEOUT = 30.0
POLL_MARGIN = 15.0
CLIENT_ERROR = 400
SERVER_ERROR = 500

TopicProbeState = Literal["present", "lost", "unknown"]


@dataclass(frozen=True)
class TopicProbe:
    state: TopicProbeState
    detail: str | None = None


CONTENT_KINDS: tuple[str, ...] = (
    "photo",
    "video",
    "voice",
    "audio",
    "document",
    "sticker",
    "animation",
    "video_note",
    "location",
    "venue",
    "contact",
    "poll",
    "dice",
    "story",
)


@dataclass(frozen=True)
class Accepted:
    update_id: int
    room: Room
    sender_id: int
    sender_name: str
    text: str
    message_id: int
    sent_at: str


@dataclass(frozen=True)
class Unsupported:
    update_id: int
    room: Room
    message_id: int
    kind: str
    media_group_id: str | None


@dataclass(frozen=True)
class Dropped:
    update_id: int
    reason: str
    chat_id: int | None
    topic_id: int | None
    sender_id: int | None


Classified = Accepted | Unsupported | Dropped


def _int(value: Any) -> int:
    if not is_int(value):
        raise TypeError("expected an integer")
    return value


def _opt_int(value: Any) -> int | None:
    return None if value is None else _int(value)


def _sender_name(sender: Mapping[str, Any]) -> str:
    parts = [sender.get("first_name"), sender.get("last_name")]
    name = " ".join(p for p in parts if isinstance(p, str) and p)
    return name or f"user {_int(sender['id'])}"


def _origin_suffix(msg: Mapping[str, Any]) -> str:
    if any(
        k in msg for k in ("forward_origin", "forward_date", "forward_from", "forward_from_chat")
    ):
        return " (forwarded)"
    return " (via bot)" if "via_bot" in msg else ""


def _iso_utc(timestamp: int) -> str:
    return iso(datetime.fromtimestamp(_int(timestamp), UTC))


def _first_content_kind(msg: Mapping[str, Any]) -> str | None:
    return next((k for k in CONTENT_KINDS if k in msg), None)


def _content(
    update_id: int, room: Room, msg: Mapping[str, Any], sender: Mapping[str, Any]
) -> Accepted | Unsupported | None:
    text = msg.get("text")
    if text is not None:
        if not isinstance(text, str):
            raise TypeError("text is not a string")
        return Accepted(
            update_id=update_id,
            room=room,
            sender_id=_int(sender["id"]),
            sender_name=_sender_name(sender) + _origin_suffix(msg),
            text=text,
            message_id=_int(msg["message_id"]),
            sent_at=_iso_utc(msg["date"]),
        )
    kind = _first_content_kind(msg)
    if kind is None:
        return None
    group = msg.get("media_group_id")
    return Unsupported(
        update_id=update_id,
        room=room,
        message_id=_int(msg["message_id"]),
        kind=kind,
        media_group_id=None if group is None else str(group),
    )


def _classify(update: Mapping[str, Any], channel: TelegramChannel, config: Config) -> Classified:
    update_id: int = update["update_id"]

    def drop(
        reason: str,
        chat_id: int | None = None,
        topic_id: int | None = None,
        sender_id: int | None = None,
    ) -> Dropped:
        return Dropped(update_id, reason, chat_id, topic_id, sender_id)

    msg = update.get("message")
    if msg is None:
        return drop("edited" if "edited_message" in update else "not_a_message")

    chat_id = _int(msg["chat"]["id"])
    sender: Mapping[str, Any] = msg.get("from") or {}
    sender_id = _opt_int(sender.get("id"))
    topic_id = _opt_int(msg.get("message_thread_id")) if msg.get("is_topic_message") else None

    def drop_here(reason: str) -> Dropped:
        return drop(reason, chat_id, topic_id, sender_id)

    sender_chat = msg.get("sender_chat")
    refusal = (
        "unknown_chat"
        if chat_id != channel.chat_id
        else "anonymous_admin"
        if sender_chat is not None and sender_chat.get("id") == chat_id
        else "bot_sender"
        if sender.get("is_bot")
        else "sender_not_allowed"
        if sender_id not in channel.allowed_user_ids
        else None
    )
    if refusal is not None:
        return drop_here(refusal)
    room = room_for(config, channel.name, chat_id, topic_id)
    if room is None:
        return drop_here("unknown_room")

    content = _content(update_id, room, msg, sender)
    if content is None:
        return drop_here("service")
    if room.bridge is None:
        return drop_here("send_only_room")
    return content


def classify_update(
    update: Mapping[str, Any], channel: TelegramChannel, config: Config
) -> Classified:
    try:
        return _classify(update, channel, config)
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError, OSError):
        return Dropped(
            update_id=update["update_id"],
            reason="malformed",
            chat_id=None,
            topic_id=None,
            sender_id=None,
        )


def split_text(text: str, limit: int = MESSAGE_LIMIT) -> list[str]:
    if limit < 1:
        raise ValueError("limit must be positive")
    chunks: list[str] = []
    rest = text
    while len(rest) > limit:
        cut = rest.rfind("\n", 1, limit + 1)
        if cut > 0:
            chunks.append(rest[:cut])
            rest = rest[cut + 1 :]
        else:
            chunks.append(rest[:limit])
            rest = rest[limit:]
    if rest:
        chunks.append(rest)
    return [chunk for chunk in chunks if chunk.strip()]


def utf16_len(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def has_formatting(payload: Mapping[str, Any]) -> bool:
    return "rich_message" in payload or "entities" in payload


def _format_rich_markdown(text: str, sender: str | None) -> str:
    if sender is None:
        return text
    single_line = " ".join(part.strip() for part in sender.splitlines() if part.strip())
    if not single_line:
        return text
    escaped = "".join(f"\\{ch}" if ch in RICH_SENDER_ESCAPE_CHARS else ch for ch in single_line)
    return f"**{escaped}:**\n\n{text}"


def _sender_bold_entity(first_text: str, sender: str) -> dict[str, Any] | None:
    label = f"{sender}:"
    prefix = (
        label
        if first_text.startswith(label)
        else first_text
        if label.startswith(first_text)
        else None
    )
    if prefix is None:
        return None
    length = utf16_len(prefix)
    return {"type": "bold", "offset": 0, "length": length} if length > 0 else None


def _attach_reply(payloads: list[dict[str, Any]], reply_to_message_id: int | None) -> None:
    if payloads and reply_to_message_id is not None:
        payloads[0]["reply_parameters"] = {
            "message_id": reply_to_message_id,
            "allow_sending_without_reply": True,
        }


def send_message_payloads(
    channel: TelegramChannel,
    room: Room,
    req: OutboundRequest,
    reply_to_message_id: int | None,
    *,
    force_plain: bool = False,
) -> list[dict[str, Any]]:
    base: dict[str, Any] = {"chat_id": channel.chat_id}
    if room.topic_id is not None:
        base["message_thread_id"] = room.topic_id
    if req.silent:
        base["disable_notification"] = True
    if req.markdown and not force_plain:
        if not req.text.strip():
            return []
        markdown = _format_rich_markdown(req.text, req.sender)
        if len(markdown) <= RICH_MESSAGE_LIMIT:
            payloads = [{**base, "rich_message": {"markdown": markdown}}]
            _attach_reply(payloads, reply_to_message_id)
            return payloads
    body = req.text if req.sender is None else f"{req.sender}: {req.text}"
    payloads = [{**base, "text": chunk} for chunk in split_text(body)]
    if payloads and req.sender is not None and not force_plain:
        entity = _sender_bold_entity(payloads[0]["text"], req.sender)
        if entity is not None:
            payloads[0]["entities"] = [entity]
    _attach_reply(payloads, reply_to_message_id)
    return payloads


class TelegramError(Exception):
    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        retry_after: float | None = None,
        sent: bool | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after
        self.sent = sent


def is_formatting_error(error: TelegramError, *, rich: bool = False) -> bool:
    if error.sent is not False or error.status != CLIENT_ERROR:
        return False
    lower = str(error).lower()
    if any(phrase in lower for phrase in ENTITY_ERROR_PHRASES):
        return True
    if ENTITY_END_ERROR_RE.search(lower) is not None:
        return True
    return rich and any(phrase in lower for phrase in RICH_ERROR_PHRASES)


def _transport_error(exc: httpx.HTTPError | httpx.InvalidURL) -> TelegramError:
    never_sent = isinstance(exc, httpx.ConnectError | httpx.ConnectTimeout | httpx.PoolTimeout)
    return TelegramError(
        f"telegram request failed: {type(exc).__name__}", sent=False if never_sent else None
    )


def _result(response: httpx.Response) -> Any:
    try:
        body = response.json()
    except ValueError:
        body = None
    if isinstance(body, dict) and body.get("ok") is True:
        return body.get("result")
    status = response.status_code
    description = body.get("description") if isinstance(body, dict) else None
    params = body.get("parameters") if isinstance(body, dict) else None
    code = body.get("error_code") if isinstance(body, dict) else None
    well_formed = isinstance(body, dict) and body.get("ok") is False and is_int(code)
    if is_int(code):
        status = code
    definitive_client_error = (
        well_formed and response.status_code == status and CLIENT_ERROR <= status < SERVER_ERROR
    )
    retry_after = params.get("retry_after") if isinstance(params, dict) else None
    detail = description if isinstance(description, str) else f"HTTP {response.status_code}"
    return TelegramError(
        f"telegram error {status}: {detail}",
        status=status,
        retry_after=float(retry_after) if is_number(retry_after) else None,
        sent=False if definitive_client_error else None,
    )


class TelegramClient:
    def __init__(self, token: str, http: httpx.AsyncClient, poll_timeout: int = 50) -> None:
        self._token = token
        self._http = http
        self._poll_timeout = poll_timeout

    async def _call(self, method: str, payload: Mapping[str, Any], timeout: httpx.Timeout) -> Any:
        url = f"{API_BASE}/bot{self._token}/{method}"
        failure: TelegramError | None = None
        try:
            response = await self._http.post(url, json=dict(payload), timeout=timeout)
        except (httpx.HTTPError, httpx.InvalidURL) as exc:
            failure = _transport_error(exc)
        if failure is not None:
            raise failure
        result = _result(response)
        if isinstance(result, TelegramError):
            raise result
        return result

    async def get_updates(self, offset: int) -> list[dict[str, Any]]:
        timeout = httpx.Timeout(self._poll_timeout + POLL_MARGIN)
        payload = {
            "offset": offset,
            "timeout": self._poll_timeout,
            "allowed_updates": ["message"],
        }
        result = await self._call("getUpdates", payload, timeout)
        if not isinstance(result, list):
            raise TelegramError("telegram getUpdates result is not a list")
        return result

    async def _send(self, method: str, payload: Mapping[str, Any]) -> int:
        timeout = httpx.Timeout(SEND_READ_TIMEOUT, connect=CONNECT_TIMEOUT)
        result = await self._call(method, payload, timeout)
        message_id = result.get("message_id") if isinstance(result, dict) else None
        if not is_int(message_id):
            raise TelegramError(f"telegram {method} result has no message_id", sent=None)
        return message_id

    async def send_message(self, payload: Mapping[str, Any]) -> int:
        return await self._send("sendMessage", payload)

    async def send_rich_message(self, payload: Mapping[str, Any]) -> int:
        return await self._send("sendRichMessage", payload)

    async def _simple(self, method: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        timeout = httpx.Timeout(SEND_READ_TIMEOUT, connect=CONNECT_TIMEOUT)
        result = await self._call(method, payload, timeout)
        if not isinstance(result, dict):
            raise TelegramError(f"telegram {method} result is not an object")
        return result

    async def get_me(self) -> dict[str, Any]:
        return await self._simple("getMe", {})

    async def get_chat(self, chat_id: int) -> dict[str, Any]:
        return await self._simple("getChat", {"chat_id": chat_id})

    async def get_chat_member(self, chat_id: int, user_id: int) -> dict[str, Any]:
        return await self._simple("getChatMember", {"chat_id": chat_id, "user_id": user_id})

    async def get_webhook_info(self) -> dict[str, Any]:
        return await self._simple("getWebhookInfo", {})

    async def create_forum_topic(self, chat_id: int, name: str) -> dict[str, Any]:
        timeout = httpx.Timeout(SEND_READ_TIMEOUT, connect=CONNECT_TIMEOUT)
        result = await self._call("createForumTopic", {"chat_id": chat_id, "name": name}, timeout)
        if not isinstance(result, dict) or not is_int(result.get("message_thread_id")):
            raise TelegramError(
                "telegram createForumTopic result has no message_thread_id", sent=None
            )
        return result

    async def edit_forum_topic(self, chat_id: int, topic_id: int, name: str) -> None:
        timeout = httpx.Timeout(SEND_READ_TIMEOUT, connect=CONNECT_TIMEOUT)
        result = await self._call(
            "editForumTopic",
            {"chat_id": chat_id, "message_thread_id": topic_id, "name": name},
            timeout,
        )
        if result is not True:
            raise TelegramError("telegram editForumTopic did not return true", sent=None)

    async def probe_forum_topic(self, chat_id: int, topic_id: int) -> TopicProbe:
        # Undocumented Bot API check order: copyMessages validates message_thread_id before from_chat_id=0.
        payload = {
            "chat_id": chat_id,
            "message_thread_id": topic_id,
            "from_chat_id": PROBE_FROM_CHAT_ID,
            "message_ids": list(PROBE_MESSAGE_IDS),
        }
        timeout = httpx.Timeout(SEND_READ_TIMEOUT, connect=CONNECT_TIMEOUT)
        try:
            await self._call("copyMessages", payload, timeout)
        except TelegramError as exc:
            return classify_topic_probe_error(exc)
        return TopicProbe("unknown", "unexpected ok response from copyMessages probe")


def classify_topic_probe_error(error: TelegramError) -> TopicProbe:
    detail = str(error)
    lower = detail.lower()
    if error.status == CLIENT_ERROR and "message thread not found" in lower:
        return TopicProbe("lost", detail)
    if error.status == CLIENT_ERROR and "chat not found" in lower:
        return TopicProbe("present", detail)
    return TopicProbe("unknown", detail)
