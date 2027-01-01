import asyncio
import contextlib
import errno
import logging
import os
import signal
import sqlite3
import stat
import time
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import httpx

from stagedoor import __version__
from stagedoor.config import Config, ConfigError, Room, TelegramChannel, merged_env
from stagedoor.guards import is_int, is_number
from stagedoor.model import InboundMessage, OutboundRequest, inbound_to_json
from stagedoor.process import (
    EXIT_FAILED,
    EXIT_USAGE,
    acquire_lock,
    configure_logging,
    load_config_or_report,
    release_lock,
    say,
)
from stagedoor.protocol import (
    BUSY,
    INTERNAL,
    MAX_LINE,
    MAX_PENDING_LIMIT,
    MAX_PENDING_WAIT,
    REQUEST_DEADLINE,
    SEND_FAILED,
    SEND_UNCERTAIN,
    UNKNOWN_ROOM,
    ProtocolError,
    bad_request,
    decode,
    encode,
    error_response,
)
from stagedoor.store import FinishedState, OutboundRecord, Store
from stagedoor.telegram import (
    Accepted,
    Classified,
    Dropped,
    TelegramClient,
    TelegramError,
    Unsupported,
    classify_update,
    has_formatting,
    is_formatting_error,
    send_message_payloads,
)
from stagedoor.timing import backoff, day, iso, utc_now

log = logging.getLogger(__name__)

MAX_TEXT = 32768
SEND_BUDGET = 30.0
MIN_RETRY_DELAY = 1.0
BACKOFF_MIN = 1.0
BACKOFF_MAX = 60.0
TOO_MANY_REQUESTS = 429
FATAL_POLL_STATUSES = frozenset({401, 409})
SHUTDOWN_GRACE = 10.0
RETENTION = timedelta(days=30)
PRUNE_INTERVAL = 24 * 3600.0
NOTICE_TEXT = "Only text messages are supported for now."
SEND_FIELDS = frozenset({"room", "text", "silent", "sender", "reply_to", "client_key", "markdown"})


class TelegramAPI(Protocol):
    async def get_updates(self, offset: int) -> list[dict[str, Any]]: ...
    async def send_message(self, payload: Mapping[str, Any]) -> int: ...
    async def send_rich_message(self, payload: Mapping[str, Any]) -> int: ...


@dataclass(frozen=True)
class Runtime:
    clock: Callable[[], datetime] = utc_now
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep
    monotonic: Callable[[], float] = time.monotonic
    read_text: Callable[[Path], str] = Path.read_text
    make_client: Callable[[str, httpx.AsyncClient], TelegramAPI] = TelegramClient


def channel_tokens(config: Config, env: Mapping[str, str]) -> dict[str, str]:
    for channel in config.channels.values():
        if not env.get(channel.token_env):
            raise ConfigError(
                f"environment variable {channel.token_env} "
                f"(channels.{channel.name}.token_env) is not set"
            )
    return {name: env[channel.token_env] for name, channel in config.channels.items()}


def poll_delay(failures: int, error: TelegramError) -> float:
    if error.status in FATAL_POLL_STATUSES:
        return BACKOFF_MAX
    return max(backoff(failures, BACKOFF_MIN, BACKOFF_MAX), error.retry_after or 0.0)


def send_retry_delay(error: TelegramError, attempt: int, waited: float) -> float | None:
    if error.sent is not False:
        return None
    if error.status is not None and error.status != TOO_MANY_REQUESTS:
        return None
    raw = (
        error.retry_after
        if error.retry_after is not None
        else backoff(attempt, BACKOFF_MIN, BACKOFF_MAX)
    )
    delay = max(raw, MIN_RETRY_DELAY)
    return None if waited + delay > SEND_BUDGET else delay


def send_failure(error: TelegramError) -> tuple[FinishedState, ProtocolError]:
    if error.sent is None:
        return "uncertain", ProtocolError(
            SEND_UNCERTAIN, f"telegram may have received the message: {error}", permanent=True
        )
    if error.status is None or error.status == TOO_MANY_REQUESTS:
        return "retryable", ProtocolError(
            SEND_FAILED, str(error), permanent=False, retry_after=error.retry_after
        )
    return "failed", ProtocolError(SEND_FAILED, str(error), permanent=True)


def stored_outcome(record: OutboundRecord) -> dict[str, Any]:
    if record.state == "sent":
        return {
            "id": record.id,
            "room": record.room,
            "repeated": True,
            "platform_message_ids": list(record.platform_message_ids),
        }
    if record.state == "pending":
        raise ProtocolError(
            BUSY, f"outbound #{record.id} with this client_key is still sending", permanent=False
        )
    code = SEND_FAILED if record.state == "failed" else SEND_UNCERTAIN
    detail = f": {record.error}" if record.error else ""
    raise ProtocolError(
        code,
        f"outbound #{record.id} with this client_key ended {record.state}{detail}",
        permanent=True,
    )


def stored_request(record: OutboundRecord) -> OutboundRequest:
    return OutboundRequest(
        room=record.room,
        text=record.text,
        silent=record.silent,
        sender=record.sender,
        reply_to=record.reply_to,
        client_key=record.client_key,
        markdown=record.markdown,
    )


def reply_target(
    room: Room, reply_to: int | None, target: InboundMessage | None
) -> tuple[int | None, list[str]]:
    if reply_to is None:
        return None, []
    if target is None:
        return None, [f"reply_to #{reply_to} is unknown; sent without a reply"]
    if target.room != room.name:
        return None, [f"reply_to #{reply_to} is in room {target.room}; sent without a reply"]
    return target.platform_message_id, []


def _reject_unknown(fields: Mapping[str, Any], allowed: frozenset[str]) -> None:
    unknown = sorted(set(fields) - allowed - {"op"})
    if unknown:
        raise bad_request(f"unknown field {unknown[0]}")


def _optional_string(fields: Mapping[str, Any], key: str) -> str | None:
    value = fields.get(key)
    if value is not None and (not isinstance(value, str) or not value):
        raise bad_request(f"{key} must be a non-empty string")
    return value


def parse_send(fields: Mapping[str, Any]) -> OutboundRequest:
    _reject_unknown(fields, SEND_FIELDS)
    room = fields.get("room")
    if not isinstance(room, str) or not room:
        raise bad_request("room must be a non-empty string")
    text = fields.get("text")
    if not isinstance(text, str):
        raise bad_request("text must be a string")
    if not text.strip():
        raise bad_request("text is empty")
    if len(text) > MAX_TEXT:
        raise bad_request(f"text is longer than {MAX_TEXT} characters")
    silent = False if fields.get("silent") is None else fields["silent"]
    if not isinstance(silent, bool):
        raise bad_request("silent must be a boolean")
    reply_to = fields.get("reply_to")
    if reply_to is not None and not is_int(reply_to):
        raise bad_request("reply_to must be an integer")
    markdown = False if fields.get("markdown") is None else fields["markdown"]
    if not isinstance(markdown, bool):
        raise bad_request("markdown must be a boolean")
    return OutboundRequest(
        room=room,
        text=text,
        silent=silent,
        sender=_optional_string(fields, "sender"),
        reply_to=reply_to,
        client_key=_optional_string(fields, "client_key"),
        markdown=markdown,
    )


def parse_pending(fields: Mapping[str, Any]) -> tuple[float, int]:
    _reject_unknown(fields, frozenset({"wait", "limit"}))
    wait = fields.get("wait", 0)
    if not is_number(wait) or not 0 <= wait <= MAX_PENDING_WAIT:
        raise bad_request(f"wait must be a number from 0 to {MAX_PENDING_WAIT:g}")
    limit = fields.get("limit", MAX_PENDING_LIMIT)
    if not is_int(limit) or not 1 <= limit <= MAX_PENDING_LIMIT:
        raise bad_request(f"limit must be an integer from 1 to {MAX_PENDING_LIMIT}")
    return float(wait), limit


def parse_ack(fields: Mapping[str, Any]) -> list[int]:
    _reject_unknown(fields, frozenset({"ids"}))
    ids = fields.get("ids")
    if not isinstance(ids, list) or not all(is_int(i) for i in ids):
        raise bad_request("ids must be a list of integers")
    return ids


def parse_status(fields: Mapping[str, Any]) -> bool:
    _reject_unknown(fields, frozenset({"include_ids"}))
    include_ids = False if fields.get("include_ids") is None else fields["include_ids"]
    if not isinstance(include_ids, bool):
        raise bad_request("include_ids must be a boolean")
    return include_ids


def _format_last_drops(
    raw: Mapping[str, Mapping[str, Mapping[str, int | None]]], *, include_ids: bool
) -> dict[str, dict[str, dict[str, int | None]]]:
    if include_ids:
        return {
            channel: {
                reason: {
                    "topic_id": info.get("topic_id"),
                    "chat_id": info.get("chat_id"),
                    "sender_id": info.get("sender_id"),
                }
                for reason, info in reasons.items()
            }
            for channel, reasons in raw.items()
        }
    return {
        channel: {reason: {"topic_id": info.get("topic_id")} for reason, info in reasons.items()}
        for channel, reasons in raw.items()
    }


def status_response(
    stored: Mapping[str, Any], config: Config, today: str, *, include_ids: bool = False
) -> dict[str, Any]:
    empty = {"update_offset": 0, "last_poll_at": None, "last_error": None, "last_error_at": None}
    last_drops = stored.get("last_drops", {}).get(today, {})
    return {
        "version": __version__,
        "channels": {
            name: {**empty, **stored["channels"].get(name, {})} for name in config.channels
        },
        "pending_inbound": stored["pending_inbound"],
        "drops_today": stored["drops"].get(today, {}),
        "last_drops_today": _format_last_drops(last_drops, include_ids=include_ids),
        "outbound_problems": stored["outbound_problems"],
    }


def notice_key(item: Unsupported) -> str:
    return item.media_group_id if item.media_group_id is not None else f"message:{item.message_id}"


@dataclass(frozen=True)
class _Delivery:
    outbound_id: int
    room: Room
    req: OutboundRequest
    reply_to_message_id: int | None
    payloads: list[dict[str, Any]]
    already: Sequence[int]
    warnings: list[str]
    fallback_plain: bool


class Server:
    def __init__(
        self,
        config: Config,
        store: Store,
        clients: Mapping[str, TelegramAPI],
        runtime: Runtime,
    ) -> None:
        self._config = config
        self._store = store
        self._clients = clients
        self._rt = runtime
        self._inbound_ready = asyncio.Event()
        self._closing = False
        self._active: set[asyncio.Task[Any]] = set()
        self._poll_failures = dict.fromkeys(config.channels, 0)
        self._room_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._ops: dict[str, Callable[[Mapping[str, Any]], Awaitable[dict[str, Any]]]] = {
            "send": self._op_send,
            "inbound.pending": self._op_pending,
            "inbound.ack": self._op_ack,
            "status": self._op_status,
        }

    def _now(self) -> str:
        return iso(self._rt.clock())

    def _today(self) -> str:
        return day(self._rt.clock())

    async def run(self, stop: asyncio.Event) -> int:
        try:
            server = await self._listen()
        except OSError as exc:
            say(f"cannot listen on {self._config.socket}: {exc.strerror or exc}")
            return EXIT_FAILED
        tasks = [
            *(
                asyncio.create_task(self._supervise(name), name=f"poll-{name}")
                for name in self._config.channels
            ),
            asyncio.create_task(self._prune_daily(), name="prune"),
        ]
        log.info("serving %d channel(s) on %s", len(self._config.channels), self._config.socket)
        try:
            await stop.wait()
        finally:
            await self._shutdown(server, tasks)
        return 0

    async def _listen(self) -> asyncio.Server:
        path = self._config.socket
        if not path.parent.exists():
            path.parent.mkdir(mode=0o700, parents=True)
        with contextlib.suppress(FileNotFoundError):
            if not stat.S_ISSOCK(path.lstat().st_mode):
                raise OSError(errno.EEXIST, "the path exists and is not a socket")
            path.unlink()
        previous = os.umask(0o177)
        try:
            server = await asyncio.start_unix_server(
                self._connection, path=str(path), limit=MAX_LINE
            )
        finally:
            os.umask(previous)
        path.chmod(self._config.socket_mode)
        return server

    async def _shutdown(self, server: asyncio.Server, tasks: list[asyncio.Task[None]]) -> None:
        log.info("shutting down")
        self._closing = True
        server.close()
        self._inbound_ready.set()
        active = set(self._active)
        if active:
            await asyncio.wait(active, timeout=SHUTDOWN_GRACE)
        leftover = [*self._active, *tasks]
        for task in leftover:
            task.cancel()
        await asyncio.gather(*leftover, return_exceptions=True)
        await server.wait_closed()
        with contextlib.suppress(FileNotFoundError):
            self._config.socket.unlink()

    async def _prune_daily(self) -> None:
        while True:
            await self._rt.sleep(PRUNE_INTERVAL)
            try:
                removed = self._store.prune(iso(self._rt.clock() - RETENTION))
            except Exception:
                log.exception("prune failed")
            else:
                log.info("pruned %d old row(s)", removed)

    async def _supervise(self, name: str) -> None:
        while True:
            try:
                await self._poll_loop(name)
            except Exception as exc:
                delay = backoff(self._poll_failures[name], BACKOFF_MIN, BACKOFF_MAX)
                self._poll_failures[name] += 1
                log.exception("channel %s: poller crashed; restarting in %.0f s", name, delay)
                try:
                    self._store.note_poll(
                        name, self._now(), f"poller crashed: {type(exc).__name__}"
                    )
                except Exception:
                    log.exception("channel %s: could not record the crash", name)
                await self._rt.sleep(delay)

    async def _poll_loop(self, name: str) -> None:
        client = self._clients[name]
        while True:
            offset = self._store.update_offset(name)
            try:
                updates = await client.get_updates(offset)
            except TelegramError as exc:
                await self._poll_failed(name, exc)
                continue
            self._store.note_poll(name, self._now(), None)
            for update in updates:
                await self._handle_update(name, update)
            self._poll_failures[name] = 0

    async def _poll_failed(self, name: str, exc: TelegramError) -> None:
        self._store.note_poll(name, self._now(), str(exc))
        delay = poll_delay(self._poll_failures[name], exc)
        self._poll_failures[name] += 1
        level = logging.ERROR if exc.status in FATAL_POLL_STATUSES else logging.WARNING
        log.log(level, "channel %s: poll failed (%s); retrying in %.0f s", name, exc, delay)
        await self._rt.sleep(delay)

    async def _handle_update(self, name: str, update: Any) -> None:
        update_id = update.get("update_id") if isinstance(update, Mapping) else None
        if not is_int(update_id):
            raise TypeError("telegram update has no integer update_id")
        channel = self._config.channels[name]
        try:
            item = classify_update(update, channel, self._config)
            self._record(channel, item)
        except sqlite3.OperationalError:
            raise
        except Exception:
            log.exception("channel %s: update %d dropped as malformed", name, update_id)
            self._store.record_drop(
                name, Dropped(update_id, "malformed", None, None, None), self._today()
            )
            return
        if isinstance(item, Unsupported):
            await self._notify(channel, item)

    def _record(self, channel: TelegramChannel, item: Classified) -> None:
        if isinstance(item, Accepted):
            msg = self._store.record_inbound(channel.name, item, self._now())
            log.info("channel %s: inbound #%d stored for room %s", channel.name, msg.id, msg.room)
            self._inbound_ready.set()
            return
        if isinstance(item, Dropped):
            self._store.record_drop(channel.name, item, self._today())
            log.info(
                "channel %s: update %d dropped (%s)", channel.name, item.update_id, item.reason
            )
            return
        dropped = Dropped(
            item.update_id, f"unsupported:{item.kind}", channel.chat_id, item.room.topic_id, None
        )
        self._store.record_drop(channel.name, dropped, self._today())
        log.info("channel %s: update %d dropped (%s)", channel.name, item.update_id, dropped.reason)

    async def _notify(self, channel: TelegramChannel, item: Unsupported) -> None:
        try:
            if self._store.claim_notice(item.room.name, notice_key(item), self._now()):
                await self._send_notice(channel, item)
        except Exception:
            log.exception("room %s: could not send the text-only notice", item.room.name)

    async def _send_notice(self, channel: TelegramChannel, item: Unsupported) -> None:
        request = OutboundRequest(room=item.room.name, text=NOTICE_TEXT)
        try:
            for payload in send_message_payloads(channel, item.room, request, item.message_id):
                await self._clients[channel.name].send_message(payload)
        except TelegramError as exc:
            log.warning("room %s: could not send the text-only notice (%s)", item.room.name, exc)

    async def _connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        tracked = set() if task is None else {task}
        self._active |= tracked
        try:
            response = await self._read_and_respond(reader)
            writer.write(encode(response))
            await writer.drain()
        except ConnectionError as exc:
            log.debug("client went away: %s", exc)
        finally:
            self._active -= tracked
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()

    async def _read_and_respond(self, reader: asyncio.StreamReader) -> dict[str, Any]:
        try:
            line = await asyncio.wait_for(reader.readline(), REQUEST_DEADLINE)
        except ValueError:
            return error_response(bad_request(f"request line is longer than {MAX_LINE} bytes"))
        except TimeoutError:
            return error_response(bad_request(f"no request line within {REQUEST_DEADLINE:g} s"))
        if not line.strip():
            return error_response(bad_request("empty request"))
        return await self.respond(line)

    async def respond(self, line: bytes) -> dict[str, Any]:
        op: Any = None
        try:
            request = decode(line)
            op = request.get("op")
            handler = self._ops.get(op) if isinstance(op, str) else None
            if handler is None:
                raise bad_request(f"unknown op {op!r}")
            return {"ok": True, **await handler(request)}
        except ProtocolError as exc:
            return error_response(exc)
        except Exception:
            log.exception("request %r failed", op)
            return error_response(ProtocolError(INTERNAL, "internal error", permanent=False))

    async def _op_status(self, fields: Mapping[str, Any]) -> dict[str, Any]:
        include_ids = parse_status(fields)
        return status_response(
            self._store.status(), self._config, self._today(), include_ids=include_ids
        )

    async def _op_ack(self, fields: Mapping[str, Any]) -> dict[str, Any]:
        ids = parse_ack(fields)
        acked = self._store.ack_inbound(ids, self._now())
        log.info("acked %d of %d inbound message(s)", acked, len(ids))
        return {"acked": acked}

    async def _op_pending(self, fields: Mapping[str, Any]) -> dict[str, Any]:
        wait, limit = parse_pending(fields)
        deadline = self._rt.monotonic() + wait
        while True:
            self._inbound_ready.clear()
            messages = self._store.pending_inbound(limit)
            remaining = deadline - self._rt.monotonic()
            if messages or remaining <= 0 or self._closing:
                return {"messages": [inbound_to_json(m) for m in messages]}
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._inbound_ready.wait(), remaining)

    def _room(self, name: str) -> Room:
        room = self._config.rooms.get(name)
        if room is None:
            raise ProtocolError(UNKNOWN_ROOM, f"unknown room {name!r}", permanent=True)
        return room

    def _payloads(
        self, room: Room, req: OutboundRequest, *, force_plain: bool = False
    ) -> tuple[list[dict[str, Any]], int | None, list[str]]:
        channel = self._config.channels[room.channel]
        target = None if req.reply_to is None else self._store.inbound_by_id(req.reply_to)
        reply_to_message_id, warnings = reply_target(room, req.reply_to, target)
        for warning in warnings:
            log.warning("room %s: %s", room.name, warning)
        payloads = send_message_payloads(
            channel, room, req, reply_to_message_id, force_plain=force_plain
        )
        if req.markdown and not force_plain and payloads and "rich_message" not in payloads[0]:
            warning = (
                "message with sender label exceeds 32768 characters for rich Markdown; "
                "sent as plain text"
            )
            log.warning("room %s: %s", room.name, warning)
            warnings.append(warning)
        return payloads, reply_to_message_id, warnings

    async def _op_send(self, fields: Mapping[str, Any]) -> dict[str, Any]:
        req = parse_send(fields)
        room = self._room(req.room)
        record = None if req.client_key is None else self._store.outbound_by_key(req.client_key)
        if record is not None and record.state == "retryable":
            return await self._resume(record)
        if record is not None:
            log.info("outbound #%d: client_key repeated; returning the stored result", record.id)
            return {**stored_outcome(record), "warnings": []}
        payloads, reply_to_message_id, warnings = self._payloads(room, req)
        outbound_id = self._store.start_outbound(req, len(payloads), self._now())
        job = _Delivery(
            outbound_id=outbound_id,
            room=room,
            req=req,
            reply_to_message_id=reply_to_message_id,
            payloads=payloads,
            already=(),
            warnings=warnings,
            fallback_plain=False,
        )
        return await self._send(job)

    async def _resume(self, record: OutboundRecord) -> dict[str, Any]:
        req = stored_request(record)
        try:
            room = self._room(record.room)
            payloads, reply_to_message_id, warnings = self._payloads(
                room, req, force_plain=record.fallback_plain
            )
            if len(payloads) != record.chunks_total:
                raise ProtocolError(
                    SEND_FAILED,
                    f"outbound #{record.id} now splits into {len(payloads)} chunk(s) "
                    f"instead of {record.chunks_total}",
                    permanent=True,
                )
        except ProtocolError as exc:
            self._store.finish_outbound(record.id, "failed", exc.message, self._now())
            raise
        if record.fallback_plain:
            warnings.append("Telegram rejected formatting earlier; sent as plain text")
        self._store.reopen_outbound(record.id)
        log.info(
            "outbound #%d: client_key repeated; resuming after %d of %d chunk(s)",
            record.id,
            len(record.platform_message_ids),
            record.chunks_total,
        )
        job = _Delivery(
            outbound_id=record.id,
            room=room,
            req=req,
            reply_to_message_id=reply_to_message_id,
            payloads=payloads,
            already=record.platform_message_ids,
            warnings=warnings,
            fallback_plain=record.fallback_plain,
        )
        return await self._send(job)

    async def _send(self, job: _Delivery) -> dict[str, Any]:
        lock = self._room_locks[job.room.name]
        try:
            await lock.acquire()
        except asyncio.CancelledError:
            self._store.finish_outbound(
                job.outbound_id, "retryable", "cancelled before sending", self._now()
            )
            raise
        try:
            ids = await self._deliver(job, self._clients[job.room.channel])
        except Exception as exc:
            if not isinstance(exc, ProtocolError):
                self._store.finish_outbound(
                    job.outbound_id, "uncertain", "internal error", self._now()
                )
            raise
        finally:
            lock.release()
        return {
            "id": job.outbound_id,
            "room": job.room.name,
            "repeated": False,
            "platform_message_ids": ids,
            "warnings": job.warnings,
        }

    async def _deliver(self, job: _Delivery, client: TelegramAPI) -> list[int]:
        sent = list(job.already)
        payloads = job.payloads
        fallback_plain = job.fallback_plain
        attempt = 0
        waited = 0.0
        channel = self._config.channels[job.room.channel]
        while len(sent) < len(payloads):
            payload = payloads[len(sent)]
            try:
                message_id = await (
                    client.send_rich_message(payload)
                    if "rich_message" in payload
                    else client.send_message(payload)
                )
            except TelegramError as exc:
                if (
                    not fallback_plain
                    and not sent
                    and has_formatting(payload)
                    and is_formatting_error(exc, rich="rich_message" in payload)
                ):
                    payloads = send_message_payloads(
                        channel, job.room, job.req, job.reply_to_message_id, force_plain=True
                    )
                    self._store.switch_outbound_to_plain(job.outbound_id, len(payloads))
                    fallback_plain = True
                    job.warnings.append(f"Telegram rejected formatting ({exc}); sent as plain text")
                    log.warning(
                        "outbound #%d: formatting rejected (%s); "
                        "falling back to plain text (%d chunk(s))",
                        job.outbound_id,
                        exc,
                        len(payloads),
                    )
                    continue
                delay = send_retry_delay(exc, attempt, waited)
                if delay is None:
                    state, error = send_failure(exc)
                    self._store.finish_outbound(job.outbound_id, state, str(exc), self._now())
                    log.warning("outbound #%d %s: %s", job.outbound_id, state, exc)
                    raise error from None
                log.info("outbound #%d: retrying in %.0f s (%s)", job.outbound_id, delay, exc)
                await self._pause_before_retry(job.outbound_id, delay, str(exc))
                attempt += 1
                waited += delay
                continue
            self._store.add_outbound_chunk(job.outbound_id, message_id)
            sent.append(message_id)
        self._store.finish_outbound(job.outbound_id, "sent", None, self._now())
        log.info("outbound #%d sent in %d chunk(s)", job.outbound_id, len(sent))
        return sent

    async def _pause_before_retry(self, outbound_id: int, delay: float, reason: str) -> None:
        try:
            await self._rt.sleep(delay)
        except asyncio.CancelledError:
            self._store.finish_outbound(outbound_id, "retryable", reason, self._now())
            log.warning("outbound #%d retryable: cancelled while waiting to retry", outbound_id)
            raise


async def serve(
    config: Config, tokens: Mapping[str, str], runtime: Runtime, stop: asyncio.Event
) -> int:
    config.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = acquire_lock(config.state_dir / "serve.lock")
    if lock is None:
        say("another serve is running")
        return EXIT_FAILED
    try:
        store = Store(config.state_dir / "stagedoor.sqlite")
        try:
            now = runtime.clock()
            interrupted = store.interrupt_inflight(iso(now))
            if interrupted:
                log.warning("marked %d in-flight outbound message(s) interrupted", interrupted)
            store.prune(iso(now - RETENTION))
            async with httpx.AsyncClient() as http:
                clients = {
                    name: runtime.make_client(tokens[name], http) for name in config.channels
                }
                return await Server(config, store, clients, runtime).run(stop)
        finally:
            store.close()
    finally:
        release_lock(lock)


async def _serve_until_signal(config: Config, tokens: Mapping[str, str], runtime: Runtime) -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    signals = (signal.SIGTERM, signal.SIGINT)
    for sig in signals:
        loop.add_signal_handler(sig, stop.set)
    try:
        return await serve(config, tokens, runtime, stop)
    finally:
        for sig in signals:
            loop.remove_signal_handler(sig)


def main(config_path: Path | None, env: Mapping[str, str], runtime: Runtime | None = None) -> int:
    runtime = runtime or Runtime()
    configure_logging()
    config = load_config_or_report(config_path, env)
    if config is None:
        return EXIT_USAGE
    try:
        tokens = channel_tokens(config, merged_env(config, env, runtime.read_text))
    except ConfigError as exc:
        say(str(exc))
        return EXIT_USAGE
    return asyncio.run(_serve_until_signal(config, tokens, runtime))
