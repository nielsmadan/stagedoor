import json
import sqlite3
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from stagedoor.database import Database
from stagedoor.model import InboundMessage, OutboundRequest
from stagedoor.telegram import Accepted, Dropped

SCHEMA_VERSION = 2

SCHEMA = """
CREATE TABLE inbound (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    update_id INTEGER NOT NULL,
    channel TEXT NOT NULL,
    room TEXT NOT NULL,
    sender_id INTEGER NOT NULL,
    sender_name TEXT NOT NULL,
    text TEXT NOT NULL,
    platform_message_id INTEGER NOT NULL,
    sent_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    delivered_at TEXT,
    UNIQUE (channel, update_id)
);
CREATE INDEX inbound_pending ON inbound (id) WHERE delivered_at IS NULL;
CREATE TABLE outbound (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    client_key TEXT UNIQUE,
    room TEXT NOT NULL,
    sender TEXT,
    text TEXT NOT NULL,
    silent INTEGER NOT NULL,
    reply_to INTEGER,
    markdown INTEGER NOT NULL DEFAULT 0,
    fallback_plain INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    state TEXT NOT NULL CHECK (
        state IN ('pending', 'sent', 'retryable', 'failed', 'uncertain', 'interrupted')
    ),
    chunks_total INTEGER NOT NULL,
    platform_message_ids TEXT NOT NULL,
    error TEXT,
    finished_at TEXT
);
CREATE TABLE channel_state (
    channel TEXT PRIMARY KEY,
    update_offset INTEGER NOT NULL DEFAULT 0,
    last_poll_at TEXT,
    last_error TEXT,
    last_error_at TEXT
);
CREATE TABLE drop_counts (
    channel TEXT NOT NULL,
    reason TEXT NOT NULL,
    day TEXT NOT NULL,
    count INTEGER NOT NULL,
    last_chat_id INTEGER,
    last_topic_id INTEGER,
    last_sender_id INTEGER,
    PRIMARY KEY (channel, reason, day)
);
CREATE TABLE notices (
    room TEXT NOT NULL,
    media_group_id TEXT NOT NULL,
    at TEXT NOT NULL,
    PRIMARY KEY (room, media_group_id)
);
"""

FinishedState = Literal["sent", "retryable", "failed", "uncertain", "interrupted"]
OutboundState = Literal["pending"] | FinishedState
OUTBOUND_PROBLEM_STATES: tuple[FinishedState, ...] = (
    "retryable",
    "failed",
    "uncertain",
    "interrupted",
)
FINISHED_STATES: tuple[FinishedState, ...] = ("sent", *OUTBOUND_PROBLEM_STATES)


@dataclass(frozen=True)
class OutboundRecord:
    id: int
    client_key: str | None
    room: str
    sender: str | None
    text: str
    silent: bool
    reply_to: int | None
    created_at: str
    state: OutboundState
    chunks_total: int
    platform_message_ids: tuple[int, ...]
    error: str | None
    finished_at: str | None
    markdown: bool = False
    fallback_plain: bool = False


def _inbound(row: sqlite3.Row) -> InboundMessage:
    return InboundMessage(
        id=row["id"],
        channel=row["channel"],
        room=row["room"],
        sender_id=row["sender_id"],
        sender_name=row["sender_name"],
        text=row["text"],
        platform_message_id=row["platform_message_id"],
        sent_at=row["sent_at"],
        received_at=row["received_at"],
    )


def _outbound(row: sqlite3.Row) -> OutboundRecord:
    return OutboundRecord(
        id=row["id"],
        client_key=row["client_key"],
        room=row["room"],
        sender=row["sender"],
        text=row["text"],
        silent=bool(row["silent"]),
        reply_to=row["reply_to"],
        created_at=row["created_at"],
        state=row["state"],
        chunks_total=row["chunks_total"],
        platform_message_ids=tuple(json.loads(row["platform_message_ids"])),
        error=row["error"],
        finished_at=row["finished_at"],
        markdown=bool(row["markdown"]),
        fallback_plain=bool(row["fallback_plain"]),
    )


class Store(Database):
    def __init__(self, path: Path) -> None:
        super().__init__(path, SCHEMA, SCHEMA_VERSION, "store")
        try:
            if self._conn.execute("PRAGMA user_version").fetchone()[0] == 1:
                with self._transaction() as conn:
                    conn.execute(
                        "ALTER TABLE outbound ADD COLUMN markdown INTEGER NOT NULL DEFAULT 0"
                    )
                    conn.execute(
                        "ALTER TABLE outbound ADD COLUMN fallback_plain INTEGER NOT NULL DEFAULT 0"
                    )
                    conn.execute("PRAGMA user_version = 2")
        except BaseException:
            self._conn.close()
            raise

    @staticmethod
    def _set_offset(conn: sqlite3.Connection, channel: str, update_id: int) -> None:
        conn.execute(
            "INSERT INTO channel_state (channel, update_offset) VALUES (?, ?) "
            "ON CONFLICT(channel) DO UPDATE SET "
            "update_offset = MAX(update_offset, excluded.update_offset)",
            (channel, update_id + 1),
        )

    def record_inbound(self, channel: str, accepted: Accepted, received_at: str) -> InboundMessage:
        with self._transaction() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO inbound (update_id, channel, room, sender_id, "
                "sender_name, text, platform_message_id, sent_at, received_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    accepted.update_id,
                    channel,
                    accepted.room.name,
                    accepted.sender_id,
                    accepted.sender_name,
                    accepted.text,
                    accepted.message_id,
                    accepted.sent_at,
                    received_at,
                ),
            )
            self._set_offset(conn, channel, accepted.update_id)
            row = conn.execute(
                "SELECT * FROM inbound WHERE channel = ? AND update_id = ?",
                (channel, accepted.update_id),
            ).fetchone()
        return _inbound(row)

    def record_drop(self, channel: str, dropped: Dropped, day: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "INSERT INTO drop_counts (channel, reason, day, count, last_chat_id, "
                "last_topic_id, last_sender_id) VALUES (?, ?, ?, 1, ?, ?, ?) "
                "ON CONFLICT(channel, reason, day) DO UPDATE SET count = count + 1, "
                "last_chat_id = excluded.last_chat_id, "
                "last_topic_id = excluded.last_topic_id, "
                "last_sender_id = excluded.last_sender_id",
                (
                    channel,
                    dropped.reason,
                    day,
                    dropped.chat_id,
                    dropped.topic_id,
                    dropped.sender_id,
                ),
            )
            self._set_offset(conn, channel, dropped.update_id)

    def update_offset(self, channel: str) -> int:
        row = self._conn.execute(
            "SELECT update_offset FROM channel_state WHERE channel = ?", (channel,)
        ).fetchone()
        return 0 if row is None else int(row[0])

    def pending_inbound(self, limit: int) -> list[InboundMessage]:
        rows = self._conn.execute(
            "SELECT * FROM inbound WHERE delivered_at IS NULL ORDER BY id LIMIT ?",
            (limit,),
        ).fetchall()
        return [_inbound(row) for row in rows]

    def ack_inbound(self, ids: Sequence[int], at: str) -> int:
        with self._transaction() as conn:
            return sum(
                conn.execute(
                    "UPDATE inbound SET delivered_at = ? WHERE id = ? AND delivered_at IS NULL",
                    (at, id_),
                ).rowcount
                for id_ in ids
            )

    def inbound_by_id(self, id: int) -> InboundMessage | None:
        row = self._conn.execute("SELECT * FROM inbound WHERE id = ?", (id,)).fetchone()
        return None if row is None else _inbound(row)

    def outbound_by_key(self, client_key: str) -> OutboundRecord | None:
        row = self._conn.execute(
            "SELECT * FROM outbound WHERE client_key = ?", (client_key,)
        ).fetchone()
        return None if row is None else _outbound(row)

    def start_outbound(self, req: OutboundRequest, chunks_total: int, at: str) -> int:
        with self._transaction() as conn:
            cursor = conn.execute(
                "INSERT INTO outbound (client_key, room, sender, text, silent, reply_to, "
                "markdown, fallback_plain, created_at, state, chunks_total, platform_message_ids) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, 'pending', ?, '[]')",
                (
                    req.client_key,
                    req.room,
                    req.sender,
                    req.text,
                    int(req.silent),
                    req.reply_to,
                    int(req.markdown),
                    at,
                    chunks_total,
                ),
            )
        assert cursor.lastrowid is not None  # noqa: S101 - set after INSERT
        return cursor.lastrowid

    def switch_outbound_to_plain(self, id: int, chunks_total: int) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE outbound SET fallback_plain = 1, chunks_total = ? "
                "WHERE id = ? AND state = 'pending' AND platform_message_ids = '[]'",
                (chunks_total, id),
            )

    def add_outbound_chunk(self, id: int, platform_message_id: int) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE outbound SET platform_message_ids = "
                "json_insert(platform_message_ids, '$[#]', ?) WHERE id = ?",
                (platform_message_id, id),
            )

    def finish_outbound(self, id: int, state: FinishedState, error: str | None, at: str) -> None:
        if state not in FINISHED_STATES:
            raise ValueError(f"invalid finished outbound state: {state!r}")
        with self._transaction() as conn:
            conn.execute(
                "UPDATE outbound SET state = ?, error = ?, finished_at = ? WHERE id = ?",
                (state, error, at, id),
            )

    def reopen_outbound(self, id: int) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE outbound SET state = 'pending', error = NULL, finished_at = NULL "
                "WHERE id = ? AND state = 'retryable'",
                (id,),
            )

    def interrupt_inflight(self, at: str) -> int:
        with self._transaction() as conn:
            return conn.execute(
                "UPDATE outbound SET state = 'interrupted', finished_at = ? "
                "WHERE state = 'pending'",
                (at,),
            ).rowcount

    def claim_notice(self, room: str, media_group_id: str, at: str) -> bool:
        with self._transaction() as conn:
            return (
                conn.execute(
                    "INSERT OR IGNORE INTO notices (room, media_group_id, at) VALUES (?, ?, ?)",
                    (room, media_group_id, at),
                ).rowcount
                == 1
            )

    def note_poll(self, channel: str, at: str, error: str | None) -> None:
        with self._transaction() as conn:
            conn.execute(
                "INSERT INTO channel_state (channel, last_poll_at, last_error, last_error_at) "
                "VALUES (?, ?, ?, ?) ON CONFLICT(channel) DO UPDATE SET "
                "last_poll_at = excluded.last_poll_at, "
                "last_error = excluded.last_error, "
                "last_error_at = COALESCE(excluded.last_error_at, last_error_at)",
                (channel, at, error, at if error is not None else None),
            )

    def prune(self, before: str) -> int:
        with self._transaction() as conn:
            statements = (
                ("DELETE FROM inbound WHERE delivered_at IS NOT NULL AND delivered_at < ?", before),
                (
                    (
                        "DELETE FROM outbound WHERE state != 'pending' "
                        "AND finished_at IS NOT NULL AND finished_at < ?"
                    ),
                    before,
                ),
                ("DELETE FROM drop_counts WHERE day < ?", before[:10]),
                ("DELETE FROM notices WHERE at < ?", before),
            )
            return sum(conn.execute(sql, (arg,)).rowcount for sql, arg in statements)

    def status(self) -> dict[str, Any]:
        conn = self._conn
        channels = {
            row["channel"]: {
                "update_offset": row["update_offset"],
                "last_poll_at": row["last_poll_at"],
                "last_error": row["last_error"],
                "last_error_at": row["last_error_at"],
            }
            for row in conn.execute("SELECT * FROM channel_state ORDER BY channel")
        }
        drops: dict[str, dict[str, dict[str, int]]] = {}
        last_drops: dict[str, dict[str, dict[str, dict[str, int | None]]]] = {}
        for row in conn.execute(
            "SELECT channel, reason, day, count, last_chat_id, last_topic_id, last_sender_id "
            "FROM drop_counts"
        ):
            drops.setdefault(row["day"], {}).setdefault(row["channel"], {})[row["reason"]] = row[
                "count"
            ]
            last_drops.setdefault(row["day"], {}).setdefault(row["channel"], {})[row["reason"]] = {
                "chat_id": row["last_chat_id"],
                "topic_id": row["last_topic_id"],
                "sender_id": row["last_sender_id"],
            }
        problems = {
            row["state"]: row["n"]
            for row in conn.execute(
                "SELECT state, COUNT(*) AS n FROM outbound "
                "WHERE state IN (?, ?, ?, ?) GROUP BY state",
                OUTBOUND_PROBLEM_STATES,
            )
        }
        with closing(conn.execute("SELECT COUNT(*) FROM inbound WHERE delivered_at IS NULL")) as c:
            pending = c.fetchone()[0]
        return {
            "schema_version": SCHEMA_VERSION,
            "channels": channels,
            "pending_inbound": pending,
            "drops": drops,
            "last_drops": last_drops,
            "outbound_problems": problems,
        }
