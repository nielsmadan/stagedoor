from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

from stagedoor.database import Database
from stagedoor.model import InboundMessage

SCHEMA_VERSION = 1

SCHEMA = """
CREATE TABLE delivery (
    inbound_id INTEGER PRIMARY KEY,
    room TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('sending', 'delivered', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TEXT,
    callboard_message_id TEXT,
    cursor_at_send TEXT,
    posted INTEGER NOT NULL DEFAULT 0,
    received_at TEXT,
    updated_at TEXT NOT NULL
);
CREATE INDEX delivery_callboard_message ON delivery (callboard_message_id);
CREATE TABLE cursor (
    "group" TEXT PRIMARY KEY,
    initialized INTEGER NOT NULL,
    last_message_id TEXT
);
CREATE TABLE reply_failures (
    callboard_message_id TEXT PRIMARY KEY,
    error TEXT NOT NULL,
    at TEXT NOT NULL
);
"""

UPSERT = (
    "INSERT INTO delivery (inbound_id, room, state, attempts, next_attempt_at, cursor_at_send, "
    "posted, received_at, updated_at) VALUES (:inbound_id, :room, :state, "
    "COALESCE(:attempts, 0), :next_attempt_at, :cursor_at_send, :posted, :received_at, :at) "
    "ON CONFLICT(inbound_id) DO UPDATE SET state = excluded.state, "
    "attempts = COALESCE(:attempts, attempts), next_attempt_at = excluded.next_attempt_at, "
    "cursor_at_send = CASE WHEN :posted THEN excluded.cursor_at_send ELSE cursor_at_send END, "
    "posted = MAX(posted, excluded.posted), received_at = excluded.received_at, "
    "updated_at = excluded.updated_at"
)

DeliveryState = Literal["sending", "delivered", "failed"]


@dataclass(frozen=True)
class Delivery:
    inbound_id: int
    room: str
    state: DeliveryState
    attempts: int
    next_attempt_at: str | None
    callboard_message_id: str | None
    cursor_at_send: str | None
    posted: bool
    received_at: str | None
    updated_at: str


@dataclass(frozen=True)
class Transition:
    state: DeliveryState
    attempts: int | None = None
    next_attempt_at: str | None = None
    cursor_at_send: str | None = None
    posted: bool = False


@dataclass(frozen=True)
class Cursor:
    group: str
    initialized: bool
    last_message_id: str | None


class RelayState(Database):
    def __init__(self, path: Path) -> None:
        super().__init__(path, SCHEMA, SCHEMA_VERSION, "relay state")

    def delivery(self, inbound_id: int) -> Delivery | None:
        row = self._conn.execute(
            "SELECT * FROM delivery WHERE inbound_id = ?", (inbound_id,)
        ).fetchone()
        return None if row is None else Delivery(**{**dict(row), "posted": bool(row["posted"])})

    def forget(self, inbound_id: int) -> None:
        with self._transaction() as conn:
            conn.execute("DELETE FROM delivery WHERE inbound_id = ?", (inbound_id,))

    def mark_sending(self, msg: InboundMessage, cursor_at_send: str | None, at: str) -> None:
        self._upsert(msg, Transition("sending", cursor_at_send=cursor_at_send, posted=True), at)

    def schedule_retry(
        self, msg: InboundMessage, attempts: int, next_attempt_at: str, at: str
    ) -> None:
        self._upsert(msg, Transition("sending", attempts, next_attempt_at), at)

    def mark_failed(self, msg: InboundMessage, attempts: int, at: str) -> None:
        self._upsert(msg, Transition("failed", attempts), at)

    def _upsert(self, msg: InboundMessage, transition: Transition, at: str) -> None:
        values = {
            **asdict(transition),
            "inbound_id": msg.id,
            "room": msg.room,
            "received_at": msg.received_at,
            "at": at,
        }
        with self._transaction() as conn:
            conn.execute(UPSERT, values)

    def mark_delivered(self, inbound_id: int, callboard_message_id: str | None, at: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE delivery SET state = 'delivered', attempts = attempts + 1, "
                "next_attempt_at = NULL, callboard_message_id = ?, updated_at = ? "
                "WHERE inbound_id = ?",
                (callboard_message_id, at, inbound_id),
            )

    def inbound_for_message(self, callboard_message_id: str) -> int | None:
        row = self._conn.execute(
            "SELECT inbound_id FROM delivery WHERE callboard_message_id = ?",
            (callboard_message_id,),
        ).fetchone()
        return None if row is None else int(row[0])

    def cursor(self, group: str) -> Cursor:
        row = self._conn.execute(
            'SELECT initialized, last_message_id FROM cursor WHERE "group" = ?', (group,)
        ).fetchone()
        if row is None:
            return Cursor(group, initialized=False, last_message_id=None)
        return Cursor(group, initialized=bool(row[0]), last_message_id=row[1])

    def set_cursor(self, group: str, last_message_id: str | None) -> None:
        with self._transaction() as conn:
            conn.execute(
                'INSERT INTO cursor ("group", initialized, last_message_id) VALUES (?, 1, ?) '
                'ON CONFLICT("group") DO UPDATE SET initialized = 1, '
                "last_message_id = excluded.last_message_id",
                (group, last_message_id),
            )

    def record_reply_failure(self, callboard_message_id: str, error: str, at: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "INSERT INTO reply_failures (callboard_message_id, error, at) VALUES (?, ?, ?) "
                "ON CONFLICT(callboard_message_id) DO UPDATE SET error = excluded.error, "
                "at = excluded.at",
                (callboard_message_id, error, at),
            )

    def touch(self, inbound_id: int, at: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE delivery SET updated_at = ? WHERE inbound_id = ?", (at, inbound_id)
            )

    def prune(self, before: str) -> int:
        with self._transaction() as conn:
            finished = conn.execute(
                "DELETE FROM delivery WHERE state IN ('delivered', 'failed') AND updated_at < ?",
                (before,),
            ).rowcount
            return (
                finished
                + conn.execute("DELETE FROM reply_failures WHERE at < ?", (before,)).rowcount
            )
