import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from stagedoor.database import Database
from stagedoor.model import InboundMessage

SCHEMA_VERSION = 2

THREAD_CURSOR_SCHEMA = """CREATE TABLE thread_cursor (
    "group" TEXT PRIMARY KEY,
    initialized INTEGER NOT NULL,
    last_message_id TEXT,
    scan_message TEXT
);"""

REPLY_DISPOSITION_SCHEMA = """CREATE TABLE reply_disposition (
    "group" TEXT NOT NULL,
    message_id TEXT NOT NULL,
    PRIMARY KEY ("group", message_id)
);"""

SCHEMA = f"""
CREATE TABLE delivery (
    inbound_id INTEGER PRIMARY KEY,
    room TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('sending', 'delivered', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TEXT,
    callboard_message_id TEXT,
    cursor_at_send TEXT,
    posted INTEGER NOT NULL DEFAULT 0,
    recovery_started_at TEXT,
    received_at TEXT,
    updated_at TEXT NOT NULL
);
CREATE INDEX delivery_callboard_message ON delivery (callboard_message_id);
CREATE INDEX delivery_pending_post ON delivery (room) WHERE state = 'sending' AND posted = 1;
CREATE TABLE cursor (
    "group" TEXT PRIMARY KEY,
    initialized INTEGER NOT NULL,
    last_message_id TEXT
);
{THREAD_CURSOR_SCHEMA}
{REPLY_DISPOSITION_SCHEMA}
CREATE TABLE reply_failures (
    callboard_message_id TEXT PRIMARY KEY,
    error TEXT NOT NULL,
    at TEXT NOT NULL
);
"""

UPSERT = (
    "INSERT INTO delivery (inbound_id, room, state, attempts, next_attempt_at, cursor_at_send, "
    "posted, recovery_started_at, received_at, updated_at) VALUES (:inbound_id, :room, :state, "
    "COALESCE(:attempts, 0), :next_attempt_at, :cursor_at_send, :posted, "
    "CASE WHEN :posted THEN :at ELSE NULL END, :received_at, :at) "
    "ON CONFLICT(inbound_id) DO UPDATE SET state = excluded.state, "
    "attempts = COALESCE(:attempts, attempts), next_attempt_at = excluded.next_attempt_at, "
    "cursor_at_send = CASE WHEN :posted THEN excluded.cursor_at_send ELSE cursor_at_send END, "
    "posted = MAX(posted, excluded.posted), "
    "recovery_started_at = COALESCE(recovery_started_at, excluded.recovery_started_at), "
    "received_at = excluded.received_at, "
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
    recovery_started_at: str | None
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
        if self._conn.execute("PRAGMA user_version").fetchone()[0] == 1:
            with self._transaction() as conn:
                conn.execute("ALTER TABLE delivery ADD COLUMN recovery_started_at TEXT")
                conn.execute(
                    "UPDATE delivery SET recovery_started_at = updated_at WHERE posted = 1"
                )
                conn.execute(THREAD_CURSOR_SCHEMA)
                conn.execute(REPLY_DISPOSITION_SCHEMA)
                conn.execute(
                    "CREATE INDEX delivery_pending_post ON delivery (room) "
                    "WHERE state = 'sending' AND posted = 1"
                )
                conn.execute(
                    'INSERT INTO thread_cursor ("group", initialized, last_message_id) '
                    'SELECT "group", initialized, last_message_id FROM cursor'
                )
                conn.execute("PRAGMA user_version = 2")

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

    def inbound_for_message(self, callboard_message_id: str, room: str) -> int | None:
        row = self._conn.execute(
            "SELECT inbound_id FROM delivery WHERE callboard_message_id = ? "
            "AND state = 'delivered' AND room = ?",
            (callboard_message_id, room),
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

    def initialize_cursors(self, group: str, main: str | None, thread: str | None) -> None:
        with self._transaction() as conn:
            conn.execute(
                'INSERT INTO cursor ("group", initialized, last_message_id) VALUES (?, 1, ?) '
                'ON CONFLICT("group") DO UPDATE SET initialized = 1, '
                "last_message_id = excluded.last_message_id",
                (group, main),
            )
            conn.execute(
                'INSERT INTO thread_cursor ("group", initialized, last_message_id) VALUES (?, 1, ?) '
                'ON CONFLICT("group") DO UPDATE SET initialized = 1, '
                "last_message_id = excluded.last_message_id, scan_message = NULL",
                (group, thread),
            )

    def thread_cursor(self, group: str) -> Cursor:
        row = self._conn.execute(
            'SELECT initialized, last_message_id FROM thread_cursor WHERE "group" = ?', (group,)
        ).fetchone()
        if row is None:
            return Cursor(group, initialized=False, last_message_id=None)
        return Cursor(group, initialized=bool(row[0]), last_message_id=row[1])

    def set_thread_cursor(self, group: str, last_message_id: str | None) -> None:
        with self._transaction() as conn:
            conn.execute(
                'INSERT INTO thread_cursor ("group", initialized, last_message_id) VALUES (?, 1, ?) '
                'ON CONFLICT("group") DO UPDATE SET initialized = 1, '
                "last_message_id = excluded.last_message_id, scan_message = NULL",
                (group, last_message_id),
            )

    def reply_disposed(self, group: str, message_id: str) -> bool:
        return (
            self._conn.execute(
                'SELECT 1 FROM reply_disposition WHERE "group" = ? AND message_id = ?',
                (group, message_id),
            ).fetchone()
            is not None
        )

    def checkpoint_reply(
        self, group: str, message_id: str, *, thread: bool, terminal: bool
    ) -> None:
        with self._transaction() as conn:
            if terminal:
                conn.execute(
                    'INSERT OR IGNORE INTO reply_disposition ("group", message_id) VALUES (?, ?)',
                    (group, message_id),
                )
            if thread:
                conn.execute(
                    "UPDATE thread_cursor SET last_message_id = ?, scan_message = NULL "
                    'WHERE "group" = ?',
                    (message_id, group),
                )
            else:
                conn.execute(
                    'UPDATE cursor SET last_message_id = ? WHERE "group" = ?', (message_id, group)
                )

    def thread_scan(self, group: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            'SELECT scan_message FROM thread_cursor WHERE "group" = ?', (group,)
        ).fetchone()
        return None if row is None or row[0] is None else json.loads(row[0])

    def set_thread_scan(self, group: str, message: dict[str, Any]) -> None:
        with self._transaction() as conn:
            conn.execute(
                'UPDATE thread_cursor SET scan_message = ? WHERE "group" = ?',
                (json.dumps(message), group),
            )

    def clear_thread_scan(self, group: str) -> None:
        with self._transaction() as conn:
            conn.execute('UPDATE thread_cursor SET scan_message = NULL WHERE "group" = ?', (group,))

    def pending_post(self, room: str, since: str) -> bool:
        return (
            self._conn.execute(
                "SELECT 1 FROM delivery WHERE room = ? AND state = 'sending' "
                "AND posted = 1 AND recovery_started_at >= ? LIMIT 1",
                (room, since),
            ).fetchone()
            is not None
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
