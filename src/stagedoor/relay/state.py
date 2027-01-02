import json
import sqlite3
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from stagedoor.database import Database
from stagedoor.model import InboundMessage

SCHEMA_VERSION = 3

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

DISCUSSION_SCHEMA = """CREATE TABLE discussion (
    id TEXT PRIMARY KEY,
    room TEXT NOT NULL,
    "group" TEXT NOT NULL UNIQUE,
    members TEXT NOT NULL,
    idle_seconds INTEGER NOT NULL,
    chat_id INTEGER NOT NULL,
    topic_id INTEGER,
    state TEXT NOT NULL CHECK (state IN ('opening', 'active', 'closing', 'closed')),
    created_at TEXT NOT NULL,
    activated_at TEXT,
    last_activity_at TEXT,
    closing_at TEXT,
    cutoff_at TEXT,
    closed_at TEXT,
    close_reason TEXT,
    lost_replies INTEGER NOT NULL DEFAULT 0,
    error TEXT
);"""

DISCUSSION_INDEX = (
    "CREATE UNIQUE INDEX discussion_unfinished ON discussion (room) WHERE state != 'closed';"
)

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
    discussion_id TEXT,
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
{DISCUSSION_SCHEMA}
{DISCUSSION_INDEX}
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
    discussion_id: str | None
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


DiscussionState = Literal["opening", "active", "closing", "closed"]
CloseReason = Literal["closed", "idle", "open_failed", "roster_changed", "room_changed"]


@dataclass(frozen=True)
class NewDiscussion:
    id: str
    room: str
    group: str
    members: tuple[str, ...]
    idle_seconds: int
    chat_id: int
    topic_id: int | None


@dataclass(frozen=True)
class Discussion:
    id: str
    room: str
    group: str
    members: tuple[str, ...]
    idle_seconds: int
    chat_id: int
    topic_id: int | None
    state: DiscussionState
    created_at: str
    activated_at: str | None
    last_activity_at: str | None
    closing_at: str | None
    cutoff_at: str | None
    closed_at: str | None
    close_reason: CloseReason | None
    lost_replies: int
    error: str | None


def _discussion(row: sqlite3.Row) -> Discussion:
    return Discussion(**{**dict(row), "members": tuple(json.loads(row["members"]))})


class RelayState(Database):
    def __init__(self, path: Path) -> None:
        super().__init__(path, SCHEMA, SCHEMA_VERSION, "relay state")
        try:
            self._migrate()
        except BaseException:
            self._conn.close()
            raise

    def _migrate(self) -> None:
        if self._version() == 1:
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
        if self._version() == 2:  # noqa: PLR2004 - the schema version this step starts from
            with self._transaction() as conn:
                conn.execute("ALTER TABLE delivery ADD COLUMN discussion_id TEXT")
                conn.execute(DISCUSSION_SCHEMA)
                conn.execute(DISCUSSION_INDEX)
                conn.execute("PRAGMA user_version = 3")

    def _version(self) -> int:
        return int(self._conn.execute("PRAGMA user_version").fetchone()[0])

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
            old = "SELECT \"group\" FROM discussion WHERE state = 'closed' AND closed_at < ?"
            for table in ("cursor", "thread_cursor", "reply_disposition"):
                conn.execute(f'DELETE FROM {table} WHERE "group" IN ({old})', (before,))  # noqa: S608
            discussions = conn.execute(
                "DELETE FROM discussion WHERE state = 'closed' AND closed_at < ?", (before,)
            ).rowcount
            return (
                finished
                + discussions
                + conn.execute("DELETE FROM reply_failures WHERE at < ?", (before,)).rowcount
            )

    def discussion(self, id: str) -> Discussion | None:
        return self._one_discussion("id = ?", id)

    def unfinished_discussion(self, room: str) -> Discussion | None:
        return self._one_discussion("room = ? AND state != 'closed'", room)

    def latest_discussion(self, room: str) -> Discussion | None:
        return self._one_discussion("room = ? ORDER BY rowid DESC LIMIT 1", room)

    def _one_discussion(self, where: str, value: str) -> Discussion | None:
        row = self._conn.execute(
            f"SELECT * FROM discussion WHERE {where}",  # noqa: S608
            (value,),
        ).fetchone()
        return None if row is None else _discussion(row)

    def unfinished_discussions(self) -> list[Discussion]:
        rows = self._conn.execute(
            "SELECT * FROM discussion WHERE state != 'closed' ORDER BY rowid"
        ).fetchall()
        return [_discussion(row) for row in rows]

    def has_discussion_group(self, group: str) -> bool:
        return self._one_discussion('"group" = ?', group) is not None

    def reserve_discussion(self, new: NewDiscussion, at: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                'INSERT INTO discussion (id, room, "group", members, idle_seconds, chat_id, '
                "topic_id, state, created_at) VALUES (:id, :room, :group, :members, "
                ":idle_seconds, :chat_id, :topic_id, 'opening', :at)",
                {**asdict(new), "members": json.dumps(new.members), "at": at},
            )

    def activate_discussion(self, id: str, at: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE discussion SET state = 'active', activated_at = ?, last_activity_at = ? "
                "WHERE id = ? AND state = 'opening'",
                (at, at, id),
            )
            for table in ("cursor", "thread_cursor"):
                conn.execute(
                    f'INSERT INTO {table} ("group", initialized) '  # noqa: S608
                    'SELECT "group", 1 FROM discussion WHERE id = ?',
                    (id,),
                )

    def admit(self, msg: InboundMessage, discussion_id: str, event_at: str, at: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "INSERT INTO delivery (inbound_id, room, state, received_at, discussion_id, "
                "updated_at) VALUES (?, ?, 'sending', ?, ?, ?) "
                "ON CONFLICT(inbound_id) DO NOTHING",
                (msg.id, msg.room, msg.received_at, discussion_id, at),
            )
            self._touch_discussion(conn, discussion_id, event_at)

    def touch_discussion(self, id: str, event_at: str) -> None:
        with self._transaction() as conn:
            self._touch_discussion(conn, id, event_at)

    @staticmethod
    def _touch_discussion(conn: sqlite3.Connection, id: str, event_at: str) -> None:
        conn.execute(
            "UPDATE discussion SET last_activity_at = MAX(last_activity_at, ?) "
            "WHERE id = ? AND state = 'active'",
            (event_at, id),
        )

    def begin_close(
        self, id: str, reason: CloseReason, *, at: str, cutoff_at: str | None = None
    ) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE discussion SET state = 'closing', close_reason = ?, closing_at = ?, "
                "cutoff_at = ? WHERE id = ? AND state IN ('opening', 'active')",
                (reason, at, cutoff_at, id),
            )

    def count_lost_reply(self, id: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE discussion SET lost_replies = lost_replies + 1 WHERE id = ?", (id,)
            )

    def note_discussion_error(self, id: str, error: str) -> None:
        with self._transaction() as conn:
            conn.execute("UPDATE discussion SET error = ? WHERE id = ?", (error, id))

    def finish_discussion(self, id: str, error: str | None, at: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "UPDATE discussion SET state = 'closed', closed_at = ?, error = ? "
                "WHERE id = ? AND state = 'closing'",
                (at, error, id),
            )
