import sqlite3
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path

import pytest

from conftest import inbound
from relay_fakes import reply_failures
from stagedoor.relay.state import Cursor, NewDiscussion, RelayState

AT = "2026-12-10T14:00:00Z"


@pytest.fixture
def state(tmp_path: Path) -> Iterator[RelayState]:
    opened = RelayState(tmp_path / "relay" / "relay.sqlite")
    yield opened
    opened.close()


def test_state_dir_and_file_are_private(tmp_path: Path) -> None:
    RelayState(tmp_path / "relay" / "relay.sqlite").close()
    assert (tmp_path / "relay").stat().st_mode & 0o777 == 0o700
    assert (tmp_path / "relay" / "relay.sqlite").stat().st_mode & 0o777 == 0o600


def test_delivery_lifecycle(state: RelayState) -> None:
    assert state.delivery(1) is None
    state.mark_sending(inbound(1), "cb_a", AT)
    row = state.delivery(1)
    assert row is not None
    assert (row.state, row.attempts, row.cursor_at_send, row.posted) == ("sending", 0, "cb_a", True)
    assert row.received_at == inbound(1).received_at
    state.schedule_retry(inbound(1), 1, "2026-12-10T14:00:05Z", AT)
    row = state.delivery(1)
    assert row is not None
    assert (row.state, row.attempts, row.next_attempt_at, row.cursor_at_send, row.posted) == (
        "sending",
        1,
        "2026-12-10T14:00:05Z",
        "cb_a",
        True,
    )
    state.mark_sending(inbound(1), "cb_b", AT)
    state.mark_delivered(1, "cb_c", AT)
    row = state.delivery(1)
    assert row is not None
    assert (row.state, row.attempts, row.next_attempt_at, row.callboard_message_id) == (
        "delivered",
        2,
        None,
        "cb_c",
    )
    assert state.inbound_for_message("cb_c", "ops") == 1
    assert state.inbound_for_message("cb_x", "ops") is None


def test_schedule_retry_and_failure_without_a_prior_row(state: RelayState) -> None:
    state.schedule_retry(inbound(2), 1, "2026-12-10T14:00:05Z", AT)
    row = state.delivery(2)
    assert row is not None
    assert (row.state, row.attempts, row.posted, row.cursor_at_send) == ("sending", 1, False, None)
    state.mark_failed(inbound(3), 1, AT)
    row = state.delivery(3)
    assert row is not None
    assert (row.state, row.attempts) == ("failed", 1)
    state.mark_failed(inbound(2), 2, AT)
    row = state.delivery(2)
    assert row is not None
    assert (row.state, row.attempts, row.next_attempt_at) == ("failed", 2, None)


def test_prune_removes_finished_rows_and_reply_failures_older_than_the_cutoff(
    state: RelayState, tmp_path: Path
) -> None:
    old, cutoff, new = "2026-11-01T00:00:00Z", "2026-11-10T00:00:00Z", "2026-11-20T00:00:00Z"
    state.mark_sending(inbound(1), None, old)
    state.mark_delivered(1, "cb_1", old)
    state.mark_failed(inbound(2), 5, old)
    state.schedule_retry(inbound(3), 1, new, old)
    state.mark_sending(inbound(4), None, new)
    state.mark_delivered(4, "cb_4", new)
    state.record_reply_failure("cb_old", "bad_request: x", old)
    state.record_reply_failure("cb_new", "bad_request: y", new)
    assert state.prune(cutoff) == 3
    assert [state.delivery(n) is not None for n in (1, 2, 3, 4)] == [False, False, True, True]
    assert [failure[0] for failure in reply_failures(tmp_path / "relay" / "relay.sqlite")] == [
        "cb_new"
    ]


def test_cursor(state: RelayState) -> None:
    assert state.cursor("g") == Cursor("g", initialized=False, last_message_id=None)
    state.set_cursor("g", None)
    assert state.cursor("g") == Cursor("g", initialized=True, last_message_id=None)
    state.set_cursor("g", "cb_1")
    assert state.cursor("g").last_message_id == "cb_1"


def test_reply_failures_keep_the_latest_error(state: RelayState, tmp_path: Path) -> None:
    state.record_reply_failure("cb_1", "bad_request: x", AT)
    state.record_reply_failure("cb_1", "bad_request: y", "2026-12-10T14:00:09Z")
    assert reply_failures(tmp_path / "relay" / "relay.sqlite") == [
        ("cb_1", "bad_request: y", "2026-12-10T14:00:09Z")
    ]


def test_reopen_keeps_data(tmp_path: Path) -> None:
    path = tmp_path / "relay.sqlite"
    first = RelayState(path)
    first.set_cursor("g", "cb_1")
    first.close()
    second = RelayState(path)
    assert second.cursor("g").last_message_id == "cb_1"
    second.close()


def test_newer_schema_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "relay.sqlite"
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA user_version = 4")
    conn.close()
    with pytest.raises(RuntimeError, match="newer than supported"):
        RelayState(path)


def test_upgrade_copies_existing_cursors_including_empty(tmp_path: Path) -> None:
    path = tmp_path / "relay.sqlite"
    initial = RelayState(path)
    initial.set_cursor("g", "cb_1")
    initial.set_cursor("empty", None)
    initial.close()
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("DROP TABLE thread_cursor")
        conn.execute("DROP TABLE reply_disposition")
        conn.execute("DROP INDEX delivery_pending_post")
        conn.execute("DROP TABLE discussion")
        conn.execute("ALTER TABLE delivery DROP COLUMN discussion_id")
        conn.execute("ALTER TABLE delivery DROP COLUMN recovery_started_at")
        conn.execute("PRAGMA user_version = 1")
        conn.commit()
    upgraded = RelayState(path)
    assert upgraded.thread_cursor("g") == Cursor("g", True, "cb_1")
    assert upgraded.thread_cursor("empty") == Cursor("empty", True, None)
    upgraded.set_cursor("g", "cb_2")
    upgraded.set_thread_cursor("g", "cb_2")
    upgraded.close()


def new(id: str, room: str) -> NewDiscussion:
    return NewDiscussion(id, room, f"{room}-{id}", ("ann",), 60, -100123, None)


def test_upgrade_from_schema_2_keeps_deliveries_and_allows_discussions(tmp_path: Path) -> None:
    path = tmp_path / "relay.sqlite"
    initial = RelayState(path)
    initial.set_cursor("g", "cb_1")
    initial.mark_sending(inbound(1), "cb_1", AT)
    initial.close()
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("DROP TABLE discussion")
        conn.execute("ALTER TABLE delivery DROP COLUMN discussion_id")
        conn.execute("PRAGMA user_version = 2")
        conn.commit()
    upgraded = RelayState(path)
    row = upgraded.delivery(1)
    assert row is not None
    assert (row.cursor_at_send, row.discussion_id) == ("cb_1", None)
    assert upgraded.cursor("g").last_message_id == "cb_1"
    upgraded.reserve_discussion(new("a", "desk"), AT)
    with pytest.raises(sqlite3.IntegrityError):
        upgraded.reserve_discussion(new("b", "desk"), AT)
    assert [d.id for d in upgraded.unfinished_discussions()] == ["a"]
    upgraded.close()


def test_the_store_allows_one_unfinished_discussion_per_room(state: RelayState) -> None:
    state.reserve_discussion(new("a", "desk"), AT)
    state.reserve_discussion(new("b", "lab"), AT)
    with pytest.raises(sqlite3.IntegrityError):
        state.reserve_discussion(new("c", "desk"), AT)
