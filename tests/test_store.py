import sqlite3
import stat
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from typing import cast

import pytest

from stagedoor.config import Room
from stagedoor.model import OutboundRequest
from stagedoor.store import FinishedState, Store
from stagedoor.telegram import Accepted, Dropped

ROOM = Room(name="ops", channel="home", topic_id=3, bridge=None)
T0 = "2026-12-10T10:00:00Z"
T1 = "2026-12-10T11:00:00Z"


def accepted(update_id: int, text: str = "hello") -> Accepted:
    return Accepted(
        update_id=update_id,
        room=ROOM,
        sender_id=111111111,
        sender_name="Alice Example",
        text=text,
        message_id=update_id + 1000,
        sent_at=T0,
    )


def dropped(
    update_id: int, reason: str = "edited", chat_id: int | None = -1001234567890
) -> Dropped:
    return Dropped(
        update_id=update_id, reason=reason, chat_id=chat_id, topic_id=None, sender_id=111111111
    )


@pytest.fixture
def store(tmp_path: Path) -> Iterator[Store]:
    s = Store(tmp_path / "state" / "stagedoor.sqlite")
    yield s
    s.close()


def db_path(tmp_path: Path) -> Path:
    return tmp_path / "state" / "stagedoor.sqlite"


def break_offsets(path: Path) -> None:
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute(
        "CREATE TRIGGER no_offsets BEFORE INSERT ON channel_state "
        "BEGIN SELECT RAISE(ABORT, 'injected'); END"
    )
    conn.close()


def test_creates_private_parent_directory(tmp_path: Path) -> None:
    Store(tmp_path / "fresh" / "stagedoor.sqlite").close()
    assert stat.S_IMODE((tmp_path / "fresh").stat().st_mode) == 0o700


def test_pending_oldest_first_then_gone_after_ack(store: Store) -> None:
    first = store.record_inbound("home", accepted(5, "one"), T0)
    second = store.record_inbound("home", accepted(6, "two"), T0)
    assert store.pending_inbound(10) == [first, second]
    assert store.pending_inbound(1) == [first]
    assert store.ack_inbound([first.id], T1) == 1
    assert store.pending_inbound(10) == [second]
    assert store.inbound_by_id(first.id) == first


def test_ack_counts_only_known_unacked_ids(store: Store) -> None:
    msg = store.record_inbound("home", accepted(5), T0)
    assert store.ack_inbound([msg.id, 999], T1) == 1
    assert store.ack_inbound([msg.id], T1) == 0


def test_inbound_by_id_unknown(store: Store) -> None:
    assert store.inbound_by_id(1) is None


def test_recorded_row_carries_accepted_fields(store: Store) -> None:
    msg = store.record_inbound("home", accepted(5, "hi"), T1)
    assert (msg.channel, msg.room, msg.text, msg.platform_message_id) == ("home", "ops", "hi", 1005)
    assert (msg.sender_id, msg.sender_name) == (111111111, "Alice Example")
    assert (msg.sent_at, msg.received_at) == (T0, T1)


def test_offset_follows_rows_and_drops(store: Store) -> None:
    assert store.update_offset("home") == 0
    store.record_inbound("home", accepted(5), T0)
    assert store.update_offset("home") == 6
    store.record_drop("home", dropped(9), "2026-12-10")
    assert store.update_offset("home") == 10
    assert store.update_offset("other") == 0


def test_offset_never_moves_backwards(store: Store) -> None:
    store.record_drop("home", dropped(9), "2026-12-10")
    store.record_drop("home", dropped(3), "2026-12-10")
    assert store.update_offset("home") == 10


def test_failure_inside_inbound_transaction_moves_neither(tmp_path: Path) -> None:
    path = tmp_path / "stagedoor.sqlite"
    store = Store(path)
    break_offsets(path)
    with pytest.raises(sqlite3.DatabaseError, match="injected"):
        store.record_inbound("home", accepted(5), T0)
    assert store.pending_inbound(10) == []
    assert store.update_offset("home") == 0
    store.close()


def test_failure_inside_drop_transaction_moves_neither(tmp_path: Path) -> None:
    path = tmp_path / "stagedoor.sqlite"
    store = Store(path)
    break_offsets(path)
    with pytest.raises(sqlite3.DatabaseError, match="injected"):
        store.record_drop("home", dropped(5), "2026-12-10")
    assert store.status()["drops"] == {}
    assert store.update_offset("home") == 0
    store.close()


def test_store_usable_after_failed_transaction(tmp_path: Path) -> None:
    path = tmp_path / "stagedoor.sqlite"
    store = Store(path)
    other = sqlite3.connect(path, isolation_level=None)
    other.execute(
        "CREATE TRIGGER no_offsets BEFORE INSERT ON channel_state "
        "BEGIN SELECT RAISE(ABORT, 'injected'); END"
    )
    with pytest.raises(sqlite3.DatabaseError):
        store.record_inbound("home", accepted(5), T0)
    other.execute("DROP TRIGGER no_offsets")
    other.close()
    assert store.record_inbound("home", accepted(5), T0).text == "hello"
    store.close()


def test_duplicate_update_id_returns_stored_row_and_sets_offset(store: Store) -> None:
    first = store.record_inbound("home", accepted(5, "original"), T0)
    again = store.record_inbound("home", accepted(5, "replayed"), T1)
    assert again == first
    assert store.pending_inbound(10) == [first]
    assert store.update_offset("home") == 6


def test_drop_counts_upsert_and_keep_last_ids(store: Store, tmp_path: Path) -> None:
    store.record_drop("home", dropped(1, chat_id=-1), "2026-12-10")
    store.record_drop(
        "home",
        Dropped(update_id=2, reason="edited", chat_id=-2, topic_id=7, sender_id=222),
        "2026-12-10",
    )
    store.record_drop("home", dropped(3, "service"), "2026-12-10")
    store.record_drop("home", dropped(4), "2026-12-11")
    assert store.status()["drops"] == {
        "2026-12-10": {"home": {"edited": 2, "service": 1}},
        "2026-12-11": {"home": {"edited": 1}},
    }
    assert store.status()["last_drops"] == {
        "2026-12-10": {
            "home": {
                "edited": {"chat_id": -2, "topic_id": 7, "sender_id": 222},
                "service": {"chat_id": -1001234567890, "topic_id": None, "sender_id": 111111111},
            }
        },
        "2026-12-11": {
            "home": {
                "edited": {"chat_id": -1001234567890, "topic_id": None, "sender_id": 111111111}
            }
        },
    }
    with closing(sqlite3.connect(db_path(tmp_path))) as conn:
        row = conn.execute(
            "SELECT last_chat_id, last_topic_id, last_sender_id FROM drop_counts "
            "WHERE reason = 'edited' AND day = '2026-12-10'"
        ).fetchone()
    assert row == (-2, 7, 222)


def test_outbound_lifecycle_with_chunks(store: Store) -> None:
    req = OutboundRequest(
        room="ops", text="body", silent=True, sender="builder-1", reply_to=4, client_key="k1"
    )
    out_id = store.start_outbound(req, 2, T0)
    record = store.outbound_by_key("k1")
    assert record is not None
    assert (record.id, record.state, record.chunks_total) == (out_id, "pending", 2)
    assert (record.room, record.sender, record.text) == ("ops", "builder-1", "body")
    assert (record.silent, record.reply_to, record.created_at) == (True, 4, T0)
    assert (record.markdown, record.fallback_plain) == (False, False)
    assert record.platform_message_ids == ()
    store.add_outbound_chunk(out_id, 501)
    store.add_outbound_chunk(out_id, 502)
    store.finish_outbound(out_id, "sent", None, T1)
    done = store.outbound_by_key("k1")
    assert done is not None
    assert (done.state, done.error, done.finished_at) == ("sent", None, T1)
    assert done.platform_message_ids == (501, 502)


def test_finish_outbound_rejects_unfinished_states(store: Store) -> None:
    out_id = store.start_outbound(OutboundRequest(room="ops", text="a"), 1, T0)
    for state in ("snet", "pending"):
        with pytest.raises(ValueError, match="invalid"):
            store.finish_outbound(out_id, cast(FinishedState, state), None, T1)


def test_retryable_row_reopens_once_and_keeps_sent_chunks(store: Store) -> None:
    out_id = store.start_outbound(OutboundRequest(room="ops", text="a", client_key="r"), 2, T0)
    store.add_outbound_chunk(out_id, 501)
    store.finish_outbound(out_id, "retryable", "telegram error 429", T1)
    retryable = store.outbound_by_key("r")
    assert retryable is not None
    assert (retryable.state, retryable.error, retryable.finished_at) == (
        "retryable",
        "telegram error 429",
        T1,
    )
    store.reopen_outbound(out_id)
    reopened = store.outbound_by_key("r")
    assert reopened is not None
    assert (reopened.state, reopened.error, reopened.finished_at) == ("pending", None, None)
    assert reopened.platform_message_ids == (501,)


@pytest.mark.parametrize("state", ["sent", "failed", "uncertain", "interrupted"])
def test_reopen_outbound_leaves_other_states(store: Store, state: FinishedState) -> None:
    out_id = store.start_outbound(OutboundRequest(room="ops", text="a", client_key="k"), 1, T0)
    store.finish_outbound(out_id, state, "boom", T1)
    store.reopen_outbound(out_id)
    record = store.outbound_by_key("k")
    assert record is not None
    assert (record.state, record.error) == (state, "boom")


def test_reopen_outbound_leaves_pending_rows(store: Store) -> None:
    out_id = store.start_outbound(OutboundRequest(room="ops", text="a", client_key="k"), 1, T0)
    store.reopen_outbound(out_id)
    record = store.outbound_by_key("k")
    assert record is not None
    assert record.state == "pending"


def test_ids_stay_monotonic_across_prune(store: Store) -> None:
    msgs = [store.record_inbound("home", accepted(n), T0) for n in (1, 2)]
    outs = [
        store.start_outbound(OutboundRequest(room="ops", text="a", client_key=k), 1, T0)
        for k in ("x", "y")
    ]
    store.ack_inbound([m.id for m in msgs], T0)
    for out_id in outs:
        store.finish_outbound(out_id, "sent", None, T0)
    store.prune("2026-12-11T00:00:00Z")
    assert store.record_inbound("home", accepted(3), T1).id > max(m.id for m in msgs)
    assert store.start_outbound(OutboundRequest(room="ops", text="b"), 1, T1) > max(outs)


def test_same_update_id_on_two_channels_stores_both(store: Store) -> None:
    home = store.record_inbound("home", accepted(12, "from home"), T0)
    other = store.record_inbound("other", accepted(12, "from other"), T0)
    assert (home.channel, home.text) == ("home", "from home")
    assert (other.channel, other.text) == ("other", "from other")
    assert store.update_offset("other") == 13


def test_wal_mode_and_private_file(tmp_path: Path) -> None:
    path = db_path(tmp_path)
    Store(path).close()
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_private_file_in_existing_directory(tmp_path: Path) -> None:
    path = tmp_path / "stagedoor.sqlite"
    Store(path).close()
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_error_after_sqlite_auto_rollback_is_not_masked(store: Store) -> None:
    with pytest.raises(ValueError, match="real error"), store._transaction() as conn:
        conn.execute("ROLLBACK")
        raise ValueError("real error")
    assert store.record_inbound("home", accepted(1), T0).text == "hello"


def test_outbound_by_key_unknown_and_unkeyed_rows(store: Store) -> None:
    store.start_outbound(OutboundRequest(room="ops", text="a"), 1, T0)
    store.start_outbound(OutboundRequest(room="ops", text="b"), 1, T0)
    assert store.outbound_by_key("nope") is None


def test_finish_outbound_records_error(store: Store) -> None:
    store.start_outbound(OutboundRequest(room="ops", text="a", client_key="k"), 1, T0)
    record = store.outbound_by_key("k")
    assert record is not None
    store.finish_outbound(record.id, "failed", "boom", T1)
    failed = store.outbound_by_key("k")
    assert failed is not None
    assert (failed.state, failed.error) == ("failed", "boom")


def test_duplicate_client_key_is_rejected(store: Store) -> None:
    req = OutboundRequest(room="ops", text="a", client_key="k")
    store.start_outbound(req, 1, T0)
    with pytest.raises(sqlite3.IntegrityError):
        store.start_outbound(req, 1, T0)


def test_interrupt_inflight_marks_only_pending(store: Store) -> None:
    pending = store.start_outbound(OutboundRequest(room="ops", text="a", client_key="p"), 1, T0)
    sent = store.start_outbound(OutboundRequest(room="ops", text="b", client_key="s"), 1, T0)
    store.finish_outbound(sent, "sent", None, T0)
    assert store.interrupt_inflight(T1) == 1
    assert store.interrupt_inflight(T1) == 0
    interrupted = store.outbound_by_key("p")
    assert interrupted is not None
    assert (interrupted.id, interrupted.state, interrupted.finished_at) == (
        pending,
        "interrupted",
        T1,
    )
    kept = store.outbound_by_key("s")
    assert kept is not None
    assert kept.state == "sent"


def test_claim_notice_once_per_room_and_group(store: Store) -> None:
    assert store.claim_notice("ops", "g1", T0) is True
    assert store.claim_notice("ops", "g1", T1) is False
    assert store.claim_notice("ops", "g2", T0) is True
    assert store.claim_notice("other", "g1", T0) is True


def test_note_poll_keeps_last_error_until_replaced(store: Store) -> None:
    store.note_poll("home", T0, "boom")
    store.note_poll("home", T1, None)
    channel = store.status()["channels"]["home"]
    assert channel["last_poll_at"] == T1
    assert channel["last_error"] is None
    assert channel["last_error_at"] == T0
    assert channel["update_offset"] == 0


def test_note_poll_does_not_reset_offset(store: Store) -> None:
    store.record_inbound("home", accepted(5), T0)
    store.note_poll("home", T1, None)
    assert store.update_offset("home") == 6


def test_prune_removes_only_old_finished_rows(store: Store) -> None:
    old = store.record_inbound("home", accepted(1), "2026-11-01T00:00:00Z")
    store.ack_inbound([old.id], "2026-11-01T00:00:01Z")
    store.record_inbound("home", accepted(2), "2026-11-01T00:00:00Z")
    fresh = store.record_inbound("home", accepted(3), T0)
    store.ack_inbound([fresh.id], T0)
    done = store.start_outbound(
        OutboundRequest(room="ops", text="a", client_key="done"), 1, "2026-11-01T00:00:00Z"
    )
    store.finish_outbound(done, "sent", None, "2026-11-01T00:00:01Z")
    store.start_outbound(
        OutboundRequest(room="ops", text="b", client_key="live"), 1, "2026-11-01T00:00:00Z"
    )
    store.record_drop("home", dropped(4), "2026-11-01")
    store.record_drop("home", dropped(5), "2026-12-10")
    store.claim_notice("ops", "old", "2026-11-01T00:00:00Z")
    store.claim_notice("ops", "new", T0)

    assert store.prune("2026-12-01T00:00:00Z") == 4

    assert store.inbound_by_id(old.id) is None
    assert store.inbound_by_id(fresh.id) == fresh
    assert [m.text for m in store.pending_inbound(10)] == ["hello"]
    assert store.outbound_by_key("done") is None
    assert store.outbound_by_key("live") is not None
    assert store.status()["drops"] == {"2026-12-10": {"home": {"edited": 1}}}
    assert store.claim_notice("ops", "old", T0) is True
    assert store.claim_notice("ops", "new", T0) is False


def test_status_summarises_store(store: Store) -> None:
    store.record_inbound("home", accepted(5), T0)
    acked = store.record_inbound("home", accepted(6), T0)
    store.ack_inbound([acked.id], T1)
    store.note_poll("home", T1, "boom")
    finished: tuple[tuple[str, FinishedState], ...] = (
        ("a", "failed"),
        ("b", "uncertain"),
        ("c", "uncertain"),
        ("d", "sent"),
        ("e", "interrupted"),
        ("f", "retryable"),
    )
    for key, state in finished:
        out_id = store.start_outbound(OutboundRequest(room="ops", text="x", client_key=key), 1, T0)
        store.finish_outbound(out_id, state, None, T1)
    status = store.status()
    assert status["schema_version"] == 2
    assert status["pending_inbound"] == 1
    assert status["outbound_problems"] == {
        "failed": 1,
        "interrupted": 1,
        "retryable": 1,
        "uncertain": 2,
    }
    assert status["channels"]["home"] == {
        "update_offset": 7,
        "last_poll_at": T1,
        "last_error": "boom",
        "last_error_at": T1,
    }


def test_status_of_empty_store(store: Store) -> None:
    assert store.status() == {
        "schema_version": 2,
        "channels": {},
        "pending_inbound": 0,
        "drops": {},
        "last_drops": {},
        "outbound_problems": {},
    }


def test_newer_user_version_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "stagedoor.sqlite"
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA user_version = 3")
    conn.close()
    with pytest.raises(RuntimeError, match="newer"):
        Store(path)


def test_upgrade_from_v1_preserves_outbound_and_defaults_formatting_flags(tmp_path: Path) -> None:
    path = tmp_path / "stagedoor.sqlite"
    initial = Store(path)
    out_id = initial.start_outbound(
        OutboundRequest(room="ops", text="legacy body", sender="bot", client_key="legacy-1"),
        2,
        T0,
    )
    initial.add_outbound_chunk(out_id, 501)
    initial.finish_outbound(out_id, "retryable", "telegram error 429", T1)
    initial.close()
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("ALTER TABLE outbound DROP COLUMN markdown")
        conn.execute("ALTER TABLE outbound DROP COLUMN fallback_plain")
        conn.execute("PRAGMA user_version = 1")
        conn.commit()
    upgraded = Store(path)
    record = upgraded.outbound_by_key("legacy-1")
    assert record is not None
    assert (record.id, record.room, record.sender, record.text) == (
        out_id,
        "ops",
        "bot",
        "legacy body",
    )
    assert (record.state, record.chunks_total, record.platform_message_ids) == (
        "retryable",
        2,
        (501,),
    )
    assert (record.markdown, record.fallback_plain) == (False, False)
    assert upgraded.status()["schema_version"] == 2
    upgraded.close()


def test_start_outbound_and_switch_to_plain_persist_flags(store: Store) -> None:
    req = OutboundRequest(room="ops", text="# hi", sender="bot", client_key="md-1", markdown=True)
    out_id = store.start_outbound(req, 1, T0)
    record = store.outbound_by_key("md-1")
    assert record is not None
    assert (record.markdown, record.fallback_plain, record.chunks_total) == (True, False, 1)
    store.switch_outbound_to_plain(out_id, 3)
    switched = store.outbound_by_key("md-1")
    assert switched is not None
    assert (switched.markdown, switched.fallback_plain, switched.chunks_total) == (True, True, 3)


def test_reopen_keeps_data(tmp_path: Path) -> None:
    path = tmp_path / "stagedoor.sqlite"
    first = Store(path)
    msg = first.record_inbound("home", accepted(5), T0)
    out_id = first.start_outbound(OutboundRequest(room="ops", text="a", client_key="k"), 1, T0)
    first.close()
    second = Store(path)
    assert second.pending_inbound(10) == [msg]
    assert second.update_offset("home") == 6
    record = second.outbound_by_key("k")
    assert record is not None
    assert record.id == out_id
    second.close()


def test_pending_inbound_query_uses_the_partial_index(store: Store) -> None:
    plan = store._conn.execute(
        "EXPLAIN QUERY PLAN SELECT * FROM inbound WHERE delivered_at IS NULL ORDER BY id LIMIT 5"
    ).fetchall()
    assert any("inbound_pending" in row[3] for row in plan)
