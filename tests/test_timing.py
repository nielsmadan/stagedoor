from datetime import UTC, datetime, timedelta, timezone

from stagedoor.timing import backoff, day, iso


def test_backoff_doubles_to_ceiling() -> None:
    assert [backoff(n, 1, 60) for n in (0, 1, 2, 5, 6, 7, 5000)] == [1, 2, 4, 32, 60, 60, 60]


def test_iso_and_day_render_in_utc() -> None:
    moment = datetime(2026, 12, 10, 23, 30, 5, tzinfo=timezone(timedelta(hours=-2)))
    assert (iso(moment), day(moment)) == ("2026-12-11T01:30:05Z", "2026-12-11")
    assert iso(datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)) == "2026-01-02T03:04:05Z"
