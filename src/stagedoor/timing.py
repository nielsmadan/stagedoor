from datetime import UTC, datetime

MAX_DOUBLINGS = 32


def utc_now() -> datetime:
    return datetime.now(UTC)


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def day(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%d")


def backoff(failures: int, minimum: float, maximum: float) -> float:
    return min(minimum * 2.0 ** min(failures, MAX_DOUBLINGS), maximum)
