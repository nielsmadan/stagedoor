import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


def open_database(path: Path, schema: str, version: int, label: str) -> sqlite3.Connection:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600))
    conn = sqlite3.connect(path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        found = conn.execute("PRAGMA user_version").fetchone()[0]
        if found > version:
            raise RuntimeError(f"{label} schema version {found} is newer than supported {version}")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        if found == 0:
            conn.executescript(f"BEGIN;{schema}PRAGMA user_version = {version};COMMIT;")
    except BaseException:
        conn.close()
        raise
    return conn


class Database:
    def __init__(self, path: Path, schema: str, version: int, label: str) -> None:
        self._conn = open_database(path, schema, version, label)

    def close(self) -> None:
        self._conn.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield self._conn
            self._conn.execute("COMMIT")
        except BaseException:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
