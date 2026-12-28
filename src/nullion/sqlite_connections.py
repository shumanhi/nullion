"""Short-lived SQLite transactions with deterministic connection ownership."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import sqlite3
from typing import Any


def is_storage_busy(exc: BaseException) -> bool:
    code = getattr(exc, "sqlite_errorcode", 0)
    return isinstance(exc, sqlite3.OperationalError) and (code & 0xFF) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}


def storage_busy_error() -> sqlite3.OperationalError:
    """The busy error for a lock inside this process. It has SQLite's own code, so is_storage_busy knows it too."""
    error = sqlite3.OperationalError("database is locked")
    error.sqlite_errorcode = sqlite3.SQLITE_BUSY
    error.sqlite_errorname = "SQLITE_BUSY"
    return error


@contextmanager
def sqlite_connection(*args: Any, **kwargs: Any) -> Iterator[sqlite3.Connection]:
    """Commit/rollback like Connection's context manager, then always close.

    SQLite's native context manager owns the transaction, not the handle.
    Keep those transaction semantics while releasing descriptors on returns,
    exceptions and commit failures, without waiting for garbage collection.
    """
    connection = sqlite3.connect(*args, **kwargs)
    try:
        with connection as transaction:
            yield transaction
    finally:
        connection.close()


def table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table_name,),
    ).fetchone()
    return row is not None
