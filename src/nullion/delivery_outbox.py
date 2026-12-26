"""Durable delivery plans and receipts, separate from completed agent work."""
from __future__ import annotations

from nullion.sqlite_connections import sqlite_connection

from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
from threading import Lock
import time

from nullion.entrypoint_guard import SingleInstanceLock


class DeliveryOutbox:
    MAX_ATTEMPTS = 3

    @classmethod
    def eligible(cls, record: dict, now: float) -> bool:
        """Recheck the schedule under the claim, including concurrent terminal events."""
        return (record.get("status") in {"pending", "failed", "delivering"}
                and record.get("attempts", 0) < cls.MAX_ATTEMPTS and record.get("retry_at", 0) <= now)

    def __init__(self, path: Path | None = None, *, index_pending: bool = False):
        self.path = Path(path) if path is not None else None
        if self.path is not None and self.path.suffix.lower() not in {".db", ".sqlite", ".sqlite3"}:
            self.path = self.path.with_suffix(".delivery-outbox.db")
        self._index_pending = index_pending
        self._memory: dict[str, dict] = {}
        self._initialized_file: tuple[int, int] | None = None
        self._schema_lock = Lock()

    def _file_identity(self) -> tuple[int, int] | None:
        try:
            info = self.path.stat()
        except FileNotFoundError:
            return None
        return info.st_dev, info.st_ino

    @contextmanager
    def _connect(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        identity = self._file_identity()
        with sqlite_connection(self.path, timeout=10) as connection:
            if identity is None or identity != self._initialized_file:
                self._initialize_schema(connection, identity)
            yield connection

    def _initialize_schema(self, connection, identity: tuple[int, int] | None) -> None:
        with self._schema_lock:
            if identity is not None and identity == self._initialized_file:
                return
            connection.execute("""CREATE TABLE IF NOT EXISTS delivery_outbox (
                group_id TEXT PRIMARY KEY, payload TEXT NOT NULL)""")
            if self._index_pending:
                connection.execute(f"""CREATE INDEX IF NOT EXISTS delivery_outbox_due
                    ON delivery_outbox (json_extract(payload,'$.retry_at'))
                    WHERE json_extract(payload,'$.status') IN ('pending','failed','delivering')
                      AND json_extract(payload,'$.attempts')<{self.MAX_ATTEMPTS}""")
                connection.execute("""CREATE INDEX IF NOT EXISTS delivery_outbox_pending_cron
                    ON delivery_outbox (json_extract(payload,'$.cron_id'))
                    WHERE json_extract(payload,'$.status')='pending'""")
            connection.commit()
            if identity is not None and identity == self._file_identity():
                self._initialized_file = identity

    def get(self, group_id: str) -> dict | None:
        if self.path is None:
            record = self._memory.get(group_id)
            return json.loads(json.dumps(record)) if record else None
        with self._connect() as connection:
            row = connection.execute("SELECT payload FROM delivery_outbox WHERE group_id=?", (group_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def put(self, group_id: str, record: dict) -> None:
        if self.path is None:
            self._memory[group_id] = json.loads(json.dumps(record))
            return
        with self._connect() as connection:
            connection.execute("INSERT OR REPLACE INTO delivery_outbox VALUES (?,?)", (group_id, json.dumps(record)))

    def enqueue(self, group_id: str, record: dict) -> None:
        """Preparing the same group twice must never erase delivery receipts."""
        if self.path is None:
            self._memory.setdefault(group_id, json.loads(json.dumps(record)))
            return
        with self._connect() as connection:
            connection.execute("INSERT OR IGNORE INTO delivery_outbox VALUES (?,?)", (group_id, json.dumps(record)))

    def due(self, *, surfaces: tuple[str, ...] | None = None) -> list[str]:
        now = time.time()
        if self.path is None:
            rows = self._memory.items()
        else:
            with self._connect() as connection:
                query = f"SELECT group_id,payload FROM delivery_outbox WHERE json_extract(payload,'$.status') IN ('pending','failed','delivering') AND json_extract(payload,'$.attempts')<{self.MAX_ATTEMPTS} AND json_extract(payload,'$.retry_at')<=?"
                parameters: list = [now]
                if surfaces is not None:
                    if not surfaces:
                        return []
                    query += " AND substr(json_extract(payload,'$.conversation_id'),1,instr(json_extract(payload,'$.conversation_id'),':')-1) IN (" + ",".join("?" for _ in surfaces) + ")"
                    parameters.extend(surfaces)
                rows = [(row[0], json.loads(row[1])) for row in connection.execute(query + " ORDER BY json_extract(payload,'$.retry_at'), rowid LIMIT 20", parameters)]
        return [key for key, record in rows if self.eligible(record, now)
                and (surfaces is None or record.get("conversation_id", "").partition(":")[0] in surfaces)][:20]

    @contextmanager
    def claim(self, group_id: str):
        if self.path is None:
            yield True
            return
        lock = SingleInstanceLock(hashlib.sha256(group_id.encode()).hexdigest(),
                                  lock_dir=self.path.parent / ".delivery-locks")
        acquired = lock.acquire()
        try:
            yield acquired
        finally:
            if acquired:
                lock.release()
