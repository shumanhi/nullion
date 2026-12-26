"""Two service boots sharing one real runtime checkpoint."""
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
from threading import Barrier
from time import perf_counter

import pytest


@pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
def test_concurrent_runtime_startup(tmp_path, monkeypatch):
    from nullion import runtime_persistence as persistence
    from nullion.memory import UserMemoryKind
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_store import RuntimeStore

    path = tmp_path / "runtime.db"
    persistence.save_runtime_store(RuntimeStore(), path)
    now = datetime.now(UTC).isoformat()
    data = dict(entry_id="owner:key", owner="owner", kind="preference", key="key",
                value="東京", source="legacy", created_at=now, updated_at=now)
    with sqlite3.connect(path) as conn:
        conn.execute("INSERT INTO memory VALUES (?, ?, ?, ?)", ("preferences", "owner:key", json.dumps(data), now))
    vacuums = []
    original = persistence.sqlite_connection

    @contextmanager
    def traced(*args, **kwargs):
        with original(*args, **kwargs) as db:
            db.set_trace_callback(lambda sql: vacuums.append(sql) if sql.startswith("VACUUM") else None)
            yield db

    monkeypatch.setattr(persistence, "sqlite_connection", traced)
    barrier = Barrier(2, timeout=10)

    def boot(_):
        barrier.wait()
        return bootstrap_persistent_runtime(path).store

    with ThreadPoolExecutor(max_workers=2) as pool:
        for _ in range(3):
            start = perf_counter()
            stores = list(pool.map(boot, range(2)))
            assert perf_counter() - start < 10
            for store in stores:
                [entry] = store.list_user_memory_entries(kind=UserMemoryKind.PREFERENCE)
                assert entry.value == "東京"
            assert vacuums == ["VACUUM"]
            persistence.save_runtime_store(stores[0], path)
