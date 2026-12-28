"""Reads audit records from a runtime database, where they stay after a start."""
import json
import sqlite3


def saved_audit_records(checkpoint):
    with sqlite3.connect(f"file:{checkpoint}?mode=ro", uri=True) as conn:
        return [json.loads(payload) for payload, in conn.execute(
            "SELECT payload FROM runtime_audit_records WHERE collection = 'audit_records' ORDER BY json_extract(payload, '$.created_at'), rowid")]
