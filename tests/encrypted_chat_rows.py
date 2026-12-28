"""Encrypt saved chat turns the way the version after this one writes them."""
import json
import sqlite3

from nullion.runtime_persistence import _runtime_memory_cipher_for

READABLE = {
    "event_id", "event_type", "request_id", "message_id", "conversation_id", "workspace_id", "chat_id", "turn_id",
    "parent_turn_id", "branch_id", "created_at", "history_state", "history_retained", "source", "cron_id",
    "cron_run_id", "disposition", "status",
}


def encrypt_saved_chat_rows(database):
    cipher = _runtime_memory_cipher_for(database)
    with sqlite3.connect(database) as connection:
        connection.execute("PRAGMA secure_delete=ON")
        rows = connection.execute(
            "SELECT rowid, payload FROM conversation_events WHERE collection='conversation_turns' "
            "OR json_extract(payload,'$.event_type')='conversation.chat_turn'").fetchall()
        for rowid, raw in rows:
            row = json.loads(raw)
            text = {name: value for name, value in row.items() if name not in READABLE}
            token = cipher.encrypt(json.dumps(text, sort_keys=True).encode()).decode()
            stored = {**{name: value for name, value in row.items() if name in READABLE}, "encrypted_text_v1": token}
            connection.execute("UPDATE conversation_events SET payload=? WHERE rowid=?",
                               (json.dumps(stored, sort_keys=True), rowid))
