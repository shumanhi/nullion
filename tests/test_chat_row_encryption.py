"""Chat turns with encrypted text, as a later version saves them, are read like any other, and nothing is lost."""
from datetime import UTC, datetime, timedelta
import json
import sqlite3

import pytest

from nullion import chat_row_encryption as encryption
from nullion.conversation_runtime import ConversationTurnDisposition
from nullion.cron_creator_recovery import _created_cron_receipts
from nullion.runtime_persistence import (
    checkpoint_runtime_conversation_events, load_runtime_store, save_runtime_store,
)
from nullion.runtime_store import ConversationTurn, RuntimeStore
from nullion.secure_storage import KeyStorageError
from tests.encrypted_chat_rows import encrypt_saved_chat_rows

SECRET = "geheim-秘密"
START = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def database(tmp_path, monkeypatch):
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.delenv("NULLION_MEMORY_KEY_PATH", raising=False)
    monkeypatch.setattr(encryption, "_ciphers", {})
    monkeypatch.setattr(encryption, "_opened", {})
    return tmp_path / "runtime.db"


def _store(numbers, store=None):
    store = store or RuntimeStore()
    for number in numbers:
        at = START + timedelta(seconds=number)
        store.add_conversation_event({
            "event_type": "conversation.chat_turn", "conversation_id": "web:a", "turn_id": f"t{number}",
            "created_at": at.isoformat(), "history_state": "terminal",
            "user_message": f'{SECRET} {number} "encrypted_text_v1": "x"', "assistant_reply": SECRET,
            "tool_results": [{"tool_name": "create_cron", "status": "completed", "invocation_id": f"i{number}",
                "output": {"id": f"job{number}", "note": SECRET, "encrypted_text_v1": "a field of the tool",
                    "action_receipt": {"action": "created", "object_type": "cron", "object_id": f"job{number}"}}}]})
        store.add_conversation_turn(ConversationTurn(
            turn_id=f"t{number}", conversation_id="web:a", branch_id="b", parent_turn_id=None,
            disposition=ConversationTurnDisposition.CHATTER, user_message=SECRET, status="completed", created_at=at))
    return store


def _rows(database):
    with sqlite3.connect(database) as connection:
        return connection.execute("SELECT item_key,payload,updated_at FROM conversation_events ORDER BY rowid").fetchall()


def _events(store):
    return [dict(event) for event in store.conversation_events]


def test_encrypted_turns_are_read_and_an_unchanged_one_is_never_written_again(database):
    store = _store(range(3))
    save_runtime_store(store, database)
    encrypt_saved_chat_rows(database)
    assert b"geheim" not in database.read_bytes()
    encrypted = _rows(database)

    loaded = load_runtime_store(database)
    assert _events(loaded) == _events(store) and loaded.get_conversation_turn("t1").user_message == SECRET
    save_runtime_store(loaded, database)
    save_runtime_store(store, database)
    assert _rows(database) == encrypted
    checkpoint_runtime_conversation_events(store, database, conversation_id="web:a")
    assert _rows(database)[:len(encrypted)] == encrypted
    with sqlite3.connect(database) as connection:
        assert _created_cron_receipts(connection, database) == {f"i{n}": {f"job{n}"} for n in range(3)}

    # A new turn is saved as before, beside the encrypted ones.
    checkpoint_runtime_conversation_events(_store([3], loaded), database, conversation_id="web:a")
    assert [row for row in _rows(database) if row in encrypted] == encrypted
    assert len(load_runtime_store(database).conversation_events) == 4


def test_a_row_is_opened_only_once_for_all_later_saves(database, monkeypatch):
    save_runtime_store(_store(range(20)), database)
    encrypt_saved_chat_rows(database)
    store = load_runtime_store(database)
    monkeypatch.setattr(encryption, "_cipher", lambda path: pytest.fail("opened again"))
    save_runtime_store(store, database)
    save_runtime_store(store, database)


def test_a_missing_key_stops_the_start_and_is_never_replaced(database):
    store = _store(range(3))
    save_runtime_store(store, database)
    encrypt_saved_chat_rows(database)
    key = database.with_name("memory.key")
    saved_key, before = key.read_bytes(), _rows(database)
    key.unlink()
    with pytest.raises(KeyStorageError):
        load_runtime_store(database)
    assert not key.exists() and _rows(database) == before
    key.write_bytes(saved_key)
    assert _events(load_runtime_store(database)) == _events(store)


def test_turns_that_need_a_lost_key_stay_where_they_are(database):
    from cryptography.fernet import Fernet

    store = _store(range(3))
    save_runtime_store(store, database)
    encrypt_saved_chat_rows(database)
    key = database.with_name("memory.key")
    saved_key, before = key.read_bytes(), _rows(database)
    key.write_bytes(Fernet.generate_key())
    other = load_runtime_store(database)
    assert not other.conversation_events
    save_runtime_store(_store([5], other), database)
    assert [row for row in _rows(database) if row in before] == before
    key.write_bytes(saved_key)
    assert {event["turn_id"] for event in _events(load_runtime_store(database))} == {"t0", "t1", "t2", "t5"}


def test_a_field_of_the_same_name_in_a_tool_result_is_no_encryption(database):
    save_runtime_store(_store([1]), database)
    raw = next(row[1] for row in _rows(database) if "tool_results" in row[1])
    assert not encryption.is_encrypted_chat_row(raw) and encryption.decrypt_chat_row(database, raw) == raw
