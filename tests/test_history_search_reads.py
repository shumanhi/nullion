"""A search of saved chats reads the chat file once and always sees its current content."""
from types import SimpleNamespace

import pytest

from nullion import conversation_history_tools as history
from nullion.chat_store import ChatStore
from nullion.runtime_store import RuntimeStore
from nullion.tools import ToolInvocation


@pytest.fixture
def chats(tmp_path, monkeypatch):
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    store = ChatStore(db_path=tmp_path / "chat_history.db", key_path=tmp_path / "chat_history.key")
    for name in ("web:a", "web:b", "web:c"):
        store.save_message(name, "user", f"青葉 {name[-1]}")
        store.save_message(name, "bot", "Gate 317")
    return store


def search(tmp_path, store=None, conversation="web:a", **arguments):
    runtime = SimpleNamespace(store=store or RuntimeStore(), checkpoint_path=tmp_path / "runtime.db")
    result = history._chat_history_search_result(
        runtime=runtime, conversation_id=conversation, workspace_id="workspace_admin",
        invocation=ToolInvocation("search", "chat_history_search", conversation, {"query": "青葉", **arguments}))
    assert result.status == "completed", result
    return {match["conversation_id"] for match in result.output["matches"]}


def test_one_search_opens_the_file_equally_often_for_few_and_many_chats(tmp_path, chats, monkeypatch):
    opened, connect = [], ChatStore._connect
    monkeypatch.setattr(ChatStore, "_connect", lambda self, **options: opened.append(1) or connect(self, **options))
    assert search(tmp_path) == {"web:a", "web:b", "web:c"}
    few = len(opened)
    for number in range(20):
        chats.save_message(f"web:more-{number}", "user", "青葉")
    opened.clear()
    assert len(search(tmp_path, limit=50)) == 23
    assert len(opened) == few


def test_new_chats_appear_at_once_and_deleted_ones_are_gone(tmp_path, chats):
    assert "web:new" not in search(tmp_path)
    chats.save_message("web:new", "user", "青葉")
    assert "web:new" in search(tmp_path)
    chats.archive_conversation("web:b")
    assert "web:b" in search(tmp_path)
    chats.clear_conversation("web:b")
    chats.delete_conversation_permanently("web:c")
    assert search(tmp_path) == {"web:a", "web:new"}


def test_chats_of_another_person_stay_out(tmp_path, chats, monkeypatch):
    monkeypatch.setattr(history, "_workspace_id_for_conversation",
                        lambda name: "workspace_other" if name == "web:b" else "workspace_admin")
    assert search(tmp_path) == {"web:a", "web:c"}


def test_searching_does_not_change_the_saved_turns(tmp_path):
    store = RuntimeStore()
    store.add_conversation_event({
        "event_type": "conversation.chat_turn", "conversation_id": "web:a", "turn_id": "one",
        "created_at": "2026-10-01T10:00:00+00:00", "user_message": "青葉", "assistant_reply": "Gate 317",
        "tool_results": [{"tool_name": "file_read", "status": "completed", "output": {"rows": [1, 2]}}]})
    before = store.list_conversation_events()
    assert search(tmp_path, store) == {"web:a"}
    assert store.list_conversation_events() == before
