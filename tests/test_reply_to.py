"""Which saved message a reply in the phone app or the web app belongs to."""
import pytest

from nullion import chat_store
from nullion.reply_to import quote_to_show, quoted_files, quoted_message, reply_context


@pytest.fixture
def chats(tmp_path, monkeypatch):
    store = chat_store.ChatStore(tmp_path / "chat.db", key_path=tmp_path / "chat.key")
    monkeypatch.setattr(chat_store, "_store", store)
    return store


def test_only_a_message_of_the_same_chat_is_found(chats):
    mine = chats.save_message("web:a", "bot", "Um  zehn\n- Uhr.", is_error=False, metadata={"runtime_turn_id": "turn:1"})
    other = chats.save_message("web:b", "bot", "Geheim", is_error=False)
    row = quoted_message("web:a", mine)
    assert quote_to_show(row) == {"id": mine, "role": "bot", "text": "Um zehn Uhr."}
    assert reply_context(row, "web") == {
        "platform": "web", "reply_to_message_id": str(mine), "reply_to_text": "Um  zehn\n- Uhr.",
        "reply_to_from_bot": True, "reply_to_own_bot": True, "reply_to_turn_id": "turn:1"}
    for wrong in (other, mine + 50, 0, -1, True, None, str(mine), 2**70, [mine]):
        assert quoted_message("web:a", wrong) is None


def test_a_deleted_message_takes_its_quote_along(chats):
    from datetime import UTC, datetime

    def reply(quoted):
        return chats.save_message("web:a", "user", f"Warum {quoted}?", is_error=False, metadata={
            "runtime_turn_id": f"turn:{quoted}", "reply_to": {"id": quoted, "role": "bot", "text": "Geheim"}})

    old, new = (chats.save_message("web:a", "bot", words, is_error=False) for words in ("Alt", "Neu"))
    first, second = reply(old), reply(new)
    with chats._connect() as db:
        db.execute("UPDATE messages SET created_at = '2026-12-01T10:00:00+00:00' WHERE id = ?", (old,))
    assert chats.delete_messages(lambda at: at < datetime(2026, 12, 2, tzinfo=UTC))[0] == 1
    assert "reply_to" not in quoted_message("web:a", first)["metadata"]
    assert quoted_message("web:a", first)["metadata"]["runtime_turn_id"] == f"turn:{old}"
    assert quoted_message("web:a", second)["metadata"]["reply_to"]["id"] == new


def test_the_files_of_the_person_come_along(chats):
    files = [{"path": "/x/cat.png", "name": "cat.png"}]
    asked = quoted_message("web:a", chats.save_message("web:a", "user", "猫", is_error=False, metadata={"attachments": files, "runtime_turn_id": "turn:2"}))
    told = quoted_message("web:a", chats.save_message("web:a", "bot", "Ja.", is_error=False, metadata={"attachments": files}))
    assert quoted_files(asked, "attachments") == files and quoted_files(told, "attachments") == [] == quoted_files(asked, "phone_files")
    context = reply_context(asked, "web", has_files=True)
    assert "reply_to_turn_id" not in context
    assert context["reply_to_has_attachment"] is True and context["reply_to_from_bot"] is False


def test_the_request_of_an_old_message_is_found_without_copying_the_others():
    from nullion.chat_operator import _reply_context_anchor_chat_turns
    from nullion.runtime_store import RuntimeStore
    from types import SimpleNamespace

    store = RuntimeStore()
    for i in range(200):
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "web:a", "turn_id": f"turn:{i}",
                                      "user_message": f"Frage {i}", "assistant_reply": f"Antwort {i}", "created_at": "2026-12-31T10:00:00+00:00"})
    found = _reply_context_anchor_chat_turns(SimpleNamespace(store=store), conversation_id="web:a", reply_context_text="Antwort 3",
                                             reply_turn_ids=("turn:3",), require_exact_turn=True)
    assert found == [{"user": "Frage 3", "assistant": "Antwort 3"}]
