"""Asking for the newest event of a kind must not walk through a long chat."""
import pytest

from nullion.runtime_store import RuntimeStore


class Unwalkable(list):
    def __reversed__(self):
        raise AssertionError("walked through the whole chat")


def event(number, kind, chat="chat"):
    return {"event_id": f"{chat}-{number}", "event_type": kind, "conversation_id": chat,
            "created_at": f"2026-12-27T00:00:{number:02d}+00:00"}


def filled(way):
    rows = [event(1, "conversation.session_reset"), event(2, "conversation.chat_turn"),
            event(3, "conversation.session_reset"), event(4, "conversation.chat_turn"),
            event(5, "conversation.session_reset", "other")]
    store = RuntimeStore()
    if way == "added":
        for row in rows:
            store.add_conversation_event(row)
    elif way == "loaded":
        store.set_conversation_events(rows)
    else:
        # Another process saved the older rows, and they arrive last.
        store.set_conversation_events(rows[3:])
        store.index_saved_conversation_events(rows[:3])
    return store


@pytest.mark.parametrize("way", ["added", "loaded", "saved elsewhere"])
def test_the_newest_event_of_a_kind_comes_from_the_index(way):
    store = filled(way)
    chat = store._conversation_events_by_conversation
    chat["chat"] = Unwalkable(chat["chat"])
    recent = store.list_recent_conversation_events
    newest = recent("chat", event_type="conversation.session_reset", limit=1)
    assert [row["event_id"] for row in newest] == ["chat-3"]
    assert recent("chat", event_type="conversation.never_happened", limit=5) == []
    newest[0]["event_id"] = "changed"
    assert recent("chat", event_type="conversation.session_reset", limit=1)[0]["event_id"] == "chat-3"


def test_several_events_still_come_in_order():
    recent = filled("loaded").list_recent_conversation_events
    assert [row["event_id"] for row in recent("chat", event_type="conversation.chat_turn", limit=2)] == ["chat-2", "chat-4"]
    assert [row["event_id"] for row in recent("chat", limit=2)] == ["chat-3", "chat-4"]


def walked(store, chat, kind):
    """What the search through the whole chat found before."""
    rows = [row for row in store.list_conversation_events(chat) if row["event_type"] == kind]
    return rows[-1:]


@pytest.mark.parametrize("way", ["added", "loaded", "saved elsewhere"])
@pytest.mark.parametrize("chat, expected", [("old", ["old-1"]), ("never", []), ("second", ["second-7"]), ("unknown", [])])
def test_the_same_reset_is_found_as_before(way, chat, expected):
    kind = "conversation.session_reset"
    rows = [event(number, kind if (name, number) in {("old", 1), ("second", 2), ("second", 7)} else "conversation.chat_turn", name)
            for number in range(1, 50) for name in ("old", "never", "second")]
    store = RuntimeStore()
    if way == "added":
        for row in rows:
            store.add_conversation_event(row)
    elif way == "loaded":
        store.set_conversation_events(rows)
    else:
        store.set_conversation_events(rows[60:])
        store.index_saved_conversation_events(rows[:60])
    found = store.list_recent_conversation_events(chat, event_type=kind, limit=1)
    assert found == walked(store, chat, kind)
    assert [row["event_id"] for row in found] == expected
