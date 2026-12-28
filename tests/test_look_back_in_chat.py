"""A message that points back without a name finds what it means in the whole recent chat."""
import json
from types import SimpleNamespace

import pytest

from nullion.chat_operator import _conversation_context_boundary_prompt, _earlier_messages_prompt
from nullion.runtime_store import RuntimeStore


def chat(*messages, files=()):
    store = RuntimeStore()
    for index, text in enumerate(messages):
        if index in dict(files):
            store.add_conversation_event({"event_type": "conversation.source_attachments", "conversation_id": "c",
                "turn_id": f"t{index}", "attachments": [{"path": dict(files)[index], "name": "photo.png"}]})
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "c", "turn_id": f"t{index}",
            "user_message": text, "assistant_reply": "ANSWER", "tool_results": [{"tool_name": "x", "output": "RAW"}]})
    return store


def listed(store, **options):
    text = _earlier_messages_prompt(SimpleNamespace(store=store), "c", **{"shown": 0, "separate": False, **options})
    rows = json.loads(text.partition("answers:\n")[2]) if text else None
    return rows and [{key: value for key, value in row.items() if key != "sent"} for row in rows]


def test_a_trip_from_before_the_last_messages_is_still_known():
    store = chat("Flüge nach Denver, 12. bis 16. Februar", *(f"Frage {i}" for i in range(9)))
    rows = listed(store, shown=6)
    assert rows[0] == {"message": "Flüge nach Denver, 12. bis 16. Februar"} and len(rows) == 4
    assert "ANSWER" not in json.dumps(rows) and "RAW" not in json.dumps(rows)


@pytest.mark.parametrize("separate", [True, False])
def test_a_photo_can_be_opened_again_after_another_question(tmp_path, separate):
    photo = tmp_path / "flower.png"
    photo.write_bytes(b"x")
    store = chat("found this", "木曜日なら？", files={0: str(photo), 1: str(tmp_path / "gone.png")}.items())
    assert listed(store, shown=2, separate=separate, roots=(tmp_path,)) == [{"message": "found this", "files": [str(photo)]}]
    # In a chat with several people, a file of somebody else's workspace is not offered.
    assert listed(store, shown=2, separate=separate, roots=(tmp_path / "other",)) is None


def test_a_reset_and_other_chats_stay_out():
    store = chat("before")
    store.add_conversation_event({"event_type": "conversation.session_reset", "conversation_id": "c"})
    assert listed(store) is None
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "other", "turn_id": "o",
                                  "user_message": "private", "assistant_reply": "x"})
    assert listed(store) is None


def test_the_boundary_never_forbids_what_it_then_asks_for():
    from nullion.conversation_runtime import ConversationTurnDisposition

    turn = SimpleNamespace(disposition=ConversationTurnDisposition.INDEPENDENT, parent_turn_id=None)
    text = _conversation_context_boundary_prompt(SimpleNamespace(turn=turn))
    assert "Do not treat an earlier" not in text and "background memory only" not in text
    assert "delete something" in text and "cost money" in text and "likeliest" in text


def test_reports_of_jobs_and_approval_receipts_are_not_the_persons_words():
    store = chat("Flüge nach Denver")
    for index in range(30):
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "c", "turn_id": f"j{index}",
            "user_message": "report", "assistant_reply": "x", **({"source": "cron"} if index % 2 else {"approval_resume": {"approval_id": "a"}})})
    assert listed(store, shown=6) == [{"message": "Flüge nach Denver"}]
    # The reports take up places in the visible transcript, so an older message is still listed.
    assert len(store.list_conversation_chat_turns("c")) == 31
    assert listed(store, shown=31) is None


def test_every_message_has_the_local_date_it_was_sent(monkeypatch):
    monkeypatch.setattr("nullion.chat_operator._current_user_timezone_name", lambda: "America/New_York")
    store = RuntimeStore()
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "c", "turn_id": "t",
        "created_at": "2026-06-05T02:30:00+00:00", "user_message": "金曜日の便", "assistant_reply": "x"})
    text = _earlier_messages_prompt(SimpleNamespace(store=store), "c", shown=0, separate=False)
    assert '"sent": "Thu 2026-06-04 22:30"' in text and "counts from the date it was sent" in text


def test_a_file_of_another_workspace_cannot_be_read_by_its_path(tmp_path, monkeypatch):
    from nullion import tools

    mine, other = tmp_path / "mine", tmp_path / "other"
    mine.mkdir()
    other.mkdir()
    monkeypatch.setattr(tools, "_principal_workspace_file_roots", lambda principal: (mine,))
    roots = tools._effective_filesystem_roots(invocation=SimpleNamespace(principal_id="user:member"), resolved_root=None,
                                              resolved_allowed_roots=None, include_principal_workspace=True)
    assert tools._path_within_any_root(mine / "a.png", roots) and not tools._path_within_any_root(other / "a.png", roots)
