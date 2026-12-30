"""Emails in the list of decisions, replies saved twice, and what a person reads when something failed."""
import logging
from types import SimpleNamespace

import pytest

from nullion.approval_display import approval_display_from_request
from nullion.chat_store import ChatStore
from nullion.error_text import UNEXPECTED_ERROR, shown_error

CHAT = "telegram:201"
FAILED = "The request stopped before I could finish."


@pytest.mark.parametrize("to", ["ana@example.com, ben@example.com", ["ana@example.com", "ben@example.com"]])
def test_an_email_approval_names_recipient_and_subject(to):
    shown = approval_display_from_request(SimpleNamespace(
        action="use_tool", resource="email_send", request_kind="tool",
        context={"tool_name": "email_send", "tool_arguments": {"to": to, "subject": "Garden day", "body": "Hello"}}))
    assert shown.facts == ("To: ana@example.com, ben@example.com", "Subject: Garden day")
    assert "> Subject: Garden day" in shown.detail


def turn(number, minute, **more):
    return {"event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": f"telegram-update:{number}",
            "created_at": f"2026-12-30T00:{minute:02}:09.647603+00:00", "user_message": f"Question {number}",
            "assistant_reply": FAILED, "history_state": "terminal", **more}


@pytest.fixture
def chat(tmp_path, monkeypatch):
    from nullion import chat_store

    store, clock = ChatStore(tmp_path / "chat.db"), []
    monkeypatch.setattr(chat_store, "_now", lambda: clock[-1])

    def say(role, text, minute):
        clock.append(f"2026-12-30T00:{minute:02}:09+00:00")
        store.save_message(CHAT, role, text)

    return SimpleNamespace(store=store, say=say)


def replies(chat):
    return [row["text"] for row in chat.store.load_messages(CHAT) if row["role"] == "bot"]


def test_a_failed_request_is_shown_once_after_the_chat_moved_on(chat):
    from nullion.chat_history_projection import project_terminal_chat_turn

    for number, minute in ((1, 10), (2, 15)):
        chat.say("user", f"Question {number}", minute)
        chat.say("bot", FAILED, minute)
    for step in range(12):
        chat.say("user", f"More {step}", 20 + step)
        chat.say("bot", f"Answer {step}", 20 + step)
    for event in (turn(1, 10), turn(2, 15)):
        project_terminal_chat_turn(event, store=chat.store)
    assert replies(chat) == [FAILED, FAILED, *(f"Answer {step}" for step in range(12))]


def test_a_reply_that_is_already_there_twice_is_shown_once(chat):
    """Chats from before the fix keep both rows. Two real failures stay two."""
    for number, minute in ((1, 10), (2, 11)):
        chat.say("user", f"Question {number}", minute)
        chat.say("bot", FAILED, minute)
    chat.say("user", "And now?", 30)
    chat.say("bot", "Now it works.", 30)
    with chat.store._connect() as conn:
        for number, minute in ((1, 10), (2, 11)):
            conn.execute("INSERT INTO messages(conversation_id,role,text,metadata,is_error,created_at,runtime_turn_id)"
                         " SELECT conversation_id,role,text,?,0,?,? FROM messages WHERE role='bot' ORDER BY id LIMIT 1",
                         (chat.store._encrypt_text('{"_runtime_history_projection_at": "x"}'),
                          turn(number, minute)["created_at"], f"telegram-update:{number}"))
    assert replies(chat) == [FAILED, FAILED, "Now it works."]


def test_only_sentences_of_our_own_are_shown(tmp_path, caplog):
    from nullion.skill_library import write_skill_text

    caplog.set_level(logging.ERROR)
    with pytest.raises(OSError) as refused:
        (tmp_path / "secret-folder" / "x").read_text()
    assert shown_error(refused.value) == UNEXPECTED_ERROR
    assert shown_error(refused.value, "The keys could not be saved.") == "The keys could not be saved."
    assert "secret-folder" in caplog.text
    with pytest.raises(ValueError) as wrong:
        ChatStore(tmp_path / "chat.db").load_messages(CHAT, local_date="not a day")
    assert shown_error(wrong.value) == UNEXPECTED_ERROR
    assert shown_error(ValueError("never raised")) == UNEXPECTED_ERROR
    with pytest.raises(ValueError) as own:
        write_skill_text(name="", description="", body="")
    assert shown_error(own.value).startswith("A skill needs a name")


def test_the_chat_and_the_model_test_keep_only_what_a_person_can_fix(tmp_path):
    """A wrong key stays readable. A path or an address goes to the log."""
    import httpx
    import openai

    from nullion.model_clients import ModelClientConfigurationError, build_model_client_from_settings
    from nullion.web_app import _chat_error_text, _shown_error_text

    answer = httpx.Response(401, request=httpx.Request("POST", "https://model.example/v1"))
    wrong_key = openai.AuthenticationError(
        "Error code: 401 - {'error': {'message': 'Incorrect API key provided.', 'code': 'invalid_api_key'}}",
        response=answer, body=None)
    assert _shown_error_text(wrong_key, "x") == "Error code: 401 — Incorrect API key provided."
    assert "Incorrect API key provided." in _chat_error_text(wrong_key)
    with pytest.raises(OSError) as refused:
        (tmp_path / "secret-folder" / "x").read_text()
    assert _shown_error_text(refused.value, "The model could not be tested.") == "The model could not be tested."
    assert _chat_error_text(refused.value).endswith(f"Error: {UNEXPECTED_ERROR}")
    with pytest.raises(ModelClientConfigurationError) as own:
        build_model_client_from_settings(SimpleNamespace(model=SimpleNamespace(provider="no-such-provider")))
    assert _shown_error_text(own.value) == str(own.value)
