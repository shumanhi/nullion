"""Earlier chats on the phone: a person's own chats from every app, older messages, the search and a new chat.

It has nothing of its own. The chats, their status and their titles are those of the web app's history, and the search is
the one behind Nullion's own search for old chats.
"""
from __future__ import annotations

import secrets

from nullion.chat_store import _is_internal_history_conversation, get_chat_store
from nullion.phone_store import PhoneStore
from nullion.session_stop import reset_conversation_session
from nullion.users import is_same_persons_private_chat, parse_messaging_chat, phone_chat_id

PAGE_MESSAGES = 40
MAX_CHATS = 200
MAX_MATCHES = 40
_EXCERPT_CHARS = 240


class ChatIsBusy(Exception):
    """Nullion still works on something in this chat."""


def may_read(chat: str, user_id: str, settings) -> bool:
    """Only the person's own chats that nobody else reads. A shared workspace doesn't count, only the person."""
    principal = "telegram_chat" if user_id == "admin" else f"user:{user_id}"
    return ":background:" not in chat and not _is_internal_history_conversation(chat) and is_same_persons_private_chat(chat, settings, principal_id=principal)


def _app(chat: str) -> str:
    from nullion.app_deliveries import APP_NAMES

    parsed = parse_messaging_chat(chat)
    return APP_NAMES[parsed.channel if parsed else "web"]


def shown_message(row: dict) -> dict:
    kept = row.get("metadata") or {}
    return {"id": row["id"], "role": row["role"], "text": "" if kept.get("phone_no_words") else row["text"], "error": bool(row.get("is_error")), "at": row["created_at"],
            "turn": kept.get("phone_request"), "artifacts": kept.get("phone_files") or [], "location": bool(kept.get("phone_location")),
            "reply": kept.get("reply_to"), "voice": bool(kept.get("phone_voice"))}


def page(chat: str, *, before: int | None = None, after: int | None = None) -> dict:
    """Some messages of a chat, and from which message the next ones go on, or None if there are no more."""
    rows, more = get_chat_store().message_page(chat, PAGE_MESSAGES, before=before, after=after)
    return {"messages": [shown_message(row) for row in rows], "more": more}


def chats(store: PhoneStore, user_id: str, settings) -> list[dict]:
    history, current, found = get_chat_store(), store.current_chat(user_id), []
    for status in ("active", "archived"):
        for row in history.list_conversations(status=status, limit=1000):
            if row["id"] != current and row["message_count"] and may_read(row["id"], user_id, settings):
                found.append((row["latest_message_id"], {
                    "chat": row["id"], "title": row.get("title") or "", "app": _app(row["id"]), "count": row["message_count"],
                    "at": row.get("last_message_at") or row["created_at"], "archived": status == "archived"}))
    found.sort(key=lambda item: item[0], reverse=True)
    return [chat for _, chat in found[:MAX_CHATS]]


def search(runtime, store: PhoneStore, user_id: str, settings, words: str) -> list[dict]:
    from nullion.conversation_history_tools import search_saved_chats

    known: dict[str, bool] = {}

    def readable(chat: str) -> bool:
        if chat not in known:
            known[chat] = may_read(chat, user_id, settings)
        return known[chat]

    found = search_saved_chats(runtime, store.current_chat(user_id), words, may_read=readable, limit=MAX_MATCHES,
                               index_key=(str(getattr(runtime, "checkpoint_path", "")), "phone", user_id))
    return [{"chat": turn["conversation_id"], "message": turn["message_id"], "app": _app(turn["conversation_id"]),
             "at": turn["created_at"], "title": turn["user_message"][:_EXCERPT_CHARS],
             "text": (excerpt or turn["assistant_reply"])[:_EXCERPT_CHARS]} for turn, excerpt in found]


def start_new_chat(runtime, store: PhoneStore, user_id: str) -> None:
    """Put the chat away, as "New chat" does in the web app, and begin an empty one."""
    if store.open_requests(user_id):
        raise ChatIsBusy
    history, old = get_chat_store(), store.current_chat(user_id)
    if not history.message_page(old, 1)[0]:
        return
    new = phone_chat_id(user_id, secrets.token_hex(6))
    # The reset in the new one says that it was begun on purpose, so nothing from the person's other chats goes on in it.
    reset_conversation_session(runtime, new, history_retained=True)
    store.use_chat(user_id, new)
    history.archive_conversation(old)
    reset_conversation_session(runtime, old, history_retained=True)


def delete_chat(runtime, store: PhoneStore, user_id: str, chat: str, settings) -> bool:
    """Delete a chat that was put away, for good, like the web app does."""
    from nullion.chat_deletion import delete_chat as delete_everywhere

    history = get_chat_store()
    row = history.get_conversation(chat)
    if not row or row.get("status") != "archived" or chat == store.current_chat(user_id) or not may_read(chat, user_id, settings):
        return False
    delete_everywhere(runtime, history.delete_conversation_permanently, chat)
    return True
