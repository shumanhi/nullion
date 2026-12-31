"""A reply to one message of a saved chat, for the apps that keep their messages in Nullion's own history: phone and web.

The app sends only the ID of the message. What it says comes from the saved chat, so it doesn't matter how old it is.
"""
from __future__ import annotations

import re

from nullion.chat_store import get_chat_store

_SHOWN_CHARS = 200
_LINE_SIGNS = re.compile(r"^[ \t]*(?:[-*•>]|#{1,6})[ \t]+", re.MULTILINE)


def quoted_message(chat: str, message_id: object) -> dict | None:
    """The message of this chat that somebody replies to, or None if there is no such message."""
    if type(message_id) is not int or not 0 < message_id < 2**53:
        return None
    rows, _ = get_chat_store().message_page(chat, 1, after=message_id - 1)
    return rows[0] if rows and rows[0]["id"] == message_id else None


def quoted_files(row: dict, kept_as: str) -> list[dict]:
    """The files that the person sent with it. Each app keeps them under its own name."""
    files = (row.get("metadata") or {}).get(kept_as) if row["role"] == "user" else None
    return [file for file in files if isinstance(file, dict)] if isinstance(files, list) else []


def quote_to_show(row: dict) -> dict:
    """What stands above the reply. A tap on it leads to the message."""
    words = _LINE_SIGNS.sub("", row["text"])        # All of it stands in one line.
    return {"id": row["id"], "role": row["role"], "text": " ".join(words.split())[:_SHOWN_CHARS]}


def reply_context(row: dict, platform: str, *, has_files: bool = False) -> dict[str, object]:
    kept, from_bot = row.get("metadata") or {}, row["role"] == "bot"
    # Only a message from Nullion names its request. A number that quotes the person's own words answers no question.
    turn = kept.get("runtime_turn_id") or kept.get("phone_request") or row.get("runtime_turn_id") if from_bot else None
    return {"platform": platform, "reply_to_message_id": str(row["id"]), "reply_to_text": row["text"],
            "reply_to_from_bot": from_bot, **({"reply_to_own_bot": True} if from_bot else {}),
            **({"reply_to_turn_id": turn} if isinstance(turn, str) and turn else {}),
            **({"reply_to_has_attachment": True} if has_files else {})}
