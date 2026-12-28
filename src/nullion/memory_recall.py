"""Choose which saved facts go with a question. Runs locally, without a model call.

Preferences are always included, in a small bounded block, and so are the facts the person
stated while they are few. Other facts are included only when they match the question.
The index is built in memory from the current facts each time, so an edited or deleted
fact can never be found by its old text.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from datetime import UTC, datetime
import sqlite3
import threading
import time

from nullion.memory import USER_OWNED_SOURCES, UserMemoryEntry, UserMemoryKind, effective_memory_kind
from nullion.recall_text import search_tokens

MAX_MATCHING_FACTS = 5
# Guessed preferences, newest first. What the person said themselves comes on top.
PROFILE_CHARS = 6000
# Other lasting facts the person stated, newest first. While they are few, every question gets them,
# because no word lookup knows that a dish can touch an allergy. Beyond this they have to match.
STATED_FACT_CHARS = 2000
# Words found in this share of past questions, or of past replies, carry no topic.
# This is measured from the person's own chats, so it works in any language.
_COMMON_SHARE = 0.15
_FAIRLY_COMMON_SHARE = 0.05
_COMMON_REPLY_SHARE = 0.4
_MIN_PAST_QUESTIONS = 20
_CACHE_SECONDS = 600
WordCounts = tuple[int, Counter, Counter]
_NO_COUNTS: WordCounts = (0, Counter(), Counter())
_cache: dict[tuple[int, str], tuple[float, WordCounts]] = {}
_cache_lock = threading.Lock()


def count_past_words(turns: Iterable[tuple[str, str]]) -> WordCounts:
    total, asked, replied = 0, Counter(), Counter()
    for question, reply in turns:
        words = search_tokens(question)
        if words:
            total += 1
            asked.update(words)
            replied.update(search_tokens(reply[:4000]))
    return total, asked, replied


def past_words(store, conversation_id: str | None) -> WordCounts:
    """Word counts of recent turns in this conversation, kept for ten minutes."""
    reader = getattr(store, "list_recent_conversation_events", None)
    if not conversation_id or not callable(reader):
        return _NO_COUNTS
    key, now = (id(store), conversation_id), time.monotonic()
    with _cache_lock:
        saved = _cache.get(key)
        if saved and now - saved[0] < _CACHE_SECONDS:
            return saved[1]
    try:
        events = reader(conversation_id=conversation_id, event_type="conversation.chat_turn", limit=200)
        result = count_past_words(
            (str(event.get("user_message") or ""), str(event.get("assistant_reply") or "")) for event in events)
    except Exception:
        return _NO_COUNTS
    with _cache_lock:
        if len(_cache) > 50:
            _cache.clear()
        _cache[key] = (now, result)
    return result


def matching_facts(
    entries: list[UserMemoryEntry], query: str, *, past: WordCounts = _NO_COUNTS,
    limit: int = MAX_MATCHING_FACTS,
) -> list[UserMemoryEntry]:
    words = search_tokens(query)
    if not entries or not words:
        return []
    documents = [search_tokens(f"{entry.key.replace('_', ' ')} {entry.value} {entry.search_words}") for entry in entries]
    in_facts = Counter(word for document in documents for word in document)
    total, asked, replied = past

    def says_nothing(word: str) -> bool:
        if total < _MIN_PAST_QUESTIONS:
            return in_facts[word] > max(3, len(entries) // 5)
        share = asked[word] / total
        if replied[word] / total > _COMMON_REPLY_SHARE and in_facts[word] > 0:
            return True
        return share > _COMMON_SHARE and in_facts[word] > 1 or share > _FAIRLY_COMMON_SHARE and in_facts[word] > 2

    words = [word for word in words if not says_nothing(word)]
    if not words:
        return []
    index = sqlite3.connect(":memory:")
    try:
        index.execute("CREATE VIRTUAL TABLE facts USING fts5(body, tokenize='porter unicode61')")
        index.executemany("INSERT INTO facts(rowid, body) VALUES (?, ?)",
                          ((number, " ".join(document)) for number, document in enumerate(documents, start=1)))
        rows = index.execute("SELECT rowid FROM facts WHERE facts MATCH ? ORDER BY bm25(facts), rowid LIMIT ?",
                             (" OR ".join(f'"{word}"' for word in words), limit)).fetchall()
    finally:
        index.close()
    return [entries[number - 1] for number, in rows]


def _newest(entry: UserMemoryEntry) -> datetime:
    value = entry.updated_at or entry.created_at or datetime.min
    return value if value.tzinfo else value.replace(tzinfo=UTC)


def split_always_included(entries: list[UserMemoryEntry]) -> tuple[list[UserMemoryEntry], list[UserMemoryEntry]]:
    """Return (always included, included only when they match). The app shows this same split."""
    now = datetime.now(UTC)
    asked, learned, stated, rest, used, stated_used = [], [], [], [], 0, 0
    for entry in sorted(entries, key=_newest, reverse=True):
        size = len(entry.key) + len(entry.value) + 3
        lasting = entry.expires_at is None or entry.source in USER_OWNED_SOURCES
        if lasting and not entry.calendar_provider and (
                effective_memory_kind(entry, now) is UserMemoryKind.PREFERENCE):
            # The person said these themselves. Consent rules must never be left out.
            if entry.source in USER_OWNED_SOURCES:
                asked.append(entry)
                continue
            if used + size <= PROFILE_CHARS:
                learned.append(entry)
                used += size
                continue
        elif lasting and not entry.calendar_provider and entry.source in USER_OWNED_SOURCES and (
                stated_used + size <= STATED_FACT_CHARS):
            stated.append(entry)
            stated_used += size
            continue
        rest.append(entry)
    return [*asked, *learned, *stated], rest


def memory_for_question(entries: list[UserMemoryEntry], query: str, *, past: WordCounts = _NO_COUNTS) -> list[UserMemoryEntry]:
    from nullion.builder_memory import _shown_in_prompts, select_memory_entries_for_prompt

    now = datetime.now(UTC)
    usable = [entry for entry in entries if _shown_in_prompts(entry, now)]
    always, rest = split_always_included(usable)
    calendar = [entry for entry in entries if entry.calendar_provider]
    return [*always, *matching_facts(rest, query, past=past),
            *(select_memory_entries_for_prompt(calendar, query=query) if calendar else ())]
