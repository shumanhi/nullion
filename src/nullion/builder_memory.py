"""Builder memory management — distils turns into tight workspace facts.

The builder observes each turn and learns skills. It also owns durable memory:
stable user preferences, project facts, and environment details. Memory is
scoped per workspace and rewritten into a small concise set so the prompt does
not grow without bound.

This module provides two best-effort passes:

1.  Manage one completed turn: ask the model for a structured memory rewrite
    for that workspace and replace the workspace entries with the bounded result.
2.  Compact older stores: keep compatibility with existing explicit/raw memory
    entries by distilling oversized owner buckets.

Both flows use structured JSON and validated runtime state. They do not route
from user-message words or phrase lists.

Design rules
------------
- Fails silently.  Compaction is a best-effort background pass.
- Never fires when entry count is below COMPACTION_THRESHOLD.
- Preserves entries created after RECENT_WINDOW_ENTRIES (they are still
  "hot" and should not be rewritten yet).
- Idempotent: running compaction twice should not shrink the store below a
  reasonable floor.
"""
from __future__ import annotations

import json
import logging
import os
import re
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from functools import lru_cache
from typing import Any, Iterable, Mapping, TypedDict
from uuid import uuid4

from langgraph.graph import END, START, StateGraph

from nullion.model_json import parse_model_json
from nullion.memory import (
    place_fact,
    text_replaced_by,
    user_time_zone,
    STATED_SOURCE,
    USER_OWNED_SOURCES,
    USER_WRITTEN_SOURCES,
    UserMemoryEntry,
    UserMemoryKind,
    _SECRET_OR_TOKEN_RE,
    MEMORY_GROUP_NAMES,
    memory_has_expired,
    temporary_memory_expiry,
)

logger = logging.getLogger(__name__)

COMPACTION_THRESHOLD = 20
RECENT_WINDOW_ENTRIES = 5
MAX_MEMORY_ENTRIES_PER_OWNER = 50
DEFAULT_MEMORY_LONG_TERM_LIMIT = 100
DEFAULT_MEMORY_MID_TERM_LIMIT = 100
DEFAULT_MEMORY_SHORT_TERM_LIMIT = 100
# Only matching facts are sent with a question, so keeping more costs nothing extra.
MAX_CONFIGURED_MEMORY_LIMIT = 200
MEMORY_RECALL_SCORE_INCREMENT = 1.0
MAX_MEMORY_USE_SCORE = 100.0
MAX_MEMORY_CONTEXT_CHARS = 6000
MAX_SEARCH_WORDS_CHARS = 120
MAX_TURN_FACTS = 4
# Room for four long facts in any script. A cut-off reply would save none of them.
MAX_SAVING_REPLY_TOKENS = 2000
# The user said it, wrote it in the app, or a tool really opened the page.
_GROUNDED_SOURCES = frozenset({STATED_SOURCE, "builder_memory:worked_page", "app_edit"})
MAX_TURN_TEXT_CHARS = 900
MAX_MEMORY_VALUE_CHARS = 240
MIN_MEMORY_CONFIDENCE = 0.62
MAX_VOLATILE_DIGIT_RUN = 9
MIN_VOLATILE_HEX_TOKEN = 8
_STRAIGHT_QUOTES = str.maketrans("\u2018\u2019\u201a\u201c\u201d\u201e\u00ab\u00bb", "'''\"\"\"\"\"")

_VOLATILE_MEMORY_KEY_PARTS = frozenset(
    {
        "approval",
        "approvals",
        "cron",
        "crons",
        "due",
        "error",
        "failed",
        "failure",
        "job",
        "jobs",
        "metric",
        "metrics",
        "monitor",
        "monitors",
        "pending",
        "reminder",
        "reminders",
        "runtime",
        "schedule",
        "scheduled",
        "scheduler",
        "state",
        "status",
        "unavailable",
    }
)
_VOLATILE_MEMORY_VALUE_PARTS = frozenset(
    {
        "approval",
        "approvals",
        "cron",
        "crons",
        "failed",
        "failure",
        "metric",
        "metrics",
        "monitor",
        "monitors",
        "reminder",
        "reminders",
        "runtime",
        "schedule",
        "scheduled",
        "scheduler",
        "state",
        "task",
        "tasks",
        "traffic",
        "unavailable",
    }
)
_CRON_EXPRESSION_RE = re.compile(
    r"(?<!\S)(?:\*|\d{1,2}|\*/\d{1,2}|\d{1,2}-\d{1,2}|\d{1,2},\d{1,2})(?:\s+"
    r"(?:\*|\d{1,2}|\*/\d{1,2}|\d{1,2}-\d{1,2}|\d{1,2},\d{1,2})){4}(?!\S)"
)
_ISO_DATETIME_RE = re.compile(r"\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?\b")
_EMAIL_ADDRESS_RE = re.compile(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", re.I)
_OPERATIONAL_BUILDER_TOOL_NAMES = frozenset(
    {
        "create_cron",
        "delete_cron",
        "delete_reminder",
        "disable_cron",
        "enable_cron",
        "list_crons",
        "list_reminders",
        "pause_cron",
        "resume_cron",
        "run_cron",
        "set_reminder",
        "toggle_cron",
        "update_cron",
        "update_reminder",
    }
)
_VOLATILE_HEX_TOKEN_RE = re.compile(
    rf"\b(?=[a-f0-9]*[a-f])[a-f0-9]{{{MIN_VOLATILE_HEX_TOKEN},}}\b"
    rf"|\b[a-z]+-(?=[a-f0-9]*[a-f])[a-f0-9]{{6,}}\b",
    re.I,
)


@dataclass(slots=True)
class BuilderMemoryResult:
    written: int = 0
    removed: int = 0
    skipped: str | None = None


@dataclass(frozen=True, slots=True)
class MemoryPolicy:
    long_term_limit: int = DEFAULT_MEMORY_LONG_TERM_LIMIT
    mid_term_limit: int = DEFAULT_MEMORY_MID_TERM_LIMIT
    short_term_limit: int = DEFAULT_MEMORY_SHORT_TERM_LIMIT

    @property
    def total_limit(self) -> int:
        return self.long_term_limit + self.mid_term_limit + self.short_term_limit

    def limit_for_kind(self, kind: UserMemoryKind) -> int:
        if _memory_kind_value(kind) == UserMemoryKind.PREFERENCE.value:
            return self.long_term_limit
        if _memory_kind_value(kind) == UserMemoryKind.ENVIRONMENT_FACT.value:
            return self.mid_term_limit
        return self.short_term_limit


def _memory_kind_value(kind: object) -> str:
    value = str(getattr(kind, "value", kind)).strip().lower()
    if value.endswith(".preference"):
        return UserMemoryKind.PREFERENCE.value
    if value.endswith(".environment_fact"):
        return UserMemoryKind.ENVIRONMENT_FACT.value
    if value.endswith(".fact"):
        return UserMemoryKind.FACT.value
    return value


class _BuilderMemoryState(TypedDict, total=False):
    runtime: Any
    model_client: Any
    owner: str
    user_message: str
    assistant_reply: str | None
    tool_results: list[Any]
    existing: list[UserMemoryEntry]
    baseline: tuple[UserMemoryEntry, ...] | None
    should_call_model: bool
    raw_json: str
    result: BuilderMemoryResult

_COMPACTION_SYSTEM_PROMPT = """\
You are a memory compaction assistant. You will receive a list of memory entries
for an AI assistant. Your job is to distil them into a smaller set of tight,
non-redundant facts that preserve all important information.

Rules:
- Merge duplicates and near-duplicates into a single entry.
- Remove entries that are superseded by newer ones.
- Keep entries that represent stable user preferences, facts, and environment info.
- Use concise language — each entry value should be ≤ 120 characters.
- Return ONLY a JSON array of objects with keys: "key", "value", "kind".
  "kind" must be one of: "fact", "preference", "environment_fact".
- Do not add new facts that were not in the original list.
- Return at least 1 entry.
"""

_TURN_MEMORY_SYSTEM_PROMPT = """\
You are the Builder memory manager for Nullion.

Decide what one completed turn adds to a workspace's memory. You will receive:
- the facts already saved
- one completed user/assistant turn
- compact structured tool-result metadata

Return ONLY valid JSON:
{
  "entries": [
    {
      "key": "stable_snake_case_key",
      "value": "concise fact, preference, or environment detail",
      "kind": "fact",
      "content_type": "durable_memory",
      "applies_to": "later_requests",
      "kept_for": "week or month, only for temporary_memory",
      "source_quote": "exact words from the user message, when the user stated it",
      "search_words": "related words someone might use to ask about it",
      "confidence": 0.84
    }
  ]
}

Rules:
- Keep only user facts, preferences, and temporary context that will help future turns in this workspace.
- Return only facts that are new or changed, at most 4. Facts you do not return stay saved exactly as they are.
- When the user's words make a saved fact outdated, return the new fact as durable_memory with the exact key and kind of
  the outdated one and a source_quote, however different the wording is. Never return a saved fact that did not change.
- When a page or place worked for the user's request and would help next time, save it with content_type
  "worked_page" and "page_url" set to the exact URL from the tool results.
- Use kind "preference" only for how the user wants things done, including consent and safety. Use "fact" for things about
  the user, such as where they live or work, and "environment_fact" for their setup and
  projects. How long it stays does not change the kind.
- A saved fact with kept_until ends on that day. When the user corrects it for the same period, use temporary_memory with
  the same key. Otherwise use durable_memory.
- search_words: 3 to 8 single words in the user's language with a similar meaning or the same topic, not already in the value.
- Each value must be 240 characters or less.
- Use kind "preference", "fact", or "environment_fact".
- Use durable_memory for lasting preferences, including consent and safety preferences.
- applies_to is "later_requests" only when the user clearly means it beyond this request. It is "this_request" for the
  request itself and how to handle it, such as what to look for, how to answer, or a limit on what to send, change, book
  or delete while doing it. Lasting facts about the user, such as a home, family, an allergy or something they own, are
  "later_requests" even when mentioned in passing. When in doubt about a rule, use "this_request". It is not saved.
- Every entry except worked_page needs source_quote, copied exactly from the user message. Never save a preference or
  fact that only the assistant, a tool or a page stated.
- What a scheduled job, reminder, tracker or calendar entry holds is kept there. Do not save it.
- Set content_type to "connection_state" for which apps, services, accounts or servers are connected to Nullion and what
  they provide, also when the user said it. That is read live. How the user wants a connection to be used is a preference.
- Set content_type to "forget_request" for anything the user asks to forget, delete or no longer remember, also when that
  did not work yet.
- Use temporary_memory for context stated by the user that has future value for a limited period.
  Set kept_for to "week" when useful for up to a week, such as a selected document or a decision for this week, and to
  "month" when useful over multiple weeks, such as an active project, a move, or an ongoing purchase decision.
  Include source_quote as exact text from the user message and copy the value verbatim from within that quote.
  Do not use temporary_memory for a one-off answer, unselected option, or tool or assistant output.
- Set content_type to "task_observation" for transient task status, one-off command outputs, generated artifact/report findings, delivery/output quality, raw logs, or conversation history.
- Set content_type to "secret_or_token" for secrets or tokens.
- Only durable_memory, temporary_memory and worked_page entries will be stored.
- Do not save product bug reports or regression guardrails about how tools should format, retry, attach, filter, search, route, or display results. Those are task_observation unless the user states a personal style, safety, or consent preference.
- Do not add facts not supported by the provided turn or existing memory.
- Do not rely on English trigger words; judge memory only from the full turn evidence.
- If nothing should be remembered, return {"entries": []}.
"""

_EXPLICIT_TURN_MEMORY_SYSTEM_PROMPT = """\
You extract reusable memory from exactly one completed user/assistant turn.

Return ONLY valid JSON:
{
  "entries": [
    {
      "key": "stable_snake_case_key",
      "value": "concise durable fact or preference",
      "kind": "fact",
      "content_type": "durable_memory",
      "applies_to": "later_requests",
      "kept_for": "week or month, only for temporary_memory",
      "source_quote": "exact words from the user message",
      "search_words": "related words someone might use to ask about it",
      "confidence": 0.91
    }
  ]
}

Rules:
- Use only the current turn evidence. saved_facts are the facts already saved. When the user's words make one of them
  outdated, return the new fact as durable_memory with the exact key and kind of the outdated one, however different the
  wording is. Never return a saved fact that did not change.
- search_words: 3 to 8 single words in the user's language with a similar meaning or the same topic, not already in the value.
- Include durable preferences and time-limited context the user states that should help later turns.
- Explicit user requests about future assistant style, such as response tone, emoji use, formatting,
  structure, length, urgency markers, or scan-friendly layout, are durable preferences.
- Use kind "preference" only for how the user wants things done, including consent and safety. Use "fact" for things about
  the user, such as where they live or work, and "environment_fact" for their setup and
  projects. How long it stays does not change the kind.
- A saved fact with kept_until ends on that day. When the user corrects it for the same period, use temporary_memory with
  the same key. Otherwise use durable_memory.
- Use durable_memory for lasting preferences, including consent and safety preferences.
- applies_to is "later_requests" only when the user clearly means it beyond this request. It is "this_request" for the
  request itself and how to handle it, such as what to look for, how to answer, or a limit on what to send, change, book
  or delete while doing it. Lasting facts about the user, such as a home, family, an allergy or something they own, are
  "later_requests" even when mentioned in passing. When in doubt about a rule, use "this_request". It is not saved.
- Every entry except worked_page needs source_quote, copied exactly from the user message. Never save a preference or
  fact that only the assistant, a tool or a page stated.
- What a scheduled job, reminder, tracker or calendar entry holds is kept there. Do not save it.
- Set content_type to "connection_state" for which apps, services, accounts or servers are connected to Nullion and what
  they provide, also when the user said it. That is read live. How the user wants a connection to be used is a preference.
- Set content_type to "forget_request" for anything the user asks to forget, delete or no longer remember, also when that
  did not work yet.
- Use temporary_memory for context stated by the user that has future value for a limited period.
  Set kept_for to "week" when useful for up to a week, such as a selected document or a decision for this week, and to
  "month" when useful over multiple weeks, such as an active project, a move, or an ongoing purchase decision.
  Include source_quote as exact text from the user message and copy the value verbatim from within that quote.
  Do not use temporary_memory for a one-off answer, unselected option, or tool or assistant output.
- Set content_type to "task_observation" for transient task status, generated IDs, one-off command outputs, generated artifact/report findings, delivery/output quality, raw logs, or conversation history.
- Set content_type to "secret_or_token" for secrets or tokens.
- Only durable_memory and temporary_memory entries will be stored.
- Do not rely on English trigger words. Judge the turn from its meaning and the assistant acknowledgment.
- If no reusable memory is supported by this turn, return {"entries": []}.
"""


def manage_turn_memory(
    runtime,
    model_client,
    *,
    owner: str,
    user_message: str,
    assistant_reply: str | None,
    tool_results: list[Any] | tuple[Any, ...] | None = None,
) -> BuilderMemoryResult:
    """Save what one completed turn adds. Facts the model does not return stay saved."""
    try:
        final_state = _compiled_builder_memory_graph().invoke(
            {
                "runtime": runtime,
                "model_client": model_client,
                "owner": owner,
                "user_message": user_message,
                "assistant_reply": assistant_reply,
                "tool_results": list(tool_results or []),
            },
            config={"configurable": {"thread_id": f"builder-memory:{owner or 'unknown'}"}},
        )
        result = final_state.get("result")
        return result if isinstance(result, BuilderMemoryResult) else BuilderMemoryResult(skipped="no_result")
    except Exception as exc:
        logger.debug("builder_memory: turn memory management failed: %s", exc)
        return BuilderMemoryResult(skipped="failed")


def memory_write_baseline(store, owner):
    """Take an owner-only snapshot before queueing. Never put hidden entries in a prompt."""
    entries = getattr(store, "list_user_memory_entries", None)
    if not callable(entries):
        return None
    # RuntimeStore replaces memory records on mutation. Keep references to
    # the observed versions without duplicating every value in the queue.
    return tuple(entry for entry in entries() if entry.owner == owner)


def capture_turn_memory_claims(
    runtime,
    model_client,
    *,
    owner: str,
    user_message: str,
    assistant_reply: str | None,
    baseline: tuple[UserMemoryEntry, ...] | None = None,
    admitted_at: datetime | None = None,
) -> BuilderMemoryResult:
    """Capture explicit memory claims from the current turn only."""
    try:
        store = getattr(runtime, "store", None)
        if store is None or model_client is None or not str(owner or "").strip():
            return BuilderMemoryResult(skipped="missing_context")
        admitted_at = admitted_at or datetime.now(UTC)
        existing = baseline if baseline is not None else memory_write_baseline(store, owner)
        if existing is None:
            existing = _entries_for_owner(store, owner)
        user_content = json.dumps(
            {
                "workspace_owner": owner,
                "turn": {
                    "user_message": _trim_text(user_message or "", MAX_TURN_TEXT_CHARS),
                    "assistant_reply": _trim_text(assistant_reply or "", MAX_TURN_TEXT_CHARS),
                },
                "saved_facts": _memory_payload(existing, query=str(user_message or "")),
                "limits": {
                    "max_entries": MAX_TURN_FACTS,
                    "max_value_chars": MAX_MEMORY_VALUE_CHARS,
                },
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        response = model_client.create(
            messages=[
                {"role": "system", "content": [{"type": "text", "text": _EXPLICIT_TURN_MEMORY_SYSTEM_PROMPT}]},
                {"role": "user", "content": [{"type": "text", "text": user_content}]},
            ],
            tools=[],
            max_tokens=MAX_SAVING_REPLY_TOKENS,
        )
        policy = MemoryPolicy(long_term_limit=4, mid_term_limit=4, short_term_limit=4)
        parsed_entries = _parse_turn_memory_entries(_extract_text(response), policy=policy, user_message=user_message)[:4]
        if not parsed_entries:
            return BuilderMemoryResult(skipped="empty")
        store = _memory_edit_store(runtime, existing)
        written = 0
        for item in parsed_entries:
            entry, obsolete = _replacement_memory_entry(owner=owner, item=item, existing=existing, now=admitted_at)
            # Saying it again confirms it, so its date is refreshed.
            if entry != store.get_user_memory_entry(entry.entry_id):
                for copy in obsolete:
                    _remove_memory_entry(store, copy.entry_id)
                store.add_user_memory_entry(entry)
                written += 1
        if written:
            return _commit_memory_edit(runtime, existing, store, BuilderMemoryResult(written=written), ordered=True)
        return BuilderMemoryResult()
    except Exception as exc:
        logger.debug("builder_memory: explicit turn memory capture failed: %s", exc)
        return BuilderMemoryResult(skipped="failed")


def _shown_in_prompts(entry: UserMemoryEntry, now: datetime) -> bool:
    return not memory_has_expired(entry, now) and (
        entry.expires_at is not None or is_durable_memory_entry(entry))


def record_turn_memory_capture_event(
    runtime,
    *,
    conversation_id: str | None,
    owner: str | None,
    source: str,
    result: BuilderMemoryResult | None = None,
    status: str | None = None,
    error: str | None = None,
) -> None:
    """Persist an audit event for off-path turn memory capture."""

    store = getattr(runtime, "store", None)
    if store is None or not hasattr(store, "add_conversation_event"):
        return
    normalized_owner = str(owner or "").strip()
    normalized_conversation_id = str(conversation_id or "").strip() or normalized_owner or "memory:capture"
    if not normalized_conversation_id:
        return
    result_payload = result if isinstance(result, BuilderMemoryResult) else BuilderMemoryResult(skipped="unknown")
    normalized_status = str(status or "").strip()
    if not normalized_status:
        normalized_status = "written" if result_payload.written else "skipped"
    event = {
        "conversation_id": normalized_conversation_id,
        "event_type": "conversation.memory_capture",
        "created_at": datetime.now(UTC).isoformat(),
        "owner": normalized_owner,
        "source": str(source or "turn_memory_capture").strip() or "turn_memory_capture",
        "status": normalized_status,
        "written": int(result_payload.written or 0),
        "removed": int(result_payload.removed or 0),
        "skipped": result_payload.skipped,
    }
    if error:
        event["error"] = str(error)
    try:
        store.add_conversation_event(event)
        from nullion.runtime import PersistentRuntime
        if (isinstance(runtime, PersistentRuntime)
                and runtime.checkpoint_path.suffix.lower() in {".db", ".sqlite", ".sqlite3"}):
            from nullion.runtime_receipts import checkpoint_runtime_receipts

            checkpoint_runtime_receipts(runtime, conversation_events=(event,))
            return
        checkpoint = getattr(runtime, "checkpoint", None)
        if callable(checkpoint):
            checkpoint()
    except Exception:
        logger.debug("builder_memory: unable to record memory capture event", exc_info=True)


def _memory_precheck_node(state: _BuilderMemoryState) -> dict[str, object]:
    runtime = state.get("runtime")
    store = getattr(runtime, "store", None)
    owner = str(state.get("owner") or "").strip()
    model_client = state.get("model_client")
    if store is None or model_client is None or not owner:
        return {"should_call_model": False, "result": BuilderMemoryResult(skipped="missing_context")}
    if any(getattr(result, "tool_name", "") == "memory_forget" for result in state.get("tool_results") or ()):
        # The request repeats what has to go, so it could be saved again under another name.
        return {"should_call_model": False, "result": BuilderMemoryResult(skipped="forget_request")}
    existing = _entries_for_owner(store, owner)
    return {"existing": existing, "baseline": memory_write_baseline(store, owner), "should_call_model": True}


def _memory_route_after_precheck(state: _BuilderMemoryState) -> str:
    return "model" if state.get("should_call_model") else END


def _memory_model_node(state: _BuilderMemoryState) -> dict[str, object]:
    existing = list(state.get("existing") or [])
    user_content = json.dumps(
        {
            "workspace_owner": state.get("owner") or "",
            "limits": {
                "max_entries": MAX_TURN_FACTS,
                "max_value_chars": MAX_MEMORY_VALUE_CHARS,
            },
            "existing_memory": _memory_payload(existing, query=str(state.get("user_message") or "")),
            "turn": {
                "user_message": _trim_text(state.get("user_message") or "", MAX_TURN_TEXT_CHARS),
                "assistant_reply": _trim_text(state.get("assistant_reply") or "", MAX_TURN_TEXT_CHARS),
                "tool_results": _tool_result_payload(state.get("tool_results") or []),
            },
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    try:
        response = state["model_client"].create(
            messages=[
                {"role": "system", "content": [{"type": "text", "text": _TURN_MEMORY_SYSTEM_PROMPT}]},
                {"role": "user", "content": [{"type": "text", "text": user_content}]},
            ],
            tools=[],
            max_tokens=MAX_SAVING_REPLY_TOKENS,
        )
    except Exception as exc:
        logger.debug("builder_memory: model call failed: %s", exc)
        return {"result": BuilderMemoryResult(skipped="model_failed")}
    return {"raw_json": _extract_text(response)}


def _memory_write_node(state: _BuilderMemoryState) -> dict[str, object]:
    runtime = state["runtime"]
    owner = str(state.get("owner") or "").strip()
    existing = list(state.get("existing") or [])
    store = _memory_edit_store(runtime, existing)
    policy = memory_policy_from_env()
    parsed_entries = _parse_turn_memory_entries(
        state.get("raw_json") or "", policy=policy, user_message=state.get("user_message") or "",
        page_urls=_opened_page_urls(state.get("tool_results") or []),
    )[:MAX_TURN_FACTS]
    # The user asked to save these in this same turn. That text stands.
    requested = _keys_saved_on_request(state.get("tool_results") or [])
    parsed_entries = [item for item in parsed_entries if _normalize_memory_key(str(item["key"])) not in requested]
    if not parsed_entries:
        return {"result": BuilderMemoryResult(skipped="empty")}
    now = datetime.now(UTC)
    saved = {entry.entry_id: entry for entry in _entries_for_owner(store, owner)}
    written, full, cleaned = 0, False, 0
    for item in parsed_entries:
        entry, obsolete = _replacement_memory_entry(owner=owner, item=item, existing=existing, now=now)
        current = saved.get(entry.entry_id)
        if current is not None and _same_fact(current, entry) and not obsolete:
            continue
        if current is None and _memory_kind_is_full(saved.values(), entry.kind, policy=policy):
            # Saving never removes another fact unless the user turned on cleanup.
            if smart_cleanup_enabled():
                cleaned += smart_cleanup_owner_memory(store, owner, policy=policy).removed
                saved = {row.entry_id: row for row in _entries_for_owner(store, owner)}
            if _memory_kind_is_full(saved.values(), entry.kind, policy=policy):
                full = True
                continue
        for copy in obsolete:
            _remove_memory_entry(store, copy.entry_id)
            saved.pop(copy.entry_id, None)
        store.add_user_memory_entry(entry)
        saved[entry.entry_id] = entry
        written += 1
    if not written and not cleaned:
        return {"result": BuilderMemoryResult(skipped="memory_full" if full else "unchanged")}
    result = BuilderMemoryResult(written=written, removed=cleaned)
    return {"result": _commit_memory_edit(runtime, state.get("baseline"), store, result)}


def _keys_saved_on_request(tool_results: list[Any]) -> frozenset[str]:
    outputs = (getattr(result, "output", None) for result in tool_results
               if getattr(result, "tool_name", "") == "memory_save")
    return frozenset(str(output.get("key")) for output in outputs
                     if isinstance(output, Mapping) and output.get("persisted") is True)


def _same_fact(current: UserMemoryEntry, entry: UserMemoryEntry) -> bool:
    return (current.value, current.kind, current.expires_at is None) == (entry.value, entry.kind, entry.expires_at is None)


def _memory_kind_is_full(entries, kind: UserMemoryKind, *, policy: MemoryPolicy) -> bool:
    return sum(entry.kind is kind for entry in entries) >= policy.limit_for_kind(kind)


def _opened_page_urls(tool_results: list[Any]) -> frozenset[str]:
    """Pages a completed read really opened and whose exact address is safe to save."""
    from nullion.tools import normalize_tool_status

    pages: set[str] = set()
    for result in tool_results:
        name, output = getattr(result, "tool_name", ""), getattr(result, "output", None)
        if (normalize_tool_status(getattr(result, "status", None)) != "completed" or getattr(result, "error", None)
                or not isinstance(output, Mapping)):
            continue
        if name == "web_fetch":
            found = []
            if not _refused_by_the_site(output):
                found = [output.get("final_url") or output.get("url")]
        elif name.startswith("browser_"):
            # Links listed on a page were seen, not opened, so nested links are not read.
            rows = [output, *(row for row in output.get("pages") or () if isinstance(row, Mapping))]
            found = [row.get("page_url") or row.get("url") for row in rows
                     if not _refused_by_the_site(row) and not row.get("error") and row.get("ok") is not False and row.get("executed") is not False]
        else:
            continue
        for url in found:
            if isinstance(url, str) and page_can_be_saved(url):
                pages.add(url)
    return frozenset(pages)


def _refused_by_the_site(row: Mapping) -> bool:
    return any(isinstance(row.get(name), int) and row[name] >= 400 for name in ("status_code", "http_status"))


_PRIVATE_PARAMETER_PARTS = frozenset({
    "sid", "sess", "session", "sessionid", "jsessionid", "phpsessid", "token", "auth", "key", "apikey", "code", "sig",
    "signature", "ticket", "nonce", "otp", "password", "pwd", "secret", "jwt", "email", "mail", "phone", "tel",
    "user", "username", "userid", "uid", "account", "customer", "member", "invite"})
_LOCAL_HOST_ENDINGS = (".localhost", ".local", ".internal", ".intranet", ".lan", ".home", ".corp", ".home.arpa")


def _looks_like_a_token(value: str) -> bool:
    """Long and random. An 11-character video id or a page name is not."""
    return any(len(part) > 40 or len(part) >= 16 and any(char.isdigit() for char in part)
               and any(char.isalpha() for char in part) for part in re.split(r"[-_.~+ ]", value)) or (
        len(value) > 40 and not _reads_like_words(value))


def _is_private_value(value: str) -> bool:
    digits = sum(char.isdigit() for char in value)
    phone = digits >= 7 and re.fullmatch(r"\+[\d\s().-]+|[\d\s().-]*[\s().-][\d\s().-]*|\d{10,15}", value.strip())
    # An address or parameters inside a value can carry anything, so they are not looked through.
    return "@" in value or bool(phone) or _looks_like_a_token(value) or any(mark in value for mark in ("://", "?", "=", "%"))


def _public_host(host: str) -> bool:
    import ipaddress

    try:
        return ipaddress.ip_address(host).is_global
    except ValueError:
        return "." in host and not host.endswith(_LOCAL_HOST_ENDINGS)


def page_can_be_saved(url: str) -> bool:
    """Whether the exact address holds nothing private. A trimmed address can lead elsewhere, so it is all or nothing."""
    from urllib.parse import parse_qsl, unquote, urlsplit
    from nullion.search_coverage import public_source_url, source_authentication_url

    try:
        parts = urlsplit(url)
        if (len(url) > 500 or parts.scheme not in {"http", "https"} or not parts.hostname
                or not _public_host(parts.hostname.rstrip(".").casefold()) or parts.username or parts.password
                or ";" in parts.path or source_authentication_url(url) or public_source_url(url) is None):
            return False
        for name, value in parse_qsl(parts.query, keep_blank_values=True):
            # authToken and user_id are read the same way.
            words = re.findall(r"[a-z]+", re.sub(r"(?<=[a-z])(?=[A-Z])", " ", name).casefold())
            if _PRIVATE_PARAMETER_PARTS.intersection(words) or _is_private_value(value) or _looks_like_a_token(name):
                return False
        segments = [unquote(segment) for segment in parts.path.split("/")]
        return not any("@" in part and not part.startswith("@") or _looks_like_a_token(part) for part in segments) and (
            not _is_private_value(unquote(parts.fragment)))
    except ValueError:
        return False


def _reads_like_words(segment: str) -> bool:
    """A long page name such as best-barbers-in-queens-2026 is not a token."""
    parts = [part for part in re.split(r"[-_.~+ ]", segment) if part]
    return len(parts) > 1 and max(map(len, parts)) < 25


@lru_cache(maxsize=1)
def _compiled_builder_memory_graph():
    graph = StateGraph(_BuilderMemoryState)
    graph.add_node("precheck", _memory_precheck_node)
    graph.add_node("model", _memory_model_node)
    graph.add_node("write", _memory_write_node)
    graph.add_edge(START, "precheck")
    graph.add_conditional_edges("precheck", _memory_route_after_precheck, {"model": "model", END: END})
    graph.add_edge("model", "write")
    graph.add_edge("write", END)
    return graph.compile()


def compact_memory(runtime, model_client, *, owner: str) -> int:
    """Explicit maintenance of one workspace. Ordinary turns already manage their own memory."""
    if not owner:
        return 0
    try:
        entries = [row for row in _entries_for_owner(runtime.store, owner) if row.expires_at is None]
        if len(entries) < COMPACTION_THRESHOLD:
            return 0
        store = _memory_edit_store(runtime, entries)
        written = _compact_memory_entries(store, owner, entries, model_client)
        if not written:
            return 0
        return _commit_memory_edit(runtime, entries, store, BuilderMemoryResult(written=written), atomic=True).written
    except Exception:
        logger.warning("Memory compaction could not be committed", exc_info=True)
        return 0


def _compact_memory_entries(store, owner: str, all_entries: list[UserMemoryEntry], model_client) -> int:

    # Protect repeatedly recalled memories first, then fall back to recency.
    sorted_entries = sorted(all_entries, key=_memory_survival_sort_key, reverse=True)
    recent_entries = sorted_entries[:RECENT_WINDOW_ENTRIES]
    candidate_entries = [entry for entry in sorted_entries[RECENT_WINDOW_ENTRIES:]
                         if entry.source not in USER_OWNED_SOURCES]

    if not candidate_entries:
        return 0

    # Build the compaction payload
    payload = [
        {"key": e.key, "value": e.value, "kind": e.kind.value}
        for e in candidate_entries
    ]
    user_content = (
        "Please compact these memory entries:\n\n"
        + json.dumps(payload, indent=2)
    )

    response = model_client.create(
        messages=[
            {"role": "system", "content": [{"type": "text", "text": _COMPACTION_SYSTEM_PROMPT}]},
            {"role": "user", "content": [{"type": "text", "text": user_content}]},
        ],
        tools=[],
        max_tokens=1024,
    )

    raw_text = _extract_text(response)
    compacted = _parse_compacted_entries(raw_text)
    if not compacted:
        logger.warning("builder_memory: LLM returned no compacted entries — skipping write-back")
        return 0

    # SQLite stages all replacements and removals, committing them together.
    if not all(str(item.get("value") or "").strip() for item in compacted):
        return 0
    now = datetime.now(UTC)
    written = 0
    for item in compacted:
        try:
            kind = UserMemoryKind(item["kind"])
        except (ValueError, KeyError):
            kind = UserMemoryKind.FACT
        entry = UserMemoryEntry(
            entry_id=f"compacted-{uuid4().hex[:8]}",
            owner=owner,
            kind=kind,
            key=str(item.get("key", "memory")),
            value=str(item.get("value", "")),
            created_at=now,
            updated_at=now,
        )
        store.add_user_memory_entry(entry)
        written += 1

    for entry in candidate_entries:
        _remove_memory_entry(store, entry.entry_id)

    logger.info(
        "builder_memory: compacted %d entries → %d (kept %d recent raw)",
        len(candidate_entries),
        written,
        len(recent_entries),
    )
    return written


def _extract_text(response: dict) -> str:
    content = response.get("content") or []
    parts = [
        block.get("text", "")
        for block in content
        if isinstance(block, dict) and block.get("type") == "text"
    ]
    return "".join(parts).strip()


def _parse_compacted_entries(raw: str) -> list[dict]:
    parsed = parse_model_json(raw, container=list) or []
    return [item for item in parsed if isinstance(item, dict)]


def _entries_for_owner(store, owner: str) -> list[UserMemoryEntry]:
    from nullion.memory import memory_entries_for_owner
    entries = [
        entry for entry in memory_entries_for_owner(store, owner)
        if getattr(entry, "owner", None) == owner
    ]
    return sorted(entries, key=lambda entry: (entry.kind.value, entry.key, entry.entry_id))


def smart_cleanup_enabled(environ: Mapping[str, str] | None = None) -> bool:
    env = os.environ if environ is None else environ
    value = str(env.get("NULLION_MEMORY_SMART_CLEANUP_ENABLED", "false")).strip().lower()
    return value not in {"", "0", "false", "no", "off"}


def memory_pressure_for_owner(
    store,
    owner: str,
    *,
    policy: MemoryPolicy | None = None,
) -> dict[str, object]:
    policy = policy or memory_policy_from_env()
    entries = _entries_for_owner(store, owner)
    buckets: list[dict[str, object]] = []
    full_buckets: list[dict[str, object]] = []
    for kind in (UserMemoryKind.PREFERENCE, UserMemoryKind.ENVIRONMENT_FACT, UserMemoryKind.FACT):
        count = sum(1 for entry in entries if entry.kind is kind)
        limit = policy.limit_for_kind(kind)
        bucket = {
            "kind": kind.value,
            "label": MEMORY_GROUP_NAMES[kind],
            "count": count,
            "limit": limit,
            "full": count > 0 and count >= limit,
            "can_increase": limit < MAX_CONFIGURED_MEMORY_LIMIT,
        }
        buckets.append(bucket)
        if bucket["full"]:
            full_buckets.append(bucket)
    return {
        "owner": owner,
        "full": bool(full_buckets),
        "buckets": buckets,
        "full_buckets": full_buckets,
        "can_increase": any(bool(bucket["can_increase"]) for bucket in full_buckets),
        "smart_cleanup_enabled": smart_cleanup_enabled(),
    }


def smart_cleanup_owner_memory(
    store,
    owner: str,
    *,
    policy: MemoryPolicy | None = None,
    reserve_ratio: float = 0.8,
) -> BuilderMemoryResult:
    policy = policy or memory_policy_from_env()
    entries = _entries_for_owner(store, owner)
    removed = 0
    for kind in (UserMemoryKind.PREFERENCE, UserMemoryKind.ENVIRONMENT_FACT, UserMemoryKind.FACT):
        candidates = [entry for entry in entries if entry.kind is kind]
        limit = policy.limit_for_kind(kind)
        if not candidates or len(candidates) < limit:
            continue
        if limit <= 0:
            target = 0
        else:
            target = max(0, int(limit * reserve_ratio))
            if target >= limit:
                target = max(0, limit - 1)
        keep_ids = {
            entry.entry_id
            for entry in sorted(candidates, key=_memory_recency_sort_key, reverse=True)[:target]
        }
        keep_ids.update(entry.entry_id for entry in candidates
                        if entry.source in USER_OWNED_SOURCES)
        for entry in candidates:
            if entry.entry_id in keep_ids:
                continue
            if _remove_memory_entry(store, entry.entry_id):
                removed += 1
    return BuilderMemoryResult(removed=removed, skipped=None if removed else "nothing_to_clean")


def memory_policy_from_env(environ: Mapping[str, str] | None = None) -> MemoryPolicy:
    env = os.environ if environ is None else environ
    return MemoryPolicy(
        long_term_limit=_memory_limit_from_env(
            env, "NULLION_MEMORY_LONG_TERM_LIMIT", DEFAULT_MEMORY_LONG_TERM_LIMIT
        ),
        mid_term_limit=_memory_limit_from_env(
            env,
            "NULLION_MEMORY_MID_TERM_LIMIT",
            DEFAULT_MEMORY_MID_TERM_LIMIT,
            fallback_name="NULLION_MEMORY_PROJECT_LIMIT",
        ),
        short_term_limit=_memory_limit_from_env(
            env,
            "NULLION_MEMORY_SHORT_TERM_LIMIT",
            DEFAULT_MEMORY_SHORT_TERM_LIMIT,
            fallback_name="NULLION_MEMORY_WORKING_LIMIT",
        ),
    )


def _memory_limit_from_env(
    env: Mapping[str, str],
    name: str,
    default: int,
    *,
    fallback_name: str | None = None,
) -> int:
    raw_value = env.get(name)
    if raw_value is None and fallback_name:
        raw_value = env.get(fallback_name)
    try:
        value = int(float(str(default if raw_value is None else raw_value).strip()))
    except (TypeError, ValueError):
        value = default
    if value <= 0:
        return default
    return max(0, min(value, MAX_CONFIGURED_MEMORY_LIMIT))


def _memory_payload(entries: list[UserMemoryEntry], *, query: str = "") -> list[dict[str, str]]:
    """Show saved facts so the model can reuse a key. Facts that match the turn come first."""
    from nullion.memory_recall import matching_facts

    now = datetime.now(UTC)
    durable = [entry for entry in entries if _shown_in_prompts(entry, now)
               and (entry.expires_at is None or entry.source in USER_WRITTEN_SOURCES)]
    first = matching_facts(durable, query, limit=20)
    chosen = {entry.entry_id for entry in first}
    ordered = [*first, *sorted((entry for entry in durable if entry.entry_id not in chosen),
                               key=_memory_recency_sort_key, reverse=True)]
    payload: list[dict[str, str]] = []
    budget = MAX_MEMORY_CONTEXT_CHARS
    for entry in ordered:
        item = {"key": entry.key, "value": _trim_text(entry.value, MAX_MEMORY_VALUE_CHARS), "kind": entry.kind.value}
        if entry.expires_at is not None:
            item["kept_until"] = entry.expires_at.astimezone(user_time_zone()).date().isoformat()
        budget -= len(json.dumps(item, ensure_ascii=False))
        if payload and budget < 0:
            break
        payload.append(item)
    return payload


def select_memory_entries_for_prompt(
    entries: list[UserMemoryEntry],
    *,
    policy: MemoryPolicy | None = None,
    limit_multiplier: int = 1,
    query: str | None = None,
) -> list[UserMemoryEntry]:
    policy = policy or memory_policy_from_env()
    now = datetime.now(UTC)
    active = [entry for entry in entries if not memory_has_expired(entry, now)]
    relevance = _memory_query_scores(active, query)
    selected: list[UserMemoryEntry] = []
    for kind in (UserMemoryKind.PREFERENCE, UserMemoryKind.ENVIRONMENT_FACT, UserMemoryKind.FACT):
        limit = max(0, policy.limit_for_kind(kind) * max(1, limit_multiplier))
        if limit <= 0:
            continue
        candidates = [
            entry
            for entry in active
            if entry.kind is kind
            and (
                (entry.expires_at is not None and (not query or relevance.get(entry.entry_id, 0.0) > 0))
                or (entry.expires_at is None and is_durable_memory_entry(entry))
            )
        ]
        selected.extend(sorted(candidates, key=lambda entry: (relevance.get(entry.entry_id, 0.0), _memory_survival_sort_key(entry)), reverse=True)[:limit])
    if query:
        # Query matches must reach the prompt before its bounded context is trimmed.
        selected.sort(key=lambda entry: relevance.get(entry.entry_id, 0.0), reverse=True)
    return selected


def _memory_query_scores(entries: list[UserMemoryEntry], query: str | None) -> dict[str, float]:
    """Rank stored data using corpus overlap, without classifying user intent."""
    import math
    from nullion.recall_text import search_tokens

    def tokens(text: str) -> set[str]:
        return set(search_tokens(text))

    query_tokens = tokens(str(query or ""))
    if not query_tokens:
        return {}
    documents = {
        entry.entry_id: tokens(f"{entry.key} {entry.value}")
        for entry in entries
    }
    counts = {token: sum(token in document for document in documents.values()) for token in query_tokens}
    return {identity: sum(math.log1p(len(documents) / (1 + counts[token])) for token in query_tokens & document)
            for identity, document in documents.items()}


def is_durable_memory_entry(entry: UserMemoryEntry) -> bool:
    if entry.expires_at is not None:
        return False
    if entry.source in _GROUNDED_SOURCES or entry.source in USER_OWNED_SOURCES:
        return True
    return _is_structurally_durable_memory(
        str(getattr(entry, "key", "") or ""),
        str(getattr(entry, "value", "") or ""),
    )


def _tool_result_name(tool_result: Any) -> str:
    if isinstance(tool_result, str):
        return tool_result.strip()
    if isinstance(tool_result, Mapping):
        return str(tool_result.get("tool_name") or tool_result.get("name") or "").strip()
    return str(
        getattr(tool_result, "tool_name", None)
        or getattr(tool_result, "name", None)
        or ""
    ).strip()


def should_skip_builder_reflection_for_tool_results(
    *,
    tool_names: Iterable[str] | None = None,
    tool_results: Iterable[Any] | None = None,
) -> bool:
    """Return true for turns made only of scheduler control tools.

    The Builder learns durable user/project memory and reusable workflows. Cron
    and reminder controls are operational state, so tool-backed scheduler turns
    should stay out of Builder reflection even when their final answer is useful.
    """
    names: set[str] = set()
    for name in tool_names or ():
        normalized = str(name or "").strip()
        if normalized:
            names.add(normalized)
    for result in tool_results or ():
        normalized = _tool_result_name(result)
        if normalized:
            names.add(normalized)
    return bool(names) and names <= _OPERATIONAL_BUILDER_TOOL_NAMES


def reinforce_memory_entries(store, entries: list[UserMemoryEntry]) -> int:
    if not entries:
        return 0
    now = datetime.now(UTC)
    written = 0
    for entry in entries:
        if entry.expires_at is not None:
            continue
        # Use does not change what kind of fact this is, so it cannot join the
        # always included preferences just by being looked up often.
        reinforced = replace(
            entry,
            use_count=int(getattr(entry, "use_count", 0) or 0) + 1,
            use_score=min(MAX_MEMORY_USE_SCORE,
                          float(getattr(entry, "use_score", 0.0) or 0.0) + MEMORY_RECALL_SCORE_INCREMENT),
            last_used_at=now,
        )
        try:
            usage_ids = getattr(store, "_memory_reinforcement_only_ids", None)
            usage_only = entry.entry_id not in getattr(store, "_dirty_memory_entry_ids", ()) or entry.entry_id in (usage_ids or ())
            store.add_user_memory_entry(reinforced)
            if usage_only and usage_ids is not None:
                usage_ids.add(entry.entry_id)
            written += 1
        except Exception:
            logger.debug("builder_memory: failed to reinforce memory %s", entry.entry_id, exc_info=True)
    return written


def _memory_recency_sort_key(entry: UserMemoryEntry) -> tuple[datetime, float, str]:
    dates = [value if value.tzinfo else value.replace(tzinfo=UTC)  # Older rows can lack a time zone.
             for value in (entry.last_used_at, entry.updated_at, entry.created_at) if value]
    return max(dates, default=datetime.min.replace(tzinfo=UTC)), float(entry.use_score or 0.0), entry.entry_id


def _memory_survival_sort_key(entry: UserMemoryEntry) -> tuple[float, datetime, datetime, str]:
    score = float(getattr(entry, "use_score", 0.0) or 0.0)
    def utc(value):
        if not isinstance(value, datetime):
            return datetime.min.replace(tzinfo=UTC)
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    last_used = utc(getattr(entry, "last_used_at", None))
    updated = utc(entry.updated_at or entry.created_at)
    return (score, last_used, updated, entry.entry_id)


def _tool_result_payload(tool_results: list[Any]) -> list[dict[str, str]]:
    payload: list[dict[str, str]] = []
    for result in tool_results[:8]:
        output = getattr(result, "output", None)
        detail = ""
        if isinstance(output, dict):
            for key in ("summary", "message", "path", "url", "status"):
                value = output.get(key)
                if value:
                    detail = str(value)
                    break
        elif isinstance(output, str):
            detail = output
        payload.append(
            {
                "tool_name": str(getattr(result, "tool_name", "") or "")[:80],
                "status": str(getattr(result, "status", "") or "")[:40],
                "detail": _trim_text(detail, 180),
            }
        )
    return payload


def _parse_turn_memory_entries(
    raw: str, *, policy: MemoryPolicy | None = None, user_message: str = "",
    page_urls: frozenset[str] = frozenset(),
) -> list[dict[str, object]]:
    policy = policy or memory_policy_from_env()
    data = parse_model_json(raw, container=dict) or {}
    entries = data.get("entries") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        return []
    normalized: list[dict[str, object]] = []
    seen_keys: set[str] = set()
    per_kind_seen: dict[UserMemoryKind, int] = defaultdict(int)
    for item in entries:
        if not isinstance(item, dict):
            continue
        key = _normalize_memory_key(str(item.get("key") or "memory"))
        value = _trim_text(str(item.get("value") or "").strip(), MAX_MEMORY_VALUE_CHARS)
        if not value or key in seen_keys:
            continue
        try:
            confidence = float(item.get("confidence", 1.0))
        except (TypeError, ValueError):
            confidence = 0.0
        if confidence < MIN_MEMORY_CONFIDENCE:
            continue
        try:
            kind = UserMemoryKind(str(item.get("kind") or "fact"))
        except ValueError:
            kind = UserMemoryKind.FACT
        content_type = str(item.get("content_type") or "").strip().lower()
        # A page that worked for this request is saved because it helps later ones.
        if content_type != "worked_page" and str(item.get("applies_to") or "").strip().lower() != "later_requests":
            continue
        grounded = ""
        if content_type == "temporary_memory":
            quote = _quote_from_message(item.get("source_quote"), user_message)
            if (
                kind is UserMemoryKind.PREFERENCE or not re.search(r"\w", quote) or _plain_quotes(value) not in quote
                or _SECRET_OR_TOKEN_RE.search(f"{key} {quote}")
            ):
                continue
        elif content_type == "worked_page":
            page_url = str(item.get("page_url") or "").strip()
            if page_url not in page_urls or _SECRET_OR_TOKEN_RE.search(f"{key} {value} {page_url}"):
                continue
            grounded = "builder_memory:worked_page"
            label = " ".join(word for word in value.split() if "://" not in word).strip(" :")
            value = f"{label}: {page_url}"
        elif content_type not in {"", "durable_memory"}:
            continue
        else:
            # Only the user's own words can become a lasting fact or rule.
            quote = _quote_from_message(item.get("source_quote"), user_message)
            if (len(quote) < (6 if quote.isascii() else 4) or _SECRET_OR_TOKEN_RE.search(f"{key} {value} {quote}")
                    or not _is_structurally_durable_memory(key, quote, stated=True)):
                continue
            if _value_comes_from_quote(value, quote) and _is_structurally_durable_memory(key, value, stated=True):
                grounded = STATED_SOURCE
            elif not _is_structurally_durable_memory(key, value):
                continue
        if per_kind_seen[kind] >= policy.limit_for_kind(kind):
            continue
        entry = {"key": key, "value": value, "kind": kind}
        if content_type == "temporary_memory":
            entry["temporary"] = True
            entry["kept_for"] = str(item.get("kept_for") or "").strip().lower()
        if grounded:
            entry["source"] = grounded
        if content_type != "worked_page":
            entry["quote"] = quote
        if search_words := _clean_search_words(item.get("search_words"), value):
            entry["search_words"] = search_words
        normalized.append(entry)
        seen_keys.add(key)
        per_kind_seen[kind] += 1
        if len(normalized) >= policy.total_limit:
            break
    return normalized


def _quote_from_message(quote: object, user_message: str) -> str:
    """The user's exact words the model points to, or nothing when the user did not write them."""
    words = _plain_quotes(str(quote or ""))
    found = re.search(re.escape(words), _plain_quotes(user_message), re.IGNORECASE) if words else None
    return found.group() if found else ""


def _plain_quotes(text: str) -> str:
    # An accent can be saved as one character or as two. NFC makes them the same.
    return " ".join(unicodedata.normalize("NFC", text).translate(_STRAIGHT_QUOTES).split())


def _value_comes_from_quote(value: str, quote: str) -> bool:
    """Most words of the value must be the user's own."""
    from nullion.recall_text import search_tokens

    words = set(search_tokens(value))
    return bool(words) and len(words & set(search_tokens(quote))) >= len(words) * 0.6


def _shares_a_word(value: str, quote: str) -> bool:
    from nullion.recall_text import search_tokens

    return any(len(word) > 3 or not word.isascii() for word in set(search_tokens(value)) & set(search_tokens(quote)))


def _clean_search_words(raw: object, value: str) -> str:
    from nullion.recall_text import search_tokens

    text = " ".join(str(word) for word in raw) if isinstance(raw, (list, tuple)) else str(raw or "")
    if _SECRET_OR_TOKEN_RE.search(text):
        return ""
    known, kept, size = set(search_tokens(value)), [], 0
    for word in dict.fromkeys(text.replace(",", " ").split()):
        size += len(word) + 1
        if size > MAX_SEARCH_WORDS_CHARS:
            break
        if word.casefold() not in known:
            kept.append(word)
    return " ".join(kept)


def _is_structurally_durable_memory(key: str, value: str, *, stated: bool = False) -> bool:
    """Reject model-proposed memory that is shaped like runtime state.

    This is a post-model structured-output validator. It does not route or
    decompose user intent from prose; it checks the generated memory key/value
    for machine identifiers that should remain operational state.
    """
    key_parts = [part for part in _normalize_memory_key(key).split("_") if part]
    if key_parts and key_parts[-1] == "id":
        return False
    if stated:
        # The user's own words are evidence. Only machine-shaped values are refused below.
        return not (_has_runtime_shaped_token(value) or _has_cron_expression(value) or _has_iso_datetime(value))
    if any(part in _VOLATILE_MEMORY_KEY_PARTS for part in key_parts):
        return False
    value_parts = [part for part in _normalize_memory_key(value).split("_") if part]
    if any(part in _VOLATILE_MEMORY_VALUE_PARTS for part in value_parts):
        return False
    if _has_long_digit_run(value):
        return False
    if _has_runtime_shaped_token(value):
        return False
    if _has_cron_expression(value):
        return False
    if _has_iso_datetime(value):
        return False
    if _has_email_address(value):
        return False
    return True


def _has_long_digit_run(value: str) -> bool:
    run = 0
    for char in value:
        if char.isdigit():
            run += 1
            if run >= MAX_VOLATILE_DIGIT_RUN:
                return True
        else:
            run = 0
    return False


def _has_runtime_shaped_token(value: str) -> bool:
    return bool(_VOLATILE_HEX_TOKEN_RE.search(value))


def _has_cron_expression(value: str) -> bool:
    return bool(_CRON_EXPRESSION_RE.search(value))


def _has_iso_datetime(value: str) -> bool:
    return bool(_ISO_DATETIME_RE.search(value))


def _has_email_address(value: str) -> bool:
    return bool(_EMAIL_ADDRESS_RE.search(value))


def _normalize_memory_key(value: str) -> str:
    from nullion.memory import _slug_key

    return _slug_key(value)


def _trim_text(value: str, limit: int) -> str:
    text = " ".join(str(value or "").split())
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip() + "..."


def _replacement_memory_entry(
    *,
    owner: str,
    item: dict[str, object],
    existing: list[UserMemoryEntry],
    now: datetime,
) -> tuple[UserMemoryEntry, tuple[UserMemoryEntry, ...]]:
    """Return the entry to save, and older copies of the same fact to remove with it."""
    key = _normalize_memory_key(str(item["key"]))
    kind = item["kind"]
    temporary = item.get("temporary") is True
    quote = str(item.get("quote") or "")
    place = place_fact(existing, owner=owner, key=key, kind=kind, temporary=temporary, own_words=bool(quote))
    entry_id, previous = place.entry_id, place.previous
    if place.protected:
        return previous, ()
    source = "builder_memory:temporary" if temporary else str(item.get("source") or "builder_memory:durable")
    expires_at = temporary_memory_expiry(kind, now, str(item.get("kept_for") or "")) if temporary else None
    if previous and (previous.source in USER_OWNED_SOURCES or previous.kind is UserMemoryKind.PREFERENCE) and quote:
        if not _shares_a_word(str(item["value"]), quote):
            item = {**item, "value": quote}
        source = STATED_SOURCE
        if previous.kind is UserMemoryKind.PREFERENCE:
            # It stays in every question, whatever kind the correction came as.
            kind = UserMemoryKind.PREFERENCE
        if temporary and previous.source in USER_WRITTEN_SOURCES:
            # Same period: the user's end date stays, and so does the user's ownership of it.
            source, expires_at, temporary = previous.source, previous.expires_at, False
    if previous and previous.value != item["value"] and not temporary:
        # The question that found the old fact must find the new one.
        item = {**item, "search_words": _clean_search_words(
            f"{item.get('search_words') or ''} {previous.search_words} {previous.value}", str(item["value"]))}
    entry = UserMemoryEntry(
        entry_id=entry_id,
        owner=owner,
        kind=kind,
        key=key,
        value=str(item["value"]),
        source=source,
        search_words=str(item.get("search_words") or getattr(previous, "search_words", "") or ""),
        replaced_value="" if temporary else text_replaced_by(str(item["value"]), previous, *place.obsolete),
        expires_at=expires_at,
        created_at=previous.created_at if previous and previous.created_at is not None else now,
        updated_at=now,
        use_count=int(getattr(previous, "use_count", 0) or 0) if previous else 0,
        use_score=float(getattr(previous, "use_score", 0.0) or 0.0) if previous else 0.0,
        last_used_at=getattr(previous, "last_used_at", None) if previous else None,
    )
    return entry, place.obsolete


def _remove_memory_entry(store, entry_id: str) -> bool:
    remover = getattr(store, "remove_user_memory_entry", None)
    if callable(remover):
        return bool(remover(entry_id))
    for collection_name in ("user_facts", "preferences", "environment_facts"):
        collection = getattr(store, collection_name, None)
        if isinstance(collection, dict) and entry_id in collection:
            collection.pop(entry_id, None)
            return True
    return False


def _memory_edit_store(runtime, existing):
    from nullion.runtime import PersistentRuntime
    from nullion.runtime_persistence import _is_sqlite_runtime_path
    from nullion.runtime_store import RuntimeStore

    if not isinstance(runtime, PersistentRuntime) or not _is_sqlite_runtime_path(runtime.checkpoint_path):
        return runtime.store
    staged = RuntimeStore()
    for entry in existing:
        staged._user_memory_collection_for_kind(entry.kind)[entry.entry_id] = entry
    return staged


def _commit_memory_edit(runtime, existing, store, result, *, ordered=False, atomic=False) -> BuilderMemoryResult:
    if store is not runtime.store:
        from nullion.runtime_persistence import commit_builder_memory

        with runtime._checkpoint_lock:
            written, removed = commit_builder_memory(
                runtime.store, runtime.checkpoint_path, existing or [], store, ordered=ordered, atomic=atomic)
        return BuilderMemoryResult(written=written, removed=removed)
    checkpoint = getattr(runtime, "checkpoint", None)
    if callable(checkpoint):
        try:
            checkpoint()
        except Exception:
            logger.debug("builder_memory: checkpoint failed", exc_info=True)
            return BuilderMemoryResult(skipped="failed")
    return result


__all__ = [
    "BuilderMemoryResult",
    "COMPACTION_THRESHOLD",
    "DEFAULT_MEMORY_LONG_TERM_LIMIT",
    "DEFAULT_MEMORY_MID_TERM_LIMIT",
    "DEFAULT_MEMORY_SHORT_TERM_LIMIT",
    "MemoryPolicy",
    "MAX_MEMORY_ENTRIES_PER_OWNER",
    "RECENT_WINDOW_ENTRIES",
    "compact_memory",
    "manage_turn_memory",
    "memory_pressure_for_owner",
    "memory_policy_from_env",
    "reinforce_memory_entries",
    "select_memory_entries_for_prompt",
    "should_skip_builder_reflection_for_tool_results",
    "smart_cleanup_enabled",
    "smart_cleanup_owner_memory",
]
