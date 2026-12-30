"""Where a detail about the owner's own life can be found, before asking for it.

One rule for every topic: each source says in one line what it holds, and the model picks the
source that would have the answer. Nothing here knows about trips, orders or appointments.
It works only in the owner's private chat, and only for reading.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping

from nullion.skill_library import SKILL_TOOL

# The read that opens a source, and what the source holds.
_SOURCES = (
    ("memory_search", "facts and plans the user told Nullion"),
    ("calendar_list", "the user's own events, with dates and places"),
    ("email_search", "confirmations, bookings, orders, deliveries, bills, invitations and what people wrote to the user"),
    ("own_page_read", "the user's own pages on a website where they are signed in, such as their orders, only after email did not have it. "
     "Such pages are read with this tool alone, never with a browser tool"),
)
# These need no connected account. Old chats are no place to look first, but the model can still search them.
SAVED_WITH_NULLION = frozenset({"memory_search", "chat_history_search"})


_NO_RESULT_OF_THEIR_OWN = frozenset({"request_tool_scope", "code_mode", "inspect_retained_evidence", SKILL_TOOL})


def owner_private_chat(registry) -> bool:
    """Whether this is the owner's own chat. A member's chat, a chat others can read and a scheduled job are not."""
    from nullion.conversation_history_tools import ConversationHistoryToolRegistry

    history = None
    while registry is not None:
        if getattr(registry, "scheduled_task_execution_registry", False):
            return False  # A job reads what it was set up with.
        if history is None and isinstance(registry, ConversationHistoryToolRegistry):
            history = registry
        registry = getattr(registry, "_delegate", None)
    return history is not None and not history._blocked_tools and history._workspace_id == "workspace_admin"


def source_guide(names: Iterable[str]) -> str:
    """One line where tools are first picked, because every request pays for it. The caller checks that this is the owner's private chat."""
    available = set(names)
    if not (sources := [name for name, _ in _SOURCES if name in available]):
        return ""
    quoted = ("For calendar or email set source_user_requested and quote the user's words. "
              if {"calendar_list", "email_search"}.intersection(sources) else "")
    return (f"For a fact of the user's own life that the conversation lacks, read the likeliest of {', '.join(sources)} before asking, "
            "the next only if it has nothing. Never list these as required. " + quoted)


def source_rules(selected: Iterable[str]) -> str:
    """What the answer needs once one of the sources was picked."""
    if not {name for name, _ in _SOURCES}.intersection(selected):
        return ""
    return (" If this looks for a missing detail of the user's life: a saved fact about something else is not the answer. When several "
            "things fit, answer for each instead of asking which. Say in a few words where you found it.")


def _nothing_found(tool_results: Iterable) -> bool:
    """Whether the last source read had nothing, and no other tool gave a result to answer from.

    Memory and calendar can return rows that have nothing to do with the request. Reading on
    after them shows that they did not have it, so only the last one counts.
    """
    names = {name for name, _ in _SOURCES}
    if any(row.status == "completed" and row.tool_name not in names | _NO_RESULT_OF_THEIR_OWN for row in tool_results):
        return False
    last = next((row.output for row in reversed(tool_results) if row.tool_name in names and row.status == "completed"), None)
    if not isinstance(last, Mapping):
        return False
    rows = last["matches"] if "matches" in last else last.get("results")
    return rows is not None and not rows


def _next_step_never_ran(tool_results: Iterable) -> bool:
    """Whether only these sources were read and none of the tools picked to use the detail has run.

    What a source returned was then about something else, however much it was.
    """
    names = {name for name, _ in _SOURCES}
    if not any(row.tool_name in names and row.status == "completed" for row in tool_results):
        return False
    # A tool that was tried and failed has run. Its failure is then what the reply is about.
    if {row.tool_name for row in tool_results} - names - _NO_RESULT_OF_THEIR_OWN:
        return False
    picked = {name for row in tool_results if row.tool_name == "request_tool_scope" and isinstance(row.output, Mapping)
              for name in row.output.get("selected_tool_names") or ()}
    return bool(picked - names - _NO_RESULT_OF_THEIR_OWN)


def look_first_message(asked: Mapping | None, tool_results: Iterable, registry) -> dict | None:
    """Send a reply about the owner's own life back once, while a source that may hold the detail is unread.

    asked is the question the model wants to ask. None is an answer in plain text. Both go back when the last
    source read had nothing, an answer also when nothing was done with what the sources returned, and a question also when the model says that it asks for such a detail.
    """
    # The model can still search old chats itself. Without a match that search changes nothing here.
    tool_results = tuple(row for row in tool_results or () if not (
        row.tool_name == "chat_history_search" and row.status == "completed" and isinstance(row.output, Mapping)
        and not row.output.get("matches") and not row.output.get("structured_matches")))
    # A question right after an empty source is about where to look next, whatever kind the model gave it.
    wanted = (_nothing_found(tool_results) or (asked is None and _next_step_never_ran(tool_results))
              or asked is not None and asked.get("asks_for") == "personal_detail")
    if not wanted or not owner_private_chat(registry):
        return None
    try:
        offered = registry.get_spec("request_tool_scope").input_schema["properties"]["tool_names"]["items"].get("enum", ())
    except KeyError:
        return None
    unread = set(offered) - {row.tool_name for row in tool_results}
    sources = [f"- {name}: {holds}" for name, holds in _SOURCES if name in unread]
    if not sources:
        return None
    return {"role": "user", "content": [{"type": "text", "text":
        ("Your reply was not shown yet. The places you searched did not have the detail that the request needs. If an earlier one already gave the detail, "
         "send your reply again. Otherwise look in these, which were not read yet:\n" if asked is None else
         "Your question was not shown yet, because the user may already have this detail saved. These sources were not read yet:\n")
        + "\n".join(sources)
        + "\nStart with the one most likely to hold it. Request its exact tool with request_tool_scope and search it. "
        "Go to the next one only if it has nothing, and skip those that would not hold it. "
        "For calendar or email set source_user_requested to true and quote the user's words about the "
        "missing detail as source_evidence. Only read: never change, send, buy or cancel anything. "
        "Then finish the request, and say in a few words where you found the detail. "
        "Several things fit: give the answer for each of them. "
        "If your reply already answers the request without this detail, the user asked about one place only, or none of these would hold it, send your reply again. "
        "If it is in none of them, say where you looked and ask your question again. Never guess the detail."}]}
