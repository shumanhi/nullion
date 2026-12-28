"""A compact, structured record of one completed turn, for background learning."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Sequence


class TurnOutcome(str, Enum):
    SUCCESS = "success"          # LLM replied, no errors, no suspension
    SUSPENDED = "suspended"      # Stopped for approval
    FAILED = "failed"            # Exception / no reply
    PARTIAL = "partial"          # Some tools failed but reply produced


class TaskCategory(str, Enum):
    FETCH = "fetch"              # web fetch, HTTP requests
    SEARCH = "search"            # web search, information lookup
    FILE = "file"                # file read/write/create
    TERMINAL = "terminal"        # shell/exec commands
    EMAIL = "email"              # email operations
    CALENDAR = "calendar"        # calendar operations
    MEMORY = "memory"            # memory read/write
    CHITCHAT = "chitchat"        # conversational, no tools
    MIXED = "mixed"              # multiple categories
    UNKNOWN = "unknown"


@dataclass(slots=True)
class TurnSignal:
    """A compact structured observation of one completed turn."""
    signal_id: str
    recorded_at: datetime
    user_message: str
    tool_names: tuple[str, ...]       # ordered list of tools invoked
    tool_count: int
    outcome: TurnOutcome
    category: TaskCategory
    assistant_reply_length: int       # proxy for response complexity
    had_approval_request: bool
    had_tool_errors: bool
    conversation_id: str


_TOOL_CATEGORY_MAP: dict[str, TaskCategory] = {
    "web_fetch": TaskCategory.FETCH,
    "fetch_url": TaskCategory.FETCH,
    "web_search": TaskCategory.SEARCH,
    "search_web": TaskCategory.SEARCH,
    "terminal_exec": TaskCategory.TERMINAL,
    "exec": TaskCategory.TERMINAL,
    "read_file": TaskCategory.FILE,
    "write_file": TaskCategory.FILE,
    "list_files": TaskCategory.FILE,
    "send_email": TaskCategory.EMAIL,
    "read_email": TaskCategory.EMAIL,
    "search_email": TaskCategory.EMAIL,
    "list_calendar": TaskCategory.CALENDAR,
    "read_memory": TaskCategory.MEMORY,
    "write_memory": TaskCategory.MEMORY,
    "store_memory": TaskCategory.MEMORY,
}


def _category_for_tools(tool_names: Sequence[str]) -> TaskCategory:
    if not tool_names:
        return TaskCategory.CHITCHAT
    categories = {_TOOL_CATEGORY_MAP.get(name, TaskCategory.UNKNOWN) for name in tool_names}
    categories.discard(TaskCategory.UNKNOWN)
    if not categories:
        return TaskCategory.UNKNOWN
    if len(categories) == 1:
        return next(iter(categories))
    return TaskCategory.MIXED


def extract_turn_signal(
    *,
    signal_id: str,
    user_message: str,
    assistant_reply: str | None,
    tool_names: Sequence[str],
    tool_error_count: int,
    outcome: TurnOutcome,
    conversation_id: str,
    had_approval_request: bool = False,
    recorded_at: datetime | None = None,
) -> TurnSignal:
    return TurnSignal(
        signal_id=signal_id,
        recorded_at=recorded_at or datetime.now(UTC),
        user_message=user_message.strip()[:200],   # truncate for storage
        tool_names=tuple(tool_names),
        tool_count=len(tool_names),
        outcome=outcome,
        category=_category_for_tools(tool_names),
        assistant_reply_length=len(assistant_reply or ""),
        had_approval_request=had_approval_request,
        had_tool_errors=tool_error_count > 0,
        conversation_id=conversation_id,
    )


__all__ = [
    "TaskCategory",
    "TurnOutcome",
    "TurnSignal",
    "extract_turn_signal",
]
