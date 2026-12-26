"""Shared task-list rendering for mini-agent progress surfaces."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from nullion.task_queue import TaskRecord, TaskStatus

TASK_STATUS_PENDING = "☐"
TASK_STATUS_RUNNING = "◐"
TASK_STATUS_COMPLETE = "☑"
TASK_STATUS_FAILED = "✕"
TASK_STATUS_CANCELLED = "⊘"
TASK_STATUS_BLOCKED = "☐"
TASK_STATUS_WAITING_INPUT = "▤"
TASK_STATUS_SUBLIST_PREFIX = ""
DEFAULT_TASK_STATUS_SUBJECT_LIMIT = 120
NEXT_REQUEST_HINT = "you can send the next request anytime"
_DEPENDENCY_WAITING_OVERRIDE_TERMINAL_STATUSES = {
    TaskStatus.COMPLETE,
    TaskStatus.FAILED,
    TaskStatus.CANCELLED,
}


def compact_task_status_subject(subject: str, *, limit: int = DEFAULT_TASK_STATUS_SUBJECT_LIMIT) -> str:
    text = " ".join(str(subject or "").split())
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip() + "..."


def task_status_glyph(status: TaskStatus | str | None) -> str:
    normalized = status.value if isinstance(status, TaskStatus) else str(status or "").strip().lower()
    if normalized == TaskStatus.QUEUED.value:
        return TASK_STATUS_PENDING
    if normalized == TaskStatus.RUNNING.value:
        return TASK_STATUS_RUNNING
    if normalized == TaskStatus.COMPLETE.value:
        return TASK_STATUS_COMPLETE
    if normalized == TaskStatus.FAILED.value:
        return TASK_STATUS_FAILED
    if normalized == TaskStatus.CANCELLED.value:
        return TASK_STATUS_CANCELLED
    if normalized == TaskStatus.BLOCKED.value:
        return TASK_STATUS_BLOCKED
    if normalized == TaskStatus.WAITING_INPUT.value:
        return TASK_STATUS_WAITING_INPUT
    return TASK_STATUS_PENDING


def format_task_status_line(
    task: TaskRecord,
    *,
    status: TaskStatus | str | None = None,
    detail: str | None = None,
) -> str:
    line = f"{task_status_glyph(task.status if status is None else status)} {task.title}"
    if detail:
        line = f"{line}: {detail}"
    return line


@dataclass(frozen=True, slots=True)
class TaskStatusRow:
    task_id: str
    glyph: str
    label: str

    def line(self) -> str:
        return format_task_status_sublist_line(f"{self.glyph} {self.label}")


@dataclass(frozen=True, slots=True)
class TaskStatusCard:
    planner: str
    subject: str
    title: str
    rows: tuple[TaskStatusRow, ...]

    heading: str = ""
    note: str = ""

    def render_text(self) -> str:
        sections = [self.heading, ""] if self.heading else []
        if self.planner:
            sections.append(f"Planner: {self.planner}")
        if self.subject:
            sections.append(f"For: {self.subject}")
        if self.title:
            sections.append(f"→ {self.title}:")
        sections.extend(row.line() if self.title else row.line().strip() for row in self.rows)
        if self.note:
            sections.append(f"  {self.note}")
        return "\n".join(sections)


def build_task_status_card(
    tasks: Iterable[TaskRecord],
    *,
    planner_summary: str = "",
    subject: str = "",
    status_lines: dict[str, str] | None = None,
    default_status: TaskStatus | str | None = None,
    include_next_request_hint: bool = False,
    parallel: bool | None = None,
) -> TaskStatusCard:
    task_list = list(tasks)
    count_label = f"{len(task_list)} task{'s' if len(task_list) != 1 else ''}"
    if parallel is None:
        parallel = planner_summary.lower().startswith("parallel mission")
    if parallel:
        title = f"Running {count_label} in parallel"
    else:
        title = f"Working on {count_label}"
    if include_next_request_hint:
        title = f"{title} - {NEXT_REQUEST_HINT}"
    known_lines = status_lines or {}
    tasks_by_id = _tasks_by_id(task_list)
    rows = []
    for task in task_list:
        line = known_lines.get(task.task_id, format_task_status_line(task, status=default_status))
        line = _dependency_safe_task_status_line(task, tasks_by_id=tasks_by_id, line=line).strip()
        glyph, separator, label = line.partition(" ")
        # Status overrides are produced by the runtime. Preserve any older
        # unlabeled line as a display row without deriving a task state from it.
        if not separator or glyph not in {"☐", "◑", "◒", "◐", "◓", "☑", "✓", "!", "✕", "⊘", "▣", "▤"}:
            glyph, label = "", line
        rows.append(TaskStatusRow(str(task.task_id), glyph, label))
    return TaskStatusCard(planner_summary, compact_task_status_subject(subject), title, tuple(rows))


def format_task_status_summary(tasks: Iterable[TaskRecord], **options) -> str:
    return build_task_status_card(tasks, **options).render_text()


def format_task_status_sublist_line(line: str) -> str:
    stripped = str(line or "").strip()
    return f"  {stripped}" if stripped else "  "


def format_task_status_activity_detail(
    tasks: Iterable[TaskRecord],
    *,
    status_lines: dict[str, str] | None = None,
) -> str:
    known_lines = status_lines or {}
    task_list = list(tasks)
    tasks_by_id = _tasks_by_id(task_list)
    return "\n".join(
        format_task_status_sublist_line(
            _dependency_safe_task_status_line(
                task,
                tasks_by_id=tasks_by_id,
                line=known_lines.get(task.task_id, format_task_status_line(task)),
            )
        )
        for task in task_list
    )


def _tasks_by_id(tasks: Iterable[TaskRecord]) -> dict[str, TaskRecord]:
    return {
        str(task.task_id or "").strip(): task
        for task in tasks
        if str(task.task_id or "").strip()
    }


def _dependency_safe_task_status_line(
    task: TaskRecord,
    *,
    tasks_by_id: dict[str, TaskRecord],
    line: str,
) -> str:
    if not _has_incomplete_dependency(task, tasks_by_id):
        return line
    if task.status in _DEPENDENCY_WAITING_OVERRIDE_TERMINAL_STATUSES:
        return line
    return format_task_status_line(task, status=TaskStatus.PENDING)


def _has_incomplete_dependency(task: TaskRecord, tasks_by_id: dict[str, TaskRecord]) -> bool:
    for dep_id in task.dependencies or ():
        dep_key = str(dep_id or "").strip()
        if not dep_key:
            continue
        dep_task = tasks_by_id.get(dep_key)
        if dep_task is None or dep_task.status is not TaskStatus.COMPLETE:
            return True
    return False


__all__ = [
    "TASK_STATUS_CANCELLED",
    "TASK_STATUS_BLOCKED",
    "TASK_STATUS_COMPLETE",
    "TASK_STATUS_FAILED",
    "TASK_STATUS_PENDING",
    "TASK_STATUS_RUNNING",
    "TASK_STATUS_SUBLIST_PREFIX",
    "TASK_STATUS_WAITING_INPUT",
    "NEXT_REQUEST_HINT",
    "compact_task_status_subject",
    "format_task_status_activity_detail",
    "format_task_status_line",
    "format_task_status_summary",
    "format_task_status_sublist_line",
    "task_status_glyph",
]
