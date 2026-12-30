"""Structured evidence gates for completed-turn relationship classification."""

from __future__ import annotations

from collections.abc import Iterable
import re

from nullion.attachment_format_graph import plan_attachment_format
from nullion.task_frames import extract_url_target


_NAME_RUN_RE = re.compile(r"[\w.-]+")
_EXTENSION_RE = re.compile(r"\.[A-Za-z][A-Za-z0-9]{1,9}\b")


def _names_file_or_domain(text: str) -> bool:
    # Run by run: one pattern for both looks at a long run again from each of its dots.
    for run in _NAME_RUN_RE.finditer(text):
        name = run.group()
        if run.start() and text[run.start() - 1] in "[/":  # part of a path or link: only what follows a dot or dash
            name = "".join(re.split(r"[.-]", name, maxsplit=1)[1:])
        if _EXTENSION_RE.search(name, 1):
            return True
    return False


def has_structured_turn_relationship_evidence(
    text: str,
    *,
    attachments: Iterable[object] | None = None,
) -> bool:
    """Return true only for typed signals that can justify relationship routing."""
    if attachments:
        return True
    if extract_url_target(text) is not None:
        return True
    if plan_attachment_format(text).extension is not None:
        return True
    return _names_file_or_domain(str(text or ""))


__all__ = ["has_structured_turn_relationship_evidence"]
