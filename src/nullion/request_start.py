"""Keep the start of a question's model requests the same, so the provider can reuse it.

A provider reuses a request only up to the first difference. The tool list comes first,
then the instructions, then the conversation. This module remembers for one question what
was already sent, puts lasting text first and leaves changing text for the end.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
import os
import threading

from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START


def enabled() -> bool:
    """NULLION_STEADY_REQUEST_START=off restores the earlier requests at once."""
    return os.environ.get("NULLION_STEADY_REQUEST_START", "on").strip().lower() not in {"off", "0", "false", "no"}


def _paragraphs(rules: list[str]) -> list[tuple[str, int]]:
    """Split instructions at blank lines, each with its count so that a repeated one stays.

    A block of outside data stays in one piece, with its boundaries and the warning before it.
    """
    parts, block = [], []
    for rule in dict.fromkeys(rules):
        for text in rule.split("\n\n"):
            block.append(text)
            whole = "\n\n".join(block)
            if (whole.rfind(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START) <= whole.rfind(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END)):
                parts.append(whole.strip())
                block = []
        if block:
            # No end came, so everything after the start belongs to the block.
            parts.append("\n\n".join(block).strip())
            block = []
    seen: Counter = Counter()
    counted = []
    for part in filter(None, parts):
        seen[part] += 1
        counted.append((part, seen[part]))
    return counted


@dataclass
class RequestStart:
    tools: dict = field(default_factory=dict)
    # Older results in their shortened form, by tool call.
    results: dict = field(default_factory=dict)
    # A service refused a part, so the rest of this question uses the plain request.
    plain: bool = False
    _rules: list[tuple[str, int]] | None = None
    _previous: list[tuple[str, int]] = field(default_factory=list)
    _listed: list[dict] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def arrange(self, tools: list[dict], rules: list[str]) -> tuple[list[dict], list[str], list[str]]:
        """Return every tool sent so far, the lasting paragraphs and the changing ones.

        A changed tool definition replaces the old one in its place, and new tools go to the
        end. Every current paragraph is in exactly one part, and no earlier one stays behind.
        One lock covers both, because calls of a question can overlap.
        """
        current = _paragraphs(rules)
        with self._lock:
            self.tools.update((tool["name"], tool) for tool in tools)
            listed = list(self.tools.values())
            if self._rules is None:
                kept = current
            else:
                kept = [part for part in self._rules if part in current]
                if len(kept) < len(self._rules) or listed != self._listed:
                    # The start changes anyway, so what lasted since the last step can join it.
                    kept += [part for part in current if part in self._previous and part not in kept]
            self._rules, self._previous, self._listed = kept, current, listed
        return listed, [text for text, _ in kept], [part[0] for part in current if part not in kept]
