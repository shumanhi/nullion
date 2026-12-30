"""How a completed turn ended."""

from __future__ import annotations

from enum import Enum


class TurnOutcome(str, Enum):
    SUCCESS = "success"          # LLM replied, no errors, no suspension
    SUSPENDED = "suspended"      # Stopped for approval
    FAILED = "failed"            # Exception / no reply
    PARTIAL = "partial"          # Some tools failed but reply produced


__all__ = ["TurnOutcome"]
