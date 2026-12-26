"""Read bounded runtime configuration for turns, timeouts and tool recovery."""

from __future__ import annotations

import inspect
import os

from nullion.agent_turn.artifacts import _ARTIFACT_PRODUCER_TOOLS
from nullion.agent_turn.policy import _tool_registry_names

DEFAULT_TOOL_LOOP_DOCTOR_THRESHOLD = 60


def _tool_loop_doctor_threshold() -> int:
    raw_value = os.environ.get(
        "NULLION_TOOL_LOOP_DOCTOR_THRESHOLD", str(DEFAULT_TOOL_LOOP_DOCTOR_THRESHOLD)
    ).strip()
    try:
        threshold = int(raw_value)
    except ValueError:
        return DEFAULT_TOOL_LOOP_DOCTOR_THRESHOLD
    return max(1, threshold)


def _repeated_tool_failure_limit() -> int:
    raw_value = os.environ.get("NULLION_REPEATED_TOOL_FAILURE_LIMIT", "2").strip()
    try:
        limit = int(raw_value)
    except ValueError:
        return 2
    return max(1, limit)


def _artifact_file_search_limit() -> int:
    raw_value = os.environ.get("NULLION_ARTIFACT_FILE_SEARCH_LIMIT", "3").strip()
    try:
        limit = int(raw_value)
    except ValueError:
        return 3
    return max(1, min(limit, 10))


def _default_agent_turn_max_iterations() -> int:
    raw_value = os.environ.get("NULLION_AGENT_TURN_MAX_ITERATIONS", "24").strip()
    try:
        limit = int(raw_value)
    except ValueError:
        return 24
    return min(40, max(1, limit))


# A response that reasons longer needs longer before it counts as stalled.
_MODEL_SECONDS_BY_EFFORT = {"low": 60.0, "medium": 150.0, "high": 240.0}


def model_seconds_for_effort(effort: str | None) -> float:
    return _MODEL_SECONDS_BY_EFFORT.get(effort, 60.0)


def _agent_model_timeout_seconds(effort: str | None = None) -> float:
    default_timeout = model_seconds_for_effort(effort)
    raw_value = os.environ.get("NULLION_AGENT_MODEL_TIMEOUT_SECONDS", str(default_timeout)).strip()
    try:
        timeout = float(raw_value)
    except ValueError:
        return default_timeout
    return min(240.0, max(10.0, timeout))


def _artifact_model_timeout_seconds() -> float:
    raw_value = os.environ.get("NULLION_ARTIFACT_MODEL_TIMEOUT_SECONDS", "120").strip()
    try:
        timeout = float(raw_value)
    except ValueError:
        return 120.0
    return min(180.0, max(30.0, timeout))


def _is_focused_artifact_model_registry(tool_registry: object) -> bool:
    names = _tool_registry_names(tool_registry)
    return bool(names) and names.issubset(_ARTIFACT_PRODUCER_TOOLS)


def _model_create_accepts_timeout(create: object) -> bool:
    try:
        parameters = inspect.signature(create).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        parameter.name == "timeout" or parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters
    )


def _agent_turn_graph_config(max_iterations: int | None) -> dict[str, int]:
    budget = max_iterations if max_iterations is not None else _default_agent_turn_max_iterations()
    return {"recursion_limit": max(25, budget * 4 + 8)}
