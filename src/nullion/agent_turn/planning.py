"""Scope delegated tasks, bind prerequisites and verify the files they produce."""

from __future__ import annotations

import logging
import os
from dataclasses import replace
from pathlib import Path
from typing import Any, Iterable

from nullion.agent_turn.artifacts import (
    _ARTIFACT_PRODUCER_TOOLS,
    _DEPENDENT_ARTIFACT_COMPANION_TOOLS,
    _DOWNLOADABLE_ARCHIVE_COMPANION_TOOLS,
    _LOCAL_ARTIFACT_INSPECTION_COMPANION_TOOLS,
    _LOCAL_ARTIFACT_SOURCE_TOOLS,
    _WEB_ARTIFACT_WORKFLOW_COMPANION_TOOLS,
)
from nullion.agent_turn.policy import _WEB_SOURCE_TOOLS
from nullion.artifacts import (
    ARTIFACT_DELIVERY_ROLES,
    matching_task_artifacts,
    required_task_extension,
    artifact_paths_from_output_descriptors,
)
from nullion.workspace_storage import unique_workspace_files

logger = logging.getLogger(__name__)


def _available_tool_names(available_tools: Iterable[str] | None) -> set[str] | None:
    if available_tools is None:
        return None
    names = {str(tool).strip() for tool in available_tools if str(tool).strip()}
    return names or set()


def _expand_planner_local_artifact_tool_scope(
    allowed_tools: Iterable[str] | None,
    *,
    available_tools: Iterable[str] | None = None,
) -> list[str]:
    scoped = [str(tool).strip() for tool in (allowed_tools or ()) if str(tool).strip()]
    scoped = list(dict.fromkeys(scoped))
    scoped_set = set(scoped)
    if not scoped_set.intersection(_LOCAL_ARTIFACT_SOURCE_TOOLS):
        return scoped
    available_names = _available_tool_names(available_tools)

    def include(tool_name: str) -> bool:
        return available_names is None or tool_name in available_names

    companions = list(_LOCAL_ARTIFACT_INSPECTION_COMPANION_TOOLS)
    if "file_download" in scoped_set:
        companions.extend(_DOWNLOADABLE_ARCHIVE_COMPANION_TOOLS)
    for tool_name in companions:
        if tool_name not in scoped_set and include(tool_name):
            scoped.append(tool_name)
            scoped_set.add(tool_name)
    return scoped


def _expand_planner_dependent_artifact_tool_scope(
    allowed_tools: Iterable[str] | None,
    *,
    available_tools: Iterable[str] | None = None,
) -> list[str]:
    scoped = [str(tool).strip() for tool in (allowed_tools or ()) if str(tool).strip()]
    scoped = list(dict.fromkeys(scoped))
    scoped_set = set(scoped)
    if not scoped_set.intersection(_ARTIFACT_PRODUCER_TOOLS):
        return scoped
    available_names = _available_tool_names(available_tools)

    def include(tool_name: str) -> bool:
        return available_names is None or tool_name in available_names

    for tool_name in _DEPENDENT_ARTIFACT_COMPANION_TOOLS:
        if tool_name not in scoped_set and include(tool_name):
            scoped.append(tool_name)
            scoped_set.add(tool_name)
    return scoped


def _task_has_web_source_tool_scope(task: Any) -> bool:
    scoped = {str(tool).strip() for tool in (getattr(task, "allowed_tools", None) or ()) if str(tool).strip()}
    return bool(scoped.intersection(_WEB_SOURCE_TOOLS))


def _expand_planner_web_artifact_tool_scope(
    allowed_tools: Iterable[str] | None,
    *,
    available_tools: Iterable[str] | None = None,
) -> list[str]:
    scoped = [str(tool).strip() for tool in (allowed_tools or ()) if str(tool).strip()]
    scoped = list(dict.fromkeys(scoped))
    scoped_set = set(scoped)
    if not scoped_set.intersection(_WEB_SOURCE_TOOLS):
        return scoped
    available_names = _available_tool_names(available_tools)

    def include(tool_name: str) -> bool:
        return available_names is None or tool_name in available_names

    for tool_name in _WEB_ARTIFACT_WORKFLOW_COMPANION_TOOLS:
        if tool_name not in scoped_set and include(tool_name):
            scoped.append(tool_name)
            scoped_set.add(tool_name)
    return scoped


def _expand_planner_group_tool_scopes(
    group: Any,
    *,
    available_tools: Iterable[str] | None,
    tool_profile_metadata: dict[str, dict[str, tuple[str, ...]]] | None,
) -> Any:
    from nullion.deep_agent_profiles import (
        deep_agent_skills_for_task,
        deep_agent_subagents_for_task,
        deep_agent_task_metadata_for_tools,
    )

    from nullion.task_queue import TaskDependencies

    tasks = list(getattr(group, "tasks", ()) or ())
    dependencies = TaskDependencies(tasks)
    if dependencies.invalid or len(dependencies.tasks) != len(tasks):
        raise ValueError("Invalid task dependencies")
    sources = set()
    for task in tasks:
        if _task_has_artifact_delivery_scope(task) and task.dependencies:
            sources.update(dependencies.ancestors(task.task_id))
    updated_tasks: list[Any] = []
    changed = False
    for task in tasks:
        base_allowed_tools = list(getattr(task, "allowed_tools", None) or [])
        if task.task_id in sources and _task_has_web_source_tool_scope(task):
            expanded = _expand_planner_web_artifact_tool_scope(
                base_allowed_tools,
                available_tools=available_tools,
            )
        else:
            expanded = base_allowed_tools
        expanded = _expand_planner_local_artifact_tool_scope(
            expanded,
            available_tools=available_tools,
        )
        if getattr(task, "dependencies", None):
            expanded = _expand_planner_dependent_artifact_tool_scope(
                expanded,
                available_tools=available_tools,
            )
        if expanded == base_allowed_tools:
            updated_tasks.append(task)
            continue
        metadata = dict(getattr(task, "metadata", None) or {})
        metadata.setdefault("planned_tool_names", base_allowed_tools)
        if not bool(metadata.get("skip_tool_profile_inference")):
            metadata.update(deep_agent_task_metadata_for_tools(expanded, tool_profile_metadata))
        updated = replace(task, allowed_tools=expanded, metadata=metadata)
        updated.deep_agent_skills = deep_agent_skills_for_task(updated)
        updated.deep_agent_subagents = deep_agent_subagents_for_task(updated)
        updated_tasks.append(updated)
        changed = True
    if not changed:
        return group
    return replace(group, tasks=updated_tasks)


def _planner_task_timeout_seconds() -> float:
    from nullion.mini_agent_config import planner_mini_agent_timeout_seconds

    return planner_mini_agent_timeout_seconds()


def _planner_task_max_iterations() -> int:
    from nullion.mini_agent_config import planner_mini_agent_max_iterations

    return planner_mini_agent_max_iterations()


def _planner_task_max_continuations() -> int:
    from nullion.mini_agent_config import planner_mini_agent_max_continuations

    return planner_mini_agent_max_continuations()


def _mini_agent_runner_concurrency_limit() -> int:
    try:
        value = int(os.environ.get("NULLION_MINI_AGENT_RUNNER_CONCURRENCY", "3"))
    except ValueError:
        value = 3
    return max(1, min(value, 8))


def _group_uses_planner_timeout(group: Any, *, single_task_fast_path: bool) -> bool:
    return len(getattr(group, "tasks", ()) or ()) > 1 or not single_task_fast_path


def _group_uses_planner_budget(group: Any | None) -> bool:
    if group is None:
        return False
    planner_metadata = getattr(group, "planner_metadata", None)
    if isinstance(planner_metadata, dict) and planner_metadata:
        return True
    return len(getattr(group, "tasks", ()) or ()) > 1


def _effective_task_timeout_seconds(task: Any, group: Any | None = None) -> float:
    timeout_s = float(getattr(task, "timeout_s", 180.0) or 180.0)
    if timeout_s < 1.0:
        return timeout_s
    if _group_uses_planner_budget(group):
        timeout_s = max(timeout_s, _planner_task_timeout_seconds())
    return timeout_s


def _apply_planner_timeout_policy(group: Any, *, single_task_fast_path: bool) -> Any:
    if not _group_uses_planner_timeout(group, single_task_fast_path=single_task_fast_path):
        return group
    timeout_s = _planner_task_timeout_seconds()
    try:
        group.tasks = [
            replace(task, timeout_s=max(float(getattr(task, "timeout_s", 0.0) or 0.0), timeout_s))
            for task in group.tasks
        ]
    except Exception:
        logger.debug("Could not apply planner mini-agent timeout policy", exc_info=True)
    return group


def _task_has_artifact_delivery_scope(task: Any) -> bool:
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    if bool(metadata.get("requires_artifact_delivery") or metadata.get("required_artifact_kind")):
        return True
    artifact_role = str(metadata.get("artifact_role") or "").strip()
    if artifact_role in {"deliverable", "deliver_receipt", "verify"}:
        return True
    allowed_tools = {str(tool) for tool in (getattr(task, "allowed_tools", None) or [])}
    return bool(allowed_tools.intersection(_ARTIFACT_PRODUCER_TOOLS))


def _task_has_explicit_artifact_delivery_contract(task: Any) -> bool:
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    if bool(metadata.get("requires_artifact_delivery") or metadata.get("required_artifact_kind")):
        return True
    artifact_role = str(metadata.get("artifact_role") or "").strip()
    return artifact_role in {"deliver_receipt", "verify"}


def _task_result_files(result) -> tuple[str, ...]:
    from nullion.artifacts import artifact_locations

    paths = list(artifact_locations(getattr(result, "artifacts", ()) or ()))
    for record in (getattr(result, "output", None), getattr(result, "context_out", None)):
        paths.extend(artifact_paths_from_output_descriptors(record, roles=ARTIFACT_DELIVERY_ROLES))
    return tuple(dict.fromkeys(paths))


def _bind_task_files(task, result):
    """Bind the producer's bytes and format once. A pause never publishes a file."""
    from nullion.artifact_lifecycle import identity, publication_file_digests
    from nullion.artifact_validation import permits_script_rendering, validate_artifact_paths
    from nullion.task_queue import TaskResult, terminal_partial_result

    role = (getattr(task, "metadata", None) or {}).get("artifact_role")
    if role in {"verify", "deliver_receipt"}:
        # A receipt attests to existing bytes. Never re-bind it as a writer.
        return result
    partial = terminal_partial_result(result)
    if result.status != "success" and not partial:
        return result
    explicit = _task_has_explicit_artifact_delivery_contract(task)
    if not explicit and not result.artifacts and not _task_has_artifact_delivery_scope(task):
        return result
    # Preselected producer files are a closed set. Never recover a
    # rejected path from context or grant a new identity to changed bytes.
    sealed = result.artifact_digests
    produced = _task_result_files(result) if sealed is None else result.artifacts
    matching = matching_task_artifacts(produced, task)
    if sealed is None:
        scripts = permits_script_rendering(task)
        matching_valid = (path for path in matching if validate_artifact_paths([path], allow_scripts=scripts).ok)
        digests = publication_file_digests(matching_valid, ())
    else:
        digests = {
            path: digest
            for path, digest in publication_file_digests(matching, ()).items()
            if sealed.get(path) == digest
        }
    if digests or partial or not explicit:
        rejected = list(
            dict.fromkeys(
                [*result.rejected_artifacts, *(path for path in matching if identity(path) not in digests)]
            )
        )
        return replace(result, artifacts=list(digests), artifact_digests=digests, rejected_artifacts=rejected)
    required = required_task_extension(task)
    expected = f"{required} artifact" if required else "artifact"
    observed = ", ".join(Path(path).name for path in produced[:4]) or "no artifact"
    return TaskResult(
        task_id=task.task_id,
        status="failure",
        context_out=result.context_out,
        error=f"The task did not produce the required {expected}. Observed {observed}.",
    )


def _task_dependency_context_key(task_id: str) -> str:
    return f"task_result:{task_id}"


def _context_input_for_task(task: Any, group: Any | None, context_bus: Any | None) -> object | None:
    explicit_context = None
    if context_bus is not None and getattr(task, "context_key_in", None):
        explicit_context = context_bus.get(task.context_key_in, group_id=task.group_id)
    dependencies = _dependency_context_entries(task, group, context_bus)
    if not dependencies:
        return explicit_context
    payload: dict[str, object] = {
        "schema": "nullion.dependency_context.v1",
        "task_id": str(getattr(task, "task_id", "") or ""),
        "group_id": str(getattr(task, "group_id", "") or ""),
        "dependencies": dependencies,
    }
    if getattr(task, "context_key_in", None):
        payload["explicit_context_key"] = str(task.context_key_in)
        # A named input can be a preview. Keep all declared task results, but
        # do not send the same published object to the model twice.
        if explicit_context is not None and not any(
            row.get("context") is explicit_context or row.get("output") is explicit_context for row in dependencies
        ):
            payload["explicit_context"] = explicit_context
    workspace_files = unique_workspace_files(
        [
            *_workspace_files_from_dependency_value(explicit_context),
            *[
                workspace_file
                for dependency in dependencies
                for workspace_file in _workspace_files_from_dependency_value(dependency)
            ],
        ]
    )
    if workspace_files:
        payload["workspace_files"] = workspace_files
        payload["workspace_file_paths"] = [
            str(item.get("path")) for item in workspace_files if str(item.get("path") or "").strip()
        ]
    artifact_paths = _dedupe_dependency_paths(
        [
            *_artifact_paths_from_dependency_value(explicit_context),
            *[
                artifact_path
                for dependency in dependencies
                for artifact_path in _artifact_paths_from_dependency_value(dependency)
            ],
        ]
    )
    if artifact_paths:
        payload["artifact_paths"] = artifact_paths
    return payload


def _dependency_context_entries(task: Any, group: Any | None, context_bus: Any | None) -> list[dict[str, object]]:
    tasks_by_id = {
        str(getattr(candidate, "task_id", "") or "").strip(): candidate
        for candidate in (getattr(group, "tasks", None) or ())
        if str(getattr(candidate, "task_id", "") or "").strip()
    }
    entries: list[dict[str, object]] = []
    seen: set[str] = set()
    for dep_id in getattr(task, "dependencies", None) or ():
        dep_key = str(dep_id or "").strip()
        if not dep_key or dep_key in seen:
            continue
        seen.add(dep_key)
        published = None
        if context_bus is not None:
            published = context_bus.get(_task_dependency_context_key(dep_key), group_id=task.group_id)
        if isinstance(published, dict):
            entries.append(dict(published))
            continue
        dep_task = tasks_by_id.get(dep_key)
        result = getattr(dep_task, "result", None) if dep_task is not None else None
        if result is None:
            continue
        entries.append(_dependency_context_entry_from_result(dep_task, result))
    return entries


def _publish_task_result_context(context_bus: Any | None, task: Any, result: Any, *, agent_id: str | None) -> None:
    if context_bus is None or getattr(result, "status", None) != "success":
        return
    publish = getattr(context_bus, "publish", None)
    if publish is None:
        return
    entry = _dependency_context_entry_from_result(task, result)
    publish(
        _task_dependency_context_key(str(getattr(task, "task_id", "") or "")),
        entry,
        group_id=task.group_id,
        agent_id=str(agent_id or getattr(task, "agent_id", "") or "mini-agent"),
        task_id=task.task_id,
    )
    if getattr(task, "context_key_out", None) and getattr(result, "context_out", None) is not None:
        publish(
            task.context_key_out,
            result.context_out,
            group_id=task.group_id,
            agent_id=str(agent_id or getattr(task, "agent_id", "") or "mini-agent"),
            task_id=task.task_id,
        )


def _dependency_context_entry_from_result(task: Any, result: Any) -> dict[str, object]:
    # The task bus carries complete records. Only the model-facing view is compacted.
    context_out = getattr(result, "context_out", None)
    artifacts = _dedupe_dependency_paths(
        str(path).strip()
        for path in (getattr(result, "artifacts", None) or ())
        if isinstance(path, str) and str(path).strip()
    )
    entry: dict[str, object] = {
        "task_id": str(getattr(task, "task_id", "") or ""),
        "title": str(getattr(task, "title", "") or ""),
        "status": str(getattr(result, "status", "") or ""),
        "output": getattr(result, "output", None),
        "error": getattr(result, "error", None),
    }
    if artifacts:
        entry["artifact_paths"] = artifacts
    if (getattr(task, "metadata", None) or {}).get("artifact_role") == "verify" and getattr(
        result, "artifact_digests", None
    ):
        entry["verified_artifact_digests"] = dict(result.artifact_digests)
    if context_out is not None:
        entry["context"] = context_out
    workspace_files = unique_workspace_files(
        [
            *_workspace_files_from_dependency_value(context_out),
            *_workspace_files_from_dependency_value(
                {"artifact_paths": artifacts, "artifacts": [{"path": path} for path in artifacts]}
            ),
        ]
    )
    if workspace_files:
        entry["workspace_files"] = workspace_files
        entry["workspace_file_paths"] = [
            str(item.get("path")) for item in workspace_files if str(item.get("path") or "").strip()
        ]
    return {key: value for key, value in entry.items() if value not in (None, "", [], {})}


def _workspace_files_from_dependency_value(value: Any) -> list[dict[str, object]]:
    files: list[dict[str, object]] = []

    def add_path(raw_path: Any, source: str = "") -> None:
        if not isinstance(raw_path, str) or not raw_path.strip():
            return
        try:
            path = Path(raw_path).expanduser().resolve()
        except (OSError, RuntimeError):
            return
        try:
            if not path.is_file():
                return
            bytes_value = path.stat().st_size
        except OSError:
            return
        files.append(
            {
                "path": str(path),
                "name": path.name,
                "media_type": "",
                "bytes": bytes_value,
                "source_tool": source,
            }
        )

    def walk(candidate: Any) -> None:
        if isinstance(candidate, dict):
            raw_files = candidate.get("workspace_files")
            if isinstance(raw_files, (list, tuple)):
                for item in raw_files:
                    if isinstance(item, dict):
                        add_path(item.get("path"), str(item.get("source_tool") or ""))
            raw_paths = candidate.get("workspace_file_paths")
            if isinstance(raw_paths, (list, tuple)):
                for raw_path in raw_paths:
                    add_path(raw_path)
            for key in ("path", "artifact_path"):
                add_path(candidate.get(key))
            for key in ("artifact_paths", "artifacts", "files", "context", "explicit_context", "dependencies"):
                raw_value = candidate.get(key)
                if raw_value is not candidate:
                    walk(raw_value)
        elif isinstance(candidate, (list, tuple, set)):
            for item in candidate:
                walk(item)

    walk(value)
    return files


def _artifact_paths_from_dependency_value(value: Any) -> list[str]:
    paths: list[str] = []

    def add_path(raw_path: Any) -> None:
        if not isinstance(raw_path, str) or not raw_path.strip():
            return
        try:
            path = Path(raw_path).expanduser().resolve()
        except (OSError, RuntimeError):
            return
        try:
            if path.is_file():
                paths.append(str(path))
        except OSError:
            return

    def walk(candidate: Any) -> None:
        if isinstance(candidate, dict):
            for key in ("path", "artifact_path"):
                add_path(candidate.get(key))
            for key in (
                "artifact_paths",
                "workspace_file_paths",
                "artifacts",
                "files",
                "context",
                "explicit_context",
                "dependencies",
            ):
                raw_value = candidate.get(key)
                if key in {"artifact_paths", "workspace_file_paths", "artifacts", "files"} and isinstance(
                    raw_value, (list, tuple, set)
                ):
                    from nullion.artifacts import artifact_locations

                    for path in artifact_locations(raw_value):
                        add_path(path)
                elif raw_value is not candidate:
                    walk(raw_value)
        elif isinstance(candidate, (list, tuple, set)):
            for item in candidate:
                walk(item)

    walk(value)
    return paths


def _dedupe_dependency_paths(paths: Iterable[str]) -> list[str]:
    deduped: list[str] = []
    seen: set[str] = set()
    for raw_path in paths:
        path = str(raw_path or "").strip()
        if not path or path in seen:
            continue
        seen.add(path)
        deduped.append(path)
    return deduped


def _task_is_scheduled_background_run(task: Any) -> bool:
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    return bool(metadata.get("scheduled_task_run"))


def _mini_agent_run_metadata_for_task(task: Any) -> dict[str, object]:
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    compact: dict[str, object] = {
        "task_id": str(getattr(task, "task_id", "") or ""),
        "group_id": str(getattr(task, "group_id", "") or ""),
        "conversation_id": str(getattr(task, "conversation_id", "") or ""),
        "dependencies": tuple(str(value) for value in (getattr(task, "dependencies", ()) or ()) if str(value)),
        "allowed_tools": tuple(str(value) for value in (getattr(task, "allowed_tools", ()) or ()) if str(value)),
    }
    for key in (
        "artifact_role",
        "required_artifact_kind",
    ):
        value = metadata.get(key)
        if value:
            compact[key] = str(value)
    for key in (
        "scheduled_task_run",
        "no_user_input_requests",
        "authoritative_scheduled_task_context",
        "requires_artifact_delivery",
    ):
        if metadata.get(key):
            compact[key] = True
    profiles = metadata.get("deep_agent_profiles")
    if isinstance(profiles, (list, tuple, set)):
        compact_profiles = tuple(str(profile).strip() for profile in profiles if str(profile).strip())
        if compact_profiles:
            compact["deep_agent_profiles"] = compact_profiles
    return compact


def _mini_agent_run_with_current_task_metadata(run: Any, task: Any) -> Any:
    try:
        current = _mini_agent_run_metadata_for_task(task)
        existing = getattr(run, "metadata", None)
        existing = dict(existing) if isinstance(existing, dict) else {}
        merged = {**existing, **current}
        if merged != existing:
            return replace(run, metadata=merged)
    except Exception:
        logger.debug("Could not refresh mini-agent run metadata", exc_info=True)
    return run
