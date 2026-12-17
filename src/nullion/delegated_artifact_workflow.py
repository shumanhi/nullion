"""Turn completed source work into the one requested local text file."""

from __future__ import annotations

import logging

from tenacity import Retrying, retry_if_exception_type, stop_after_attempt

from nullion.artifact_lifecycle import publication_file_digests
from nullion.artifacts import (
    artifact_descriptor_for_path,
    artifact_path_for_generated_workspace_file,
    artifact_root_for_principal,
    required_task_extension,
)
from nullion.attachment_format_graph import plan_attachment_format
from nullion.task_queue import TaskDependencies, TaskGroup, TaskStatus

logger = logging.getLogger(__name__)


def _local_writer(task) -> bool:
    # Companion readers added by the dispatcher do not change the planned action.
    return set(task.metadata.get("planned_tool_names", task.allowed_tools)) == {"file_write"}


def _receipt(task) -> bool:
    return task.metadata.get("artifact_role") == "deliver_receipt" and not task.allowed_tools


def unresolved_group_tasks(group: TaskGroup, recovered_artifacts=(), verified_artifacts=()) -> list:
    """A local file can only satisfy its own failed writer or a pure receipt."""
    recovered_ids = group.planner_metadata.get("recovered_artifact_task_ids", ())
    return [task for task in group.tasks if task.status != TaskStatus.COMPLETE and not (
        task.status == TaskStatus.FAILED and (
            recovered_artifacts and task.task_id in recovered_ids and _local_writer(task)
            or verified_artifacts and _receipt(task)))]


def _text_source(group: TaskGroup, extension: str, dependencies: TaskDependencies):
    writers = [task for task in group.tasks if _local_writer(task)]
    if len(writers) != 1 or group.cancel_requested:
        return None
    writer, = writers
    if (writer.status != TaskStatus.FAILED or not dependencies.ready(writer.task_id)
            or required_task_extension(writer) not in {None, extension}):
        return None
    inputs = dependencies.ancestors(writer.task_id)
    sections = []
    for task in group.tasks:
        if task.result and task.result.artifacts:
            return None
        if task is writer:
            continue
        if _receipt(task) or task.metadata.get("artifact_role") == "verify":
            # Only a dependent step that never ran can be blocked by this writer.
            if (task.started_at or task.status != TaskStatus.FAILED
                    or writer.task_id not in dependencies.ancestors(task.task_id)):
                return None
            continue
        if task.status != TaskStatus.COMPLETE or not task.result or task.result.status != "success":
            return None
        if inputs and task.task_id not in inputs:
            continue
        # Never serialize an internal context object as a user document.
        output = task.result.output
        if isinstance(output, str) and output.strip():
            sections.append(f"{task.title}\n{output.strip()}")
    if sections:
        sections.insert(0, f"Original request: {group.original_message.strip()}")
        return writer.task_id, "\n\n".join(sections) + "\n"
    return None


def finalize_delegated_artifacts(
    group: TaskGroup, *, requested_extension: str | None = None, dependencies: TaskDependencies | None = None,
) -> list[str]:
    """Finish a failed local text write once, without replaying the source tasks."""
    metadata = group.planner_metadata
    if "created_artifact_digests" in metadata:
        saved = metadata["created_artifact_digests"]
        current = publication_file_digests(saved, ())
        return [path for path, digest in current.items() if saved.get(path) == digest]
    if requested_extension is None:
        requested_extension = plan_attachment_format(group.original_message, allow_filename_tokens=True).extension
    if requested_extension not in {".txt", ".md"}:
        return []
    source = _text_source(group, requested_extension, dependencies or TaskDependencies(group.tasks, publication=True))
    if not source:
        return []
    writer_id, content = source
    principal = next((task.principal_id for task in group.tasks if task.principal_id), group.conversation_id)
    try:
        path = artifact_path_for_generated_workspace_file(
            principal_id=principal, suffix=requested_extension, stem="report",
        )
        Retrying(stop=stop_after_attempt(2), retry=retry_if_exception_type(OSError), reraise=True)(
            path.write_text, content, encoding="utf-8"
        )
        root = artifact_root_for_principal(principal)
        if artifact_descriptor_for_path(path, artifact_root=root) is None:
            return []
        digests = publication_file_digests([path], ())
        if digests:
            metadata.update(created_artifacts=list(digests), created_artifact_digests=digests,
                            recovered_artifact_task_ids=[writer_id])
        return list(digests)
    except (OSError, ValueError):
        logger.warning("Could not finish delegated text artifact", exc_info=True)
        return []
