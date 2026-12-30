"""LangGraph-backed orchestration for messaging turns."""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import lru_cache
from html import unescape
from pathlib import Path
import re
import inspect
import logging
import time
from typing import Any, Callable, Literal, TypedDict

from langgraph.graph import END, START, StateGraph

from nullion.approval_markers import (
    ORPHAN_APPROVAL_REQUEST_REPLY,
    split_tool_approval_marker,
    strip_tool_approval_marker,
)
from nullion.attachment_format_graph import VALID_ATTACHMENT_EXTENSIONS
from nullion import messaging_adapters as adapters
from nullion.response_fulfillment_contract import (
    _path_identity_variants, _pathlike_lines_from_text, answer_with_missing_file, scheduler_only_delivery,
    strip_unselected_artifact_references,
)
from nullion.artifacts import filter_source_artifact_paths
from nullion.chat_text import preserve_markdown_tables
from nullion.latency_phases import log_if_slow
from nullion.table_delivery import TableDeliveryScope, TableDeliveryState, replace_answer_with_offer
from nullion.shared_location import SharedLocation


logger = logging.getLogger(__name__)

_INTERNAL_STATE_ATTACHMENT_SUFFIXES = frozenset({".json", ".jsonl", ".db", ".sqlite", ".sqlite3"})
_IMAGE_ATTACHMENT_SUFFIXES = frozenset({".apng", ".gif", ".jpeg", ".jpg", ".png", ".svg", ".webp"})
_LOCAL_DISCOVERY_TOOL_NAMES = frozenset({"file_search", "file_read", "workspace_summary", "request_tool_scope"})
_LOCAL_DISCOVERY_CLEANUP_TOOL_NAMES = frozenset({
    "archive_create",
    "document_create",
    "file_patch",
    "file_write",
    "html_create",
    "pdf_create",
    "presentation_create",
    "spreadsheet_create",
})


@dataclass(slots=True)
class PlatformChatRequest:
    platform: str
    text: str
    conversation_id: str | None = None
    chat_id: str | None = None
    turn_id: str | None = None
    attachments: list[dict[str, str]] | None = None
    settings: object | None = None
    request_id: str | None = None
    message_id: str | None = None
    model_client: object | None = None
    agent_orchestrator: object | None = None
    service: object | None = None
    activity_callback: Callable[[dict[str, str]], None] | None = None
    text_delta_callback: Callable[[str], None] | None = None
    append_activity_trace: bool = True
    allow_mini_agents: bool = False
    turn_dispatch_decision: object | None = None
    cancellation_checker: Callable[[], bool] | None = None
    conversation_ingress_id: str | None = None
    reply_context: dict[str, object] | None = None
    extra: dict[str, Any] = field(default_factory=dict)
    shared_location: SharedLocation | None = None
    table_delivery_scope: TableDeliveryScope | None = None


@dataclass(slots=True)
class PlatformChatResponse:
    text: str | None
    type: str = "message"
    thinking: str = ""
    artifacts: list[dict[str, object]] = field(default_factory=list)
    artifact_paths: list[str] = field(default_factory=list)
    artifact_candidate_paths: list[str] = field(default_factory=list)
    tool_results: list[object] = field(default_factory=list)
    suspended_for_approval: bool = False
    approval_id: str | None = None
    reply_already_sent: bool = False
    mini_agent_dispatch: bool = False
    mini_agent_dispatch_terminal: bool = False
    task_group_id: str | None = None
    planner_status_text: str | None = None
    planner_card: dict[str, object] | None = None
    progress_status_text: str | None = None
    planner_status_owned_by_background: bool = False
    native_table_markdown: str | None = None
    table_delivery_state: TableDeliveryState | None = None
    conversation_checkpoint_only: bool = False
    access_review: object | None = None
    needs_input: bool = False
    fulfilled: bool | None = None


def platform_chat_id(platform: str, conversation_id: str | None = None, chat_id: str | None = None) -> str | None:
    """Return the canonical chat id passed into the shared chat operator."""
    if chat_id is not None and str(chat_id).strip():
        return str(chat_id).strip()
    normalized_platform = str(platform or "").strip().lower() or "telegram"
    raw_conversation = str(conversation_id or "").strip()
    if not raw_conversation:
        return None
    if ":" in raw_conversation:
        return raw_conversation
    if normalized_platform == "web":
        return f"web:{raw_conversation}"
    if normalized_platform in {"telegram", "slack", "discord"}:
        return raw_conversation
    return f"{normalized_platform}:{raw_conversation}"


def platform_conversation_id(platform: str, principal_id: str | None, conversation_id: str | None = None) -> str | None:
    explicit = str(conversation_id or "").strip()
    if explicit and ":" in explicit:
        return explicit
    principal = str(principal_id or "").strip()
    normalized_platform = str(platform or "").strip().lower() or "telegram"
    if principal and ":" in principal:
        return principal
    raw_id = principal or explicit
    if not raw_id:
        return None
    return f"{normalized_platform}:{raw_id}"


_TERMINAL_STDOUT_PATH_RE = re.compile(
    r"(?<![\w./~-])(?P<path>(?:~|/)[^\s`'\"<>]+?\.[A-Za-z0-9]{1,16})(?![\w/-])"
)


def _terminal_stdout_paths_from_tool_results(tool_results: list[object]) -> tuple[str, ...]:
    paths: list[str] = []
    for result in tool_results:
        if str(getattr(result, "tool_name", "") or "") != "terminal_exec":
            continue
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        stdout = output.get("stdout")
        if not isinstance(stdout, str) or not stdout.strip():
            continue
        lines = [line.strip().strip("`'\"<>") for line in stdout.splitlines() if line.strip()]
        listed = _pathlike_lines_from_text(stdout, allow_bare_filenames=True)
        if lines and len(listed) == len(lines):
            paths.extend(listed)
            continue
        for match in _TERMINAL_STDOUT_PATH_RE.finditer(stdout):
            raw_path = match.group("path").strip().rstrip(".,;:)]}")
            if raw_path:
                paths.append(raw_path)
    return tuple(dict.fromkeys(paths))


def _file_search_discovery_paths_from_tool_results(tool_results: list[object]) -> tuple[str, ...]:
    paths: list[str] = []
    for result in tool_results:
        if str(getattr(result, "tool_name", "") or "") != "file_search":
            continue
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        matches = output.get("matches")
        if isinstance(matches, (list, tuple)):
            for match in matches:
                if isinstance(match, str) and match.strip():
                    paths.append(match)
                elif isinstance(match, dict) and isinstance(match.get("path"), str) and match["path"].strip():
                    paths.append(match["path"])
        match_details = output.get("match_details")
        if isinstance(match_details, (list, tuple)):
            for match in match_details:
                if isinstance(match, dict) and isinstance(match.get("path"), str) and match["path"].strip():
                    paths.append(match["path"])
    return tuple(dict.fromkeys(paths))


def _requested_output_filenames(*texts: str | None) -> set[str]:
    try:
        from nullion.chat_operator import _requested_output_filenames_from_texts

        return {name.lower() for name in _requested_output_filenames_from_texts(*texts)}
    except Exception:
        return set()


def _requested_attachment_output_extensions(text: str | None) -> tuple[str, ...]:
    try:
        from nullion.chat_operator import _requested_attachment_extensions

        return tuple(
            _requested_attachment_extensions(
                str(text or ""),
                model_client=None,
                allow_model_planning=False,
            )
        )
    except Exception:
        return ()


def _filter_internal_state_artifact_paths(
    artifact_paths: list[str],
    *,
    request_text: str | None = None,
) -> list[str]:
    if not artifact_paths:
        return artifact_paths
    requested_extensions = set(_requested_attachment_output_extensions(request_text))
    try:
        from nullion.artifacts import is_unrequested_internal_sidecar_artifact
    except Exception:
        is_unrequested_internal_sidecar_artifact = None  # type: ignore[assignment]
    return [
        path
        for path in artifact_paths
        if (
            (
                Path(str(path or "")).suffix.lower() not in _INTERNAL_STATE_ATTACHMENT_SUFFIXES
                or Path(str(path or "")).suffix.lower() in requested_extensions
            )
            and not (
                is_unrequested_internal_sidecar_artifact is not None
                and is_unrequested_internal_sidecar_artifact(path, requested_extensions=requested_extensions)
            )
        )
    ]


def _visible_html_text_length(path: str) -> int:
    try:
        text = Path(path).read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return 0
    text = re.sub(r"(?is)<(script|style|svg|canvas)\b.*?</\1>", " ", text)
    text = re.sub(r"(?is)<[^>]+>", " ", text)
    return len(" ".join(unescape(text).split()))


def _filter_sparse_duplicate_html_artifacts(artifact_paths: list[str]) -> list[str]:
    html_paths = [
        path
        for path in artifact_paths
        if Path(str(path or "")).suffix.lower() in {".html", ".htm"}
    ]
    if len(html_paths) < 2:
        return artifact_paths
    non_visual_helper_paths = [
        path for path in html_paths if not _is_visual_helper_html_artifact_path(path)
    ]
    if non_visual_helper_paths:
        non_visual_helper_identities = {
            identity
            for path in non_visual_helper_paths
            for identity in _path_identity_variants(path)
        }
        filtered = [
            path
            for path in artifact_paths
            if Path(str(path or "")).suffix.lower() not in {".html", ".htm"}
            or not _is_visual_helper_html_artifact_path(path)
            or _path_matches_any_identity(path, non_visual_helper_identities)
        ]
        if any(Path(str(path or "")).suffix.lower() in {".html", ".htm"} for path in filtered):
            artifact_paths = filtered
            html_paths = [
                path
                for path in artifact_paths
                if Path(str(path or "")).suffix.lower() in {".html", ".htm"}
            ]
            if len(html_paths) < 2:
                return artifact_paths
    substantive_html_paths = {
        path for path in html_paths if _visible_html_text_length(path) >= 40
    }
    if not substantive_html_paths:
        return artifact_paths
    return [
        path
        for path in artifact_paths
        if Path(str(path or "")).suffix.lower() not in {".html", ".htm"}
        or path in substantive_html_paths
    ]


def _is_visual_helper_html_artifact_path(path: object) -> bool:
    stem = Path(str(path or "")).stem.casefold()
    return stem.endswith("_visual") or stem.endswith("-visual") or stem.endswith(".visual")


def _path_matches_any_identity(path: str, identities: set[str]) -> bool:
    return any(identity in identities for identity in _path_identity_variants(path))


def _scoped_or_requested_artifact_extensions(
    request_text: str | None,
    tool_results: list[object],
) -> tuple[str, ...]:
    extensions: list[str] = []
    try:
        from nullion.response_fulfillment_contract import scoped_artifact_extensions_from_tool_results

        extensions.extend(scoped_artifact_extensions_from_tool_results(tool_results))  # type: ignore[arg-type]
    except Exception:
        pass
    if not extensions:
        extensions.extend(_requested_attachment_output_extensions(request_text))
    normalized: list[str] = []
    for raw_extension in extensions:
        extension = str(raw_extension or "").strip().lower()
        if not extension:
            continue
        if not extension.startswith("."):
            extension = f".{extension}"
        if extension == ".htm":
            extension = ".html"
        if extension not in normalized:
            normalized.append(extension)
    return tuple(normalized)


def _reply_media_delivery_paths(
    stored_reply: str | None,
    *,
    request_text: str | None,
    tool_results: list[object],
) -> list[str]:
    if not stored_reply:
        return []
    requested_extensions = set(_scoped_or_requested_artifact_extensions(request_text, tool_results))
    try:
        from nullion.artifacts import is_unrequested_internal_sidecar_artifact
    except Exception:
        is_unrequested_internal_sidecar_artifact = None  # type: ignore[assignment]
    supporting_identities = _supporting_reply_media_identities_from_tool_results(tool_results)
    suppress_supporting_media = _tool_results_have_non_image_delivery_artifact(tool_results)
    paths: list[str] = []
    for candidate in _media_paths_from_reply_text(stored_reply):
        path = Path(candidate).expanduser()
        suffix = path.suffix.lower()
        if suffix == ".htm":
            suffix = ".html"
        if not suffix:
            continue
        if suppress_supporting_media and _path_matches_any_identity(str(path), supporting_identities):
            continue
        if suffix in _IMAGE_ATTACHMENT_SUFFIXES and suffix not in requested_extensions:
            continue
        if is_unrequested_internal_sidecar_artifact is not None and is_unrequested_internal_sidecar_artifact(
            path,
            requested_extensions=requested_extensions,
        ):
            continue
        try:
            if not path.is_file() or path.stat().st_size <= 0:
                continue
        except OSError:
            continue
        paths.append(str(path))
    return list(dict.fromkeys(paths))


def _tool_results_have_non_image_delivery_artifact(tool_results: list[object]) -> bool:
    if not tool_results:
        return False
    try:
        from nullion.artifacts import ARTIFACT_DELIVERY_ROLES, artifact_paths_from_output_descriptors
    except Exception:
        ARTIFACT_DELIVERY_ROLES = frozenset({"deliverable", "deliver_receipt", "verify"})  # type: ignore[assignment]
        artifact_paths_from_output_descriptors = None  # type: ignore[assignment]
    structured_artifact_tools = {
        "archive_create",
        "document_create",
        "file_write",
        "html_create",
        "pdf_create",
        "pdf_edit",
        "presentation_create",
        "spreadsheet_create",
    }
    for result in tool_results:
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        paths: list[str] = []
        if artifact_paths_from_output_descriptors is not None:
            try:
                paths.extend(artifact_paths_from_output_descriptors(output, roles=ARTIFACT_DELIVERY_ROLES))
            except Exception:
                pass
        tool_name = str(getattr(result, "tool_name", "") or "").strip()
        if tool_name in structured_artifact_tools:
            paths.extend(_artifact_path_values_from_output(output))
        for path in paths:
            suffix = Path(str(path or "")).suffix.lower()
            if suffix == ".htm":
                suffix = ".html"
            if suffix and suffix not in _IMAGE_ATTACHMENT_SUFFIXES:
                return True
    return False


def _supporting_reply_media_identities_from_tool_results(tool_results: list[object]) -> set[str]:
    identities: set[str] = set()
    for path in _supporting_artifact_candidate_paths_from_tool_results(tool_results):
        identities.update(_path_identity_variants(path))
    for result in tool_results:
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        descriptors = output.get("artifact_descriptors")
        if not isinstance(descriptors, list):
            continue
        for descriptor in descriptors:
            if not isinstance(descriptor, dict):
                continue
            role = str(descriptor.get("role") or "").strip().lower()
            if role in {"deliverable", "deliver_receipt", "verify"}:
                continue
            descriptor_path = str(descriptor.get("path") or descriptor.get("artifact_path") or "").strip()
            if descriptor_path:
                identities.update(_path_identity_variants(descriptor_path))
    return identities


def _merge_reply_media_delivery_paths(
    artifact_paths: list[str],
    *,
    stored_reply: str | None,
    request_text: str | None,
    tool_results: list[object],
) -> list[str]:
    reply_paths = _reply_media_delivery_paths(
        stored_reply,
        request_text=request_text,
        tool_results=tool_results,
    )
    if not reply_paths:
        return artifact_paths
    return list(dict.fromkeys([*artifact_paths, *reply_paths]))


def _paths_not_selected(paths: list[str], selected_paths: list[str]) -> list[str]:
    selected_identities = {
        identity
        for path in selected_paths
        for identity in _path_identity_variants(path)
    }
    if not selected_identities:
        return list(paths)
    return [
        path
        for path in paths
        if not _path_matches_any_identity(path, selected_identities)
    ]


def _filter_artifact_paths_for_embedded_media_contract(
    artifact_paths: list[str],
    tool_results: list[object],
) -> list[str]:
    if not artifact_paths or not tool_results:
        return artifact_paths
    try:
        from nullion.response_fulfillment_contract import (
            artifact_completed_embedded_media_paths,
            artifact_media_required_extensions,
            normalize_artifact_media_required_extensions,
        )
    except Exception:
        return artifact_paths
    required_extensions = set(artifact_media_required_extensions(tool_results))  # type: ignore[arg-type]
    if not required_extensions:
        return artifact_paths

    def path_satisfies_embedded_media_requirement(path: str) -> bool:
        suffix = Path(str(path or "")).suffix.lower()
        if suffix == ".htm":
            suffix = ".html"
        if suffix == ".html":
            path_obj = Path(str(path or "")).expanduser()
            try:
                return path_obj.is_file() and path_obj.stat().st_size > 0
            except OSError:
                return False
        return any(identity in completed_media_identities for identity in _path_identity_variants(path))

    media_scope_package_extensions: set[str] = set()
    media_scope_keys = {
        "required_embedded_media_extensions",
        "embedded_media_artifact_extensions",
        "media_required_artifact_extensions",
    }
    for result in tool_results:
        if str(getattr(result, "tool_name", "") or "") != "request_tool_scope":
            continue
        if str(getattr(result, "status", "") or "").lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        if not any(normalize_artifact_media_required_extensions(output.get(key)) for key in media_scope_keys):
            continue
        for key in ("artifact_extensions", "requested_artifact_extensions"):
            media_scope_package_extensions.update(
                normalize_artifact_media_required_extensions(output.get(key))
            )
    completed_media_paths = [
        str(path)
        for path in artifact_completed_embedded_media_paths(tool_results)  # type: ignore[arg-type]
        if str(path or "").strip()
    ]
    completed_media_identities = {
        identity
        for path in completed_media_paths
        for identity in _path_identity_variants(path)
    }
    completed_media_suffixes = {
        Path(path).suffix.lower()
        for path in completed_media_paths
        if str(path or "").strip()
    }
    source_role_identities: set[str] = set()
    has_non_image_artifact = any(
        Path(str(path or "")).suffix.lower() not in _IMAGE_ATTACHMENT_SUFFIXES
        for path in artifact_paths
        if str(path or "").strip()
    )
    if has_non_image_artifact:
        for value in _supporting_artifact_candidate_paths_from_tool_results(tool_results):
            source_role_identities.update(_path_identity_variants(value))
    for result in tool_results:
        tool_name = str(getattr(result, "tool_name", "") or "").strip()
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        if has_non_image_artifact and tool_name == "browser_screenshot":
            for value in _artifact_path_values_from_output(output):
                source_role_identities.update(_path_identity_variants(value))
            continue
        descriptors = output.get("artifact_descriptors")
        if not isinstance(descriptors, list):
            continue
        for descriptor in descriptors:
            if not isinstance(descriptor, dict):
                continue
            if str(descriptor.get("role") or "").strip().lower() != "source":
                continue
            descriptor_path = str(descriptor.get("path") or "").strip()
            if descriptor_path:
                source_role_identities.update(_path_identity_variants(descriptor_path))
    required_suffix_paths = [
        path
        for path in artifact_paths
        if Path(str(path or "")).suffix.lower() in required_extensions
    ]
    filtered_paths: list[str] = []
    for path in artifact_paths:
        suffix = Path(str(path or "")).suffix.lower()
        if source_role_identities and _path_matches_any_identity(path, source_role_identities):
            continue
        if suffix in required_extensions:
            if completed_media_identities and suffix not in completed_media_suffixes:
                continue
            if suffix == ".html" and not path_satisfies_embedded_media_requirement(path):
                continue
            filtered_paths.append(path)
            continue
        if media_scope_package_extensions and suffix not in media_scope_package_extensions:
            continue
        filtered_paths.append(path)
    if filtered_paths:
        return list(dict.fromkeys(filtered_paths))
    if completed_media_identities:
        completed_required_paths = [
            path
            for path in required_suffix_paths
            if _path_matches_any_identity(path, completed_media_identities)
        ]
        if completed_required_paths:
            return list(dict.fromkeys(completed_required_paths))
    if required_suffix_paths:
        return list(dict.fromkeys(required_suffix_paths))
    return artifact_paths


def _filter_artifact_paths_for_tool_scope_contract(
    artifact_paths: list[str],
    tool_results: list[object],
) -> list[str]:
    if not artifact_paths or not tool_results:
        return artifact_paths
    try:
        from nullion.artifacts import is_unrequested_internal_sidecar_artifact
        from nullion.response_fulfillment_contract import scoped_artifact_extensions_from_tool_results
    except Exception:
        return artifact_paths
    requested_extensions = tuple(scoped_artifact_extensions_from_tool_results(tool_results))  # type: ignore[arg-type]
    if not requested_extensions:
        return artifact_paths
    requested = {
        ".html" if str(extension or "").strip().lower() == ".htm" else str(extension or "").strip().lower()
        for extension in requested_extensions
        if str(extension or "").strip()
    }
    filtered = [
        path
        for path in artifact_paths
        if (
            (".html" if Path(str(path or "")).suffix.lower() == ".htm" else Path(str(path or "")).suffix.lower())
            in requested
        )
        and not is_unrequested_internal_sidecar_artifact(
            path,
            requested_extensions=requested,
        )
    ]
    return list(dict.fromkeys(filtered)) or artifact_paths


def _filter_last_mile_helper_artifact_paths(
    artifact_paths: list[str],
    tool_results: list[object],
) -> list[str]:
    if not artifact_paths or not tool_results:
        return artifact_paths
    artifact_paths = filter_source_artifact_paths(artifact_paths, tool_results)
    helper_identities: set[str] = set()
    helper_suffixes: set[str] = set()
    normal_suffixes: set[str] = set()
    for result in tool_results:
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        paths = _artifact_path_values_from_output(output)
        if output.get("last_mile_materialized") is True:
            for path in paths:
                suffix = Path(str(path or "")).suffix.lower()
                if suffix:
                    helper_suffixes.add(suffix)
                helper_identities.update(_path_identity_variants(path))
        else:
            for path in paths:
                suffix = Path(str(path or "")).suffix.lower()
                if suffix:
                    normal_suffixes.add(suffix)
    if not helper_identities or not (helper_suffixes & normal_suffixes):
        return artifact_paths
    return [
        path
        for path in artifact_paths
        if not (
            Path(str(path or "")).suffix.lower() in normal_suffixes
            and _path_matches_any_identity(path, helper_identities)
        )
    ]


def _strip_unselected_artifact_filename_lines(
    text: str | None,
    *,
    selected_paths: list[str],
    candidate_paths: list[str],
) -> str | None:
    return strip_unselected_artifact_references(
        text,
        selected_paths=selected_paths,
        candidate_paths=candidate_paths,
    )


def _filter_local_discovery_artifact_paths(
    artifact_paths: list[str],
    tool_results: list[object],
    *,
    request_text: str | None = None,
    stored_reply: str | None = None,
) -> list[str]:
    if not artifact_paths or not tool_results:
        return artifact_paths
    if _tool_results_include_direct_existing_artifact_delivery(tool_results):
        return artifact_paths
    if _tool_results_are_unrequested_local_discovery_cleanup(
        tool_results,
        request_text=request_text,
    ):
        return []
    if _tool_results_have_requested_generated_artifact_path(
        tool_results,
        request_text=request_text,
        stored_reply=stored_reply,
    ):
        return artifact_paths
    if _tool_results_have_typed_deliverable_contract(tool_results):
        return artifact_paths
    requested_names = _requested_output_filenames(request_text, stored_reply)
    file_search_paths = _file_search_discovery_paths_from_tool_results(tool_results)
    terminal_paths = tuple(
        path
        for path in _terminal_stdout_paths_from_tool_results(tool_results)
        if Path(path).name.lower() not in requested_names
    )
    discovery_paths = tuple(dict.fromkeys([*file_search_paths, *terminal_paths]))
    if not discovery_paths:
        return artifact_paths
    discovery_identities = {
        identity
        for path in discovery_paths
        for identity in _path_identity_variants(path)
    }
    if not discovery_identities:
        return artifact_paths
    return [
        path
        for path in artifact_paths
        if not any(identity in discovery_identities for identity in _path_identity_variants(path))
    ]


def _tool_results_are_local_discovery_or_sidecar(
    tool_results: list[object],
    *,
    request_text: str | None = None,
    stored_reply: str | None = None,
    delivery_text: str | None = None,
) -> bool:
    if not tool_results:
        return False
    if _tool_results_include_direct_existing_artifact_delivery(tool_results):
        return False
    from nullion.artifact_lifecycle import delivery_manifest

    if delivery_manifest(tool_results):
        # The turn chose files to send. Those it only found are already held back.
        return False
    if _tool_results_are_unrequested_local_discovery_cleanup(
        tool_results,
        request_text=request_text,
    ):
        return True
    if _tool_results_have_requested_generated_artifact_path(
        tool_results,
        request_text=request_text,
        stored_reply=stored_reply,
        delivery_text=delivery_text,
    ):
        return False
    if _tool_results_have_typed_deliverable_contract(tool_results):
        return False
    try:
        from nullion.chat_operator import (
            _completed_tools_are_only_local_discovery_or_file_write,
            _local_discovery_paths_from_tool_results,
        )

        discovery_paths = _local_discovery_paths_from_tool_results(tool_results)  # type: ignore[arg-type]
        if not discovery_paths:
            return False
        return bool(_completed_tools_are_only_local_discovery_or_file_write(tool_results))  # type: ignore[arg-type]
    except Exception:
        return False


def _tool_scope_declares_requested_artifacts(tool_results: list[object]) -> bool:
    for result in tool_results:
        if str(getattr(result, "tool_name", "") or "").strip() != "request_tool_scope":
            continue
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        for key in (
            "artifact_extensions",
            "requested_artifact_extensions",
            "embedded_media_artifact_extensions",
            "required_embedded_media_extensions",
            "media_required_artifact_extensions",
        ):
            value = output.get(key)
            if isinstance(value, str) and value.strip():
                return True
            if isinstance(value, (list, tuple)) and any(str(item or "").strip() for item in value):
                return True
    return False


def _tool_results_are_unrequested_local_discovery_cleanup(
    tool_results: list[object],
    *,
    request_text: str | None = None,
) -> bool:
    if _tool_scope_declares_requested_artifacts(tool_results):
        return False
    if _tool_results_have_requested_generated_artifact_path(
        tool_results,
        request_text=request_text,
    ):
        return False
    saw_local_discovery = False
    saw_cleanup_artifact = False
    for result in tool_results:
        status = str(getattr(result, "status", "") or "").strip().lower()
        if status not in {"completed", "failed"}:
            continue
        tool_name = str(getattr(result, "tool_name", "") or "").strip()
        if tool_name in _LOCAL_DISCOVERY_TOOL_NAMES:
            saw_local_discovery = True
            continue
        output = getattr(result, "output", None)
        if status == "completed" and tool_name in _LOCAL_DISCOVERY_CLEANUP_TOOL_NAMES:
            if isinstance(output, dict) and _output_has_explicit_deliverable_descriptor(output):
                return False
            saw_cleanup_artifact = True
            continue
        if tool_name == "terminal_exec" and isinstance(output, dict):
            lines = [line.strip() for line in str(output.get("stdout") or "").splitlines() if line.strip()]
            if lines and len(_pathlike_lines_from_text(output.get("stdout"), allow_bare_filenames=True)) == len(lines):
                saw_local_discovery = True
                continue
        return False
    return saw_local_discovery and saw_cleanup_artifact


def _output_has_explicit_deliverable_descriptor(output: dict[str, object]) -> bool:
    descriptors = output.get("artifact_descriptors")
    if not isinstance(descriptors, list):
        return False
    deliverable_roles = {"primary", "deliverable", "delivery", "attachment", "deliver_receipt", "verify"}
    for descriptor in descriptors:
        if not isinstance(descriptor, dict):
            continue
        role = str(descriptor.get("role") or "").strip().lower()
        if role in deliverable_roles:
            return True
    return False


def _tool_results_have_requested_generated_artifact_path(
    tool_results: list[object],
    *,
    request_text: str | None = None,
    stored_reply: str | None = None,
    delivery_text: str | None = None,
) -> bool:
    requested_names = _requested_output_filenames(request_text, stored_reply, delivery_text)
    if not requested_names:
        return False
    for result in tool_results:
        status = str(getattr(result, "status", "") or "").strip().lower()
        if status != "completed":
            continue
        tool_name = str(getattr(result, "tool_name", "") or "").strip()
        if tool_name not in {"file_write", "spreadsheet_create", "document_create", "pdf_create", "presentation_create"}:
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        if tool_name == "file_write" and output.get("requested_filename_alias") is True:
            continue
        for path in _artifact_path_values_from_output(output):
            if Path(str(path or "")).name.lower() in requested_names:
                return True
    return False


def _artifact_path_values_from_output(output: dict[str, object]) -> tuple[str, ...]:
    paths: list[str] = []
    for key in ("path", "artifact_path", "output_path"):
        value = output.get(key)
        if isinstance(value, str) and value.strip():
            paths.append(value.strip())
    for key in ("paths", "artifact_paths", "artifacts"):
        value = output.get(key)
        if not isinstance(value, (list, tuple)):
            continue
        for item in value:
            if isinstance(item, str) and item.strip():
                paths.append(item.strip())
            elif isinstance(item, dict):
                for nested_key in ("path", "artifact_path", "output_path"):
                    nested_value = item.get(nested_key)
                    if isinstance(nested_value, str) and nested_value.strip():
                        paths.append(nested_value.strip())
    descriptors = output.get("artifact_descriptors")
    if isinstance(descriptors, list):
        for descriptor in descriptors:
            if not isinstance(descriptor, dict):
                continue
            descriptor_path = descriptor.get("path") or descriptor.get("artifact_path")
            if isinstance(descriptor_path, str) and descriptor_path.strip():
                paths.append(descriptor_path.strip())
    return tuple(dict.fromkeys(paths))


def _supporting_media_path_values_from_output(output: dict[str, object]) -> tuple[str, ...]:
    paths: list[str] = []
    for key in (
        "embedded_images",
        "source_image_paths",
        "image_paths",
        "embedded_screenshots",
        "source_screenshot_paths",
        "screenshot_paths",
        "optimized_image_paths",
    ):
        value = output.get(key)
        if isinstance(value, str) and value.strip():
            paths.append(value.strip())
        elif isinstance(value, (list, tuple)):
            paths.extend(str(item).strip() for item in value if isinstance(item, str) and item.strip())
    html_images = output.get("embedded_html_images")
    if isinstance(html_images, (list, tuple)):
        for item in html_images:
            if isinstance(item, dict):
                value = item.get("path") or item.get("source")
                if isinstance(value, str) and value.strip():
                    paths.append(value.strip())
            elif isinstance(item, str) and item.strip():
                paths.append(item.strip())
    return tuple(dict.fromkeys(paths))


def _supporting_artifact_candidate_paths_from_tool_results(tool_results: list[object]) -> tuple[str, ...]:
    paths: list[str] = []
    for result in tool_results:
        status = str(getattr(result, "status", "") or "").strip().lower()
        if status != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        paths.extend(_supporting_media_path_values_from_output(output))
        tool_name = str(getattr(result, "tool_name", "") or "").strip()
        if tool_name in {"browser_screenshot", "browser_image_collect", "file_download"}:
            paths.extend(_artifact_path_values_from_output(output))
    return tuple(dict.fromkeys(path for path in paths if str(path or "").strip()))


def _completed_file_write_artifact_paths(tool_results: list[object]) -> tuple[str, ...]:
    paths: list[str] = []
    for result in tool_results:
        if str(getattr(result, "tool_name", "") or "").strip() != "file_write":
            continue
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        paths.extend(_artifact_path_values_from_output(output))
    return tuple(dict.fromkeys(path for path in paths if str(path or "").strip()))


def _tool_results_have_typed_deliverable_contract(tool_results: list[object]) -> bool:
    if not tool_results:
        return False
    try:
        from nullion.artifacts import ARTIFACT_DELIVERY_ROLES, artifact_paths_from_output_descriptors
    except Exception:
        ARTIFACT_DELIVERY_ROLES = frozenset({"primary", "deliverable", "delivery", "attachment"})  # type: ignore[assignment]
        artifact_paths_from_output_descriptors = None  # type: ignore[assignment]

    structured_artifact_tools = frozenset({
        "archive_create",
        "document_create",
        "html_create",
        "image_generate",
        "pdf_create",
        "pdf_edit",
        "presentation_create",
        "spreadsheet_create",
    })
    for result in tool_results:
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        tool_name = str(getattr(result, "tool_name", "") or "").strip()
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        if artifact_paths_from_output_descriptors is not None:
            try:
                if artifact_paths_from_output_descriptors(output, roles=ARTIFACT_DELIVERY_ROLES):
                    return True
            except Exception:
                pass
        if tool_name not in structured_artifact_tools:
            continue
        for key in ("path", "artifact_path"):
            if isinstance(output.get(key), str) and str(output.get(key)).strip():
                return True
        for key in ("paths", "artifact_paths", "artifacts"):
            value = output.get(key)
            if isinstance(value, (list, tuple)) and any(
                isinstance(item, str) and item.strip()
                or isinstance(item, dict) and str(item.get("path") or item.get("artifact_path") or "").strip()
                for item in value
            ):
                return True
    return False


def _tool_results_include_direct_existing_artifact_delivery(tool_results: list[object]) -> bool:
    for result in tool_results:
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        if output.get("direct_existing_artifact") is not True:
            continue
        if str(output.get("action") or "").strip().lower() != "deliver":
            continue
        for key in ("path", "artifact_path", "output_path"):
            value = output.get(key)
            if isinstance(value, str) and value.strip():
                return True
        for key in ("matches", "paths", "artifact_paths", "artifacts"):
            values = output.get(key)
            if isinstance(values, str) and values.strip():
                return True
            if isinstance(values, (list, tuple)) and any(
                isinstance(item, str) and item.strip()
                or isinstance(item, dict)
                and str(item.get("path") or item.get("artifact_path") or item.get("output_path") or "").strip()
                for item in values
            ):
                return True
    return False


def _local_discovery_reply_from_tool_results(tool_results: list[object]) -> str | None:
    try:
        from nullion.chat_operator import _local_discovery_paths_from_tool_results

        paths = tuple(_local_discovery_paths_from_tool_results(tool_results))  # type: ignore[arg-type]
    except Exception:
        paths = ()
    if not paths:
        return None
    lines = [f"I found {len(paths)} file{'s' if len(paths) != 1 else ''}:"]
    for path in paths:
        name = Path(str(path or "")).name or str(path or "").strip()
        if name:
            lines.append(f"- {name}")
    return "\n".join(lines).strip() or None


def _completed_run_cron_receipt_reply(tool_results: list[object]) -> str | None:
    from nullion.tools import normalize_tool_status

    for result in reversed(tuple(tool_results or ())):
        if str(getattr(result, "tool_name", "") or "") != "run_cron":
            continue
        if normalize_tool_status(getattr(result, "status", None)) != "completed":
            continue
        output = getattr(result, "output", None)
        payload = output if isinstance(output, dict) else {}
        for key in ("message", "result_text", "text", "final_text", "summary", "result"):
            value = payload.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
        return "Manual scheduled task run started."
    return None


def _delivery_metadata_from_tool_results(tool_results: list[object]) -> dict[str, object]:
    if not tool_results:
        return {}
    metadata: dict[str, object] = {}
    try:
        from nullion.messaging_delivery_contract import (
            deferred_cron_dispatch_from_tool_results,
            foreground_reply_should_be_suppressed,
        )
    except Exception:
        return metadata
    try:
        dispatch = deferred_cron_dispatch_from_tool_results(tool_results)
    except Exception:
        dispatch = None
    if dispatch is not None:
        status_text = str(getattr(dispatch, "planner_status_text", "") or "")
        metadata.update(
            {
                "mini_agent_dispatch": True,
                "task_group_id": str(getattr(dispatch, "task_group_id", "") or ""),
                "planner_status_text": status_text,
                "progress_status_text": status_text,
                "planner_status_owned_by_background": True,
            }
        )
        if isinstance(card := getattr(dispatch, "planner_card", None), dict):
            metadata["planner_card"] = card
        if bool(getattr(dispatch, "should_suppress_foreground_reply", False)) and not status_text.strip():
            metadata["reply_already_sent"] = True
    try:
        foreground_suppressed = bool(foreground_reply_should_be_suppressed(tool_results))
    except Exception:
        foreground_suppressed = False
    if foreground_suppressed and not str(metadata.get("planner_status_text") or "").strip():
        metadata["reply_already_sent"] = True
    return metadata


def _delivery_metadata_from_reply(reply: object) -> dict[str, object]:
    metadata: dict[str, object] = {}
    if bool(getattr(reply, "reply_already_sent", False)):
        metadata["reply_already_sent"] = True
    if bool(getattr(reply, "mini_agent_dispatch", False)):
        metadata["mini_agent_dispatch"] = True
        metadata["mini_agent_dispatch_terminal"] = bool(getattr(reply, "mini_agent_dispatch_terminal", False))
    for key in (
        "task_group_id",
        "planner_status_text",
        "progress_status_text",
    ):
        value = str(getattr(reply, key, "") or "").strip()
        if value:
            metadata[key] = value
    if isinstance(card := getattr(reply, "planner_card", None), dict):
        metadata["planner_card"] = card
    if bool(getattr(reply, "planner_status_owned_by_background", False)):
        metadata["planner_status_owned_by_background"] = True
    return metadata


def _latest_stored_turn_delivery_evidence(
    runtime: object,
    conversation_id: str | None,
    *,
    request_text: str | None = None,
    turn_id: str | None = None,
    delivery_context: dict[str, Any] | None = None,
) -> tuple[str | None, list[str], list[object], list[str]]:
    if not conversation_id:
        return None, [], [], []
    store = getattr(runtime, "store", runtime)
    list_events = getattr(store, "list_recent_conversation_events", None)
    if not callable(list_events):
        return None, [], [], []
    try:
        # Multiple independent turns may finish in the same conversation at
        # nearly the same time.  Selecting only the latest event can bind this
        # delivery to a sibling turn and fall back to an earlier streamed
        # preview instead of the completed response.  Keep the lookup bounded,
        # but resolve the exact typed turn identity whenever it is available.
        events = list_events(conversation_id, event_type="conversation.chat_turn", limit=32)
    except Exception:
        return None, [], [], []
    if not events:
        return None, [], [], []

    normalized_request = " ".join(str(request_text or "").split())
    normalized_turn_id = str(turn_id or "").strip()
    candidates = [event for event in reversed(events) if isinstance(event, dict)]
    event = None
    if normalized_turn_id:
        event = next(
            (
                candidate
                for candidate in candidates
                if str(candidate.get("turn_id") or "").strip() == normalized_turn_id
            ),
            None,
        )
    elif normalized_request:
        event = next(
            (
                candidate
                for candidate in candidates
                if " ".join(str(candidate.get("user_message") or "").split()) == normalized_request
            ),
            None,
        )
        if event is None:
            # Older persisted turns did not carry request identity.  They are
            # safe as a compatibility fallback only when the record itself has
            # neither a user message nor a turn id; never substitute a sibling
            # event that explicitly belongs to a different request.
            event = next(
                (
                    candidate
                    for candidate in candidates
                    if not str(candidate.get("user_message") or "").strip()
                    and not str(candidate.get("turn_id") or "").strip()
                ),
                None,
            )
    elif candidates:
        event = candidates[0]
    if event is None:
        return None, [], [], []
    stored_user_message = event.get("user_message")
    if isinstance(stored_user_message, str) and isinstance(request_text, str):
        normalized_stored = " ".join(stored_user_message.split())
        if normalized_stored and normalized_request and normalized_stored != normalized_request:
            return None, [], [], []
    from nullion.response_fulfillment_contract import (
        artifact_completed_embedded_media_paths,
        artifact_paths_from_tool_results,
    )

    if delivery_context is not None:
        delivery_context.update(needs_input=event.get("needs_input") is True, fulfilled=event.get("response_fulfilled"))
        delivery_context["manual_cron_independent_outcomes"] = event.get("manual_cron_independent_outcomes") is True
    from nullion.execution_outcome import stored_tool_results
    tool_results = stored_tool_results(event.get("tool_results"))
    assistant_reply = event.get("assistant_reply")
    stored_reply = assistant_reply if isinstance(assistant_reply, str) else None
    stored_event_artifact_paths = [
        str(path)
        for path in (event.get("artifact_paths") or ())
        if isinstance(path, str) and path.strip()
    ]
    reply_media_paths = [
        str(path)
        for path in _media_paths_from_reply_text(stored_reply or "")
        if str(path or "").strip()
    ]
    raw_artifact_paths = [
        str(path)
        for path in (
            *stored_event_artifact_paths,
            *artifact_paths_from_tool_results(tool_results),
            *_completed_file_write_artifact_paths(tool_results),
            *artifact_completed_embedded_media_paths(tool_results),
            *reply_media_paths,
        )
        if str(path or "").strip()
    ]
    from nullion.artifact_lifecycle import delivery_manifest, manifest_delivery_paths

    if (decided := delivery_manifest(tool_results)) is not None:
        # The turn already chose its files. Collecting them again from every
        # receipt would add working copies and drop files by their names.
        return (stored_reply, list(manifest_delivery_paths(decided, tool_results) or ()), tool_results,
                list(dict.fromkeys(raw_artifact_paths)))
    artifact_paths = list(raw_artifact_paths)
    artifact_paths = _filter_local_discovery_artifact_paths(
        artifact_paths,
        tool_results,
        request_text=request_text,
        stored_reply=stored_reply,
    )
    artifact_paths = _filter_internal_state_artifact_paths(
        artifact_paths,
        request_text=request_text,
    )
    artifact_paths = _filter_artifact_paths_for_embedded_media_contract(
        artifact_paths,
        tool_results,
    )
    artifact_paths = _filter_artifact_paths_for_tool_scope_contract(
        artifact_paths,
        tool_results,
    )
    artifact_paths = _filter_last_mile_helper_artifact_paths(
        artifact_paths,
        tool_results,
    )
    artifact_paths = _merge_reply_media_delivery_paths(
        artifact_paths,
        stored_reply=stored_reply,
        request_text=request_text,
        tool_results=tool_results,
    )
    artifact_paths = _filter_internal_state_artifact_paths(
        artifact_paths,
        request_text=request_text,
    )
    artifact_paths = _filter_last_mile_helper_artifact_paths(
        artifact_paths,
        tool_results,
    )
    artifact_paths = _filter_sparse_duplicate_html_artifacts(artifact_paths)
    requested_names = _requested_output_filenames(request_text)
    if requested_names:
        requested_artifact_paths = [
            path
            for path in artifact_paths
            if Path(path).name.lower() in requested_names
        ]
        if requested_artifact_paths:
            artifact_paths = requested_artifact_paths
    return (
        stored_reply,
        list(dict.fromkeys(artifact_paths)),
        tool_results,
        list(dict.fromkeys(raw_artifact_paths)),
    )


_ATTACHMENT_FAILURE_TEXTS = {
    "I couldn't attach the requested file. The task is still open.",
    "I couldn't attach all of the requested files. The task is still open.",
    "I couldn't attach the requested file.",
    "I couldn't attach all of the requested files.",
}


def _tool_results_include_pending_approval(tool_results: list[object]) -> bool:
    for result in tool_results or ():
        status = str(
            result.get("status")
            if isinstance(result, dict)
            else getattr(result, "status", "")
        ).strip().lower()
        output = result.get("output") if isinstance(result, dict) else getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        reason = str(output.get("reason") or "").strip()
        if reason != "approval_required" and output.get("requires_approval") is not True:
            continue
        if status in {"denied", "approval_required", "suspended", "blocked"}:
            return True
    return False


def _same_path_set(left: list[str], right: list[str]) -> bool:
    left_identities = {
        identity
        for path in left
        for identity in _path_identity_variants(path)
    }
    right_identities = {
        identity
        for path in right
        for identity in _path_identity_variants(path)
    }
    return bool(left_identities or right_identities) and left_identities == right_identities


def _attachment_summary_for_paths(paths: list[str]) -> str:
    path_values = [Path(path) for path in paths if str(path or "").strip()]
    if not path_values:
        return "Done."
    labels = list(
        dict.fromkeys(
            {
                ".csv": "CSV",
                ".docx": "DOCX document",
                ".html": "HTML file",
                ".htm": "HTML file",
                ".pdf": "PDF",
                ".pptx": "PPTX deck",
                ".svg": "SVG",
                ".txt": "text file",
                ".xlsx": "XLSX workbook",
            }.get(path.suffix.lower(), path.suffix.lower().lstrip(".").upper() or "file")
            for path in path_values
        )
    )
    if len(path_values) == 1:
        return f"Done - attached the requested {labels[0]}."
    preview_names = ", ".join(path.name for path in path_values[:5])
    more = "" if len(path_values) <= 5 else f", and {len(path_values) - 5} more"
    return f"Done - attached the requested artifacts: {', '.join(labels)}.\nFiles: {preview_names}{more}."


def _attachment_summary_text_mismatches_paths(text: str | None, paths: list[str]) -> bool:
    normalized = str(text or "").strip().lower()
    if "attached the requested" not in normalized or not paths:
        return False
    if len(paths) != 1:
        return "files" not in normalized
    suffix = Path(paths[0]).suffix.lower()
    labels = {
        ".csv": ("csv",),
        ".docx": ("document", "docx"),
        ".html": ("html",),
        ".htm": ("html",),
        ".pdf": ("pdf",),
        ".pptx": ("presentation", "pptx"),
        ".svg": ("svg",),
        ".txt": ("text", "txt"),
        ".xlsx": ("workbook", "xlsx"),
    }.get(suffix, ("file",))
    return not any(label in normalized for label in labels)


def _reply_references_selected_artifact_paths(text: str | None, paths: list[str]) -> bool:
    reply = str(text or "")
    if not reply or not paths:
        return False
    media_identities = {
        identity
        for path in _media_paths_from_reply_text(reply)
        for identity in _path_identity_variants(path)
    }
    for raw_path in paths:
        path = Path(str(raw_path or "")).expanduser()
        if not str(path):
            return False
        if str(path) in reply or (path.name and (path.name in reply or f"artifacts/{path.name}" in reply)):
            continue
        if media_identities and any(identity in media_identities for identity in _path_identity_variants(path)):
            continue
        return False
    return True


def _append_missing_media_lines(text: str | None, artifact_paths: list[str]) -> str | None:
    if not artifact_paths:
        return text
    current_text = "" if text is None else str(text)
    existing = {str(Path(path).expanduser()) for path in _media_paths_from_reply_text(current_text)}
    media_lines = [
        f"MEDIA:{path}"
        for path in artifact_paths
        if str(Path(path).expanduser()) not in existing
    ]
    if not media_lines:
        return current_text
    return "\n\n".join(part for part in (current_text.strip(), "\n".join(media_lines)) if part)


def _media_paths_from_reply_text(text: str) -> list[Path]:
    from nullion.artifacts import media_candidate_paths_from_text

    return media_candidate_paths_from_text(text)


def _browser_screenshot_paths_from_tool_results(tool_results: list[object]) -> tuple[str, ...]:
    paths: list[str] = []
    for result in tool_results:
        if str(getattr(result, "tool_name", "") or "") != "browser_screenshot":
            continue
        if str(getattr(result, "status", "") or "").strip().lower() != "completed":
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        for key in ("path", "artifact_path"):
            value = output.get(key)
            if isinstance(value, str) and value.strip():
                paths.append(value.strip())
        values = output.get("artifact_paths")
        if isinstance(values, (list, tuple)):
            paths.extend(str(value).strip() for value in values if isinstance(value, str) and value.strip())
    return tuple(dict.fromkeys(paths))


def _strip_media_lines_for_paths(text: str, paths: tuple[str, ...]) -> str:
    if not text or not paths:
        return text
    identities = {
        identity
        for path in paths
        for identity in _path_identity_variants(path)
    }
    lines: list[str] = []
    for line in str(text).splitlines():
        stripped = line.strip()
        if stripped.startswith("MEDIA:"):
            media_path = stripped.split(":", 1)[1].strip()
            if any(identity in identities for identity in _path_identity_variants(media_path)):
                continue
        lines.append(line)
    return "\n".join(lines).strip()


def _browser_extract_text_fallback_for_unrequested_screenshot(
    text: str,
    tool_results: list[object],
    *,
    request_text: str | None,
) -> str:
    if ".png" in set(_requested_attachment_output_extensions(request_text)):
        return text
    screenshot_paths = _browser_screenshot_paths_from_tool_results(tool_results)
    if not screenshot_paths:
        return text
    reply_media = _media_paths_from_reply_text(text)
    if not any(
        any(identity in {variant for path in screenshot_paths for variant in _path_identity_variants(path)} for identity in _path_identity_variants(path))
        for path in reply_media
    ):
        return text
    stripped = _strip_media_lines_for_paths(text, screenshot_paths)
    normalized = " ".join(str(stripped or "").casefold().split())
    screenshot_only = not normalized or ("screenshot" in normalized and "attach" in normalized)
    if not screenshot_only:
        return text
    try:
        from nullion.response_sanitizer import _latest_completed_browser_extract_text

        extracted = _latest_completed_browser_extract_text(tool_results)  # type: ignore[arg-type]
    except Exception:
        extracted = None
    if isinstance(extracted, str) and extracted.strip() and len(extracted.strip()) <= 1200:
        return extracted.strip()
    return text


def _required_attachment_extensions_for_platform_delivery(
    request_text: str,
    artifact_paths: list[str],
    tool_results: list[object] | None = None,
) -> tuple[str, ...]:
    from nullion.request_delivery_requirements import reviewed_request_delivery_requirements
    reviewed = reviewed_request_delivery_requirements(tool_results, request_text)
    if reviewed is not None:
        return tuple(reviewed['required_attachment_extensions'])
    try:
        from nullion.chat_operator import _requested_attachment_extensions

        requested_extensions = list(
            _requested_attachment_extensions(
                request_text,
                model_client=None,
                allow_model_planning=False,
            )
        )
    except Exception:
        requested_extensions = []
    try:
        from nullion.response_fulfillment_contract import scoped_artifact_extensions_from_tool_results

        scoped_extensions = tuple(scoped_artifact_extensions_from_tool_results(tool_results or ()))  # type: ignore[arg-type]
    except Exception:
        scoped_extensions = ()
    if scoped_extensions:
        present_extensions = {
            ".html" if Path(str(path or "")).suffix.lower() == ".htm" else Path(str(path or "")).suffix.lower()
            for path in artifact_paths
            if str(path or "").strip()
        }
        merged_extensions = list(scoped_extensions)
        for extension in requested_extensions:
            normalized = ".html" if str(extension or "").strip().lower() == ".htm" else str(extension or "").strip().lower()
            if normalized and normalized in present_extensions and normalized not in merged_extensions:
                merged_extensions.append(normalized)
        return tuple(merged_extensions)
    return tuple(requested_extensions)


def _restore_same_stem_file_write_package_artifacts(
    artifact_paths: list[str],
    *,
    raw_artifact_paths: list[str],
    tool_results: list[object],
    required_attachment_extensions: tuple[str, ...],
) -> list[str]:
    if not artifact_paths or not raw_artifact_paths or not required_attachment_extensions:
        return artifact_paths
    selected_stems = {
        Path(str(path or "")).stem
        for path in artifact_paths
        if str(path or "").strip()
    }
    if not selected_stems:
        return artifact_paths
    required_extensions = {
        ".html" if str(extension or "").strip().lower() == ".htm" else str(extension or "").strip().lower()
        for extension in required_attachment_extensions
        if str(extension or "").strip()
    }
    file_write_identities = {
        identity
        for path in _completed_file_write_artifact_paths(tool_results)
        for identity in _path_identity_variants(path)
    }
    if not file_write_identities:
        return artifact_paths
    try:
        from nullion.artifacts import is_unrequested_internal_sidecar_artifact
    except Exception:
        is_unrequested_internal_sidecar_artifact = None  # type: ignore[assignment]
    restored = list(artifact_paths)
    restored_identities = {
        identity
        for path in restored
        for identity in _path_identity_variants(path)
    }
    for raw_path in raw_artifact_paths:
        path = str(raw_path or "").strip()
        if not path:
            continue
        parsed = Path(path)
        suffix = parsed.suffix.lower()
        if suffix == ".htm":
            suffix = ".html"
        if suffix in required_extensions:
            continue
        if suffix not in VALID_ATTACHMENT_EXTENSIONS:
            continue
        if suffix in _IMAGE_ATTACHMENT_SUFFIXES or suffix in _INTERNAL_STATE_ATTACHMENT_SUFFIXES:
            continue
        if parsed.stem not in selected_stems:
            continue
        if not _path_matches_any_identity(path, file_write_identities):
            continue
        if is_unrequested_internal_sidecar_artifact is not None and is_unrequested_internal_sidecar_artifact(
            path,
            requested_extensions=required_extensions,
        ):
            continue
        if _path_matches_any_identity(path, restored_identities):
            continue
        restored.append(path)
        restored_identities.update(_path_identity_variants(path))
    return list(dict.fromkeys(restored))


def _pending_runtime_approval_exists(runtime: object, approval_id: str | None) -> bool:
    if not approval_id:
        return False
    store = getattr(runtime, "store", None)
    if store is None:
        return False
    try:
        approval = store.get_approval_request(approval_id)
    except Exception:
        approval = None
    if approval is not None:
        status = getattr(getattr(approval, "status", None), "value", getattr(approval, "status", None))
        if str(status or "").strip().lower() == "pending":
            return True
    get_suspended_turn = getattr(store, "get_suspended_turn", None)
    if not callable(get_suspended_turn):
        return False
    try:
        return get_suspended_turn(approval_id) is not None
    except Exception:
        return False


def _latest_pending_runtime_approval_for_turn(
    runtime: object,
    *,
    principal_id: str | None,
    conversation_id: str | None,
    chat_id: str | None,
) -> str | None:
    store = getattr(runtime, "store", None)
    list_approval_requests = getattr(store, "list_approval_requests", None) if store is not None else None
    if not callable(list_approval_requests):
        return None
    identities = {
        str(value or "").strip()
        for value in (principal_id, conversation_id, chat_id)
        if str(value or "").strip()
    }
    if not identities:
        return None
    try:
        approvals = list_approval_requests() or []
    except Exception:
        logger.debug("Unable to list approvals while recovering platform approval state", exc_info=True)
        return None
    candidates = []
    for approval in approvals:
        status = getattr(getattr(approval, "status", None), "value", getattr(approval, "status", None))
        if str(status or "").strip().lower() != "pending":
            continue
        requested_by = str(getattr(approval, "requested_by", "") or "").strip()
        context = getattr(approval, "context", None)
        context_conversation_id = ""
        if isinstance(context, dict):
            context_conversation_id = str(context.get("conversation_id") or "").strip()
        if requested_by not in identities and context_conversation_id not in identities:
            continue
        candidates.append(approval)
    if not candidates:
        return None

    def _created_at_key(approval: object) -> str:
        created_at = getattr(approval, "created_at", None)
        isoformat = getattr(created_at, "isoformat", None)
        if callable(isoformat):
            try:
                return str(isoformat())
            except Exception:
                return ""
        return str(created_at or "")

    return str(getattr(max(candidates, key=_created_at_key), "approval_id", "") or "").strip() or None


_RECEIPT_KINDS = {"cron": "scheduled", "reminder": "scheduled", "live_tracker": "update",
                  "email": "email", "calendar": "calendar"}


def reply_kind(tool_results, *, needs_input: bool = False, fulfilled: bool | None = None) -> str:
    """What kind of message this reply is, from the turn's own facts and never from its words."""
    from nullion.chat_text import tool_user_choice
    from nullion.response_sanitizer import _account_tool_family
    from nullion.search_coverage import PUBLIC_RESEARCH_TOOLS
    from nullion.tools import normalize_tool_status
    from nullion.turn_context_policy import _LIVE_TRACKING_TOOLS, _SCHEDULER_TOOLS

    results = tuple(tool_results or ())
    last = results[-1] if results else None
    if needs_input or tool_user_choice(getattr(last, "output", None)):
        return "question"
    if last is not None and fulfilled is not True and normalize_tool_status(last.status) == "failed":
        # A turn that broke off, or in which nothing worked, has no answer. Otherwise only its last step is missing.
        worked = any(normalize_tool_status(result.status) == "completed" and result.tool_name != "request_tool_scope"
                     for result in results)
        return "warning" if worked and last.tool_name != "model_tools" else "error"
    kind = "reply"
    for result in results:
        if normalize_tool_status(result.status) != "completed":
            continue
        output = result.output if isinstance(result.output, dict) else {}
        receipt = output.get("action_receipt")
        if isinstance(receipt, dict) and receipt.get("object_type"):
            kind = "warning" if fulfilled is False else _RECEIPT_KINDS.get(receipt["object_type"], "success")
        elif result.tool_name in _SCHEDULER_TOOLS:
            kind = "scheduled"
        elif result.tool_name in _LIVE_TRACKING_TOOLS:
            kind = "update"
        elif family := _account_tool_family(result.tool_name):
            kind = family
        elif result.tool_name == "web_fetch" or result.tool_name in PUBLIC_RESEARCH_TOOLS:
            kind = "research"
    return kind


@preserve_markdown_tables
def run_platform_chat_request(runtime: object, request: PlatformChatRequest) -> PlatformChatResponse:
    """Execute a platform chat turn through the one shared chat-operator path."""
    from nullion.chat_operator import performance_display_enabled_for_chat
    from nullion.operator_commands import normalize_operator_command_head
    from nullion.turn_performance import measured_turn, with_performance

    principal_id = platform_chat_id(request.platform, request.conversation_id, request.chat_id)
    head = request.text.split(maxsplit=1)
    changing_setting = bool(head and normalize_operator_command_head(head[0]) == "/performance")
    if changing_setting:
        return _finished_response(runtime, request)
    shown = performance_display_enabled_for_chat(runtime, chat_id=principal_id)
    with measured_turn(
        runtime, shown=shown, turn_id=request.turn_id,
        conversation_id=platform_conversation_id(request.platform, principal_id, request.conversation_id),
        earlier=getattr(request.turn_dispatch_decision, "performance", None),
    ) as measurement:
        response = _finished_response(runtime, request)
    if response.text and not response.reply_already_sent and not response.suspended_for_approval:
        response.text = with_performance(response.text, measurement.visible_footer())
    return response


def _finished_response(runtime: object, request: PlatformChatRequest) -> PlatformChatResponse:
    """Every chat reply of every client passes here once, so this is where it gets its accent."""
    from nullion.chat_text import apply_presentation_preferences, finish_chat_reply
    from nullion.web_research_policy import search_key_tip, search_rest_note

    response = _run_platform_chat_request(runtime, request)
    # A streamed answer is on screen already, and an approval marker or a native table has a renderer of its own.
    if (isinstance(response.text, str) and response.text.strip() and not response.reply_already_sent
            and not response.suspended_for_approval and response.native_table_markdown is None):
        table = response.table_delivery_state
        asks = (response.needs_input or table is not None and table.extension is None
                or bool(getattr(request.turn_dispatch_decision, "clarification_targets", ())))
        response.text = finish_chat_reply(response.text, message_kind=reply_kind(
            response.tool_results, needs_input=asks, fulfilled=response.fulfilled))
        # Styled on its own, so the tip's icon never costs the answer its accent.
        if note := search_rest_note(response.tool_results):
            response.text = f"{response.text.rstrip()}\n\n{note}"
        elif tip := search_key_tip(runtime, response.tool_results, settings=request.settings):
            response.text = f"{response.text.rstrip()}\n\n{apply_presentation_preferences(tip)}"
    return response


def _run_platform_chat_request(runtime: object, request: PlatformChatRequest) -> PlatformChatResponse:
    from nullion.chat_operator import handle_chat_operator_message as _handle_chat_operator_message

    principal_id = platform_chat_id(request.platform, request.conversation_id, request.chat_id)
    evidence_conversation_id = platform_conversation_id(
        request.platform,
        principal_id,
        request.conversation_id,
    )
    from nullion.users import member_principal

    # A bare chat number counts as the admin. The files of an answer belong to the person in the chat.
    file_owner = member_principal(evidence_conversation_id, settings=request.settings) or principal_id
    table_scope = request.table_delivery_scope
    if (table_scope and table_scope.channel == request.platform and evidence_conversation_id
            and not request.attachments and request.shared_location is None
            and not getattr(request.turn_dispatch_decision, "clarification_targets", ())
            and getattr(request.turn_dispatch_decision, "reason", None) != "numbered_dispatch_choice"
            and not (request.cancellation_checker and request.cancellation_checker())):
        table_reply = _deliver_table_choice(runtime, request, evidence_conversation_id, table_scope)
        if table_reply is not None:
            return table_reply
    text = _handle_chat_operator_message(
        runtime,
        request.text,
        chat_id=principal_id,
        attachments=request.attachments,
        settings=request.settings,
        request_id=request.request_id,
        message_id=request.message_id,
        turn_id=request.turn_id,
        model_client=request.model_client,
        agent_orchestrator=request.agent_orchestrator,
        service=request.service,
        activity_callback=request.activity_callback,
        text_delta_callback=request.text_delta_callback,
        append_activity_trace=request.append_activity_trace,
        allow_mini_agents=request.allow_mini_agents,
        turn_dispatch_decision=request.turn_dispatch_decision,
        cancellation_checker=request.cancellation_checker,
        conversation_ingress_id=request.conversation_ingress_id,
        reply_context=request.reply_context,
        **({"delivery_scope": request.table_delivery_scope} if request.table_delivery_scope is not None else {}),
        **({"shared_location": request.shared_location} if request.shared_location is not None else {}),
    )
    from nullion.operator_commands import OperatorAccessList

    access_review = text if isinstance(text, OperatorAccessList) else None
    marker = split_tool_approval_marker(text)
    approval_id = marker.approval_id if marker is not None else None
    suspended_for_approval = bool(approval_id and _pending_runtime_approval_exists(runtime, approval_id))
    if marker is not None and not suspended_for_approval:
        text = str(marker.remainder or "").strip() or ORPHAN_APPROVAL_REQUEST_REPLY
    if str(text or "").strip() == ORPHAN_APPROVAL_REQUEST_REPLY:
        recovered_approval_id = _latest_pending_runtime_approval_for_turn(
            runtime,
            principal_id=principal_id,
            conversation_id=request.conversation_id,
            chat_id=request.chat_id,
        )
        if recovered_approval_id:
            approval_id = recovered_approval_id
            suspended_for_approval = True
            text = f"Tool approval requested: {recovered_approval_id}"
    from nullion.messaging_adapters import delivery_contract_for_turn, files_that_may_leave, prepare_reply_for_platform_delivery

    # A numeric task-target selection executes its stored request. Admission
    # already validated that binding; the UI's number is not the request text
    # used by the producer's current-turn artifact/history receipts.
    evidence_request_text = getattr(request.turn_dispatch_decision, "resolved_message", None) or request.text

    stored_delivery_context = {}
    prepare_started = time.perf_counter()
    stored_reply, stored_artifact_paths, stored_tool_results, raw_stored_artifact_paths = _latest_stored_turn_delivery_evidence(
        runtime,
        evidence_conversation_id,
        request_text=evidence_request_text,
        turn_id=request.turn_id,
        delivery_context=stored_delivery_context,
    )
    if (
        not stored_artifact_paths
        and not stored_tool_results
        and (
            _requested_output_filenames(request.text, text)
            or _requested_attachment_output_extensions(request.text)
            or _media_paths_from_reply_text(str(text or ""))
        )
    ):
        evidence_deadline = time.perf_counter() + 2.0
        while time.perf_counter() < evidence_deadline:
            time.sleep(0.05)
            stored_reply, stored_artifact_paths, stored_tool_results, raw_stored_artifact_paths = (
                _latest_stored_turn_delivery_evidence(
                    runtime,
                    evidence_conversation_id,
                    request_text=evidence_request_text,
                    turn_id=request.turn_id,
                    delivery_context=stored_delivery_context,
                )
            )
            if stored_artifact_paths or stored_tool_results:
                break
    mixed_manual_cron = stored_delivery_context.get("manual_cron_independent_outcomes") is True
    delivery_metadata = _delivery_metadata_from_reply(text)
    # The scheduler already owns its background card and acknowledgements.
    # Keep its dispatch metadata out of the independent foreground reply.
    tool_delivery_metadata = _delivery_metadata_from_tool_results(
        [row for row in stored_tool_results if row.tool_name != "run_cron"]
        if mixed_manual_cron else stored_tool_results)
    delivery_metadata.update(tool_delivery_metadata)
    delivery_text = (
        stored_reply
        if isinstance(stored_reply, str) and stored_reply.strip()
        else text
    )
    if (not mixed_manual_cron and delivery_metadata.get("mini_agent_dispatch")
            and not delivery_metadata.get("mini_agent_dispatch_terminal")):
        from nullion.run_activity import task_planner_feed_enabled
        if not task_planner_feed_enabled():
            from nullion.chat_text import WORKING_ACK_TEXT
            delivery_text = WORKING_ACK_TEXT
    completed_run_cron_reply = (None if mixed_manual_cron
        else _completed_run_cron_receipt_reply(stored_tool_results))
    if completed_run_cron_reply:
        delivery_text = completed_run_cron_reply
        stored_artifact_paths = []
        raw_stored_artifact_paths = []
    current_reply_raw_artifact_paths = _reply_media_delivery_paths(
        text,
        request_text=request.text,
        tool_results=stored_tool_results,
    )
    current_reply_artifact_paths = list(current_reply_raw_artifact_paths)
    requested_current_names = _requested_output_filenames(request.text, text)
    requested_current_extensions = set(_requested_attachment_output_extensions(request.text))
    if current_reply_artifact_paths and (requested_current_names or requested_current_extensions):
        current_reply_artifact_paths = [
            path
            for path in current_reply_artifact_paths
            if (
                not requested_current_names
                or Path(path).name.lower() in requested_current_names
            )
            and (
                not requested_current_extensions
                or Path(path).suffix.lower() in requested_current_extensions
            )
        ]
    elif current_reply_artifact_paths:
        current_reply_artifact_paths = []
    if current_reply_artifact_paths and stored_tool_results:
        terminal_stdout_identities = {
            identity
            for path in _terminal_stdout_paths_from_tool_results(stored_tool_results)
            for identity in _path_identity_variants(path)
        }
        if terminal_stdout_identities:
            current_reply_artifact_paths = [
                path
                for path in current_reply_artifact_paths
                if _path_matches_any_identity(path, terminal_stdout_identities)
            ]
        else:
            current_reply_artifact_paths = []
    if current_reply_artifact_paths and not stored_artifact_paths:
        stored_artifact_paths = current_reply_artifact_paths
        raw_stored_artifact_paths = list(dict.fromkeys([*raw_stored_artifact_paths, *current_reply_artifact_paths]))
        delivery_text = text
    # A file that may not leave is refused below, where the reply is prepared. It must not come back as a stored one.
    refused_paths = set(stored_artifact_paths) - set(
        files_that_may_leave(stored_artifact_paths, principal_id=file_owner, tool_results=stored_tool_results))
    stored_artifact_paths = [path for path in stored_artifact_paths if path not in refused_paths]
    raw_stored_artifact_paths = [path for path in raw_stored_artifact_paths if path not in refused_paths]
    local_discovery_or_sidecar = _tool_results_are_local_discovery_or_sidecar(
        stored_tool_results,
        request_text=request.text,
        stored_reply=stored_reply,
        delivery_text=delivery_text,
    )
    if completed_run_cron_reply:
        local_discovery_or_sidecar = False
    if local_discovery_or_sidecar and current_reply_artifact_paths:
        local_discovery_or_sidecar = False
    if local_discovery_or_sidecar:
        stored_artifact_paths = []
        # A source read can support an answer without delivering its input.
        # Attachment suppression must not replace a composed answer with an
        # inventory of the files used to obtain it.
        from nullion.response_sanitizer import is_raw_tool_payload_reply
        from nullion.chat_operator import (_local_discovery_only_has_file_identities,
            _local_discovery_paths_from_tool_results, _composed_local_discovery_reply_paths)
        identity_only = _local_discovery_only_has_file_identities([
            item for item in stored_tool_results
            if str(getattr(item, "tool_name", "")) not in _LOCAL_DISCOVERY_CLEANUP_TOOL_NAMES])
        selected_identity = _composed_local_discovery_reply_paths(str(delivery_text or ""),
            _local_discovery_paths_from_tool_results(stored_tool_results), stored_tool_results)
        if (identity_only and not selected_identity) or not str(delivery_text or "").strip() or is_raw_tool_payload_reply(
                reply=delivery_text, tool_results=stored_tool_results):
            delivery_text = _local_discovery_reply_from_tool_results(stored_tool_results) or delivery_text
        if isinstance(delivery_text, str):
            source_media = tuple(str(path) for path in _media_paths_from_reply_text(delivery_text))
            if source_media:
                delivery_text = _strip_media_lines_for_paths(delivery_text, source_media)
    if isinstance(delivery_text, str):
        previous_delivery_text = delivery_text
        delivery_text = _browser_extract_text_fallback_for_unrequested_screenshot(
            delivery_text,
            stored_tool_results,
            request_text=request.text,
        )
        if delivery_text != previous_delivery_text:
            screenshot_identities = {
                identity
                for path in _browser_screenshot_paths_from_tool_results(stored_tool_results)
                for identity in _path_identity_variants(path)
            }
            if screenshot_identities:
                stored_artifact_paths = [
                    path
                    for path in stored_artifact_paths
                    if not _path_matches_any_identity(path, screenshot_identities)
                ]
    if isinstance(delivery_text, str) and stored_tool_results and not stored_artifact_paths:
        try:
            from nullion.response_sanitizer import sanitize_user_visible_reply
        except Exception:
            pass
        else:
            delivery_text = (
                sanitize_user_visible_reply(
                    user_message=request.text,
                    reply=delivery_text,
                    tool_results=stored_tool_results,
                    source="agent",
                )
                or delivery_text
            )
    artifact_candidate_paths = list(
        dict.fromkeys(
            str(path)
            for path in (
                *raw_stored_artifact_paths,
                *_supporting_artifact_candidate_paths_from_tool_results(stored_tool_results),
            )
            if str(path or "").strip()
        )
    )
    required_attachment_extensions = _required_attachment_extensions_for_platform_delivery(
        request.text,
        stored_artifact_paths,
        stored_tool_results,
    )
    if (
        required_attachment_extensions
        and not stored_artifact_paths
        and scheduler_only_delivery(stored_tool_results, user_message=request.text)
    ):
        required_attachment_extensions = ()
    from nullion.artifact_lifecycle import manifest_decides

    if required_attachment_extensions and stored_artifact_paths and not manifest_decides(stored_tool_results):
        stored_artifact_paths = [
            path
            for path in stored_artifact_paths
            if Path(str(path or "")).suffix.lower() in set(required_attachment_extensions)
        ]
        stored_artifact_paths = _restore_same_stem_file_write_package_artifacts(
            stored_artifact_paths,
            raw_artifact_paths=raw_stored_artifact_paths,
            tool_results=stored_tool_results,
            required_attachment_extensions=required_attachment_extensions,
        )
    if stored_artifact_paths:
        if isinstance(text, str) and text.strip() in _ATTACHMENT_FAILURE_TEXTS and stored_reply:
            delivery_text = stored_reply
        if isinstance(delivery_text, str):
            artifact_text_candidate_paths = list(
                dict.fromkeys(
                    [
                        *raw_stored_artifact_paths,
                        *_supporting_artifact_candidate_paths_from_tool_results(stored_tool_results),
                    ]
                )
            )
            delivery_text = _strip_media_lines_for_paths(
                delivery_text,
                tuple(_paths_not_selected(artifact_text_candidate_paths, stored_artifact_paths)),
            )
            delivery_text = _strip_unselected_artifact_filename_lines(
                delivery_text,
                selected_paths=stored_artifact_paths,
                candidate_paths=artifact_text_candidate_paths,
            )
        delivery_text = _append_missing_media_lines(delivery_text, stored_artifact_paths)
        if isinstance(delivery_text, str):
            try:
                from nullion.response_sanitizer import sanitize_user_visible_reply
            except Exception:
                pass
            else:
                delivery_text = (
                    sanitize_user_visible_reply(
                        user_message=request.text,
                        reply=delivery_text,
                        tool_results=stored_tool_results,
                        source="agent",
                    )
                    or delivery_text
                )
    if (request.platform in {"slack", "telegram", "discord"} and isinstance(delivery_text, str)
            and "|" in delivery_text and not marker and not completed_run_cron_reply
            and not local_discovery_or_sidecar and not required_attachment_extensions
            and not raw_stored_artifact_paths and not stored_artifact_paths
            and not current_reply_raw_artifact_paths and not delivery_metadata.get("mini_agent_dispatch")
            and not tool_delivery_metadata.get("reply_already_sent")
            and not _tool_results_include_pending_approval(stored_tool_results)
            and not (request.cancellation_checker and request.cancellation_checker())):
        table_reply = project_table_reply(
            delivery_text, stored_tool_results, platform=request.platform, conversation_id=evidence_conversation_id,
            turn_id=request.turn_id, request_id=request.request_id, scope=request.table_delivery_scope,
        )
        if table_reply is not None:
            if table_reply.native_table_markdown is not None:
                return table_reply  # The question is only sent if the app refuses the table.
            if table_reply.table_delivery_state is not None:
                replace_answer_with_offer(runtime.store, table_reply.table_delivery_state, table_reply.text)
                return table_reply
            delivery_text = table_reply.text
    delivery = prepare_reply_for_platform_delivery(
        delivery_text,
        principal_id=file_owner,
        tool_results=stored_tool_results,
        delivery_contract=delivery_contract_for_turn(
                request.text,
                reply=delivery_text,
                artifact_paths=stored_artifact_paths,
                # A verified run_cron receipt acknowledges the dispatch. Its
                # background delivery owns the file contract; applying that
                # future contract here turns a correct started receipt into a
                # false attachment failure on Web and messaging surfaces.
                requires_attachment_delivery=bool(
                    not completed_run_cron_reply
                    and not local_discovery_or_sidecar
                    and (stored_artifact_paths or required_attachment_extensions)
                ),
                required_attachment_extensions=(
                    () if completed_run_cron_reply or local_discovery_or_sidecar else required_attachment_extensions
                ),
            ),
        )
    response_text = delivery.text
    attachment_paths = [str(path) for path in delivery.attachments]
    if local_discovery_or_sidecar:
        attachment_paths = []
        response_text = response_text or _local_discovery_reply_from_tool_results(stored_tool_results)
    elif stored_artifact_paths and (
        not _same_path_set(attachment_paths, stored_artifact_paths)
        or str(response_text or "").strip() in _ATTACHMENT_FAILURE_TEXTS
        or (
            str(response_text or "").strip()
            == str(_local_discovery_reply_from_tool_results(stored_tool_results) or "").strip()
            and not _reply_references_selected_artifact_paths(response_text, stored_artifact_paths)
        )
        or (
            _attachment_summary_text_mismatches_paths(response_text, stored_artifact_paths)
            and not _reply_references_selected_artifact_paths(response_text, stored_artifact_paths)
        )
        or (
            current_reply_raw_artifact_paths
            and not _reply_references_selected_artifact_paths(text, stored_artifact_paths)
        )
    ):
        attachment_paths = list(stored_artifact_paths)
        if not _tool_results_include_pending_approval(stored_tool_results):
            response_text = _attachment_summary_for_paths(attachment_paths)
    if response_text is None and delivery.attachments:
        response_text = (
            "Attached the requested files."
            if len(delivery.attachments) != 1
            else "Attached the requested file."
        )
    from nullion.artifact_lifecycle import filter_delivery_paths
    attachment_paths = filter_delivery_paths(attachment_paths, stored_tool_results)
    from nullion.artifact_lifecycle import artifact_terminal_failure_reply
    failure_notice = artifact_terminal_failure_reply(stored_tool_results, user_message=request.text)
    if not attachment_paths and failure_notice and not delivery.pending_attachment_count:
        # A caption for files that were held back is no answer.
        response_text = failure_notice if delivery.attachments else answer_with_missing_file(
            delivery.text, stored_tool_results, user_message=request.text)
    if suspended_for_approval:
        # This request's verified native pause owns terminal delivery. File
        # preparation and caption cleanup must not replace its control marker:
        # messaging clients use it to render the actionable approval card.
        response_text = text
    # The stored canonical answer intentionally excludes activity. Restore the
    # settings-backed shared presentation after all caption/receipt selection,
    # rather than letting that selection silently discard /verbose details.
    if (isinstance(response_text, str) and not suspended_for_approval
            and not delivery_metadata.get("reply_already_sent")):
        from nullion.chat_operator import activity_trace_enabled_for_chat
        from nullion.run_activity import append_activity_trace_to_reply
        from nullion.chat_text import render_user_message
        response_text = render_user_message(append_activity_trace_to_reply(response_text or "", tool_results=stored_tool_results,
            enabled=request.append_activity_trace and activity_trace_enabled_for_chat(
                runtime, chat_id=request.chat_id or request.conversation_id)))
    log_if_slow("prepare_message", prepare_started)
    return PlatformChatResponse(
        text=response_text,
        access_review=access_review if not suspended_for_approval else None,
        suspended_for_approval=suspended_for_approval,
        approval_id=approval_id if suspended_for_approval else None,
        artifact_paths=attachment_paths,
        artifact_candidate_paths=artifact_candidate_paths,
        reply_already_sent=bool(delivery_metadata.get("reply_already_sent", False)),
        mini_agent_dispatch=bool(delivery_metadata.get("mini_agent_dispatch", False)),
        mini_agent_dispatch_terminal=bool(delivery_metadata.get("mini_agent_dispatch_terminal", False)),
        task_group_id=str(delivery_metadata.get("task_group_id") or "") or None,
        planner_status_text=str(delivery_metadata.get("planner_status_text") or "") or None,
        planner_card=delivery_metadata.get("planner_card"),
        progress_status_text=str(delivery_metadata.get("progress_status_text") or "") or None,
        planner_status_owned_by_background=bool(delivery_metadata.get("planner_status_owned_by_background", False)),
        tool_results=list(stored_tool_results),
        conversation_checkpoint_only=bool(getattr(text, "conversation_checkpoint_only", False)),
        needs_input=stored_delivery_context.get("needs_input") is True,
        fulfilled=stored_delivery_context.get("fulfilled"),
    )


@preserve_markdown_tables
def project_table_reply(answer, tool_results, *, platform, conversation_id, turn_id, request_id, scope):
    from nullion.request_delivery_requirements import required_action_receipt_delivery
    from nullion.table_delivery import propose_table_delivery, table_choice_prompt, with_file_choices
    from nullion.table_presentation import inspect_table_answer

    if required_action_receipt_delivery(tool_results):
        return None
    visible = adapters.prepare_reply_for_platform_delivery(answer, allow_attachments=False,
        delivery_contract=adapters.DeliveryContract.message_only(), tool_results=tool_results).text
    table = inspect_table_answer(visible or "")
    if table is None:
        return None
    supports_table = table.supports_native_table(platform)
    can_offer = bool(scope and scope.channel == platform and conversation_id and turn_id and request_id)
    needs_choice = table.requires_table_choice("telegram" if supports_table else platform)
    offers_files = not needs_choice and not supports_table
    for result in tool_results:
        output = getattr(result, "output", None)
        if (getattr(result, "tool_name", None) == "request_tool_scope"
                and getattr(result, "status", None) == "completed"
                and isinstance(output, dict) and output.get("table_delivery") == "inline"):
            needs_choice = offers_files = False
            break
    view = table.message_part_view()
    whole = with_file_choices(view)
    if can_offer and needs_choice:
        choice = propose_table_delivery(scope=scope, conversation_id=conversation_id, source_turn_id=turn_id,
            markdown=table.markdown, request_id=request_id, whole=whole)
        return PlatformChatResponse(text=table_choice_prompt(table), table_delivery_state=choice,
            native_table_markdown=table.render_markdown() if supports_table else None, tool_results=list(tool_results))
    if can_offer and offers_files and whole is not None:
        text, first = whole
        choice = propose_table_delivery(scope=scope, conversation_id=conversation_id, source_turn_id=turn_id,
            markdown=table.markdown, request_id=request_id, first_file_number=first)
        return PlatformChatResponse(text=text, table_delivery_state=choice,
                                    tool_results=list(tool_results))
    if supports_table:
        return PlatformChatResponse(text=view,
            native_table_markdown=table.render_markdown(), tool_results=list(tool_results))
    return PlatformChatResponse(text=view, tool_results=list(tool_results))


def _deliver_table_choice(runtime, request, conversation_id, scope):
    from nullion.table_delivery import (
        TableChoiceAlreadyHandled, TableChoiceUnavailable, claim_table_delivery, settle_table_delivery, write_table_export,
    )

    try:
        choice = claim_table_delivery(runtime, scope=scope, conversation_id=conversation_id,
            text=request.text, request_id=request.request_id, reply_context=request.reply_context)
    except TableChoiceAlreadyHandled:
        return PlatformChatResponse(text=None)
    except TableChoiceUnavailable:
        return PlatformChatResponse(text="I couldn't save your format choice. Please reply with it again.")
    if choice is None:
        return None
    from nullion.table_presentation import inspect_table_answer
    answer = inspect_table_answer(choice.markdown)
    if answer is None:
        settle_table_delivery(runtime, choice, None)
        return PlatformChatResponse(text="I no longer have the saved table for this reply.")
    if choice.extension == "chat":
        return PlatformChatResponse(text=answer.message_part_view(), table_delivery_state=choice)
    principal = adapters.principal_id_for_messaging_identity(scope.channel,
        scope.target_id if scope.channel == "telegram" else scope.actor_id, request.settings)
    try:
        path = write_table_export(answer, choice.extension, principal_id=principal)
    except (OSError, RuntimeError, ValueError):
        logger.warning("Could not create the selected table export", exc_info=True)
        settle_table_delivery(runtime, choice, None)
        return PlatformChatResponse(text=f"I couldn't create the .{choice.extension} file. "
            + ("Reply 1 to view the rows in chat or choose another format." if choice.first_file_number is None
               else "Please choose another format."))
    return PlatformChatResponse(text=f"Attached the results table as .{choice.extension}.",
        artifact_paths=[str(path)], table_delivery_state=choice)


class MessagingTurnState(TypedDict, total=False):
    service: Any
    ingress: adapters.MessagingIngress
    before_decision_snapshot: Any
    access_review: object | None
    raw_reply: str | None
    raw_artifact_paths: tuple[str, ...]
    raw_reply_already_sent: bool
    conversation_checkpoint_only: bool
    native_table_markdown: str | None
    table_delivery_state: TableDeliveryState | None
    tool_results: tuple[object, ...]
    visible_reply: str | None
    reply: str | None
    artifact_paths: tuple[str, ...]
    reply_already_sent: bool
    hard_limit_control: adapters.HardLimitControl | None
    delivery_contract: adapters.DeliveryContract
    status: Literal["running", "reply_ready", "no_reply"]
    turn_dispatch_decision: Any
    text_delta_callback: Any
    cancellation_checker: Any
    activity_callback: Any


@dataclass(frozen=True, slots=True)
class MessagingTurnResult:
    reply: str | None
    delivery_contract: adapters.DeliveryContract
    status: Literal["reply_ready", "no_reply"]
    reply_already_sent: bool = False
    artifact_paths: tuple[str, ...] = ()
    tool_results: tuple[object, ...] = ()
    native_table_markdown: str | None = None
    table_delivery_state: TableDeliveryState | None = None
    hard_limit_control: adapters.HardLimitControl | None = None
    reply_without_hard_limit_control: str | None = None
    access_review: object | None = None


def _approval_inbox(ingress):
    return (ingress.channel, ingress.user_id, ingress.delivery_target_id, ingress.delivery_topic_id, "approval")


def publish_approval_review(service, ingress, result, receipt=None, *, accepted=False):
    """Bind a number only to the last acknowledged review for this actor and chat."""
    review = getattr(result, "access_review", None)
    if review is None or review.family != "approval" or not hasattr(service, "_access_lists"):
        return
    key = _approval_inbox(ingress)
    service._access_lists.pop(key, None)
    if receipt is not None:
        accepted = (receipt.status == "succeeded" and receipt.text_delivered
                    and receipt.channel == ingress.channel and receipt.target_id == ingress.delivery_target_id)
    if accepted:
        service._access_lists[key] = (review, str(getattr(receipt, "message_id", None) or ""))


def _capture_decision_snapshot_node(state: MessagingTurnState) -> dict[str, object]:
    return {
        "before_decision_snapshot": adapters._capture_messaging_decision_snapshot(state["service"]),
        "status": "running",
    }


def _handle_text_message_accepts_kw(handler: object, name: str) -> bool:
    try:
        parameters = inspect.signature(handler).parameters
    except (TypeError, ValueError):
        return False
    if name in parameters:
        return True
    return any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values())


def _run_service_node(state: MessagingTurnState) -> dict[str, object]:
    ingress = state["ingress"]
    service = state["service"]
    # Preserve the shared response's files, receipts and delivery ownership.
    # The text-only compatibility method intentionally discards those fields.
    handler = getattr(service, 'handle_text_request', None)
    if not callable(handler):
        handler = service.handle_text_message

    kwargs = {
        "text": ingress.text,
        "chat_id": ingress.operator_chat_id,
        "reminder_chat_id": ingress.reminder_chat_id,
        "attachments": list(ingress.attachments),
        "request_id": ingress.request_id,
        "message_id": ingress.message_id,
    }
    if _handle_text_message_accepts_kw(handler, "platform"):
        kwargs["platform"] = ingress.channel
    if _handle_text_message_accepts_kw(handler, "turn_dispatch_decision"):
        kwargs["turn_dispatch_decision"] = state.get("turn_dispatch_decision")
    if _handle_text_message_accepts_kw(handler, "text_delta_callback"):
        kwargs["text_delta_callback"] = state.get("text_delta_callback")
    if _handle_text_message_accepts_kw(handler, "cancellation_checker"):
        kwargs["cancellation_checker"] = state.get("cancellation_checker")
    if _handle_text_message_accepts_kw(handler, "activity_callback"):
        kwargs["activity_callback"] = state.get("activity_callback")
    if _handle_text_message_accepts_kw(handler, "conversation_ingress_id"):
        kwargs["conversation_ingress_id"] = ingress.request_id or ingress.message_id
    if ingress.reply_context is not None and _handle_text_message_accepts_kw(handler, "reply_context"):
        kwargs["reply_context"] = ingress.reply_context
    if (ingress.delivery_target_id and ingress.channel in {"slack", "discord"}
            and _handle_text_message_accepts_kw(handler, "table_delivery_scope")):
        kwargs["table_delivery_scope"] = TableDeliveryScope(
            ingress.channel, ingress.delivery_target_id, ingress.user_id, ingress.delivery_topic_id)
    from nullion.admin_settings import messaging_settings_actor, settings_actor_scope
    actor = (messaging_settings_actor(ingress.channel, ingress.user_id, getattr(service, "settings", None))
             if ingress.channel in {"slack", "discord"} and ingress.is_private is True else None)
    from nullion.approval_decisions import reviewed_approval_scope
    from nullion.operator_commands import operator_access_choice

    reviewed = None
    # Numbers refer to the inbox, which only a private chat can open.
    choice = operator_access_choice(ingress.text) if ingress.is_private is True else None
    if choice and choice[1] == "approval":
        command, _, index = choice
        saved = getattr(service, "_access_lists", {}).get(_approval_inbox(ingress))
        quoted_id = (ingress.reply_context or {}).get("reply_to_message_id")
        if (saved and 0 <= index < len(saved[0].records)
                and (quoted_id is None or str(quoted_id) == saved[1])):
            reviewed = saved[0].records[index]
        if reviewed is not None:
            kwargs["text"] = f"{command} {reviewed.approval_id}"
        elif command != "/approval":
            return {"raw_reply": "Open /approvals again to review the numbered requests, then choose a number."}
    from nullion.users import chat_audience_scope
    with settings_actor_scope(actor), reviewed_approval_scope(reviewed), chat_audience_scope(ingress.is_private):
        raw_reply = handler(**kwargs)
    artifact_paths = tuple(
        str(path)
        for path in getattr(raw_reply, "artifact_paths", ()) or ()
        if str(path or "").strip()
    )
    reply = getattr(raw_reply, "text", raw_reply)
    return {
        "raw_reply": reply,
        "access_review": getattr(raw_reply, "access_review", None),
        "tool_results": tuple(getattr(raw_reply, "tool_results", ()) or ()),
        "raw_artifact_paths": artifact_paths,
        "raw_reply_already_sent": bool(getattr(raw_reply, "reply_already_sent", False)),
        "conversation_checkpoint_only": bool(getattr(raw_reply, "conversation_checkpoint_only", False)),
        "native_table_markdown": getattr(raw_reply, "native_table_markdown", None),
        "table_delivery_state": getattr(raw_reply, "table_delivery_state", None),
    }


def _finalize_reply_node(state: MessagingTurnState) -> dict[str, object]:
    ingress = state["ingress"]
    raw_reply = state.get("raw_reply")
    marker = split_tool_approval_marker(raw_reply)
    visible_reply = strip_tool_approval_marker(raw_reply)
    before_decision_snapshot = state["before_decision_snapshot"]
    runtime = getattr(state["service"], "runtime", None)
    hard_limit_control = None
    if (
        marker is not None
        and marker.approval_id
        and marker.approval_id not in before_decision_snapshot.pending_approval_ids
        and not _pending_runtime_approval_exists(runtime, marker.approval_id)
    ):
        visible_reply = ORPHAN_APPROVAL_REQUEST_REPLY
    fallbacks = adapters._new_decision_text_fallbacks(state["service"], before_decision_snapshot, ingress)
    if marker is not None and (
        not marker.approval_id
        or marker.approval_id in before_decision_snapshot.pending_approval_ids
        or _pending_runtime_approval_exists(runtime, marker.approval_id)
    ):
        hard_limit_control = adapters.owned_hard_limit_control(runtime, marker.approval_id, ingress)
        if hard_limit_control is None:
            fallbacks = (*adapters.without_calendar_card(runtime, marker.approval_id, fallbacks),
                         *adapters._approval_text_fallback_for_marker(
                runtime, marker.approval_id, conversation_id=ingress.operator_chat_id))
        elif hard_limit_control.progress:
            visible_reply = adapters._append_decision_fallbacks(visible_reply, (hard_limit_control.progress,))
    reply = adapters._append_decision_fallbacks(visible_reply, fallbacks)
    # Slack can publish its native table or a transport-rejection fallback.
    # The transport persists the history after it knows which one was visible.
    if not (state.get("native_table_markdown") and reply == raw_reply):
        history_reply = (adapters._append_decision_fallbacks(reply, (hard_limit_control.render(explicit_only=True),))
                         if hard_limit_control else reply)
        adapters.save_messaging_chat_history(ingress, history_reply)
    if runtime is not None:
        try:
            if marker is not None or fallbacks:
                # Approval/control transitions retain their synchronous commit.
                runtime.checkpoint(force=True)
            else:
                from nullion.runtime_checkpoints import checkpoint_request_completion
                checkpoint_request_completion(
                    runtime, conversation_id=ingress.operator_chat_id,
                    conversation_only=state.get("conversation_checkpoint_only", False),
                )
        except Exception:
            logger.debug("Unable to checkpoint messaging turn graph final state", exc_info=True)
    raw_reply_already_sent = bool(state.get("raw_reply_already_sent"))
    reply_already_sent = raw_reply_already_sent and reply == str(raw_reply)
    artifact_paths = tuple(
        str(path)
        for path in state.get("raw_artifact_paths", ()) or ()
        if str(path or "").strip()
    )
    table_state = state.get("table_delivery_state")
    if (fallbacks or hard_limit_control) and table_state is not None and table_state.extension is None:
        # A concurrent control prompt must keep its own selection semantics.
        table_state = None
        if fallbacks:
            reply = "\n\n".join(fallbacks)
    if table_state is not None:
        from nullion.table_delivery import table_delivery_contract
        contract = table_delivery_contract(table_state)
    else:
        contract = adapters.delivery_contract_for_runtime_turn(runtime, ingress.operator_chat_id, ingress.text,
            reply=reply, inbound_attachments=ingress.attachments, artifact_paths=artifact_paths,
            requires_attachment_delivery=bool(artifact_paths))
    return {
        "visible_reply": visible_reply,
        "reply": reply,
        "native_table_markdown": state.get("native_table_markdown") if reply == raw_reply else None,
        "table_delivery_state": table_state,
        "artifact_paths": artifact_paths,
        "reply_already_sent": reply_already_sent,
        "hard_limit_control": hard_limit_control,
        "delivery_contract": contract,
        "status": "reply_ready" if reply is not None or hard_limit_control is not None else "no_reply",
    }


@lru_cache(maxsize=1)
def _compiled_messaging_turn_graph():
    graph = StateGraph(MessagingTurnState)
    graph.add_node("capture_decision_snapshot", _capture_decision_snapshot_node)
    graph.add_node("run_service", _run_service_node)
    graph.add_node("finalize_reply", _finalize_reply_node)
    graph.add_edge(START, "capture_decision_snapshot")
    graph.add_edge("capture_decision_snapshot", "run_service")
    graph.add_edge("run_service", "finalize_reply")
    graph.add_edge("finalize_reply", END)
    return graph.compile()


def run_messaging_turn_graph(
    service: object,
    ingress: adapters.MessagingIngress,
    *,
    turn_dispatch_decision=None,
    text_delta_callback=None,
    activity_callback=None,
    cancellation_checker=None,
) -> MessagingTurnResult:
    final_state = _compiled_messaging_turn_graph().invoke(
        {
            "service": service,
            "ingress": ingress,
            "turn_dispatch_decision": turn_dispatch_decision,
            "text_delta_callback": text_delta_callback,
            "activity_callback": activity_callback,
            "cancellation_checker": cancellation_checker,
        },
        config={"configurable": {"thread_id": ingress.request_id or ingress.operator_chat_id}},
    )
    delivery_contract = final_state.get("delivery_contract")
    if not isinstance(delivery_contract, adapters.DeliveryContract):
        delivery_contract = adapters.DeliveryContract.message_only()
    status = final_state.get("status")
    if status not in {"reply_ready", "no_reply"}:
        status = "no_reply"
    reply = final_state.get("reply")
    hard_limit_control = final_state.get("hard_limit_control")
    return MessagingTurnResult(
        access_review=final_state.get("access_review"),
        reply=(adapters._append_decision_fallbacks(reply, (hard_limit_control.render(explicit_only=True),))
               if hard_limit_control else reply),
        native_table_markdown=final_state.get("native_table_markdown"),
        table_delivery_state=final_state.get("table_delivery_state"),
        delivery_contract=delivery_contract,
        status=status,
        reply_already_sent=bool(final_state.get("reply_already_sent")),
        hard_limit_control=hard_limit_control,
        reply_without_hard_limit_control=reply if hard_limit_control else None,
        tool_results=tuple(final_state.get("tool_results") or ()),
        artifact_paths=tuple(
            str(path)
            for path in final_state.get("artifact_paths", ()) or ()
            if str(path or "").strip()
        ),
    )


__all__ = [
    "MessagingTurnResult",
    "MessagingTurnState",
    "PlatformChatRequest",
    "PlatformChatResponse",
    "platform_chat_id",
    "run_messaging_turn_graph",
    "run_platform_chat_request",
]
