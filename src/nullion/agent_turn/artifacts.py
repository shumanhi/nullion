"""Derive delivery requirements and current file identities from tool receipts."""

from __future__ import annotations

import base64
import hashlib
import logging
import os
import re
import stat
from collections import Counter
from pathlib import Path
from typing import Any, Iterable, Mapping

from nullion.agent_turn.approvals import (
    _tool_spec_requires_approval,
    _tool_spec_side_effect_value,
)
from nullion.agent_turn.policy import (
    _WEB_SOURCE_TOOLS,
    _completed_tool_names,
    _completion_review_original_request,
    _completion_review_scope_contract,
    _required_attachment_extensions_from_turn_scope,
    _required_embedded_media_extensions_from_turn_scope,
    _scope_names,
    _scope_outputs,
    _scope_required_tool_names,
    _state_is_scheduled_task_run,
)
from nullion.agent_turn.state import _agent_turn_was_cancelled
from nullion.artifacts import (
    ARTIFACT_DELIVERY_ROLES,
    ARTIFACT_WRITERS,
    STRUCTURED_ARTIFACT_WRITERS,
    artifact_format_extension,
    artifact_paths_from_output_descriptors,
    normalize_artifact_extensions,
    output_has_artifact_descriptors,
)
from nullion.browser_capture_contract import capture_only_scope, completed_capture_paths
from nullion.response_fulfillment_contract import (
    _event_artifact_candidate_paths,
    _office_artifact_embedded_media_count,
    selected_media_paths,
    artifact_media_required_extensions,
    artifact_paths_from_tool_results,
    evaluate_response_fulfillment,
    normalize_artifact_media_required_extensions,
)
from nullion.search_coverage import BROWSER_PAGE_READERS, browser_page_collection
from nullion.source_selection import pending_source_resolution, pending_source_selection
from nullion.tools import (
    ToolInvocation,
    ToolResult,
    ToolSideEffectClass,
    normalize_tool_status,
)

logger = logging.getLogger(__name__)


# A screenshot is an eligible turn result but is not a report-writing operation.
_ARTIFACT_PRODUCER_TOOLS = ARTIFACT_WRITERS | {"browser_screenshot"}


_ARTIFACT_OUTPUT_PATH_SUFFIXES_BY_TOOL = {
    "document_create": frozenset({".docx"}),
    "file_write": frozenset({".csv", ".html", ".htm", ".json", ".md", ".txt"}),
    "pdf_create": frozenset({".pdf"}),
    "presentation_create": frozenset({".pptx"}),
    "spreadsheet_create": frozenset({".csv", ".tsv", ".xlsx"}),
}


_OUTPUT_FILENAME_TOKEN_RE = re.compile(
    r"(?<![\w.-])(?P<name>[A-Za-z0-9][A-Za-z0-9._-]{0,180}\."
    r"(?:csv|docx|htm|html|json|md|pdf|pptx|tsv|txt|xlsx|zip))(?![\w.-])",
    flags=re.IGNORECASE,
)


_LOCAL_ARTIFACT_SOURCE_TOOL_ORDER = (
    "archive_extract",
    "browser_image_collect",
    "browser_screenshot",
    "file_download",
)


_LOCAL_ARTIFACT_SOURCE_TOOLS = frozenset(_LOCAL_ARTIFACT_SOURCE_TOOL_ORDER)


_LOCAL_ARTIFACT_INSPECTION_COMPANION_TOOLS = (
    "file_read",
    "workspace_summary",
    "file_search",
)


_DEPENDENT_ARTIFACT_COMPANION_TOOLS = (
    *_LOCAL_ARTIFACT_INSPECTION_COMPANION_TOOLS,
    *_LOCAL_ARTIFACT_SOURCE_TOOL_ORDER,
)


_DOWNLOADABLE_ARCHIVE_COMPANION_TOOLS = ("archive_extract",)


def _structured_filename_tokens(text: object) -> tuple[str, ...]:
    filenames: list[str] = []
    for match in _OUTPUT_FILENAME_TOKEN_RE.finditer(str(text or "")):
        filename = Path(match.group("name")).name.strip()
        if filename and filename not in filenames:
            filenames.append(filename)
    return tuple(filenames)


def _with_structured_output_path_from_turn(
    tool_name: object,
    tool_input: Mapping[str, object],
    *,
    user_message: object,
) -> dict[str, object]:
    arguments = dict(tool_input)
    if isinstance(arguments.get("output_path"), str) and str(arguments.get("output_path") or "").strip():
        return arguments
    normalized_tool = str(tool_name or "").strip()
    supported_suffixes = _ARTIFACT_OUTPUT_PATH_SUFFIXES_BY_TOOL.get(normalized_tool)
    if not supported_suffixes:
        return arguments
    matching_filenames = [
        filename
        for filename in _structured_filename_tokens(user_message)
        if Path(filename).suffix.lower() in supported_suffixes
    ]
    if len(matching_filenames) != 1:
        return arguments
    arguments["output_path"] = matching_filenames[0]
    return arguments


_WEB_ARTIFACT_WORKFLOW_COMPANION_TOOLS = (
    "browser_extract_detail",
    "browser_extract_items",
    "browser_run_js",
    "web_fetch",
    "file_download",
    "browser_image_collect",
    "file_write",
)


_ARTIFACT_SOURCE_EVIDENCE_TOOLS = frozenset(
    _WEB_SOURCE_TOOLS
    | _LOCAL_ARTIFACT_SOURCE_TOOLS
    | frozenset(_LOCAL_ARTIFACT_INSPECTION_COMPANION_TOOLS)
    | frozenset({"web_fetch"})
)


_ARTIFACT_CONTENT_EVIDENCE_TOOLS = frozenset(
    {
        "archive_extract",
        "browser_extract_detail",
        "browser_extract_items",
        "browser_extract_text",
        "browser_run_js",
        "calendar_list",
        "connector_request",
        "email_attachment_read",
        "email_read",
        "email_search",
        "file_read",
        "file_search",
        "market_quote",
        "weather_forecast",
        "web_fetch",
        "workspace_summary",
    }
)


_ARTIFACT_TOOLS_BY_EXTENSION: dict[str, tuple[str, ...]] = {
    ".csv": ("spreadsheet_create", "file_write"),
    ".docx": ("document_create",),
    ".htm": ("document_create", "file_write"),
    ".html": ("document_create", "file_write"),
    ".pdf": ("pdf_create", "document_create"),
    ".pptx": ("presentation_create",),
    ".svg": ("file_write",),
    ".tsv": ("spreadsheet_create", "file_write"),
    ".xls": ("spreadsheet_create",),
    ".xlsx": ("spreadsheet_create",),
}


def _artifact_paths_from_tool_result(
    result: ToolResult,
    *,
    runtime_store=None,
    include_file_write_path: bool = True,
    include_browser_screenshot_path: bool = True,
) -> list[str]:
    if result.status != "completed":
        return []
    output = result.output if isinstance(result.output, dict) else {}
    if output_has_artifact_descriptors(output):
        return artifact_paths_from_output_descriptors(output, roles=ARTIFACT_DELIVERY_ROLES)
    forwarded_paths: list[str] = []
    for key in ("artifact_path", "artifact_paths", "artifacts"):
        value = output.get(key)
        if isinstance(value, list):
            forwarded_paths.extend(path for path in value if isinstance(path, str) and path)
        elif isinstance(value, str) and value:
            forwarded_paths.append(value)
    if forwarded_paths:
        if result.tool_name == "browser_screenshot" and not include_browser_screenshot_path:
            return []
        return list(dict.fromkeys(forwarded_paths))
    if output_has_artifact_descriptors(output):
        return []
    if result.tool_name == "file_write" and include_file_write_path:
        path = output.get("path")
        return [path] if isinstance(path, str) and path else []
    if result.tool_name == "image_generate":
        paths = [
            path for path in (output.get("path"), output.get("output_path")) if isinstance(path, str) and path
        ]
        return list(dict.fromkeys(paths))
    if result.tool_name in STRUCTURED_ARTIFACT_WRITERS:
        paths = [
            path
            for path in (output.get("path"), output.get("output_path"))
            if isinstance(path, str) and path and Path(path).suffix
        ]
        return list(dict.fromkeys(paths))
    if result.tool_name == "browser_screenshot" and runtime_store is not None:
        image_base64 = output.get("image_base64")
        if not isinstance(image_base64, str) or not image_base64:
            return []
        try:
            from nullion.artifacts import artifact_path_for_generated_file

            image_bytes = base64.b64decode(image_base64)
            artifact_path = artifact_path_for_generated_file(runtime_store, suffix=".png")
            artifact_path.write_bytes(image_bytes)
            path = str(artifact_path)
            output["path"] = path
            output["artifact_path"] = path
            output["artifact_paths"] = [path]
            output.pop("image_base64", None)
            return [path] if include_browser_screenshot_path else []
        except Exception:
            logger.warning("Failed to materialize browser screenshot artifact", exc_info=True)
    return []


def _turn_excluded_artifact_extensions(state: Mapping[str, Any]) -> set[str]:
    decision = getattr(state.get("tool_registry"), "turn_tool_scope_decision", None)
    excluded = set(normalize_artifact_extensions(getattr(decision, "excluded_artifact_extensions", ())))
    results = state.get("tool_results") or ()
    requested: set[str] = set()
    produced: set[str] = set()
    for result in results:
        if normalize_tool_status(result.status) != "completed" or not isinstance(result.output, dict):
            continue
        if result.tool_name == "request_tool_scope":
            declared_exclusions = set(
                normalize_artifact_extensions(result.output.get("excluded_artifact_extensions", ()))
            )
            requested.update(
                set(normalize_artifact_extensions(result.output.get("artifact_extensions", ())))
                - declared_exclusions
            )
            excluded.update(declared_exclusions)
        elif result.tool_name in _ARTIFACT_PRODUCER_TOOLS or result.tool_name == "archive_create":
            produced.update(
                artifact_format_extension(path)
                for path in _artifact_paths_from_tool_result(result)
                if artifact_format_extension(path) in requested
            )
    # A later tool scope can limit a repair to one format. Previously requested
    # and produced deliverables retain their place in the original request.
    # Packaging is an explicit format substitution and owns its own exclusions.
    if not state.get("artifact_packaging_request"):
        excluded.difference_update(produced)
    from nullion.artifact_lifecycle import restored_delivery_paths

    excluded.difference_update(artifact_format_extension(path) for path in restored_delivery_paths(results))
    return excluded


def _is_scheduled_report(state) -> bool:
    """A job that reports. An alert is decided from its own text and can stay silent."""
    context = state.get("tool_flow_context") or {}
    return _state_is_scheduled_task_run(state) and context.get("scheduled_alert_delivery_mode") != "verified_matches_only"


def _job_report_form(turn) -> str | None:
    """Where a job's report states its results. The message beside a file only says what matters most.

    Every mail behind a report needs its own proof, so that the next run knows what was dealt with. Pages don't, and
    there the model lays out the whole report itself.
    """
    if not _is_scheduled_report(turn.state):
        return None
    if _turn_has_artifact_delivery_contract(turn.state):
        return "file"
    from nullion.request_outcomes import research_has_account_reads

    return "findings" if research_has_account_reads(turn.results, turn.budget.source_completed, turn.registry) else "answer"


def _turn_has_artifact_delivery_contract(state: Mapping[str, Any]) -> bool:
    if (state.get("tool_flow_context") or {}).get("scheduled_task_run"):
        from nullion.scheduled_artifact_contract import scoped_deliverables

        if any(slot["required"] for slot in scoped_deliverables(state)):
            return True
    from nullion.source_selection import current_read_only_local_scope

    if current_read_only_local_scope(state.get("tool_results")):
        # The current typed lookup plan supersedes stale filename/format hints.
        # The same rule already governs required extensions and fulfillment.
        return False
    verified_request = state.get("completion_requirement_contract_cache") or {}
    if "requested_artifact_extensions" in verified_request:
        return bool(verified_request["requested_artifact_extensions"] or state.get("artifact_packaging_request"))
    tool_registry = state.get("tool_registry")
    excluded = _turn_excluded_artifact_extensions(state)
    if _required_attachment_extensions_from_turn_state(state):
        return True
    evidence = getattr(tool_registry, "_evidence", None)
    if set(getattr(evidence, "requested_extensions", ()) or ()) - excluded:
        return True
    if _required_embedded_media_extensions_from_turn_state(state):
        return True
    flow_context = state.get("tool_flow_context")
    if isinstance(flow_context, dict) and excluded:
        declared = set(_declared_extensions(flow_context))
        if declared and declared.issubset(excluded):
            return False
    return isinstance(flow_context, dict) and bool(
        flow_context.get("requires_artifact_delivery")
        or flow_context.get("artifact_extensions")
        or flow_context.get("required_artifact_extensions")
    )


def _declared_extensions(scope, *, dotted=False):
    """Normalize once for scalar or repeated tool and request declarations."""
    if not isinstance(scope, Mapping):
        return ()
    values = []
    for key in ("artifact_extensions", "required_artifact_extensions"):
        raw = scope.get(key)
        if isinstance(raw, str):
            raw = (raw,)
        if isinstance(raw, (list, tuple, set)):
            values.extend(item for item in raw if not dotted or str(item).strip().startswith("."))
    return normalize_artifact_extensions(values)


def _required_attachment_extensions_from_turn_state(state: Mapping[str, Any]) -> tuple[str, ...]:
    from nullion.source_selection import current_read_only_local_scope

    results = state.get("tool_results") or ()
    verified = state.get("completion_requirement_contract_cache") or {}
    if current_read_only_local_scope(results) and not verified.get("requested_artifact_extensions"):
        return ()
    excluded = _turn_excluded_artifact_extensions(state)
    if "requested_artifact_extensions" in verified:
        formats = list(verified["requested_artifact_extensions"])
        if state.get("artifact_packaging_request"):
            formats.append(".zip")
        return tuple(ext for ext in normalize_artifact_extensions(formats) if ext not in excluded)
    registry = state.get("tool_registry")
    scopes = tuple(_scope_outputs(results))
    extensions = list(
        normalize_artifact_extensions(
            (
                *_declared_extensions(state.get("tool_flow_context"), dotted=True),
                *_required_attachment_extensions_from_turn_scope(registry),
                *(ext for scope in scopes for ext in _declared_extensions(scope)),
            )
        )
    )
    source_extensions = getattr(registry, "source_artifact_extensions", ())
    decision = getattr(registry, "turn_tool_scope_decision", None)
    if source_extensions and decision is not None:
        from nullion.artifact_lifecycle import restored_delivery_paths

        allowed = set(getattr(decision, "requested_artifact_extensions", ()))
        allowed.update(
            artifact_format_extension(path) for path in restored_delivery_paths(state.get("tool_results") or ())
        )
        extensions = [
            extension for extension in extensions if extension not in source_extensions or extension in allowed
        ]
    if scopes and registry is not None:
        from nullion.turn_context_policy import _planned_output_extensions

        latest_outputs = set(normalize_artifact_extensions(scopes[-1].get("artifact_extensions") or ()))
        planned = _planned_output_extensions(
            registry, getattr(decision, "required_tool_names", ()), latest_outputs
        )
        if latest_outputs and planned:
            inspected_sources = {
                Path(str(result.output["path"])).suffix.lower()
                for result in results
                if result.tool_name == "file_read"
                and result.status == "completed"
                and isinstance(result.output, Mapping)
                and result.output.get("path")
            }
            produced = {
                Path(path).suffix.lower()
                for result in results
                if result.tool_name
                in (_ARTIFACT_PRODUCER_TOOLS | {"terminal_exec", "file_patch", "archive_create"})
                for path in _artifact_paths_from_tool_result(result)
            }
            # A verified input file's suffix cannot revive a stale output guess.
            # Keep current planned formats and formats already produced for a package.
            extensions = [
                extension
                for extension in extensions
                if extension not in inspected_sources or extension in latest_outputs | planned | produced
            ]
    return tuple(ext for ext in extensions if ext not in excluded)


def _refresh_scoped_delivery_context(state: dict[str, Any], registry: object) -> None:
    source_extensions = set(getattr(registry, "source_artifact_extensions", ()))
    excluded = _turn_excluded_artifact_extensions(state)
    if not source_extensions and not excluded:
        return
    context = dict(state.get("tool_flow_context") or {})
    prior_extensions = {
        extension
        for key in ("artifact_extensions", "required_artifact_extensions", "requested_artifact_extensions")
        for extension in normalize_artifact_extensions(context.get(key) or ())
    }
    extensions = _required_attachment_extensions_from_turn_state(state)
    for key in ("artifact_extensions", "required_artifact_extensions", "requested_artifact_extensions"):
        if key in context:
            context[key] = extensions
    if prior_extensions.intersection(source_extensions | excluded) and not extensions:
        context["requires_artifact_delivery"] = False
    state["tool_flow_context"] = context


def _turn_still_needs_scoped_email_send(state: Mapping[str, Any]) -> bool:
    required_tool_names = _scope_required_tool_names(state.get("tool_registry"), state.get("tool_results") or ())
    email_send_attempted = False
    email_send_completed = False
    for result in state.get("tool_results") or ():
        tool_name = str(getattr(result, "tool_name", "") or "")
        status = normalize_tool_status(getattr(result, "status", None))
        if tool_name != "email_send":
            continue
        email_send_attempted = True
        if status == "completed":
            email_send_completed = True
            break
    if email_send_completed:
        return False
    return "email_send" in required_tool_names or email_send_attempted


def _completed_required_artifact_paths_for_turn(
    state: Mapping[str, Any], artifacts: Iterable[str], *, allow_partial_report: bool = False
) -> tuple[str, ...]:
    if _turn_still_needs_scoped_email_send(state):
        return ()
    if capture_only_scope(
        getattr(state.get("tool_registry"), "turn_tool_scope_decision", None), state.get("tool_results")
    ):
        contract = state.get("completion_requirement_contract_cache") or {}
        if "requested_artifact_extensions" in contract and ".png" not in contract["requested_artifact_extensions"]:
            return ()
        return completed_capture_paths(
            getattr(state.get("tool_registry"), "turn_tool_scope_decision", None), state.get("tool_results")
        )
    artifacts = tuple(artifacts)
    # Terminal attachment delivery is separate from research completion. A
    # runtime-owned partial report may remain useful after newer reads or an
    # unfinished source step. Early completion still requires all source work.
    from nullion.execution_outcome import prepared_answer_matches
    from nullion.report_completion import partial_report_receipt

    partial_delivery = (
        allow_partial_report
        and partial_report_receipt(
            _completion_review_original_request(state), state.get("completion_content_receipt"), list(artifacts)
        )
        and prepared_answer_matches(
            state.get("completion_prepared_answer"),
            _completion_review_original_request(state),
            state.get("tool_results") or (),
            artifacts,
        )
    )
    media_required_extensions = (
        set() if partial_delivery else set(_required_embedded_media_extensions_from_turn_state(state))
    )
    required_extensions = tuple(
        dict.fromkeys(
            [
                *_required_attachment_extensions_from_turn_state(state),
                *media_required_extensions,
            ]
        )
    )
    from nullion.scheduled_artifact_contract import (
        extension_requirements,
        match_deliverables,
        scoped_deliverables,
    )

    slot_paths = ()
    freshness_formats = set(required_extensions)
    if not partial_delivery:
        slots = scoped_deliverables(state)
        missing, slot_paths = match_deliverables(
            slots, artifacts, state.get("tool_results") or (), state.get("tool_registry")
        )
        if missing:
            return ()
        slot_extensions = set(extension_requirements(slots))
        # Matching a named slot proves the version, not that it still covers
        # the last source read. Keep the report formats in the freshness check.
        freshness_formats.update(slot_extensions)
        required_extensions = tuple(
            ext for ext in required_extensions if ext not in slot_extensions or ext in media_required_extensions
        )
    if not required_extensions and not slot_paths:
        return ()
    required_extension_set = set(required_extensions)
    allowed_media = (
        selected_media_paths(state.get("tool_results") or (), artifacts, required_extensions=required_extensions)
        if media_required_extensions
        else ()
    )
    matched_by_extension: dict[str, list[str]] = {extension: [] for extension in required_extensions}
    for raw_path in artifacts:
        if not str(raw_path or "").strip():
            continue
        path = Path(str(raw_path)).expanduser()
        suffix = artifact_format_extension(path)
        if suffix not in required_extension_set:
            continue
        if suffix in media_required_extensions and str(raw_path) not in allowed_media:
            continue
        try:
            if not path.is_file() or path.stat().st_size <= 0:
                continue
            pending_versions = (state.get("tool_flow_context") or {}).get("incomplete_artifact_versions")
            pending_digest = (
                pending_versions.get(str(path.resolve())) if isinstance(pending_versions, Mapping) else None
            )
            if isinstance(pending_digest, str) and pending_digest == hashlib.sha256(path.read_bytes()).hexdigest():
                # A known partial file must not trigger the file-exists fast
                # path after an unrelated read. A changed version still needs
                # the ordinary content/outcome owner before final delivery.
                continue
        except OSError:
            continue
        matched_by_extension.setdefault(suffix, []).append(str(path))
    if not (slot_paths or any(matched_by_extension.values())) or (
        not partial_delivery and any(not matched_by_extension.get(extension) for extension in required_extensions)
    ):
        return ()
    if not partial_delivery and _stale_artifact_extensions_after_new_evidence(
        state.get("tool_results") or (),
        required_extensions=freshness_formats,
    ):
        return ()
    material_contract = (state.get("completion_requirement_contract_cache") or {}).get("rows") or ()
    required_tool_names = (
        set(
            _completion_review_scope_contract(
                state.get("tool_registry"), state.get("tool_results") or (), requirement_contract=material_contract
            )["callable_required_tool_names"]
        )
        if material_contract
        else _scope_required_tool_names(state.get("tool_registry"), state.get("tool_results") or ())
    )
    if required_tool_names:
        completed_tool_names = _completed_tool_names(state.get("tool_results") or ())
        if "file_write" in required_tool_names and "file_patch" in completed_tool_names and artifacts:
            completed_tool_names.add("file_write")
        # An existing file is not proof that the structured source or action
        # chosen for this turn ran. Early artifact completion may only bypass
        # the model when every explicitly required tool has real current-turn
        # completion evidence.
        if required_tool_names - completed_tool_names and not partial_delivery:
            return ()
    matched = list(slot_paths)
    for extension in required_extensions:
        matched.extend(matched_by_extension.get(extension, ()))
    return tuple(dict.fromkeys(matched))


def _normalized_path_extensions(paths: Iterable[object]) -> set[str]:
    extensions: set[str] = set()
    for raw_path in paths:
        path = str(raw_path or "").strip()
        if not path:
            continue
        suffix = artifact_format_extension(path)
        if suffix:
            extensions.add(suffix)
    return extensions


def _capture_producer_bytes(state, result, registry):
    """Seal native bytes for scheduled delivery and incomplete multi-format delivery."""
    if result.status != "completed":
        return
    paths = artifact_paths_from_tool_results([result])
    if not paths:
        return
    if _state_is_scheduled_task_run(state):
        checkpoint = state.get("workflow_checkpoint")
        if not (
            _turn_has_artifact_delivery_contract(state)
            or (
                checkpoint
                and any(row["required"] and row["kind"] == "artifact" for row in checkpoint.outcomes.values())
            )
        ):
            return
        binding_key = "_scheduled_producer_bytes"
    else:
        formats = set(_required_attachment_extensions_from_turn_state(state))
        if len(formats) < 2:
            return
        paths = [path for path in paths if artifact_format_extension(path) in formats]
        if not paths:
            return
        binding_key = "_partial_delivery_producer_bytes"
    from nullion.artifact_evidence import artifact_review_records

    records, _ = artifact_review_records(
        paths, [result], registry=registry, allowed_roots=_artifact_verification_roots(state, [result])
    )
    if records:
        result.response_requirements = {
            **(result.response_requirements or {}),
            binding_key: {
                row.output["artifact_path"]: row.output["artifact_record_binding"]["sha256"] for row in records
            },
        }


def _scheduled_verified_report_paths(state, checkpoint):
    """Close production only for an unambiguous, fully verified scheduled report."""
    return _scheduled_report_paths_with_verified_bytes(state, checkpoint)


def _scheduled_report_paths_with_verified_bytes(state, checkpoint, *, remaining_proofs_allowed=False):
    """Match the current delivery selection to its verified producer versions."""
    paths = state.get("artifacts") or ()
    if (
        not paths
        or checkpoint is None
        or not _state_is_scheduled_task_run(state)
        or state.get("artifact_selection_pending")
        or state.get("artifact_packaging_selection_required")
        or state.get("artifact_missing_html_variants")
        or _agent_turn_was_cancelled(state)
        or (state.get("response_presentation") or {}).get("needs_input")
    ):
        return ()
    from nullion.request_outcomes import _scheduled_state_artifact_evidence

    required_outcomes = [row for row in checkpoint.outcomes.values() if row["required"]]
    artifact_outcomes = [row for row in required_outcomes if row["kind"] == "artifact"]
    outstanding_kinds = {row["kind"] for row in required_outcomes if row["status"] != "verified"}
    if not artifact_outcomes or (
        outstanding_kinds
        and (
            not remaining_proofs_allowed
            or not outstanding_kinds <= {"fact", "computation", "source_checks", "source_link", "listed_link"}
        )
    ):
        return ()
    results = state.get("tool_results") or ()
    from nullion.source_observation_contract import source_continuation_state

    continuation, _ = source_continuation_state(results, require_source_read=True)
    if pending_source_selection(results) or pending_source_resolution(results) or continuation is not None:
        return ()
    from nullion.artifact_lifecycle import identity, select_delivery_paths

    selected, ambiguous = select_delivery_paths(
        paths, results, None, required_extensions=_required_attachment_extensions_from_turn_state(state)
    )
    if (
        ambiguous
        or not selected
        or set(selected) != set(_completed_required_artifact_paths_for_turn(state, selected))
    ):
        return ()
    from nullion.artifact_evidence import artifact_review_records

    records, _ = artifact_review_records(
        selected,
        results,
        registry=state["tool_registry"],
        allowed_roots=_artifact_verification_roots(state, results),
    )
    if len(records) != len(selected):
        return ()
    producers = {row.invocation_id: row for row in results}
    required = []
    for row in artifact_outcomes:
        references = [
            ref
            for ref in row["evidence"]
            if not (
                ref["invocation_id"] in producers
                and _scheduled_state_artifact_evidence(producers[ref["invocation_id"]], ref, results)
            )
        ]
        if not references and row["evidence"]:
            continue
        required.append(
            {(ref["invocation_id"], identity(ref["value"])) for ref in references if isinstance(ref["value"], str)}
        )
    declared = set().union(*required)
    matched = set()
    for record in records:
        path = record.output["artifact_path"]
        binding = record.output["artifact_record_binding"]
        producer_id = binding["parent_invocation_id"]
        receipt = producers[producer_id].response_requirements or {}
        if (producer_id, identity(path)) not in declared or (receipt.get("_scheduled_producer_bytes") or {}).get(
            path
        ) != binding["sha256"]:
            return ()
        matched.add((producer_id, identity(path)))
    return tuple(selected) if all(required) and matched == declared else ()


def _stale_artifact_extensions_after_new_evidence(
    tool_results: Iterable[ToolResult],
    *,
    required_extensions: Iterable[str],
) -> set[str]:
    """Return artifact formats whose latest producer predates new source evidence."""

    return set(
        _artifact_evidence_counts_after_latest_producer(
            tool_results,
            required_extensions=required_extensions,
        )
    )


def _artifact_evidence_counts_after_latest_producer(
    tool_results: Iterable[ToolResult],
    *,
    required_extensions: Iterable[str],
) -> dict[str, int]:
    """Count content-bearing source receipts newer than each required artifact."""

    from nullion.retained_work_context import unchanged_local_read_ids

    results = list(tool_results or ())
    required = {str(extension or "").strip().lower() for extension in required_extensions}
    if not required:
        return {}
    latest_producer: dict[str, tuple[int, set[str]]] = {}
    for index, result in enumerate(results):
        if normalize_tool_status(getattr(result, "status", None)) != "completed":
            continue
        output = result.output if isinstance(result.output, Mapping) else {}
        existing_source_paths = {
            str(Path(str(item["path"])).expanduser())
            for item in output.get("artifact_descriptors", [])
            if isinstance(item, Mapping)
            and item.get("path")
            and item.get("origin") == "existing_workspace_artifact"
        }
        for raw_path in artifact_paths_from_tool_results([result]):
            path = Path(str(raw_path)).expanduser()
            if str(path) in existing_source_paths:
                # Retrieving a historical artifact does not write it anew or
                # make later discovery a reason to modify the original file.
                continue
            extension = artifact_format_extension(str(path))
            if extension not in required:
                continue
            existing = latest_producer.get(extension)
            paths = {str(path)}
            if existing is not None and existing[0] == index:
                paths.update(existing[1])
            latest_producer[extension] = (index, paths)

    generated = {
        str(Path(p).expanduser())
        for receipt in results
        if receipt.tool_name
        in (_ARTIFACT_PRODUCER_TOOLS | {"archive_create", "archive_extract", "terminal_exec", "file_patch"})
        for p in _artifact_paths_from_tool_result(receipt)
    }
    unchanged_reads = unchanged_local_read_ids(results) if latest_producer else set()
    evidence_counts: dict[str, int] = {}
    for extension, (producer_index, produced_paths) in latest_producer.items():
        for result in results[producer_index + 1 :]:
            if (
                normalize_tool_status(getattr(result, "status", None)) != "completed"
                or result.invocation_id in unchanged_reads
            ):
                continue
            tool_name = str(getattr(result, "tool_name", "") or "")
            if tool_name in BROWSER_PAGE_READERS:
                from nullion.request_outcomes import _reused_observation
                from nullion.search_coverage import observed_source_urls

                if (
                    _reused_observation(result)
                    or not browser_page_collection(result)
                    or not observed_source_urls(result.output, tool_name=tool_name)
                ):
                    continue
            elif tool_name not in _ARTIFACT_CONTENT_EVIDENCE_TOOLS:
                continue
            output = result.output if isinstance(result.output, Mapping) else {}
            if tool_name == "workspace_summary":
                continue
            if tool_name == "file_search":
                matches = output.get("matches") or []
                if (
                    not output.get("search_contents")
                    or not matches
                    or all(str(Path(str(p)).expanduser()) in generated for p in matches)
                ):
                    continue
            if output.get("inspection_kind") in {"image_metadata", "pdf_metadata", "binary_metadata"}:
                continue
            source_document_path = output.get("source_document_path")
            if (
                tool_name.startswith("browser_")
                and isinstance(source_document_path, str)
                and str(Path(source_document_path).expanduser()) in generated
            ):
                continue
            if tool_name == "file_read":
                if any(
                    (result.response_requirements or {}).get(key)
                    for key in ("_retained_observation", "_native_reused_observation")
                ):
                    continue
                raw_read_path = str(output.get("path") or "").strip()
                read_path = str(Path(raw_read_path).expanduser()) if raw_read_path else ""
                if read_path and read_path in produced_paths | generated:
                    continue
            evidence_counts[extension] = evidence_counts.get(extension, 0) + 1
    return evidence_counts


def _email_send_attachment_paths(invocation: ToolInvocation, result: ToolResult) -> tuple[str, ...]:
    paths: list[str] = []
    output = result.output if isinstance(result.output, Mapping) else {}
    for value in (invocation.arguments.get("attachment_paths"), output.get("attachment_paths")):
        if isinstance(value, str) and value.strip():
            paths.append(value.strip())
        elif isinstance(value, (list, tuple, set)):
            paths.extend(str(item).strip() for item in value if str(item or "").strip())
    return tuple(dict.fromkeys(paths))


_OFFICE_EMBEDDED_MEDIA_SUFFIXES = frozenset({".docx", ".pptx", ".xlsx"})


def _recent_media_complete_artifact_paths_from_state(
    state: Mapping[str, Any],
    *,
    suffixes: Iterable[str],
) -> tuple[str, ...]:
    normalized_suffixes = {
        suffix if str(suffix).startswith(".") else f".{suffix}"
        for suffix in (str(item or "").strip().lower() for item in suffixes)
        if suffix
    }.intersection(_OFFICE_EMBEDDED_MEDIA_SUFFIXES)
    if not normalized_suffixes:
        return ()
    runtime_store = state.get("runtime_store")
    list_events = getattr(runtime_store, "list_conversation_events", None)
    conversation_id = str(state.get("conversation_id") or "").strip()
    if not conversation_id or not callable(list_events):
        return ()
    try:
        events = list_events(conversation_id)
    except Exception:
        return ()
    paths: list[str] = []
    for event in reversed(tuple(events or ())):
        if not isinstance(event, Mapping):
            continue
        for raw_path in _event_artifact_candidate_paths(event):
            path = Path(str(raw_path or "")).expanduser()
            if path.suffix.lower() not in normalized_suffixes:
                continue
            try:
                if not path.is_file() or path.stat().st_size <= 0:
                    continue
            except OSError:
                continue
            if _office_artifact_embedded_media_count(path) <= 0:
                continue
            path_text = str(path)
            if path_text not in paths:
                paths.append(path_text)
    return tuple(paths)


def _email_attachment_embedded_media_guard_result(
    state: Mapping[str, Any],
    *,
    invocation: ToolInvocation,
    attachment_paths: Iterable[object],
) -> ToolResult | None:
    if invocation.tool_name != "email_send":
        return None
    paths = tuple(dict.fromkeys(str(path).strip() for path in attachment_paths if str(path or "").strip()))
    if not paths:
        return None
    media_required_extensions = set(_required_embedded_media_extensions_from_turn_state(state))
    plain_office_suffixes: set[str] = set()
    plain_office_paths: list[str] = []
    for raw_path in paths:
        path = Path(raw_path).expanduser()
        suffix = path.suffix.lower()
        if suffix not in _OFFICE_EMBEDDED_MEDIA_SUFFIXES:
            continue
        try:
            plain_package = path.is_file() and _office_artifact_embedded_media_count(path) <= 0
        except OSError:
            plain_package = False
        if not plain_package:
            continue
        plain_office_suffixes.add(suffix)
        plain_office_paths.append(str(path))
    if not plain_office_suffixes:
        return None
    replacements = _recent_media_complete_artifact_paths_from_state(
        state,
        suffixes=plain_office_suffixes,
    )
    replacement_suffixes = {Path(path).suffix.lower() for path in replacements}
    guarded_suffixes = plain_office_suffixes.intersection(media_required_extensions | replacement_suffixes)
    if not guarded_suffixes:
        return None
    replacement_by_suffix: dict[str, str] = {}
    for replacement in replacements:
        suffix = Path(replacement).suffix.lower()
        if suffix in guarded_suffixes and suffix not in replacement_by_suffix:
            replacement_by_suffix[suffix] = replacement
    replacement_attachment_paths = [replacement_by_suffix.get(Path(path).suffix.lower(), path) for path in paths]
    return ToolResult(
        invocation.invocation_id,
        invocation.tool_name,
        "failed",
        {
            "reason": "email_attachment_requires_embedded_media",
            "attachment_paths": list(paths),
            "plain_office_attachment_paths": plain_office_paths,
            "missing_embedded_media_extensions": sorted(guarded_suffixes),
            "replacement_attachment_paths": list(dict.fromkeys(replacement_attachment_paths)),
            "message": (
                "The email is not ready to send because at least one Office attachment has no embedded media, "
                "while the conversation has a media-complete artifact for the same required file type. "
                "Retry email_send with replacement_attachment_paths, or create a new attachment with embedded media first."
            ),
        },
    )


def _email_attachment_artifact_guard_for_paths(
    state: Mapping[str, Any],
    *,
    invocation: ToolInvocation,
    attachment_paths: Iterable[object],
    artifacts: Iterable[str],
) -> ToolResult | None:
    if invocation.tool_name != "email_send":
        return None
    attachment_paths = tuple(
        dict.fromkeys(str(path).strip() for path in attachment_paths if str(path or "").strip())
    )
    if not attachment_paths:
        return None
    media_guard = _email_attachment_embedded_media_guard_result(
        state,
        invocation=invocation,
        attachment_paths=attachment_paths,
    )
    if media_guard is not None:
        return media_guard
    required_extensions = set(_required_attachment_extensions_from_turn_state(state))
    if not required_extensions:
        return None
    evidence = getattr(state.get("tool_registry"), "_evidence", None)
    from nullion.artifact_lifecycle import identity

    produced = {identity(path) for path in artifacts}
    scope = getattr(state.get("tool_registry"), "turn_tool_scope_decision", None)
    if getattr(scope, "source_artifact_delivery_requested", False):
        # The primary asked for the existing file itself. A format that is made in this turn is not among
        # the source formats, so an old file never goes out in the place of the new one.
        produced.update(identity(path) for path in getattr(evidence, "existing_named_artifact_paths", ()) or ()
                        if artifact_format_extension(path) in (getattr(scope, "source_artifact_extensions", None) or ()))
    missing_extensions = sorted(
        {
            artifact_format_extension(path)
            for path in attachment_paths
            if artifact_format_extension(path) in required_extensions and identity(path) not in produced
        }
    )
    if not missing_extensions:
        return None
    return ToolResult(
        invocation.invocation_id,
        invocation.tool_name,
        "failed",
        {
            "reason": "email_attachment_artifacts_missing_current_turn",
            "missing_artifact_extensions": list(missing_extensions),
            "required_artifact_extensions": sorted(required_extensions),
            "attachment_paths": list(attachment_paths),
            "message": (
                "The email is not ready to send because the requested attachment files were not created "
                "in this turn. Create the missing artifacts first, then call email_send with the generated paths."
            ),
        },
    )


def _email_attachment_artifact_preflight_guard_result(
    state: Mapping[str, Any],
    *,
    invocation: ToolInvocation,
    artifacts: Iterable[str],
) -> ToolResult | None:
    return _email_attachment_artifact_guard_for_paths(
        state,
        invocation=invocation,
        attachment_paths=(
            invocation.arguments.get("attachment_paths")
            if isinstance(invocation.arguments.get("attachment_paths"), (list, tuple, set))
            else (invocation.arguments.get("attachment_paths"),)
        ),
        artifacts=artifacts,
    )


def _email_attachment_artifact_guard_result(
    state: Mapping[str, Any],
    *,
    invocation: ToolInvocation,
    result: ToolResult,
    artifacts: Iterable[str],
) -> ToolResult | None:
    if invocation.tool_name != "email_send":
        return None
    status = normalize_tool_status(getattr(result, "status", None))
    output = result.output if isinstance(result.output, Mapping) else {}
    requires_approval = output.get("reason") == "approval_required" or bool(output.get("requires_approval"))
    if status not in {"denied", "approval_required", "requires_approval", "suspended"} or not requires_approval:
        return None
    attachment_paths = _email_send_attachment_paths(invocation, result)
    if not attachment_paths:
        return None
    return _email_attachment_artifact_guard_for_paths(
        state,
        invocation=invocation,
        attachment_paths=attachment_paths,
        artifacts=artifacts,
    )


def _artifact_attachment_label(path: Path) -> str:
    return {
        ".csv": "CSV",
        ".docx": "DOCX document",
        ".html": "HTML",
        ".htm": "HTML",
        ".pdf": "PDF",
        ".pptx": "PPTX deck",
        ".txt": "text file",
        ".xlsx": "XLSX workbook",
    }.get(path.suffix.lower(), path.suffix.lower().lstrip(".").upper() or "file")


def _completed_required_artifact_reply(paths: Iterable[str]) -> str:
    path_values = [Path(path) for path in paths if str(path or "").strip()]
    if not path_values:
        return "Done."
    labels = list(dict.fromkeys(_artifact_attachment_label(path) for path in path_values))
    joined_labels = ", ".join(labels)
    if len(path_values) == 1:
        text = f"Done - attached the requested {joined_labels}."
    else:
        preview_names = ", ".join(path.name for path in path_values[:5])
        more = "" if len(path_values) <= 5 else f", and {len(path_values) - 5} more"
        text = f"Done - attached the requested artifacts: {joined_labels}.\nFiles: {preview_names}{more}."
    media_lines = "\n".join(f"MEDIA:{path}" for path in path_values)
    return f"{text}\n\n{media_lines}"


def _artifact_root_snapshot(runtime_store, *, principal_id: str | None = None) -> dict[str, tuple[int, int]]:
    """Time and size of every file in the artifact folders. What a file is gets checked only if it changed."""
    if runtime_store is None and not principal_id:
        return {}
    try:
        snapshot: dict[str, tuple[int, int]] = {}
        for root in _artifact_snapshot_roots(runtime_store, principal_id):
            for folder, _, names in os.walk(root):
                for name in names:
                    path = os.path.join(folder, name)
                    try:
                        found = os.stat(path)
                    except OSError:
                        continue  # Gone since the folder was read, or a link to nothing.
                    if stat.S_ISREG(found.st_mode):
                        snapshot[path] = (found.st_mtime_ns, found.st_size)
        return snapshot
    except Exception:
        logger.debug("Failed to snapshot artifact root", exc_info=True)
        return {}


def _artifact_snapshot_roots(runtime_store, principal_id):
    from nullion.artifacts import artifact_root_for_runtime

    roots = _artifact_roots_for_agent_turn(runtime_store, principal_id or "") if principal_id else ()
    return [Path(root).expanduser().resolve() for root in roots or (artifact_root_for_runtime(runtime_store),)]


def _new_artifact_paths_since(
    before: dict[str, tuple[int, int]],
    *,
    runtime_store,
    principal_id: str | None = None,
) -> list[str]:
    from nullion.artifacts import artifact_descriptor_for_path

    after = _artifact_root_snapshot(runtime_store, principal_id=principal_id)
    changed = [path for path, fingerprint in after.items() if before.get(path) != fingerprint]
    if not changed:
        return []
    roots = _artifact_snapshot_roots(runtime_store, principal_id)
    found = {}
    for path in sorted(changed, key=lambda path: after[path][0]):
        path = Path(path)
        try:
            real = str(path.resolve())
            if real in before and before[real] == after.get(real):
                continue  # A new link to a file that was there before.
            if any(path.is_relative_to(root) and artifact_descriptor_for_path(path, artifact_root=root) for root in roots):
                found[real] = None
        except OSError:
            logger.debug("Failed to read a new artifact", exc_info=True)
    return list(found)


def _required_embedded_media_extensions_from_turn_state(state: Mapping[str, object]) -> tuple[str, ...]:
    flow = state.get("tool_flow_context") or {}
    keys = (
        "required_embedded_media_extensions",
        "embedded_media_artifact_extensions",
        "media_required_artifact_extensions",
    )
    extensions = (
        *(ext for key in keys for ext in normalize_artifact_media_required_extensions(flow.get(key))),
        *_required_embedded_media_extensions_from_turn_scope(state.get("tool_registry")),
        *artifact_media_required_extensions(state.get("tool_results") or ()),
    )
    excluded = _turn_excluded_artifact_extensions(state)
    return tuple(ext for ext in dict.fromkeys(extensions) if ext not in excluded)


def _unused_commands(state, results, required_tools):
    """Name the planned commands that never ran in a request for files, facts and links.

    ``release_unneeded_command`` in policy.py is another rule. It is for answers whose proof is a planned outside
    source. Here the finished files are the proof, and the caller checks them. If no file is asked for, a later plan must have
    chosen other tools instead of the command, and what those tools read in this run must prove every part.

    Limit: if the person asked for the command itself and the plan names only the file, the missing run is not
    noticed here. A goal of its own for the command keeps it required. A scheduled task always keeps it, because
    nobody is there to see that its script did not run.
    """
    from nullion.agent_turn.policy import _command_attempted
    from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS
    from nullion.turn_context_policy import _LOCAL_SHELL_TOOLS

    commands = _LOCAL_SHELL_TOOLS & set(required_tools)
    outcomes = getattr(state.get("workflow_checkpoint"), "outcomes", None) or {}
    required = [row for row in outcomes.values() if row["required"]]
    others = [row for row in required if row["kind"] != "artifact"]
    if (not commands or not required or _state_is_scheduled_task_run(state) or _command_attempted(results, commands)
            or any(row["kind"] not in RESEARCH_ANSWER_OUTCOME_KINDS - {"computation"} or row["status"] != "verified"
                   for row in others)
            or not (state.get("artifacts") if len(others) < len(required) else _proven_by_later_plan(outcomes, results, commands))):
        return set()
    return commands


def _proven_by_later_plan(outcomes, results, commands):
    """Whether the newest plan that chose tools left the commands out, and its tools' own results prove every required part."""
    from nullion.request_outcomes import current_run_verified_evidence

    chosen = next((names for scope in _scope_outputs(reversed(tuple(results)))
                   if (names := _scope_names(scope.get("selected_tool_names")))), set())
    if not chosen or chosen & commands:
        return False
    proven = Counter(key for key, result, _, _ in current_run_verified_evidence(outcomes, results) if result.tool_name in chosen)
    return all(row.get("evidence") and proven[key] == len(row["evidence"]) for key, row in outcomes.items() if row["required"])


def _completed_alternative_artifact_methods(state, required_tools, unavailable_tools):
    """Retire an incompatible production method only after its output is verified.

    Scope can retain an earlier local producer while a different method creates
    the requested format. This does not discharge a separately required action,
    a task-frame tool obligation, an additional format, or an unfinished file.

    A planned command that never ran is such a method too, once other tools
    made every file and nothing but files, facts and links was asked for.
    """
    required_formats = _required_attachment_extensions_from_turn_state(state)
    formats = set(required_formats)
    paths = state.get("artifacts") or ()
    if not formats or not paths or state.get("runtime_store") is None:
        return set()
    results = state.get("tool_results") or ()
    obsolete = set()
    from nullion.tools import native_tool_metadata

    for name in unavailable_tools:
        spec = native_tool_metadata(state.get("tool_registry"), name)
        produced = set(getattr(spec, "produced_artifact_extensions", ()) or ())
        if (
            produced
            and produced.isdisjoint(formats)
            and _tool_spec_side_effect_value(spec) == "write"
            and not _tool_spec_requires_approval(spec)
            and not getattr(spec, "source_artifact_only", False)
        ):
            obsolete.add(name)
    obsolete |= _unused_commands(state, results, required_tools)
    if not obsolete:
        return set()
    from nullion.response_fulfillment_contract import _required_extension_counts

    counts = _required_extension_counts(required_formats)
    flow = state.get("tool_flow_context") or {}
    for key in ("artifact_extensions", "required_artifact_extensions"):
        declared = flow.get(key)
        if isinstance(declared, (list, tuple)):
            for extension, count in _required_extension_counts(declared).items():
                if extension in formats:
                    counts[extension] = max(counts.get(extension, 0), count)
    required_formats = tuple(extension for extension, count in counts.items() for _ in range(count))
    from nullion.artifact_evidence import artifact_review_records

    roots = _artifact_verification_roots(state, results)
    records, _ = artifact_review_records(paths, results, registry=state.get("tool_registry"), allowed_roots=roots)
    if not formats.issubset({row.output["artifact_record_binding"]["extension"] for row in records}):
        return set()
    # Reuse native checks, including task-frame obligations, selected versions,
    # format counts, embedded media and workspace ownership. File existence
    # alone cannot retire even an obsolete producer suggestion.
    native = evaluate_response_fulfillment(
        store=state["runtime_store"],
        conversation_id=state["conversation_id"],
        user_message=_completion_review_original_request(state),
        reply="",
        tool_results=results,
        artifact_paths=paths,
        artifact_roots=roots,
        required_tool_names=required_tools - obsolete,
        required_attachment_extensions=required_formats,
        required_embedded_media_extensions=_required_embedded_media_extensions_from_turn_state(state),
    )
    return obsolete if native.satisfied else set()


def _artifact_roots_for_agent_turn(runtime_store: object, principal_id: str) -> tuple[Any, ...]:
    roots: list[Any] = []
    try:
        from nullion.artifacts import artifact_root_for_principal

        roots.append(artifact_root_for_principal(principal_id))
    except Exception:
        logger.debug("Could not resolve principal artifact root", exc_info=True)
    try:
        from nullion.artifacts import artifact_root_for_runtime

        roots.append(artifact_root_for_runtime(runtime_store))
    except Exception:
        logger.debug("Could not resolve runtime artifact root", exc_info=True)
    return tuple(roots)


def _artifact_verification_roots(state, tool_results):
    """Verify completed outputs at their permitted location, including scratch files.

    Exact receipt paths are added, never their parent folders or arbitrary MEDIA paths.
    Source reads continue to use the workspace-only source-delivery contract.
    """
    roots = [
        Path(root).expanduser().resolve()
        for root in _artifact_roots_for_agent_turn(state.get("runtime_store"), state.get("principal_id") or "")
    ]
    registry = state.get("tool_registry")
    accessor = getattr(registry, "filesystem_allowed_roots", None)
    allowed = tuple(Path(p).expanduser().resolve() for p in (accessor() if callable(accessor) else ()))
    for result in tool_results:
        if normalize_tool_status(result.status) != "completed":
            continue
        try:
            spec = registry.get_spec(result.tool_name)
        except (AttributeError, KeyError):
            continue
        if spec.side_effect_class not in {ToolSideEffectClass.WRITE, ToolSideEffectClass.DANGEROUS_EXEC}:
            continue
        for value in _artifact_paths_from_tool_result(result):
            path = Path(value).expanduser().resolve()
            if any(path == root or path.is_relative_to(root) for root in allowed):
                roots.append(path)
    return tuple(dict.fromkeys(roots))


def _bind_selected_package_artifacts(state, workflow):
    from nullion.artifact_evidence import artifact_review_records
    from nullion.artifact_lifecycle import identity
    from nullion.request_outcomes import (
        bind_selected_artifact,
        pending_single_artifact,
        remaining_selected_artifact,
    )

    selected = state.get("artifacts") or ()
    if {identity(path) for path in selected} != {identity(path) for path in state["verified_package_selection"]}:
        return
    bindings = state.get("verified_package_outcome_bindings") or {}
    single_outcome = pending_single_artifact(workflow.outcomes) if len(selected) == 1 else None
    remaining = (
        (single_outcome, identity(selected[0]))
        if single_outcome
        else remaining_selected_artifact(workflow.outcomes, selected)
    )
    paths = list(bindings.values())
    if remaining is not None and remaining[0] not in bindings:
        paths.append(remaining[1])
    if not paths:
        return
    results = state.get("tool_results") or ()
    registry = state["tool_registry"]
    records, _ = artifact_review_records(
        paths, results, registry=registry, allowed_roots=_artifact_verification_roots(state, results)
    )
    records_by_path = {row.output["artifact_path"]: row for row in records}
    for outcome_id, path in bindings.items():
        if record := records_by_path.get(identity(path)):
            bind_selected_artifact(
                workflow, record, results, registry, selected_paths=selected, outcome_id=outcome_id
            )
    if remaining is not None and remaining[0] not in bindings and (record := records_by_path.get(remaining[1])):
        bind_selected_artifact(workflow, record, results, registry, selected_paths=selected)


def _required_delivery_tools(state, tool_results, artifacts):
    """Apply the current scope and any proven replacement exactly once."""
    contract = _completion_review_scope_contract(state.get("tool_registry"), tool_results)
    required = set(contract["callable_required_tool_names"])
    unavailable = set(contract["unavailable_required_tool_names"])
    required.update(unavailable)
    if required and artifacts:
        required.difference_update(
            _completed_alternative_artifact_methods(
                {**state, "tool_results": tool_results, "artifacts": artifacts}, required, unavailable
            )
        )
    elif required and not _required_attachment_extensions_from_turn_state(state):
        required.difference_update(_unused_commands({**state, "artifacts": ()}, tool_results or (), required))
    return required
