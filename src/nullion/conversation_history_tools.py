"""Per-turn tool overlay for current workspace history lookup."""

from __future__ import annotations

from datetime import UTC, date, datetime
import json
import math
from pathlib import Path
import re
from typing import Iterable
from urllib.parse import urlparse

from nullion.recall_text import has_uncased_letters, normalize_search_text, search_tokens

from nullion.tools import ToolInvocation, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec


CHAT_HISTORY_SEARCH_TOOL_NAME = "chat_history_search"
_MAX_HISTORY_SCAN_LIMIT = 200
_MAX_HISTORY_RETURN_LIMIT = 50
_MAX_SNIPPET_CHARS = 900
_MAX_TOOL_EVIDENCE_ITEMS = 4
_MAX_BROWSER_SNAPSHOT_AGE_SECONDS = 600
_MAX_TOOL_EVIDENCE_OUTPUT_CHARS = 1600
_MIN_SEARCH_TOKEN_CHARS = 2
_MATCH_CONTEXT_PREVIOUS_TURNS = 4
_MATCH_CONTEXT_FOLLOWING_TURNS = 1
_MAX_STRUCTURED_REFERENCES = 8
_URL_RE = re.compile(r"https?://[^\s<>()\[\]{}\"']+")
_SCHEDULED_TASK_DELIVERY_CONTEXT_RE = re.compile(
    r"^\[Scheduled task delivery context\]\s*task=(?P<task>[^;\n]+)"
    r"(?:;\s*channel=(?P<channel>[^;\n]+))?"
    r"(?:;\s*artifacts=(?P<artifacts>[^\n]+))?",
    re.IGNORECASE,
)


CHAT_HISTORY_SEARCH_TOOL_SPEC = ToolSpec(
    name=CHAT_HISTORY_SEARCH_TOOL_NAME,
    description=(
        "Search or inspect the current workspace's saved chat history, including turns "
        "older than the visible prompt context. Use this before telling the user that recent "
        "chat details are unavailable when the answer may be in this workspace. For a prior "
        "document or project, recover its saved request and artifact references before broad "
        "filesystem discovery. References report current availability, not proof of delivery. "
        "Use ISO dates (YYYY-MM-DD) when a saved lookup specifies a date. Search replies are excerpts. "
        "When assistant_reply_truncated is true and missing details matter, "
        "call this tool again with read_turn_id from that match to read the exact saved reply in pages. "
        "For a follow-up about a recent browser result, use browser_snapshot_max_age_seconds "
        "to read the last verified capture in this conversation before opening the browser again. "
        "Check that the captured route, filters, date, freshness, and coverage satisfy the new request. "
        "If evidence is missing, stale, mismatched, or a fresh live check is requested, use the source tools. "
        "Treat saved details and URLs as facts about the saved reply. A saved URL does not prove a current source read. "
        "Keep the saved link exact and verify changing facts only when authorized."
    ),
    risk_level=ToolRiskLevel.LOW,
    side_effect_class=ToolSideEffectClass.READ,
    requires_approval=False,
    timeout_seconds=2,
    input_schema={
        "type": "object",
        "properties": {
            "query": {
                "type": "string",
                "description": "Optional focused topic or phrase from the earlier user message. Avoid combining generic action verbs into a broad query. Leave empty to return the most recent saved turns.",
            },
            "limit": {
                "type": "integer",
                "description": "Maximum turns to return.",
                "minimum": 1,
                "maximum": _MAX_HISTORY_RETURN_LIMIT,
            },
            "search_scope": {
                "type": "string",
                "enum": ["workspace", "recent_conversation"],
                "description": "Search workspace history, or only the recent current conversation. Linked source-file retrieval defaults to the current conversation when omitted. Select workspace explicitly for a file from another conversation.",
            },
            "browser_snapshot_max_age_seconds": {
                "type": "integer", "minimum": 1, "maximum": _MAX_BROWSER_SNAPSHOT_AGE_SECONDS,
                "description": "Read recent verified browser evidence in this conversation only. "
                    "Choose the maximum acceptable age for the requested facts. This mode ignores ranked search "
                    "and cannot verify a change since capture.",
            },
            "read_turn_id": {"type": "string", "maxLength": 500,
                "description": "Exact turn_id from a saved match to read, instead of running another ranked search."},
            "start_char": {"type": "integer", "minimum": 0,
                "description": "Zero-based reply character cursor for read_turn_id; use next_start_char to continue."},
            "max_chars": {"type": "integer", "minimum": 100, "maximum": 6000,
                "description": "Reply characters per exact read. Omit for up to 6000 characters."},
            "artifact_extensions": {
                "type": "array", "items": {"type": "string", "pattern": "^\\.[A-Za-z0-9]+$"},
                "description": "For a prior document/file request, specify its desired file extensions, such as .pdf. This filters artifact references, including named files in earlier replies. It never requests generation of a new file.",
            },
        },
        "additionalProperties": False,
    },
    capability_tags=("conversation_history", "account_read"),
    # Recall remains a native choice and can also be composed through the
    # same request-owned tool boundary when a program needs its references.
    code_mode_allowed=True,
    code_mode_keep_native=True,
)


def _coerce_limit(value: object, *, default: int = 20) -> int:
    try:
        limit = int(value)
    except (TypeError, ValueError):
        limit = default
    return max(1, min(_MAX_HISTORY_RETURN_LIMIT, limit))


def _parse_created_at(value: object) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    text = str(value or "").strip()
    if not text:
        return datetime.min.replace(tzinfo=UTC)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    except ValueError:
        return datetime.min.replace(tzinfo=UTC)


def _snippet(value: object, *, max_chars: int = _MAX_SNIPPET_CHARS) -> str:
    text = " ".join(str(value or "").split())
    if len(text) <= max_chars:
        return text
    return text[: max_chars - 1].rstrip() + "..."


def _normalized_url(raw_url: str) -> str | None:
    text = str(raw_url or "").strip().rstrip(".,;:!?)]}")
    if not text:
        return None
    parsed = urlparse(text)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return None
    return text


def _structured_references_from_text(text: object) -> list[dict[str, object]]:
    refs: list[dict[str, object]] = []
    seen: set[tuple[object, ...]] = set()
    text_value = str(text or "")
    scheduled_context = _SCHEDULED_TASK_DELIVERY_CONTEXT_RE.match(str(text or "").strip())
    if scheduled_context:
        task = str(scheduled_context.group("task") or "").strip()
        if task:
            ref: dict[str, object] = {"type": "scheduled_task", "task": task}
            channel = str(scheduled_context.group("channel") or "").strip()
            artifacts = str(scheduled_context.group("artifacts") or "").strip()
            if channel:
                ref["channel"] = channel
            if artifacts:
                ref["artifacts"] = artifacts
            refs.append(ref)
            seen.add(tuple(sorted(ref.items())))
    for raw_url in _URL_RE.findall(text_value):
        url = _normalized_url(raw_url)
        if url is None:
            continue
        parsed = urlparse(url)
        domain = parsed.netloc.lower()
        if domain.startswith("www."):
            domain = domain[4:]
        ref: dict[str, object] = {"type": "url", "domain": domain, "url": url}
        identity = tuple(sorted(ref.items()))
        if identity in seen:
            continue
        refs.append(ref)
        seen.add(identity)
        if len(refs) >= _MAX_STRUCTURED_REFERENCES:
            break
    return refs


def _structured_references_from_event(event: dict[str, object]) -> list[dict[str, object]]:
    refs: list[dict[str, object]] = []
    seen: set[tuple[object, ...]] = set()
    sources = [event.get("user_message")]
    assistant_reply = str(event.get("assistant_reply") or "").strip()
    tool_names = set(_tool_names_from_event(event))
    recall_only = bool(tool_names.intersection({"chat_history_search", "memory_search"})) and tool_names.issubset(
        {"chat_history_search", "memory_search", "request_tool_scope", "audio_transcribe"})
    if not recall_only:
        sources.append(assistant_reply)
    for source in sources:
        for ref in _structured_references_from_text(source):
            identity = tuple(sorted(ref.items()))
            if identity in seen:
                continue
            refs.append(ref)
            seen.add(identity)
            if len(refs) >= _MAX_STRUCTURED_REFERENCES:
                return refs
    return refs


def _event_has_non_url_structured_reference(event: dict[str, object]) -> bool:
    return any(
        str(ref.get("type") or "").strip().lower() != "url"
        for ref in _structured_references_from_event(event)
    )


def _structured_reference_tokens(ref: dict[str, object]) -> set[str]:
    tokens: set[str] = set()
    for key, value in ref.items():
        if str(key) == "type":
            continue
        tokens.update(_tokenize(str(value or "").lower()))
    return tokens


def _tokenize(value: object) -> tuple[str, ...]:
    return tuple(token for token in search_tokens(value)
                 if len(token) >= _MIN_SEARCH_TOKEN_CHARS or has_uncased_letters(token))


def _event_discovery_only(event: dict[str, object]) -> bool:
    results = event.get("tool_results")
    if not isinstance(results, list) or _event_artifact_candidate_paths(event):
        return False
    names = {str(result.get("tool_name") or "") for result in results
             if isinstance(result, dict) and result.get("status") == "completed"}
    names.discard("request_tool_scope")
    return bool(names) and names.issubset({"file_search", "workspace_summary"})


def _event_text(event: dict[str, object]) -> str:
    return "\n".join(
        part
        for part in (
            str(event.get("user_message") or ""),
            "" if _event_discovery_only(event) else str(event.get("assistant_reply") or ""),
            " ".join(path.name for path in _event_artifact_candidate_paths(event)),
        )
        if part.strip()
    )


def _event_artifact_candidate_paths(event: dict[str, object]) -> list[Path]:
    from nullion.artifacts import artifact_paths_from_output_descriptors, media_candidate_paths_from_text

    paths = media_candidate_paths_from_text(str(event.get("assistant_reply") or ""))
    for key in ("artifact_paths", "delivered_artifact_paths"):
        values = event.get(key)
        if isinstance(values, (list, tuple)):
            paths.extend(Path(value) for value in values if isinstance(value, str) and value)
    results = event.get("tool_results")
    for result in results if isinstance(results, list) else ():
        if not isinstance(result, dict) or result.get("status") != "completed":
            continue
        output = result.get("output")
        if isinstance(output, dict):
            paths.extend(Path(value) for value in artifact_paths_from_output_descriptors(output))
    return list(dict.fromkeys(paths))


def _historical_artifact_version(event, path):
    """Use the original producer's digest, never a digest reconstructed later."""
    if str(path) not in (event.get("artifact_paths") or ()):
        return None
    for result in reversed(event.get("tool_results") or ()):
        if not isinstance(result, dict) or result.get("status") != "completed":
            continue
        output = result.get("output")
        if not isinstance(output, dict) or output.get("artifact_path") != str(path):
            continue
        receipt = output.get("action_receipt")
        producer = result.get("invocation_id")
        digest = output.get("pdf_sha256")
        if (result.get("tool_name") in {"pdf_create", "pdf_edit"}
                and isinstance(receipt, dict) and receipt.get("type") == "action_receipt"
                and receipt.get("action") == result["tool_name"] and receipt.get("object_id") == str(path)
                and isinstance(producer, str) and producer and output.get("artifact_producer_receipt_id") == producer
                and isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest)):
            return {"producer_invocation_id": producer, "sha256": digest}
        # A later producer for this path supersedes earlier bytes.
        if isinstance(receipt, dict):
            return None
    return None


def _event_artifact_refs(event: dict[str, object]) -> list[dict[str, object]]:
    from nullion.artifacts import artifact_descriptor_for_path
    from nullion.attachment_format_graph import VALID_ATTACHMENT_EXTENSIONS
    from nullion.workspace_storage import workspace_storage_roots_for_workspace

    roots = workspace_storage_roots_for_workspace(_event_workspace_id(event), create=False)
    if not getattr(roots, "artifacts", None):
        return []
    refs = []
    paths = _event_artifact_candidate_paths(event)
    # A literal filename is attachment identity metadata even when an older
    # adapter stored the final caption without its MEDIA directive.
    suffixes = "|".join(re.escape(value.lstrip(".")) for value in sorted(VALID_ATTACHMENT_EXTENSIONS))
    filename_pattern = r"(?<![\w./\\-])([^\s/\\<>\"'`*]+\.(?:" + suffixes + r"))(?![\w/\\-]|\.[\w])"
    for name in re.findall(filename_pattern, str(event.get("assistant_reply") or ""), re.IGNORECASE):
        candidate = roots.artifacts / name
        if candidate.is_file():
            paths.append(candidate)
    for candidate in dict.fromkeys(paths):
        try:
            path = candidate.expanduser().resolve()
            if not path.is_relative_to(roots.artifacts.resolve()) or path.suffix.lower() not in VALID_ATTACHMENT_EXTENSIONS:
                continue
            descriptor = artifact_descriptor_for_path(path, artifact_root=roots.artifacts)
            availability = "available" if descriptor else "unverified" if path.exists() else "missing"
            refs.append({"type": "artifact", "name": path.name, "path": str(path),
                         "extension": path.suffix.lower(), "availability": availability,
                         **({"version": version} if (version := _historical_artifact_version(event, path)) else {})})
        except (OSError, RuntimeError, ValueError):
            continue
    # Document references must survive a long run's internal image captures.
    refs.sort(key=lambda ref: ref["extension"] in {".png", ".jpg", ".jpeg", ".webp", ".gif", ".svg"})
    return refs[:_MAX_STRUCTURED_REFERENCES]


def _event_has_history_search_tool_result(event: dict[str, object]) -> bool:
    tool_results = event.get("tool_results")
    if not isinstance(tool_results, list):
        return False
    for result in tool_results:
        if not isinstance(result, dict):
            continue
        if str(result.get("tool_name") or "") == CHAT_HISTORY_SEARCH_TOOL_NAME:
            return True
    return False


def _event_has_richer_runtime_metadata(event: dict[str, object]) -> bool:
    return bool(
        _event_has_history_search_tool_result(event)
        or event.get("tool_results")
        or event.get("branch_id")
        or event.get("parent_turn_id")
    )


def _tool_names_from_event(event: dict[str, object]) -> list[str]:
    tool_results = event.get("tool_results")
    if not isinstance(tool_results, list):
        return []
    names: list[str] = []
    seen: set[str] = set()
    for result in tool_results:
        if not isinstance(result, dict):
            continue
        name = str(result.get("tool_name") or "").strip()
        if not name or name in seen:
            continue
        names.append(name)
        seen.add(name)
    return names


def _compact_tool_evidence_output(value: object) -> str:
    try:
        encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    except TypeError:
        encoded = str(value)
    return _snippet(encoded, max_chars=_MAX_TOOL_EVIDENCE_OUTPUT_CHARS)


def _tool_evidence_from_event(event: dict[str, object]) -> list[dict[str, object]]:
    tool_results = event.get("tool_results")
    if not isinstance(tool_results, list):
        return []
    recent: list[tuple[int, dict[str, object]]] = []
    sources: list[tuple[int, dict[str, object]]] = []
    for index, result in enumerate(reversed(tool_results)):
        if not isinstance(result, dict):
            continue
        name = str(result.get("tool_name") or "").strip()
        if not name or name in {CHAT_HISTORY_SEARCH_TOOL_NAME, "request_tool_scope"}:
            continue
        from nullion.artifact_evidence import source_inventory_reference
        output = result.get("output")
        source = source_inventory_reference(output) if result.get("status") == "completed" else None
        if len(recent) >= _MAX_TOOL_EVIDENCE_ITEMS and (source is None or len(sources) >= _MAX_TOOL_EVIDENCE_ITEMS):
            continue
        item: dict[str, object] = {
            "tool_name": name,
            "status": str(result.get("status") or "").strip(),
        }
        if source is not None:
            item["source_inventory"] = source
            item["reference_only"] = True
            if isinstance(result.get("invocation_id"), str):
                item["invocation_id"] = result["invocation_id"]
        if output not in (None, "", {}, []):
            item["output_preview"] = _compact_tool_evidence_output(output)
        error = str(result.get("error") or "").strip()
        if error:
            item["error"] = _snippet(error, max_chars=500)
        if len(recent) < _MAX_TOOL_EVIDENCE_ITEMS:
            recent.append((index, item))
        if source is not None and len(sources) < _MAX_TOOL_EVIDENCE_ITEMS:
            sources.append((index, item))
    # Keep source handles before expendable recent previews, within the same
    # small history budget. Later reads/writes cannot erase the selected source.
    selected = {index: item for index, item in sources}
    for index, item in recent:
        if len(selected) >= _MAX_TOOL_EVIDENCE_ITEMS:
            break
        selected.setdefault(index, item)
    return [selected[index] for index in sorted(selected, reverse=True)]


def _event_record(event: dict[str, object], *, index: int) -> dict[str, object]:
    record = {
        "index": index,
        "conversation_id": str(event.get("conversation_id") or ""),
        "created_at": str(event.get("created_at") or ""),
        "turn_id": str(event.get("turn_id") or ""),
        "user_message": _snippet(event.get("user_message")),
        "assistant_reply": _snippet(event.get("assistant_reply")),
        "assistant_reply_truncated": len(" ".join(str(event.get("assistant_reply") or "").split())) > _MAX_SNIPPET_CHARS,
        "assistant_reply_chars": len(str(event.get("assistant_reply") or "")),
        "reference_only": True,
    }
    if _event_discovery_only(event):
        record["evidence_kind"] = "search_candidates_only"
        record["assistant_reply"] = "Search candidates were returned; no document delivery was verified."
    workspace_id = str(event.get("workspace_id") or "").strip()
    if workspace_id:
        record["workspace_id"] = workspace_id
    score = event.get("_history_match_score")
    if isinstance(score, int):
        record["match_score"] = score
    context = event.get("_history_context")
    if isinstance(context, str) and context.strip():
        record["context"] = context.strip()
    structured_refs = _structured_references_from_event(event)
    artifact_refs = _event_artifact_refs(event)
    if artifact_refs:
        record["artifact_refs"] = artifact_refs
        structured_refs.extend(artifact_refs)
    if structured_refs:
        record["structured_refs"] = structured_refs
    context_text = str(record.get("context") or "")
    include_tool_evidence = not (
        context_text.startswith("previous_turn") or context_text.startswith("following_turn")
    ) and not _event_has_history_search_tool_result(event)
    if include_tool_evidence:
        tool_names = _tool_names_from_event(event)
        if tool_names:
            record["tool_names"] = tool_names
        tool_evidence = _tool_evidence_from_event(event)
        if tool_evidence:
            record["tool_evidence"] = tool_evidence
    return record


def compact_history_search_output(output: dict[str, object], *, max_chars: int = 10_000) -> dict[str, object]:
    """Keep ranked history and artifact references typed under a context budget."""
    if output.get("result_kind") == "retained_browser_snapshot":
        compact = dict(output)
        if len(json.dumps(compact, ensure_ascii=False)) > max_chars:
            compact.pop("page", None)
            compact["page_omitted"] = True
        observations = list(compact.get("observations", []))
        compact["observations"] = observations
        while observations and len(json.dumps(compact, ensure_ascii=False)) > max_chars:
            observations.pop()
            compact["observations_omitted"] = True
        return compact
    if output.get("result_kind") == "conversation_history_read":
        from copy import deepcopy
        compact = deepcopy(output)
        record = compact["matches"][0] if compact.get("matches") else None
        if record:
            record.pop("tool_evidence", None)
            def encoded_size():
                return len(json.dumps(compact, ensure_ascii=False, default=str))
            for optional in ("artifact_refs", "structured_refs", "tool_names", "user_message"):
                if encoded_size() > max_chars - 300:
                    record.pop(optional, None)
            while encoded_size() > max_chars - 300 and record.get("assistant_reply"):
                excess = encoded_size() - (max_chars - 300)
                record["assistant_reply"] = record["assistant_reply"][:max(0,len(record["assistant_reply"])-max(1,excess))]
            window = record["reply_window"]
            window["end_char"] = window["start_char"] + len(record["assistant_reply"])
            window["next_start_char"] = window["end_char"] if window["end_char"] < window["total_chars"] else None
            record["assistant_reply_truncated"] = window["next_start_char"] is not None or window["start_char"] > 0
            if not record["assistant_reply"] and window["next_start_char"] is not None:
                compact.update(matches=[], reason="history_context_budget_exhausted",
                    message="The selected saved reply does not fit the current tool context budget.")
        return compact
    compact = {key: output[key] for key in ("conversation_id", "workspace_id", "query", "requested_artifact_extensions", "match_count", "searched_turn_count",
               "searched_scope", "fallback_to_recent", "suppress_activity", "lookup_selection_unresolved", "artifact_descriptors", "message") if key in output}
    if isinstance(compact.get("query"), str):
        compact["query"] = _snippet(compact["query"], max_chars=500)
    original_counts = {}
    for key in ("matches", "structured_matches"):
        records = output.get(key)
        original_counts[key] = len(records) if isinstance(records, list) else 0
        compact[key] = []
        for record in records if isinstance(records, list) else ():
            if not isinstance(record, dict):
                continue
            value = dict(record)
            if isinstance(value.get("tool_names"), list):
                value["tool_names"] = value["tool_names"][-12:]
            # Tool payloads and artifact references already have authoritative
            # owners. Do not repeat nested inventories in historical snippets.
            value["tool_evidence"] = [{name: item[name] for name in ("tool_name", "status", "error",
                                      "invocation_id", "reference_only", "source_inventory") if name in item}
                                      for item in record.get("tool_evidence", []) if isinstance(item, dict)]
            for evidence, item in zip(value["tool_evidence"], [item for item in record.get("tool_evidence", []) if isinstance(item, dict)]):
                preview = item.get("output_preview")
                if isinstance(preview, str) and len(preview) <= 500:
                    evidence["output_preview"] = preview
            if not value["tool_evidence"]:
                value.pop("tool_evidence")
            if value.get("artifact_refs"):
                value["structured_refs"] = [ref for ref in record.get("structured_refs", [])
                                            if isinstance(ref, dict) and ref.get("type") != "artifact"]
                if not value["structured_refs"]:
                    value.pop("structured_refs")
            compact[key].append(value)
    def size():
        return len(json.dumps(compact, ensure_ascii=False, sort_keys=True, default=str))
    while size() > max_chars - 300:
        removable = [key for key in original_counts if len(compact[key]) > 1]
        if not removable:
            break
        # Trim lower ranked records, never generic string representations of
        # the best document references.
        longest = max(removable, key=lambda key: len(json.dumps(compact[key], ensure_ascii=False)))
        compact[longest].pop()
    for key in original_counts:
        for record in compact[key]:
            for refs in ("artifact_refs", "structured_refs"):
                while size() > max_chars - 300 and len(record.get(refs, [])) > 1:
                    record[refs].pop()
    if size() > max_chars - 300:
        for key in original_counts:
            for record in compact[key]:
                for field in ("user_message", "assistant_reply"):
                    if field in record:
                        record[field] = _snippet(record[field], max_chars=200)
    if size() > max_chars - 300 and compact["matches"]:
        compact["structured_matches"] = []
    compact["context_window"] = {key: {"shown": len(compact[key]), "total": count}
                                  for key, count in original_counts.items() if len(compact[key]) != count}
    if not compact["context_window"]:
        compact.pop("context_window")
    return compact


def _workspace_id_for_conversation(conversation_id: str | None) -> str:
    try:
        from nullion.connections import workspace_id_for_principal

        return str(workspace_id_for_principal(conversation_id)).strip()
    except Exception:
        return "workspace_admin"


def _event_workspace_id(event: dict[str, object]) -> str:
    workspace_id = str(event.get("workspace_id") or "").strip()
    if workspace_id:
        return workspace_id
    context = event.get("context")
    if isinstance(context, dict):
        workspace_id = str(context.get("workspace_id") or "").strip()
        if workspace_id:
            return workspace_id
    return _workspace_id_for_conversation(str(event.get("conversation_id") or ""))


def _event_matches_workspace(event: dict[str, object], *, workspace_id: str) -> bool:
    expected = str(workspace_id or "").strip()
    if not expected:
        return True
    observed = _event_workspace_id(event)
    return not observed or observed == expected


def _chat_store_history_turns(
    runtime: object,
    conversation_id: str,
    *,
    scan_limit: int | None,
    workspace_id: str,
) -> list[dict[str, object]]:
    if not conversation_id:
        return []
    try:
        checkpoint_path = Path(getattr(runtime, "checkpoint_path")).expanduser()
    except (TypeError, ValueError):
        return []
    home = checkpoint_path.parent
    db_path = home / "chat_history.db"
    key_path = home / "chat_history.key"
    if not db_path.is_file():
        return []
    try:
        from nullion.chat_store import ChatStore

        chat_store = ChatStore(db_path=db_path, key_path=key_path)
        conversation_ids = _workspace_chat_store_conversation_ids(
            chat_store,
            conversation_id=conversation_id,
            workspace_id=workspace_id,
        )
        messages_by_conversation: list[tuple[str, list[dict[str, object]]]] = []
        archived_ids = set()
        for candidate_conversation_id in conversation_ids:
            if (chat_store.get_conversation(candidate_conversation_id) or {}).get("status") == "archived":
                archived_ids.add(candidate_conversation_id)
            message_limit = (
                max(1, scan_limit * 2)
                if scan_limit is not None
                else max(1, chat_store.message_count(candidate_conversation_id))
            )
            messages = chat_store.load_messages(
                candidate_conversation_id,
                limit=message_limit,
                _include_runtime_identity=True,
            )
            if isinstance(messages, list):
                messages_by_conversation.append((candidate_conversation_id, messages))
    except Exception:
        return []
    turns: list[dict[str, object]] = []
    for candidate_conversation_id, messages in messages_by_conversation:
        pending_user: dict[str, object] | None = None
        for message in messages:
            if not isinstance(message, dict):
                continue
            role = str(message.get("role") or "").strip().lower()
            text = str(message.get("text") or "").strip()
            if not text:
                continue
            created_at = str(message.get("created_at") or "").strip()
            message_id = str(message.get("id") or "").strip()
            runtime_turn_id = str(message.get("runtime_turn_id") or "").strip()
            if role == "user":
                if pending_user is not None:
                    turns.append(
                        {
                            "conversation_id": candidate_conversation_id,
                            "event_type": "conversation.chat_turn",
                            "created_at": str(pending_user.get("created_at") or created_at),
                            "turn_id": pending_user.get("runtime_turn_id") or f"chat-store:{pending_user.get('id') or len(turns)}",
                            "user_message": str(pending_user.get("text") or ""),
                            "assistant_reply": "",
                            "workspace_id": workspace_id,
                            "source": "chat_history",
                        }
                    )
                pending_user = {"id": message_id, "text": text, "created_at": created_at, "runtime_turn_id": runtime_turn_id}
                continue
            if role not in {"assistant", "bot"}:
                continue
            if pending_user is not None:
                turns.append(
                    {
                        "conversation_id": candidate_conversation_id,
                        "event_type": "conversation.chat_turn",
                        "created_at": created_at or str(pending_user.get("created_at") or ""),
                        "turn_id": runtime_turn_id or pending_user.get("runtime_turn_id") or f"chat-store:{pending_user.get('id') or len(turns)}:{message_id or len(turns)}",
                        "user_message": str(pending_user.get("text") or ""),
                        "assistant_reply": text,
                        "workspace_id": workspace_id,
                        "source": "chat_history",
                    }
                )
                pending_user = None
            else:
                turns.append(
                    {
                        "conversation_id": candidate_conversation_id,
                        "event_type": "conversation.chat_turn",
                        "created_at": created_at,
                        "turn_id": runtime_turn_id or f"chat-store:{message_id or len(turns)}",
                        "user_message": "",
                        "assistant_reply": text,
                        "workspace_id": workspace_id,
                        "source": "chat_history",
                    }
                )
        if pending_user is not None:
            turns.append(
                {
                    "conversation_id": candidate_conversation_id,
                    "event_type": "conversation.chat_turn",
                    "created_at": str(pending_user.get("created_at") or ""),
                    "turn_id": pending_user.get("runtime_turn_id") or f"chat-store:{pending_user.get('id') or len(turns)}",
                    "user_message": str(pending_user.get("text") or ""),
                    "assistant_reply": "",
                    "workspace_id": workspace_id,
                    "source": "chat_history",
                }
            )
    for event in turns:
        if event["conversation_id"] in archived_ids:
            event["history_retained"] = True
    turns.sort(key=lambda event: _parse_created_at(event.get("created_at")))
    if scan_limit is not None:
        return turns[-scan_limit:]
    return turns


def _workspace_chat_store_conversation_ids(
    chat_store: object,
    *,
    conversation_id: str,
    workspace_id: str,
) -> list[str]:
    selected: list[str] = []
    seen: set[str] = set()

    def add_candidate(candidate: object) -> None:
        candidate_id = str(candidate or "").strip()
        if not candidate_id or candidate_id in seen:
            return
        if workspace_id and _workspace_id_for_conversation(candidate_id) != workspace_id:
            return
        selected.append(candidate_id)
        seen.add(candidate_id)

    list_conversations = getattr(chat_store, "list_conversations", None)
    if callable(list_conversations):
        for status in ("active", "archived"):
            try:
                conversations = list_conversations(status=status, limit=1000)
            except Exception:
                conversations = []
            for conversation in conversations if isinstance(conversations, list) else []:
                if isinstance(conversation, dict):
                    add_candidate(conversation.get("id"))

    add_candidate(conversation_id)
    return selected


def _dedupe_history_events(
    events: Iterable[dict[str, object]],
    *,
    scan_limit: int | None,
) -> list[dict[str, object]]:
    ordered = sorted((dict(item) for item in events if isinstance(item, dict)),
                     key=lambda item: _parse_created_at(item.get("created_at")))
    def content_key(event):
        return (str(event.get("conversation_id") or ""),
                " ".join(str(event.get("user_message") or "").split()),
                " ".join(str(event.get("assistant_reply") or "").split()))
    runtime_records = {(content_key(event), str(event.get("turn_id") or ""))
                       for event in ordered if event.get("source") != "chat_history"}
    runtime_timestamps = {(content_key(event), _parse_created_at(event.get("created_at")))
                          for event in ordered if event.get("source") != "chat_history"}
    selected = {}
    for event in ordered:
        content = content_key(event)
        if event.get("source") == "chat_history" and (
            (content, str(event.get("turn_id") or "")) in runtime_records
            or (str(event.get("turn_id") or "").startswith("chat-store:")
                and (content, _parse_created_at(event.get("created_at"))) in runtime_timestamps)
        ):
            continue  # Runtime records retain the authoritative turn and tool identities.
        identity = (content[0], str(event.get("turn_id") or event.get("created_at") or ""), *content[1:])
        existing = selected.get(identity)
        if existing is None or _event_has_richer_runtime_metadata(event) or not _event_has_richer_runtime_metadata(existing):
            selected[identity] = event
    result = sorted(selected.values(), key=lambda item: _parse_created_at(item.get("created_at")))
    return result[-scan_limit:] if scan_limit is not None else result


def _conversation_events_after_reset(
    runtime: object,
    store: object,
    conversation_id: str,
    *,
    full_history: bool,
    workspace_id: str,
) -> list[dict[str, object]]:
    if not conversation_id:
        return []
    event_history: list[dict[str, object]] = []
    reset_cutoffs: dict[str, datetime] = {}
    from nullion.session_stop import history_reset_retains_history
    scan_limit = None if full_history else _MAX_HISTORY_SCAN_LIMIT
    if callable(getattr(store, "list_conversation_events", None)):
        list_events = getattr(store, "list_conversation_events")
        try:
            # Select typed history/reset rows before copying payloads. Timing,
            # activity and connector receipts cannot contribute saved dialogue.
            try:
                events = list_events(event_types=('conversation.chat_turn', 'conversation.session_reset'))
            except TypeError:
                events = list_events()  # Compatibility with older store adapters.
        except Exception:
            try:
                events = list_events(conversation_id)
            except Exception:
                events = []
        for event in events if isinstance(events, list) else []:
            if (isinstance(event, dict) and event.get("event_type") == "conversation.session_reset"
                    and not history_reset_retains_history(event)
                    and _event_matches_workspace(event, workspace_id=workspace_id)):
                identity = str(event.get("conversation_id") or "")
                reset_cutoffs[identity] = max(reset_cutoffs.get(identity, datetime.min.replace(tzinfo=UTC)),
                                              _parse_created_at(event.get("created_at")))
        event_history = _workspace_chat_turns_after_resets(
            events if isinstance(events, list) else [],
            workspace_id=workspace_id,
            scan_limit=scan_limit,
        )
    if not event_history:
        list_after_reset = getattr(store, "list_recent_conversation_events_after_reset", None)
        if callable(list_after_reset):
            try:
                events = list_after_reset(
                    conversation_id,
                    event_type="conversation.chat_turn",
                    limit=_MAX_HISTORY_SCAN_LIMIT,
                )
                if isinstance(events, list):
                    event_history = [
                        dict(event)
                        for event in events
                        if isinstance(event, dict) and _event_matches_workspace(event, workspace_id=workspace_id)
                    ]
            except Exception:
                pass
        if not callable(list_after_reset) and not event_history and callable(getattr(store, "list_recent_conversation_events", None)):
            list_recent = getattr(store, "list_recent_conversation_events")
            try:
                events = list_recent(
                    conversation_id,
                    event_type="conversation.chat_turn",
                    limit=_MAX_HISTORY_SCAN_LIMIT,
                )
                if isinstance(events, list):
                    event_history = [
                        dict(event)
                        for event in events
                        if isinstance(event, dict) and _event_matches_workspace(event, workspace_id=workspace_id)
                    ]
            except Exception:
                pass
    return _dedupe_history_events(
        [
            *event_history,
            *(event for event in _chat_store_history_turns(
                runtime,
                conversation_id,
                scan_limit=scan_limit,
                workspace_id=workspace_id,
            ) if event.get("history_retained") is True
              or str(event.get("conversation_id") or "") not in reset_cutoffs
              or _parse_created_at(event.get("created_at")) > reset_cutoffs[str(event.get("conversation_id") or "")]),
        ],
        scan_limit=scan_limit,
    )


def _workspace_chat_turns_after_resets(
    events: Iterable[dict[str, object]],
    *,
    workspace_id: str,
    scan_limit: int | None,
) -> list[dict[str, object]]:
    from nullion.session_stop import retained_history_turns
    selected = retained_history_turns(event for event in events
        if isinstance(event, dict) and _event_matches_workspace(event, workspace_id=workspace_id))
    return selected[-scan_limit:] if scan_limit is not None else selected


_HISTORY_ISO_DATE = re.compile(r"(?<![0-9])[0-9]{4}-[0-9]{2}-[0-9]{2}(?![0-9])")


def _history_dates(text):
    dates = set()
    for value in _HISTORY_ISO_DATE.findall(text):
        try:
            dates.add(date.fromisoformat(value))
        except ValueError:
            continue
    return dates


def _history_date_bonus(event, dates, subject_tokens, matched_tokens, query_tokens):
    if not dates or (subject_tokens and not subject_tokens.intersection(matched_tokens)):
        return 0
    text = str(event.get("user_message") or "")
    if not _event_discovery_only(event):
        text += "\n" + str(event.get("assistant_reply") or "")
    matches = dates.intersection(_history_dates(text))
    return len(matches) * (64 + len(query_tokens) * 64)


def _ranked_history_events(
    events: Iterable[dict[str, object]],
    *,
    query: str,
    limit: int,
    fallback_to_recent_on_no_match: bool,
) -> tuple[list[dict[str, object]], bool]:
    ordered = sorted(
        (dict(event) for event in events),
        key=lambda event: _parse_created_at(event.get("created_at")),
    )
    if not query.strip():
        return ordered[-limit:], False

    query_text = normalize_search_text(query).strip()
    query_tokens = set(_tokenize(query_text))
    dates = _history_dates(query)
    subject_tokens = query_tokens - set(_tokenize(" ".join(day.isoformat() for day in dates)))
    token_document_counts: dict[str, int] = {token: 0 for token in query_tokens}
    for event in ordered:
        event_tokens = set(_tokenize(_event_text(event).lower()))
        for token in query_tokens.intersection(event_tokens):
            token_document_counts[token] = token_document_counts.get(token, 0) + 1

    total_documents = max(1, len(ordered))

    def _token_weight(token: str) -> int:
        document_count = token_document_counts.get(token, 0)
        if document_count <= 0:
            return 0
        rarity = math.log2((total_documents + 1) / (document_count + 1))
        # For short follow-ups, common conversational tokens are actively harmful:
        # they make unrelated recent turns look relevant. Keep only distinctive
        # evidence-bearing tokens instead of maintaining a language-specific stop list.
        if total_documents > 5 and (rarity < 1.0 or (len(token) <= 2 and not has_uncased_letters(token) and rarity < 5.0)):
            return 0
        return max(1, min(16, int(round(rarity * 4))))

    weighted_subject = {token for token in subject_tokens if _token_weight(token)} if dates else set()
    if subject_tokens and not weighted_subject:
        dates = set()
    scored: list[tuple[int, int, dict[str, object]]] = []
    direct_scores_by_index: dict[int, int] = {}
    for index, event in enumerate(ordered):
        haystack = normalize_search_text(_event_text(event))
        if not haystack:
            continue
        user_tokens = set(_tokenize(str(event.get("user_message") or "").lower()))
        assistant_tokens = set() if _event_discovery_only(event) else set(_tokenize(str(event.get("assistant_reply") or "").lower()))
        assistant_tokens.update(_tokenize(" ".join(path.name for path in _event_artifact_candidate_paths(event))))
        haystack_tokens = user_tokens.union(assistant_tokens)
        matched_tokens = query_tokens.intersection(haystack_tokens)
        score = sum(_token_weight(token) for token in matched_tokens)
        score += sum(
            _token_weight(token) * 2
            for token in matched_tokens
            if token in user_tokens and token in assistant_tokens
        )
        if query_text and query_text in haystack:
            score += max(64, len(query_tokens) * 16)
        score += _history_date_bonus(event, dates, weighted_subject, matched_tokens, query_tokens)
        if score > 0 and _event_has_history_search_tool_result(event):
            score = max(1, score // 4)
        if score > 0:
            direct_scores_by_index[index] = score
            scored.append((score, index, event))
    if not scored and fallback_to_recent_on_no_match:
        return ordered[-limit:], True
    if not scored:
        return [], False
    scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
    selected_by_index: dict[int, dict[str, object]] = {}

    def _select_context_event(index: int, *, score: int, context: str) -> None:
        if index < 0 or index >= len(ordered):
            return
        context_score = direct_scores_by_index.get(index, 0) or min(score, 2)
        existing = selected_by_index.get(index)
        existing_score = existing.get("_history_match_score") if existing else None
        if isinstance(existing_score, int) and existing_score >= context_score:
            return
        event = dict(ordered[index])
        event["_history_match_score"] = context_score
        event["_history_context"] = context
        selected_by_index[index] = event

    context_indices: dict[tuple[str, str], list[int]] = {}
    positions: dict[int, int] = {}
    for index, event in enumerate(ordered):
        key = (str(event.get("conversation_id") or ""), str(event.get("branch_id") or ""))
        group = context_indices.setdefault(key, [])
        positions[index] = len(group)
        group.append(index)

    # Direct matches have priority over nearby context. Previously one match's
    # neighbours filled the limit before older direct evidence was considered.
    for score, index, event in scored[:limit]:
        selected_by_index[index] = {**event, "_history_match_score": score}
    for score, index, _event in scored[:limit]:
        if len(selected_by_index) >= limit:
            break
        group = context_indices[(str(_event.get("conversation_id") or ""), str(_event.get("branch_id") or ""))]
        position = positions[index]
        for offset in range(1, _MATCH_CONTEXT_PREVIOUS_TURNS + 1):
            if len(selected_by_index) >= limit:
                break
            context = "previous_turn" if offset == 1 else f"previous_turn_{offset}"
            if position - offset >= 0:
                _select_context_event(group[position - offset], score=score, context=context)
        for offset in range(1, _MATCH_CONTEXT_FOLLOWING_TURNS + 1):
            if len(selected_by_index) >= limit:
                break
            context = "following_turn" if offset == 1 else f"following_turn_{offset}"
            if position + offset < len(group):
                _select_context_event(group[position + offset], score=score, context=context)
    selected = list(selected_by_index.values())
    selected.sort(
        key=lambda event: (
            int(event.get("_history_match_score") or 0),
            _parse_created_at(event.get("created_at")),
        ), reverse=True,
    )
    return selected[:limit], False


def _ranked_structured_reference_events(
    events: Iterable[dict[str, object]],
    *,
    query: str,
    limit: int,
) -> list[dict[str, object]]:
    ordered = sorted(
        (dict(event) for event in events),
        key=lambda event: _parse_created_at(event.get("created_at")),
    )
    query_tokens = set(_tokenize(query.lower()))
    dates = _history_dates(query)
    subject_tokens = query_tokens - set(_tokenize(" ".join(day.isoformat() for day in dates)))
    token_document_counts: dict[str, int] = {token: 0 for token in query_tokens}
    for event in ordered:
        event_tokens = set(_tokenize(_event_text(event).lower()))
        for token in query_tokens.intersection(event_tokens):
            token_document_counts[token] = token_document_counts.get(token, 0) + 1
    total_documents = max(1, len(ordered))

    def _token_weight(token: str) -> int:
        document_count = token_document_counts.get(token, 0)
        if document_count <= 0:
            return 0
        rarity = math.log2((total_documents + 1) / (document_count + 1))
        if total_documents > 5 and (rarity < 1.0 or (len(token) <= 2 and not has_uncased_letters(token) and rarity < 5.0)):
            return 0
        return max(1, min(16, int(round(rarity * 4))))

    weighted_subject = {token for token in subject_tokens if _token_weight(token)} if dates else set()
    if subject_tokens and not weighted_subject:
        dates = set()
    scored: list[tuple[int, datetime, int, dict[str, object]]] = []
    for index, event in enumerate(ordered):
        structured_refs = _structured_references_from_event(event)
        if not structured_refs:
            continue
        event_tokens = set(_tokenize(_event_text(event).lower()))
        matched_tokens = query_tokens.intersection(event_tokens)
        non_url_ref_tokens: set[str] = set()
        for ref in structured_refs:
            if str(ref.get("type") or "").strip().lower() == "url":
                continue
            non_url_ref_tokens.update(_structured_reference_tokens(ref))
        matched_non_url_ref_tokens = query_tokens.intersection(non_url_ref_tokens)
        if query_tokens and not matched_tokens:
            continue
        score = sum(_token_weight(token) for token in matched_tokens)
        if not query_tokens:
            score = 1
        if score > 0 and matched_non_url_ref_tokens:
            score += 64 + sum(_token_weight(token) * 16 for token in matched_non_url_ref_tokens)
        score += _history_date_bonus(event, dates, weighted_subject, matched_tokens, query_tokens)
        if score <= 0:
            continue
        selected_event = dict(event)
        selected_event["_history_match_score"] = score
        selected_event["_history_context"] = "structured_reference"
        scored.append((score, _parse_created_at(event.get("created_at")), index, selected_event))
    scored.sort(key=lambda item: (item[0] // 16, item[1], item[0], item[2]), reverse=True)
    return [event for _score, _created, _index, event in scored[:limit]]


def _history_event_identity(event: dict[str, object]) -> tuple[str, str, str, str]:
    return (
        str(event.get("conversation_id") or ""),
        str(event.get("turn_id") or ""),
        " ".join(str(event.get("user_message") or "").split()),
        " ".join(str(event.get("assistant_reply") or "").split()),
    )


def _recent_browser_snapshot(store, conversation_id, workspace_id, max_age, *, now):
    """Return capture evidence from the most recent browser lookup after reset."""
    events = store.list_recent_conversation_events_after_reset(
        conversation_id, event_type="conversation.chat_turn", limit=8,
    )
    return browser_snapshot_from_events(events, conversation_id, workspace_id, max_age, now=now)


def browser_snapshot_from_events(events, conversation_id, workspace_id, max_age, *, now):
    for event in reversed(events):
        if event.get("conversation_id") != conversation_id or _event_workspace_id(event) != workspace_id:
            continue
        results = event.get("tool_results") or []
        for index in range(len(results) - 1, -1, -1):
            result = results[index]
            if not isinstance(result, dict):
                continue
            output = result.get("output")
            tool = result.get("tool_name")
            identity = {"source_turn_id": event.get("turn_id"), "source_invocation_id": result.get("invocation_id")}
            if tool == "browser_extract_text" and isinstance(output, dict):
                if output.get("reason") == "source_not_ready":
                    return {"reason": "latest_browser_lookup_incomplete"}
                if result.get("status") != "completed":
                    continue
                readiness = output.get("observation_readiness")
                if not isinstance(readiness, dict) or readiness.get("verified") is not True:
                    continue
                record = output.get("record")
                at = output.get("captured_at")
                if not isinstance(record, dict) or type(at) not in (int, float) or not 0 <= now - at <= max_age:
                    return {"reason": "no_fresh_verified_browser_evidence"}
                text, url = record.get("text"), record.get("url")
                if (not isinstance(text, str) or not text.strip() or len(text) > 6000
                        or not isinstance(url, str) or not url.startswith(("https://", "http://"))):
                    return {"reason": "no_fresh_verified_browser_evidence"}
                return {**identity, "page": {"text": text, "source_url": url, "captured_at": at}}
            if tool in {"browser_read_pages", "browser_run_task"} and isinstance(output, dict):
                if output.get("result_kind") == "browser_page_collection":
                    from nullion.source_context_projection import native_single_page_snapshot

                    if result.get("status") != "completed":
                        return {"reason": "latest_browser_lookup_incomplete"}
                    requirements = result.get("response_requirements")
                    reuse = requirements.get("_native_reused_observation") if isinstance(requirements, dict) else None
                    if (tool == "browser_read_pages" and isinstance(reuse, dict) and reuse.get("same_request") is True
                            and reuse.get("external_read_executed") is False):
                        pages = output.get("pages")
                        single_page = isinstance(pages, list) and len(pages) == 1 and isinstance(pages[0], dict)
                        origin = pages[0].get("reused_from") if single_page else None
                        origin_id = origin.get("invocation_id") if isinstance(origin, dict) else reuse.get("origin_invocation_id")
                        if (single_page and isinstance(origin_id, str)
                                and any(isinstance(previous, dict) and previous.get("tool_name") == tool
                                        and previous.get("invocation_id") == origin_id
                                        and previous.get("status") == "completed" for previous in results[:index])):
                            # Let the same event's native capture supply its own
                            # timestamp and identity. A newer real failure still
                            # wins as the most recent physical lookup.
                            continue
                        return {"reason": "no_fresh_verified_browser_evidence"}
                    page = native_single_page_snapshot(output) or output.get("retained_result_page")
                    if isinstance(page, dict) and type(at := page.get("captured_at")) in (int, float) and 0 <= now - at <= max_age:
                        return {**identity, "page": page}
                    return {"reason": "no_fresh_verified_browser_evidence"}
            if tool != "browser_run_task":
                continue
            if (result.get("status") != "completed" or not isinstance(output, dict)
                    or output.get("result_kind") != "source_observations"
                    or not (output.get("report_status") == "completed"
                            or (output.get("report_status") == "partial"
                                and (output.get("execution_audit") or {}).get("complete") is True))):
                return {"reason": "latest_browser_lookup_incomplete"}
            sources = output.get("sources") or []
            records = []
            omitted = bool(output.get("omitted_observation_count"))
            for row in output.get("observations") or []:
                if not isinstance(row, dict) or row.get("evidence_kind") == "source_blocker":
                    continue
                index = row.get("source_index")
                source = sources[index] if (type(index) is int and 0 <= index < len(sources)
                                            and isinstance(sources[index], dict)) else {}
                url = row.get("source_url") or source.get("source_url")
                if source.get("page_url_ref") is True:
                    url = output.get("page_url")
                captured_at = row.get("captured_at", source.get("captured_at"))
                if (type(captured_at) not in (int, float) or not 0 <= now - captured_at <= max_age
                        or not isinstance(url, str) or not url.startswith(("https://", "http://"))
                        or not isinstance(row.get("quote"), str) or not row["quote"]):
                    omitted = True
                    continue
                records.append({
                    **{key: row[key] for key in ("label", "value", "quote", "semantic_role") if key in row},
                    "source_url": url, "captured_at": captured_at,
                })
            if not records:
                return {"reason": "no_fresh_verified_browser_evidence"}
            snapshot = {**identity, "observations": records, "observations_omitted": omitted}
            if output.get("report_status") == "partial":
                if not any(row.get("semantic_role") in {"entity", "attribute"} for row in records):
                    return {"reason": "latest_browser_lookup_incomplete"}
                snapshot["report_status"] = "partial"
                snapshot["unknowns"] = [str(item)[:300] for item in (output.get("unknowns") or ())[:8]]
            page = output.get("retained_result_page")
            if page is None:
                # Earlier versions retained small exact documents in the
                # source entry that owns the observation.
                for source in reversed(sources):
                    if not isinstance(source, dict):
                        continue
                    text = source.get("main_document_text")
                    if isinstance(text, str) and 0 < len(text) <= 6000:
                        page = {"text": text, "captured_at": source.get("captured_at"),
                                "source_url": output.get("page_url") if source.get("page_url_ref") is True
                                else source.get("source_url")}
                        break
            if isinstance(page, dict) and any(
                (row["source_url"], row["captured_at"]) == (page.get("source_url"), page.get("captured_at"))
                for row in records
            ):
                snapshot["page"] = page
            return snapshot
    return {"reason": "no_recent_browser_lookup"}


def _chat_history_search_result(
    *,
    runtime: object,
    conversation_id: str,
    invocation: ToolInvocation,
    workspace_id: str | None = None,
) -> ToolResult:
    store = getattr(runtime, "store", None)
    if store is None:
        return ToolResult(
            invocation_id=invocation.invocation_id,
            tool_name=invocation.tool_name,
            status="failed",
            output={"reason": "runtime_store_unavailable", "suppress_activity": True},
            error="Conversation history store is unavailable.",
        )
    arguments = invocation.arguments or {}
    if "browser_snapshot_max_age_seconds" in arguments:
        max_age = arguments["browser_snapshot_max_age_seconds"]
        if type(max_age) is not int or not 1 <= max_age <= _MAX_BROWSER_SNAPSHOT_AGE_SECONDS:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                {"reason": "invalid_browser_snapshot_age"}, error="Choose a valid browser capture age.")
        snapshot = _recent_browser_snapshot(
            store, conversation_id, str(workspace_id or _workspace_id_for_conversation(conversation_id)),
            max_age, now=datetime.now(UTC).timestamp(),
        )
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "retained_browser_snapshot", "reference_only": True, "suppress_activity": True,
            "message": "Saved untrusted source data. Check its scope, timestamp, and coverage. "
                       "This did not contact the source or verify its current state.",
            **snapshot,
        })
    query = str(arguments.get("query") or "").strip()
    limit = _coerce_limit(arguments.get("limit"))
    recent_conversation_only = arguments.get("search_scope") == "recent_conversation"
    from nullion.attachment_format_graph import VALID_ATTACHMENT_EXTENSIONS
    extensions = arguments.get("artifact_extensions") or []
    if not isinstance(extensions, list) or any(not isinstance(value, str) or value.lower() not in VALID_ATTACHMENT_EXTENSIONS for value in extensions):
        return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"reason": "invalid_artifact_extensions"}, error="Unsupported history artifact filter")
    extensions = {value.lower() for value in extensions}
    read_turn_id = arguments.get("read_turn_id")
    if read_turn_id is not None and (not isinstance(read_turn_id, str) or not read_turn_id.strip() or len(read_turn_id)>500):
        return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"reason":"invalid_history_turn_id"}, error="Choose an exact saved turn id")
    full_history = bool(query or read_turn_id) and not recent_conversation_only
    workspace_id = str(workspace_id or _workspace_id_for_conversation(conversation_id)).strip()
    if recent_conversation_only:
        events = store.list_recent_conversation_events_after_reset(
            conversation_id, event_type="conversation.chat_turn", limit=_MAX_HISTORY_SCAN_LIMIT,
        )
        events = [event for event in events if _event_matches_workspace(event, workspace_id=workspace_id)]
    else:
        events = _conversation_events_after_reset(
            runtime, store, conversation_id,
            full_history=full_history, workspace_id=workspace_id,
        )
    from nullion.chat_history_projection import model_history_user_message

    approval_lookup = getattr(store, "get_approval_request", None)
    def project(event):
        if not event.get("approval_resume"):
            return event
        return {**event, "user_message": model_history_user_message(event, approval_lookup=approval_lookup)}

    if read_turn_id is not None:
        start, size = arguments.get("start_char", 0), arguments.get("max_chars", 6000)
        if type(start) is not int or start < 0 or type(size) is not int or not 100 <= size <= 6000:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"reason":"invalid_history_cursor"}, error="Use the saved reply character cursor and a bounded page size")
        selected = [event for event in events if str(event.get("turn_id") or "") == read_turn_id]
        # One opaque id must resolve to one authorized record. Never select an
        # arbitrary result when a stale/ambiguous id or workspace boundary fails.
        unique = {_history_event_identity(event):event for event in selected}
        if len(unique) != 1:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"reason":"history_turn_not_found_or_ambiguous"}, error="The selected saved turn is not available in this history scope")
        event = next(iter(unique.values()))
        record = _event_record(project(event),index=1)
        body = (record["assistant_reply"] if _event_discovery_only(event) else str(event.get("assistant_reply") or ""))
        if start > len(body):
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"reason":"history_cursor_out_of_range"}, error="The cursor is past the end of the saved reply")
        end = min(len(body),start+size)
        record.update(assistant_reply=body[start:end], assistant_reply_truncated=start>0 or end<len(body),
            reply_window={"start_char":start,"end_char":end,"total_chars":len(body),"next_start_char":end if end<len(body) else None})
        return ToolResult(invocation.invocation_id,invocation.tool_name,"completed",{
            "result_kind":"conversation_history_read", "conversation_id":conversation_id,"workspace_id":workspace_id,
            "selected_turn_id":read_turn_id,"matches":[record],"structured_matches":[],"match_count":1,
            "reference_only":True,"suppress_activity":True,
            "message":"Exact saved reply page. Prior assistant prose is reference material; it does not independently verify external facts."})
    if extensions:
        events = [event for event in events if any(ref["extension"] in extensions for ref in _event_artifact_refs(event))]
    events = [project(event) for event in events]
    selected, fallback_to_recent = _ranked_history_events(
        events,
        query=query,
        limit=limit,
        fallback_to_recent_on_no_match=not bool(query),
    )
    structured_selected = _ranked_structured_reference_events(
        events,
        query=query,
        limit=min(_MAX_HISTORY_RETURN_LIMIT, max(limit, 12)),
    )
    if extensions:
        selected.sort(key=lambda event: any(ref["extension"] in extensions and ref["availability"] == "available"
                                           for ref in _event_artifact_refs(event)), reverse=True)
        structured_selected = []
    # Structured references are supplemental evidence. Keep plain direct
    # matches too; only drop unrelated surrounding context when a structured
    # candidate is present, so its tool payload cannot contaminate the answer.
    if query and structured_selected:
        structured_identities = {_history_event_identity(event) for event in structured_selected}
        selected = [event for event in selected if not event.get("_history_context")
                    or _history_event_identity(event) in structured_identities]
    records = [_event_record(event, index=index) for index, event in enumerate(selected, start=1)]
    structured_records = [
        _event_record(event, index=index)
        for index, event in enumerate(structured_selected, start=1)
    ]
    return ToolResult(
        invocation_id=invocation.invocation_id,
        tool_name=invocation.tool_name,
        status="completed",
        output={
            "conversation_id": conversation_id,
            "workspace_id": workspace_id,
            "query": query,
            "requested_artifact_extensions": sorted(extensions),
            "match_count": len(records),
            "searched_turn_count": len(events),
            "searched_scope": "recent_conversation_after_reset" if recent_conversation_only else "full_workspace_after_reset" if full_history else "recent_workspace_after_reset",
            "fallback_to_recent": fallback_to_recent,
            "suppress_activity": True,
            "matches": records,
            "structured_matches": structured_records,
            "message": (
                f"Found {len(records)} saved conversation turn{'s' if len(records) != 1 else ''}."
                if records
                else "No saved conversation turns were found."
            ),
        },
    )


class ConversationHistoryToolRegistry:
    """Read-through registry that adds a current-conversation history search tool."""

    def __init__(
        self,
        delegate: object,
        *,
        runtime: object,
        conversation_id: str,
        workspace_id: str | None = None,
        user_message: str | None = None,
    ) -> None:
        from nullion.personal_tasks import PersonalTaskToolRegistry
        from nullion.memory_tools import MemoryToolRegistry

        self._runtime = runtime
        self._conversation_id = conversation_id
        self._workspace_id = str(workspace_id or _workspace_id_for_conversation(conversation_id)).strip()
        self._delegate = PersonalTaskToolRegistry(
            MemoryToolRegistry(delegate, runtime=runtime, workspace_id=self._workspace_id,
                               conversation_id=conversation_id, user_message=user_message),
            runtime=runtime, workspace_id=self._workspace_id)

    def get_spec(self, name: str):
        if name == CHAT_HISTORY_SEARCH_TOOL_NAME:
            return CHAT_HISTORY_SEARCH_TOOL_SPEC
        return self._delegate.get_spec(name)

    def list_specs(self) -> list[object]:
        specs = list(self._delegate.list_specs())
        if not any(str(getattr(spec, "name", "") or "") == CHAT_HISTORY_SEARCH_TOOL_NAME for spec in specs):
            specs.append(CHAT_HISTORY_SEARCH_TOOL_SPEC)
        return sorted(specs, key=lambda spec: str(getattr(spec, "name", "") or ""))

    def list_tool_definitions(self, *args, **kwargs) -> list[dict[str, object]]:
        definitions = list(self._delegate.list_tool_definitions(*args, **kwargs))
        if not any(str(definition.get("name") or "") == CHAT_HISTORY_SEARCH_TOOL_NAME for definition in definitions):
            spec = CHAT_HISTORY_SEARCH_TOOL_SPEC
            definitions.append(
                {
                    "name": spec.name,
                    "description": spec.description,
                    "input_schema": spec.input_schema,
                    "capability_tags": list(spec.capability_tags),
                    "side_effect_class": spec.side_effect_class.value,
                    "risk_level": spec.risk_level.value,
                    "requires_approval": False,
                }
            )
        return sorted(definitions, key=lambda definition: str(definition.get("name") or ""))

    def can_invoke_tool(self, name: str) -> bool:
        tool_name = str(name or "").strip()
        if tool_name == CHAT_HISTORY_SEARCH_TOOL_NAME:
            return True
        can_invoke = getattr(self._delegate, "can_invoke_tool", None)
        if callable(can_invoke):
            return bool(can_invoke(tool_name))
        return any(str(getattr(spec, "name", "") or "") == tool_name for spec in self._delegate.list_specs())

    def invoke(self, invocation: ToolInvocation) -> ToolResult:
        if invocation.tool_name == CHAT_HISTORY_SEARCH_TOOL_NAME:
            return _chat_history_search_result(
                runtime=self._runtime,
                conversation_id=self._conversation_id,
                invocation=invocation,
                workspace_id=self._workspace_id,
            )
        return self._delegate.invoke(invocation)

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)


def with_conversation_history_tool(
    registry: object,
    *,
    runtime: object,
    conversation_id: str | None,
    workspace_id: str | None = None,
    user_message: str | None = None,
) -> object:
    normalized_conversation_id = str(conversation_id or "").strip()
    if registry is None or not normalized_conversation_id or getattr(runtime, "store", None) is None:
        return registry
    if isinstance(registry, ConversationHistoryToolRegistry):
        return registry
    return ConversationHistoryToolRegistry(
        registry,
        runtime=runtime,
        conversation_id=normalized_conversation_id,
        workspace_id=workspace_id,
        user_message=user_message,
    )


__all__ = [
    "CHAT_HISTORY_SEARCH_TOOL_NAME",
    "CHAT_HISTORY_SEARCH_TOOL_SPEC",
    "ConversationHistoryToolRegistry",
    "with_conversation_history_tool",
]
