"""Typed context and tool eligibility policy for chat turns."""

from __future__ import annotations

from nullion.cron_execution_tools import extract_scope_response_text as _extract_response_text
from dataclasses import dataclass, replace
from functools import lru_cache
import json
import logging
import os
from pathlib import Path
import re
from typing import Annotated, Iterable, Mapping
from urllib.parse import urlparse, urlsplit, urlunsplit

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from nullion import runtime_cache
from nullion.artifacts import SAVED_FILE_WITH_ITS_FINDINGS
from nullion.browser_capture_contract import supplied_page_matches
from nullion.signed_in_pages import acting_browser_tool
from nullion.personal_sources import SAVED_WITH_NULLION, owner_private_chat, source_guide, source_rules
from nullion.public_reading import (
    normalize_capability as _normalize_scope_capability, only_reads_public_pages, reads_public_pages,
)
from nullion.request_outcomes import saved_link_decision, scope_properties as outcome_scope_properties
from nullion.research_budget import RESEARCH_EFFORTS
from nullion.reasoning_guidance import CONTINUATION_ACTION_GUIDANCE, SCHEDULER_VERIFICATION_GUIDANCE
from nullion.connector_prompt_context import (
    active_connector_provider_context_snapshot,
    cached_active_connector_app_id_providers,
    connected_service_routes,
    identifier_stands_alone,
    mentioned_connector_app_ids,
)
from nullion.conversation_runtime import ConversationTurnDisposition
from nullion.cron_execution_tools import (
    CRON_EXECUTION_BLOCKED_CAPABILITY_TAGS,
    CRON_EXECUTION_BLOCKED_TOOLS,
)
from nullion.task_frames import TaskFrameContinuationMode, extract_url_target
from nullion.tools import (
    MAX_PUBLIC_SEARCH_BATCH,
    VALID_ATTACHMENT_EXTENSIONS,
    ToolInvocation,
    ToolResult,
    ToolRiskLevel,
    ToolSideEffectClass,
    ToolSpec,
    project_tool_definitions,
    registry_tool_names,
    spec_tags,
)

logger = logging.getLogger(__name__)


_CONTEXT_LINK_DISPOSITIONS = frozenset(
    {
        ConversationTurnDisposition.CONTINUE,
        ConversationTurnDisposition.REVISE,
        ConversationTurnDisposition.INTERRUPT,
        ConversationTurnDisposition.BACKGROUND_FOLLOW_UP,
    }
)

_URL_BOUNDARY_TOOLS = frozenset(
    {
        "browser_click",
        "browser_click_element",
        "browser_click_id",
        "browser_open",
        "browser_navigate",
        "browser_read_pages",
        "browser_discover_urls",
        "browser_preview_links",
        "browser_run_task",
        "browser_extract_text",
        "browser_extract_detail",
        "browser_extract_items",
        "browser_find",
        "browser_image_collect",
        "browser_run_js",
        "browser_assert_page_state",
        "browser_select_combobox",
        "browser_scroll",
        "browser_screenshot",
        "browser_snapshot",
        "browser_type",
        "browser_type_field",
        "browser_type_id",
        "browser_wait_for",
        "browser_close",
        "file_download",
        "web_fetch",
    }
)
_BROWSER_INTERACTION_SCOPE_TOOLS = (
    "browser_open",
    "browser_navigate",
    "browser_read_pages",
    "browser_run_task",
    "browser_extract_text",
    "browser_extract_detail",
    "browser_extract_items",
    "browser_find",
    "browser_snapshot",
    "browser_click_element",
    "browser_click_id",
    "browser_type_field",
    "browser_type_id",
    "browser_assert_page_state",
    "browser_select_combobox",
    "browser_scroll",
    "browser_run_js",
    "browser_wait_for",
)
_DEFAULT_WEB_SCOPE_TOOLS = frozenset({"file_download", "web_fetch", "browser_discover_urls", "browser_preview_links", *_BROWSER_INTERACTION_SCOPE_TOOLS})
_OPEN_URL_SCOPE_TOOLS = frozenset(
    {
        "browser_open",
        "browser_navigate",
        "browser_read_pages",
        "browser_run_task",
        "browser_extract_text",
        "browser_extract_detail",
        "browser_extract_items",
        "browser_assert_page_state",
        "file_download",
        "web_fetch",
    }
)
_BROWSER_VISUAL_CAPTURE_TOOLS = frozenset({"browser_image_collect", "browser_screenshot"})
_PDF_EXTENSIONS = frozenset({".pdf"})
_PRESENTATION_EXTENSIONS = frozenset({".ppt", ".pptx"})
_SPREADSHEET_EXTENSIONS = frozenset({".xls", ".xlsx"})
_DOCUMENT_EXTENSIONS = frozenset({".doc", ".docx"})
_TEXT_WRITE_EXTENSIONS = frozenset({"", ".csv", ".htm", ".html", ".json", ".md", ".svg", ".tsv", ".txt", ".yaml", ".yml"})
_STRUCTURED_ARTIFACT_TOOLS = frozenset(
    {
        "image_render",
        "document_create",
        "pdf_create",
        "pdf_edit",
        "presentation_create",
        "spreadsheet_create",
    }
)
_ARCHIVE_TOOLS = frozenset({"archive_create", "archive_extract"})
_ARTIFACT_EXTENSION_TOOLS = {extension: ("file_write",) for extension in _TEXT_WRITE_EXTENSIONS if extension}
_ARTIFACT_EXTENSION_TOOLS.update(
    {
    ".csv": ("file_write",),
    ".doc": ("document_create",),
    ".docx": ("document_create",),
    ".pdf": ("pdf_create", "pdf_edit"),
    ".ppt": ("presentation_create",),
    ".pptx": ("presentation_create",),
    ".tsv": ("file_write",),
    ".xls": ("spreadsheet_create",),
    ".xlsx": ("spreadsheet_create",),
    }
)
_EMBEDDED_MEDIA_ARTIFACT_EXTENSION_ALIASES = {
    ".doc": ".docx",
    ".htm": ".html",
    ".ppt": ".pptx",
    ".xls": ".xlsx",
}
_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS = frozenset({".docx", ".html", ".pdf", ".pptx", ".xlsx"})
_SCOPE_ACTION_REQUIRED_TOOL_CANDIDATES = frozenset(
    {
        "create_live_tracker", "stop_live_tracker", "resume_live_tracker", "update_live_tracker", "delete_live_tracker",
        "archive_create",
        "archive_extract",
        "create_cron",
        "delete_cron",
        "delete_reminder",
        "document_create",
        "file_download",
        "file_patch",
        "file_write",
        "image_generate",
        "memory_forget",
        "memory_save",
        "pdf_create",
        "personal_task_save",
        "pdf_edit",
        "presentation_create",
        "run_cron",
        "set_reminder",
        "spreadsheet_create",
        "terminal_exec",
        "toggle_cron",
        "update_cron",
        "update_reminder",
    }
)
_SCOPE_SOURCE_REQUIRED_TOOL_CANDIDATES = frozenset(
    {
        "browser_assert_page_state",
        "browser_extract_detail",
        "browser_extract_items",
        "browser_extract_text",
        "browser_image_collect",
        "browser_navigate",
        "browser_read_pages",
        "browser_run_task",
        "browser_open",
        "browser_run_js",
        "browser_screenshot",
        "calendar_list",
        "email_attachment_read",
        "email_read",
        "email_search",
        "file_read",
        "file_search",
        "market_quote",
        "personal_tasks_list",
        "weather_forecast",
        "web_fetch",
        "workspace_summary",
    }
)
_SCOPE_REQUIRED_TOOL_CANDIDATES = (
    _SCOPE_ACTION_REQUIRED_TOOL_CANDIDATES | _SCOPE_SOURCE_REQUIRED_TOOL_CANDIDATES | {"browser_close"}
)
_CONNECTOR_TOOLS = frozenset({"connector_request"})
_CONNECTOR_CAPABILITY_TAGS = frozenset({"connector"})
_CONNECTOR_TYPED_TOOLS = frozenset({
    "connector_request",
    "email_send",
    "email_search",
    "email_read",
    "email_attachment_read",
    "calendar_list",
    "calendar_create",
    "calendar_update",
    "calendar_respond",
    "calendar_delete",
})
# Every schema that asks for the file formats needs this, also the short one of the first call.
_CHART_FORMAT_GUIDANCE = (
    "A chart, graph or plot asked for on its own is a picture: use .png, also when the data is a list of names or "
    "categories that can be counted. A table or list does not replace it. A chart inside a requested file, such as "
    "a workbook or PDF, belongs to that file and adds no format. Only when nothing can be counted or compared, leave it "
    "out and say in one line of the answer why a chart does not fit."
)
_CONNECTOR_FIRST_CLASS_READ_TOOLS = frozenset({"email_search", "email_read", "email_attachment_read", "calendar_list"})
_CONNECTOR_FIRST_CLASS_WRITE_TOOLS = frozenset({
    "email_send",
    "calendar_create",
    "calendar_update",
    "calendar_respond",
    "calendar_delete",
})
_TURN_DECISION_REQUIRED_TOOL_CANDIDATES = _SCOPE_REQUIRED_TOOL_CANDIDATES | _CONNECTOR_FIRST_CLASS_WRITE_TOOLS
_DIRECT_PUBLIC_READ_CAPABILITY_TAGS = frozenset({"market_data", "quote", "weather", "forecast"})


def tool_uses_external_observation(spec) -> bool:
    """Source access metadata shared by ordinary scoping and recovery."""
    return (spec.name in _URL_BOUNDARY_TOOLS | _CONNECTOR_FIRST_CLASS_READ_TOOLS
            | {'web_search', 'web_fetch', 'file_download', 'weather_forecast', 'market_quote', 'connector_request'}
        or spec.side_effect_class == ToolSideEffectClass.READ
            and bool(set(spec.capability_tags).intersection(
                _CONNECTOR_CAPABILITY_TAGS | _DIRECT_PUBLIC_READ_CAPABILITY_TAGS)))


_SOURCE_MEDIA_TOOLS = frozenset({"audio_transcribe", "image_extract_text"})
TRACKING_QUESTION_WAITS = ("Answer the current facts now. The app asks about tracking below your answer, so ask "
                           "nothing about it yourself.")
_LIVE_TRACKING_TOOLS = frozenset({"create_live_tracker", "list_live_trackers", "stop_live_tracker", "resume_live_tracker", "update_live_tracker", "delete_live_tracker"})
_SCHEDULER_READ_TOOLS = frozenset({"list_crons", "list_reminders"})


def _scheduler_inventory_read_selection(registry, names) -> bool:
    specs = []
    for name in names:
        try:
            specs.append(registry.get_spec(name))
        except (KeyError, AttributeError):
            continue
    return (bool(specs) and all(spec.side_effect_class is ToolSideEffectClass.READ for spec in specs)
        and any('scheduler_inventory' in getattr(spec, 'capability_tags', ()) for spec in specs))
_SCHEDULER_RUN_TOOLS = frozenset({"run_cron"})
_SCHEDULER_MUTATE_TOOLS = frozenset({
    "create_cron",
    "update_cron",
    "delete_cron",
    "delete_reminder",
    "toggle_cron",
    "set_reminder",
    "update_reminder",
})
_NEW_JOB_TOOLS = frozenset({"create_cron", "set_reminder"})
# What is done with jobs and reminders that exist already. How something new gets watched says nothing about them.
_SAVED_JOB_ACTIONS = (_SCHEDULER_MUTATE_TOOLS - _NEW_JOB_TOOLS) | _SCHEDULER_RUN_TOOLS
_SAVED_TRACKER_CHANGES = _LIVE_TRACKING_TOOLS - {"create_live_tracker", "list_live_trackers"}
# What waits while the question how to track is open.
TRACKING_SETUP_TOOLS = _LIVE_TRACKING_TOOLS | _NEW_JOB_TOOLS
_SCHEDULER_TOOLS = frozenset(_SCHEDULER_READ_TOOLS | _SCHEDULER_RUN_TOOLS | _SCHEDULER_MUTATE_TOOLS)
_SKILL_PACK_TOOLS = frozenset({"skill_pack_read"})
_SKILL_PACK_CAPABILITY_TAGS = frozenset({"skill_pack"})
_MEMORY_CHANGES = frozenset({"memory_save", "memory_forget"})
_CONVERSATION_HISTORY_TOOLS = frozenset({"chat_history_search", "memory_search"}) | _MEMORY_CHANGES
_LOCAL_FILE_READ_TOOLS = frozenset({"file_read", "file_search", "workspace_summary"})
_LOCAL_FILE_TOOLS = frozenset({"archive_create", "archive_extract", "file_read", "file_search", "file_write", "file_patch", "workspace_summary"})
_LOCAL_FILE_MUTATION_TOOLS = _LOCAL_FILE_TOOLS - _LOCAL_FILE_READ_TOOLS
_LOCAL_FILE_LISTING_TOOLS = frozenset({"file_read", "file_search", "workspace_summary"})
_LOCAL_SHELL_TOOLS = frozenset({"terminal_exec"})
_LOCAL_FILE_TOOLS_BESIDE_SHELL = frozenset({"file_read", "archive_extract"})
_REUSABLE_LOCAL_TOOLS = frozenset({"local_tool_search", "local_tool_read", "local_tool_save", "local_tool_run"})
_SCOPE_REQUEST_TOOL_NAME = "request_tool_scope"
_PLAIN_DIRECT_SAFE_READ_TOOLS = frozenset({"market_quote", "weather_forecast", "chat_history_search", "memory_search",
                                         "web_search", "browser_read_pages", "skill_pack_read"})
_RESEARCH_EFFORT_GUIDANCE = (
    "Choose once before reading for the whole request, including continued work. Focused for one subject "
    "including corroboration, standard for shortlists, extended for substantial comparisons or dependent "
    "checks, exhaustive only for requested comprehensive coverage. Widening scope preserves spent work. "
    "Carry forward the subject identifier and version from context. Search for the requested fact and "
    "distinguish separate stages of an event. If a search misses, refine it rather than rereading the same page. "
    "For news read stories together and summarize what happened. A title snapshot requires an explicit "
    "request for just linked titles from one supplied URL."
)


class _DiscoveryQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    query: str = Field(min_length=1, max_length=500)
    outcome: str = Field(min_length=1, max_length=120)
    fields: list[Annotated[str, Field(min_length=1, max_length=80)]] = Field(
        max_length=12, json_schema_extra={"uniqueItems": True}
    )


def _discovery_schema():
    from langchain_core.utils.function_calling import convert_to_openai_function

    return convert_to_openai_function(_DiscoveryQuery)["parameters"]


_TRACKING_PLAN = (
    "For a finite tracker, use action for creation and setup_preparation for preparing the observation. "
    "A future condition is not a current fact. Keep alternative probe readers optional. "
    "Declare a separate fact only for a requested answer about the current state. "
    "For a lookup plus future monitoring without a user-selected window or mode, set tracking_mode=clarify "
    "on the FIRST web scope. Request only current facts and public read tools. Publish the facts first. "
    "The runtime appends the tracking question. Do not prepare a tracker or ask separately. "
)


def _goal_fields():
    """The goals of a plan and their updates. Only here the run can also note what a proven goal has found out."""
    from nullion.notebook import add_field

    fields = outcome_scope_properties(validate_update_tokens=False, planner=True)
    add_field(fields["outcome_updates"])
    return fields


_SCOPE_REQUEST_TOOL_SPEC = ToolSpec(
    name=_SCOPE_REQUEST_TOOL_NAME,
    code_mode_allowed=False,
    description=(
        _TRACKING_PLAN + "Select tools for the whole request. Call a visible weather_forecast directly for a standalone read. "
        "Call this before saying a registered capability is unavailable. "
        "Be concise: short IDs and descriptions, omit defaults, unused optional fields and reason. Include initial_public_search "
        "immediately for public discovery, including browser-only discovery. Use initial_public_pages for known URLs. This is the only planning call. Include every independent starting point needed for the requested fields. List essential tools in both tool_names and required_tool_names, "
        "including every authorized write from the first scope. Discovery and recovery never grant new permissions. "
        "Use connector with exact registered tools for account reads. For a named website without a matching connector, "
        "use browser_read_pages directly for a known destination in the "
        "current browser. Use web for public source data, including research for files. "
        + CONTINUATION_ACTION_GUIDANCE + " " + SCHEDULER_VERIFICATION_GUIDANCE + " "
        "Nullion jobs: declare scheduler_action up front. Inventory alone: inspect, direct_read_complete_request=true, "
        "list_crons in both lists. To locate and run use scheduler_run, run, run_cron; delegate_one only when asked "
        "to choose one eligible job. Changes require mutate and exact mutation tool. Standalone cron writes: one "
        "action with cron_write.fields and saved update ID when fully representable. Separate independent lookups. "
        "Use personal_tasks for task lists, conversation_history for past turns, memory_search for preferences, "
        "with memory_forget to delete them. Request authorized saves explicitly and verify receipts. Use skill_pack to read a listed skill or pack docs, settings_read for "
        "configuration, settings_update for reviewed changes. Prefer native file_search and file_read over local_shell. "
        "Search local_tools before creating reusable helpers; explicitly select local_tool_save if authorized. "
        "Existing documents: chat_history_search with artifact_extensions. For unchanged files set "
        "source_artifact_delivery_requested with exact source_artifact_request_evidence; linked_artifact_source="
        "parent_turn only for that parent alone. Internal captures are not deliverables. For new or edited files "
        "select producers and final extensions only. Require embedded_media_artifact_extensions only for files "
        "requiring embedded media bytes. Charts and image suffixes alone do not require image generation."
    ),
    risk_level=ToolRiskLevel.LOW,
    side_effect_class=ToolSideEffectClass.READ,
    requires_approval=False,
    timeout_seconds=1,
    input_schema={
        "type": "object",
        "properties": {
            "capabilities": {
                "type": "array",
                "description": (
                    "Select families for this turn. connector for authorized account reads, settings for admin "
                    "catalog, scheduler_read/run/mutate for jobs, live_tracking for frequent checks, "
                    "personal_tasks for tasks, conversation_history for prior turns, web (alias browser) for sites, "
                    "skill_pack for installed docs, local_files for reads (name writes or artifact_extensions), "
                    "local_shell for terminal, local_tools for reusable Python tools."
                ),
                "items": {
                    "type": "string",
                    "enum": [
                        "web",
                        "browser",
                        "scheduler_read",
                        "scheduler_run",
                        "scheduler_mutate",
                        "live_tracking",
                        "settings",
                        "connector",
                        "skill_pack",
                        "conversation_history",
                        "personal_tasks",
                        "weather",
                        "market_data",
                        "image_generation",
                        "local_files",
                        "local_shell",
                        "local_tools",
                    ],
                },
            },
            "table_delivery": {
                "type": "string",
                "enum": ["inline", "automatic"],
                "description": "Use inline only if the user explicitly wants the table in chat. Otherwise "
                               "omit or use automatic. Requested file formats belong in the artifact scope.",
            },
            "inline_source_table": {
                "type": "boolean",
                "description": (
                    "True only when the user asks for the full row collection from their linked source "
                    "as an answer, with any requested enrichment. Leave unset for selected subsets, single facts, "
                    "file deliverables, or actions. This identifies the result, not its transport format. "
                    "Use table_delivery for an explicit inline preference."
                ),
            },
            "direct_read_complete_request": {
                "type": "boolean",
                "description": (
                    "True only when a single unfiltered calendar_list for the requested date window, "
                    "weather_forecast, market_quote, or list_crons result is the entire requested answer. "
                    "Keep false for a probe, monitoring setup, comparison, transformation, explanation, "
                    "or any remaining action. Selecting a source tool does not by itself complete the request."
                ),
            },
            "include_local_path_details": {
                "type": "boolean",
                "description": (
                    "True only when the requested answer needs exact local filesystem or executable paths. "
                    "Use only with local_shell or local_files. This permits paths grounded in completed "
                    "local reads, not invented paths or unrelated internal artifact/state details. "
                    "Keep false for ordinary generated-file delivery."
                ),
            },
            "connector_app_ids": {
                "type": "array",
                "description": "Optional connected app ids required by the turn, using ids exposed by active connector metadata.",
                "items": {"type": "string"},
            },
            "source_user_requested": {
                "type": "boolean",
                "description": (
                    "Set true only when the user explicitly asked to use a connected account/source in this turn, "
                    "or this turn is continuing a prior connected-source selection. Do not set true merely because "
                    "an account source might be useful."
                ),
            },
            "source_choice_requested": {
                "type": "boolean",
                "description": "True only when the user asks to choose the account source before reading. "
                               "Use metadata-only scope for that request. When several account functions are requested "
                               "together, set false and scope all the named reads.",
            },
            "source_choice_evidence": {
                "type": "string",
                "description": "Required when source_choice_requested is true. Copy the shortest exact wording from "
                               "the current user turn that asks to choose a source before reading. A request to read "
                               "a named account function uses source_evidence instead.",
            },
            "source_evidence": {
                "type": "string",
                "description": (
                    "For a new connected-source selection, copy the shortest exact substring from the current user "
                    "turn that names or clearly selects that connected source. The runtime validates this against "
                    "the current turn. Omit it only when typed conversation state already links this turn to a "
                    "previously selected connector source."
                ),
            },
            "tool_names": {
                "type": "array",
                "description": (
                    "Exact registered tools to expose inside the requested capability family. "
                    "Required for typed connector tools such as email_search, email_read, email_attachment_read, "
                    "calendar_list, calendar_create, calendar_update, calendar_respond, calendar_delete, and email_send."
                ),
                "items": {"type": "string"},
            },
            "required_tool_names": {
                "type": "array",
                "description": (
                    "Subset of tool_names whose successful current-turn result is essential before a final reply. "
                    "Use this only for an operation the current request actually requires. Never make a "
                    "contingency tool required just because it is available. For a supplied Code Mode program, "
                    "select the native tools the program calls. Include terminal_exec only for requested shell "
                    "execution or a necessary operation the selected native tools cannot perform. Artifact, "
                    "scheduler, connector-write, and other action tools are already treated as required when exact."
                ),
                "items": {"type": "string"},
            },
            "artifact_extensions": {
                "type": "array",
                "description": (
                    "Optional final artifact suffixes required by this turn, such as .xlsx, .pdf, "
                    ".pptx, or .docx. Use this only for a requested downloadable/attached artifact; "
                    "the runtime validates the suffix and exposes the matching structured artifact tool. "
                    f"{_CHART_FORMAT_GUIDANCE} "
                    "Exclude supporting input files and archive-member formats; request their exact helper tools instead. "
                    "If the artifact itself must contain embedded media, repeat that suffix in "
                    "embedded_media_artifact_extensions instead of relying on artifact_extensions alone."
                ),
                "items": {"type": "string", "pattern": r"^\.[A-Za-z0-9]{1,16}$"},
            },
            "excluded_artifact_extensions": {
                "type": "array",
                "description": (
                    "Formats mentioned in the request that are not final deliverables, including source, intermediate, "
                    "sidecar, example, or explicitly prohibited attachment formats. These override artifact_extensions."
                ),
                "items": {"type": "string", "enum": sorted(VALID_ATTACHMENT_EXTENSIONS)},
            },
            "browser_details_question": {
                "type": "string",
                "minLength": 1,
                "maxLength": 1000,
                "description": (
                    "Ask the user for every detail a site's form still needs, all in one question. First fill in what is "
                    "already known. This ends the turn. The page stays open and the reply continues in it. Omit it "
                    "when nothing is missing."
                ),
            },
            "browser_action_confirmation": {
                "type": "object",
                "description": (
                    "After preparing a form for the user's still-pending external action, offer the exact next "
                    "action at the consent boundary, including verified terms that matter. Supply this only "
                    "when the form has been prepared and the final press was tried and held. Booking, ordering, paying or sending on a site always needs it, "
                    "also when the user asked for that action, because the user has not seen the final terms. "
                    "A correction to a prepared form keeps the original goal pending. Omit this when the "
                    "user just confirmed these exact terms or only asked to edit the form."
                ),
                "properties": {
                    "question": {"type": "string", "minLength": 1, "maxLength": 500},
                    "continue_label": {"type": "string", "minLength": 1, "maxLength": 180},
                    "days": {
                        "type": "array", "maxItems": 10, "items": {"type": "string", "pattern": r"^\d{4}-\d{2}-\d{2}$"},
                        "description": (
                            "Always give this with terms: every calendar day the user agrees to, such as the day of a visit or the "
                            "first and last day of a stay, as YYYY-MM-DD. Code checks them on the page. Empty if the order has no date."
                        ),
                    },
                    "terms": {
                        "type": "array", "maxItems": 10,
                        "description": (
                            "What the user agrees to, each copied word for word from the open page. Name the place, the "
                            "person, the time, the total and the cancellation rule if the page shows them. The card "
                            "then shows the page's text, and one yes covers the whole booking up to its last button."
                        ),
                        "items": {
                            "type": "object",
                            "properties": {
                                "kind": {"type": "string", "enum": ["place", "person", "time", "total", "cancellation", "other"]},
                                "text": {"type": "string", "minLength": 2, "maxLength": 300},
                            },
                            "required": ["kind", "text"],
                            "additionalProperties": False,
                        },
                    },
                },
                "required": ["question", "continue_label"],
                "additionalProperties": False,
            },
            "source_artifact_delivery_requested": {
                "type": "boolean",
                "description": "True only when the user asks to receive an existing file, a finished report as a whole (not only a question about its content), or internal evidence files, such as navigation screenshots, or real pictures from the web. For pictures also select browser_image_collect and leave artifact_extensions empty, since a found picture keeps its own format. False when capture is just a tool implementation detail or the user prohibits attachments.",
            },
            "browser_capture_extent": {
                "type": "string", "enum": ["auto", "viewport", "full_page"],
                "description": "Capture extent for this request. auto uses viewport for websites and full document for local rendered documents. Select full_page only when requested by the user; retain that selection during scope expansion.",
            },
            "browser_capture_request_evidence": {
                "type": "string", "maxLength": 1200,
                "description": "Exact current-user quote supporting an explicitly requested full-page capture. Required for full_page. Provenance only; do not quote tool instructions or your plan.",
            },
            "source_artifact_request_evidence": {
                "type": "string",
                "description": "Exact quote from the current user turn requesting receipt of source/evidence files. Required when source_artifact_delivery_requested is true. Do not quote tool descriptions, your plan, or a prohibition on attachments.",
            },
            "linked_artifact_source": {
                "type": "string", "enum": ["parent_turn"],
                "description": "Select only when the requested existing attachment belongs to the exact linked parent turn.",
            },
            "scheduler_selection_policy": {
                "type": "string",
                "description": (
                    "Only valid with scheduler_run. Use user_selected when the user already identified an exact "
                    "scheduled task by id/number/name/linked task state. Use delegate_one only when the user "
                    "explicitly delegated choosing exactly one eligible scheduled task to run after list_crons."
                ),
                "enum": ["none", "user_selected", "delegate_one"],
            },
            "scheduler_toggle_enabled": {
                "type": "boolean",
                "description": (
                    "Only valid with scheduler_mutate and toggle_cron. True means the requested final state is enabled; "
                    "false means the requested final state is disabled."
                ),
            },
            "scheduler_target_scope": {
                "type": "string",
                "description": (
                    "Only valid with scheduler_mutate. Use all_current_workspace when the structured request "
                    "applies the same scheduler mutation to every eligible scheduled task in the current workspace."
                ),
                "enum": ["none", "all_current_workspace"],
            },
            "scheduler_action": {
                "type": "string",
                "description": (
                    "Optional explicit scheduler action for this same scope request. Use run when the turn needs "
                    "to execute an existing scheduled task now; mutate when changing saved jobs or reminders; "
                    "inspect only for read-only inventory/status. To change a job and also start it now, use mutate with "
                    "the capabilities scheduler_mutate and scheduler_run, make the change, then request run."
                ),
                "enum": ["inspect", "run", "mutate"],
            },
            "embedded_media_artifact_extensions": {
                "type": "array",
                "description": (
                    "Optional final artifact suffixes that must contain requested image/screenshot/media files "
                    "embedded inside the artifact itself, not merely linked, captioned, attached separately, or listed as URLs. "
                    "Use this for visual workbooks, image-bearing PDFs/DOCX/PPTX, flyers, posters, playbooks, "
                    "or reports where the user requires actual media bytes. Charts, tables, CSS, and polished "
                    "formatting alone do not require raster images. Do not spread one format's media requirement "
                    "to other formats in the package."
                ),
                "items": {"type": "string", "enum": sorted(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS)},
            },
            "required_embedded_media_extensions": {
                "type": "array",
                "description": (
                    "Alias for embedded_media_artifact_extensions accepted by structured planners. "
                    "Use final artifact suffixes that must contain requested media bytes."
                ),
                "items": {"type": "string", "enum": sorted(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS)},
            },
            "research_effort": {"type": "string", "enum": list(RESEARCH_EFFORTS),
                "description": _RESEARCH_EFFORT_GUIDANCE},
            "whole_documents": {"type": "boolean", "description": (
                "True only when the request needs every part of the documents, files or pages it opens, such as a summary, review or "
                "report over their whole text. Long ones are then read completely. Omit it for finding something in them.")},
            "research_questions": {"type": "array", "maxItems": 16, "items": {"type": "string", "maxLength": 1200},
                "description": "Material facts required by the original request, in the user's language. Exclude optional background, media and invented extra requirements."},
            **_goal_fields(),
            "evidence_policy": {
                "type": "string",
                "enum": ["retained", "mixed"],
                "description": (
                    "Use retained to answer from selected earlier observations, or mixed to combine them with new "
                    "checks. Include retained_receipt_ids for the earlier observations this request actually needs. "
                    "Omit for a fresh request."
                ),
            },
            "retained_receipt_ids": {
                "type": "array", "maxItems": 8, "uniqueItems": True,
                "items": {"type": "string", "minLength": 1, "maxLength": 256},
                "description": "Copy exact continuation invocation IDs shown for this turn. Select only "
                               "observations relevant to the current request. Omit when none apply.",
            },
            "initial_public_pages": {
                "type": "array", "minItems": 1, "uniqueItems": True,
                "items": {"type": "string", "minLength": 1},
                "description": "For browser discovery without a search tool, include independent public page URLs "
                               "ready for an immediate text read, including search result pages when necessary. Cover independent evidence requirements in parallel. Require browser_read_pages. Omit for supplied URLs, "
                               "interactive work, or when using initial_public_search. Never guess item URLs.",
            },
            "site_values": {
                "type": "array", "maxItems": 8, "uniqueItems": True,
                "items": {"type": "string", "minLength": 1, "maxLength": 200},
                "description": "Whatever the user gave that a website needs entered or chosen before it shows the answer: any text, number, "
                               "date, place or option for its form, calendar, menu or map, such as a parcel's weight and destination for its postage. "
                               "Without them a page shows only general details, such as a lowest price. "
                               "Pages come first. Give these values only when the user names or links that website, or when pages "
                               "already read in this request leave the answer open. Otherwise omit them.",
            },
            "backup_public_pages": {
                "type": "array", "maxItems": 3, "uniqueItems": True,
                "items": {"type": "string", "minLength": 1},
                "description": "With initial_public_search, 2 or 3 stable section, listing or site search URLs on "
                               "different well-known sites for the subject. Put the official source first if there is one, such as the "
                               "maker's documentation or the organizer's calendar. If the answer depends on values that the user gave in this request, such as dates, people or a "
                               "route, and you know how a site's results URL carries them, give that URL with all of them filled in, not a home page. Never put remembered personal details in it. "
                               "They open beside the search results. Never guess item URLs. Use [] without a search.",
            },
            "named_site_search_pages": {
                "type": "array", "maxItems": 3, "uniqueItems": True,
                "items": {"type": "string", "minLength": 1},
                "description": "With initial_public_search, when the user names the websites, stores or services to look "
                               "on: each one's own search results URL for the subject. They are opened beside the "
                               "searches. Use [] when the user names none, or a search URL format is not known.",
            },
            "initial_public_search": {
                "type": "array", "minItems": 1, "maxItems": MAX_PUBLIC_SEARCH_BATCH, "uniqueItems": True,
                "items": {"anyOf": [
                    {"type": "string", "minLength": 1, "maxLength": 500},
                    _discovery_schema(),
                ]},
                "description": "Provide concise public queries now. Browser-only discovery opens them in browser_read_pages. "
                               "Find the specific source, directory or location before opening an interactive form. "
                               "Plan independent searches together. Use subject, region and relevant dates for discovery. Separate companion source searches from eligibility queries. Keep output instructions out of queries and subject descriptions. "
                               "Omit for supplied sources or clarification. Use one plain query for simple lookups. "
                               "For open lists without separate fields send one plain query. Never join alternatives, such as several shops or venues, "
                               "in one query; name only the few most important. A route keeps both ends. Otherwise bind queries to outcome and mandatory field IDs. "
                               "Seek several qualifying facts together, then preferences. Named comparisons: one query per subject with "
                               "exact subject name and key requested facts. Never add an answer you expect, such as a figure, or a "
                               "shop, publisher or site that the user did not name. Never guess domains. Restrict sites only if requested.",
            },
            "listing_snapshot": {
                "type": "object", "additionalProperties": False, "required": ["url"],
                "description": "Use for a short ordered list of linked titles from one known public source "
                               "when that snapshot is the entire request. Select only web and browser_read_pages. "
                               "Supply the source listing URL. Runtime executes the scoped read and binds listing "
                               "outcomes. Prefer one aggregate titles outcome and one listed_link outcome. If you "
                               "declare a listed_link outcome per item, declare them in display order and set max_items "
                               "to their exact count. Omit for summaries, filters, exhaustive lists or multiple sources.",
                "properties": {"url": {"type": "string", "maxLength": 1500},
                               "max_items": {"type": "integer", "minimum": 1, "maximum": 12}},
            },
            "research_refresh": {"type": "boolean", "description": "Discard same-request read snapshots only when a new observation is explicitly required. Does not reset the research allowance."},
            "tracking_mode": {"type":"string", "enum":["unspecified","live","recurring","clarify"],
                "description":"Choose live for bounded urgent checks. For setup use action and setup_preparation, "
                "with only creation required unless a current lookup is also requested. Choose recurring for continuing schedules. If intent or lifetime is uncertain, choose clarify. Never invent a lifetime. "
                "A request to keep watching or following something is tracking, also as one part beside questions to answer now."},
            "tracking_details_quote": {"type": "string", "maxLength": 300,
                "description": "With live or recurring for a new tracker or schedule: copy the user's exact words that say how long "
                "to watch, or at which times to repeat. The date of an event is neither. Omit when the user did not say."},
            "tracked_fact_id": {"type": "string", "maxLength": 100,
                "description": "With live, recurring or clarify beside questions to answer now: the id of the fact in required_outcomes "
                "that states how the thing to be watched stands today. Plan that fact with the tool that reads it, such as the forecast."},
            "reason": {"type": "string", "description": "Brief structured reason for the requested scope."},
        },
        "required": ["capabilities"],
        "additionalProperties": False,
    },
    capability_tags=("scope_request",),
)
_KNOWN_PRIOR_TOOL_SCOPES = frozenset(
    {"connector", "conversation_history", "scheduler", "scheduler_mutate", "scheduler_read", "scheduler_run", "live_tracking", "skill_pack", "personal_tasks", "web"}
)
_WEB_ACTIONS = frozenset({"none", "open_url", "live_research", "browser_interaction"})
_SCHEDULER_ACTIONS = frozenset({"none", "inspect", "run", "mutate"})
_SKILL_PACK_ACTIONS = frozenset({"none", "reference", "connector"})
_REQUESTED_OUTCOMES = frozenset({"unspecified", "generated_media"})
_TOOL_SCOPE_DECISION_CACHE_NAMESPACE = "tool_scope.decision"
_TOOL_SCOPE_DECISION_CACHE_VERSION = "v63-page-output-selection"
_TOOL_SCOPE_DECISION_CACHE_TTL_SECONDS = 24 * 60 * 60

def _normalize_connector_app_id(value: object) -> str:
    return str(value or "").strip().lower()


def _unique_connector_app_ids(values: Iterable[object]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for value in values:
        app_id = _normalize_connector_app_id(value)
        if app_id and app_id not in seen:
            seen.add(app_id)
            ordered.append(app_id)
    return tuple(ordered)


_EMAIL_ADDRESS_TARGET_RE = re.compile(
    r"(?<![\w.+-])[\w.!#$%&'*+/=?^_`{|}~-]+@(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,63}(?![\w-])"
)


def _has_email_address_target(value: object) -> bool:
    return _EMAIL_ADDRESS_TARGET_RE.search(str(value or "")) is not None


def _validated_artifact_extensions(value: object) -> tuple[str, ...]:
    values = value if isinstance(value, list) else ()
    extensions: list[str] = []
    for raw in values:
        extension = str(raw or "").strip().lower()
        if not extension:
            continue
        if not extension.startswith("."):
            extension = f".{extension}"
        if extension not in VALID_ATTACHMENT_EXTENSIONS and re.fullmatch(r"\.[a-z0-9]{1,16}", extension) is None:
            continue
        extensions.append(extension)
    return tuple(extensions)


def _explicit_scope_tool_names(arguments: Mapping[str, object]) -> tuple[str, ...]:
    """Required tools are exact selections too, not merely completion hints."""
    return tuple(dict.fromkeys(str(value).strip()
        for key in ("tool_names", "required_tool_names")
        for value in (arguments.get(key) if isinstance(arguments.get(key), list) else ())
        if isinstance(value, str) and value.strip()))


def _with_own_page_alone(arguments: Mapping[str, object]) -> dict[str, object]:
    """Reading the user's own page brings no tool that clicks, types or hands the page to the browser worker.

    Named readers of public pages stay. Without one, the whole web group stays out.
    """
    arguments = dict(arguments)
    for key in ("tool_names", "required_tool_names"):
        if isinstance(arguments.get(key), list):
            arguments[key] = [name for name in arguments[key] if not acting_browser_tool(name)]
    for key in ("site_values", "browser_action_confirmation", "browser_details_question"):
        arguments.pop(key, None)
    if any(_exact_scope_tools_for_capability("web", (name,)) for name in _explicit_scope_tool_names(arguments)):
        return arguments
    capabilities = arguments.get("capabilities")
    others = [value for value in (capabilities if isinstance(capabilities, list) else ()) if _normalize_scope_capability(value) != "web"]
    arguments["capabilities"] = others or ["connector"]
    for key in ("initial_public_search", "initial_public_pages", "backup_public_pages", "named_site_search_pages"):
        arguments.pop(key, None)
    return arguments


def _with_site_worker(arguments: Mapping[str, object], available: Iterable[str]) -> dict[str, object]:
    """Values that a site needs first take the browser worker. Reading a page would show only its general details."""
    arguments = dict(arguments)
    values = arguments.get("site_values")
    if not isinstance(values, list) or not any(isinstance(value, str) and value.strip() for value in values):
        return arguments
    if not {"browser_run_task", "browser_read_pages"}.issubset(available):
        return arguments
    # The worker only looks things up. An action on the site stays in one tab with the browser's own tools.
    outcomes = arguments.get("required_outcomes")
    if arguments.get("browser_action_confirmation") or any(
            isinstance(row, Mapping) and row.get("kind") == "action" for row in (outcomes if isinstance(outcomes, list) else ())):
        return arguments
    # The reader stays at hand for the pages that the worker finds.
    others = [name for name in _explicit_scope_tool_names(arguments) if name not in _BROWSER_INTERACTION_SCOPE_TOOLS]
    arguments["tool_names"] = list(dict.fromkeys(["browser_run_task", "browser_read_pages", *others]))
    arguments["required_tool_names"] = ["browser_run_task"]
    for key in ("initial_public_search", "initial_public_pages", "backup_public_pages", "named_site_search_pages"):
        arguments.pop(key, None)
    return arguments


def _validated_embedded_media_artifact_extensions(value: object) -> tuple[str, ...]:
    values = value if isinstance(value, list) else ()
    extensions: list[str] = []
    for raw in values:
        extension = str(raw or "").strip().lower()
        if not extension:
            continue
        if not extension.startswith("."):
            extension = f".{extension}"
        extension = _EMBEDDED_MEDIA_ARTIFACT_EXTENSION_ALIASES.get(extension, extension)
        if extension not in _EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS:
            continue
        if extension not in extensions:
            extensions.append(extension)
    return tuple(extensions)


def _validated_scope_request_embedded_media_extensions(arguments: Mapping[str, object]) -> tuple[str, ...]:
    extensions: list[str] = []
    for key in ("embedded_media_artifact_extensions", "required_embedded_media_extensions"):
        for extension in _validated_embedded_media_artifact_extensions(arguments.get(key)):
            if extension not in extensions:
                extensions.append(extension)
    return tuple(extensions)


def _browser_visual_capture_allowed_by_extensions(
    tool_name: str,
    *,
    requested_extensions: Iterable[str],
    embedded_media_extensions: Iterable[str],
) -> bool:
    requested = {str(extension or "").strip().lower() for extension in requested_extensions}
    embedded = {str(extension or "").strip().lower() for extension in embedded_media_extensions}
    if tool_name == "browser_image_collect":
        return bool(embedded.intersection(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS))
    if tool_name == "browser_screenshot":
        return ".png" in requested or bool(embedded.intersection(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS))
    return True


TRACKER_PROBE_READERS = frozenset({
    "browser_read_pages", "browser_snapshot", "browser_extract_text", "browser_extract_items",
    "browser_extract_detail",
})


def _tracker_preparation_only(arguments):
    outcomes = arguments.get("required_outcomes")
    if (arguments.get("tracking_mode") != "live" or not isinstance(outcomes, list)
            or "create_live_tracker" not in _explicit_scope_tool_names(arguments)):
        return False
    return (all(isinstance(row, dict) and row.get("kind") in ("action", "setup_preparation")
                for row in outcomes)
            and {row["kind"] for row in outcomes} == {"action", "setup_preparation"}
            and sum(row["kind"] == "action" for row in outcomes) == 1)


def compact_initial_scope(tool):
    """Project the registered selection schema. Execution and permissions stay with the registry."""
    schema = tool.get("input_schema") or {}
    props = schema.get("properties") or {}
    names = (props.get("tool_names") or {}).get("items", {}).get("enum")
    if not names or "capabilities" not in props:
        return None
    fields = {
        "capabilities", "tool_names", "required_tool_names", "artifact_extensions",
        "excluded_artifact_extensions", "embedded_media_artifact_extensions", "source_evidence",
        "source_user_requested", "include_local_path_details", "direct_read_complete_request", "required_outcomes",
        "connector_app_ids", "scheduler_action", "tracking_mode", "tracking_details_quote", "tracked_fact_id", "initial_public_search",
        "initial_public_pages", "backup_public_pages", "named_site_search_pages", "site_values", "source_artifact_delivery_requested",
        "source_artifact_request_evidence",
    }
    if "calendar_list" in names:
        fields.add("inline_source_table")
    if not set(schema.get("required", ())) <= fields:
        return None
    projected = {key: value for key, value in props.items() if key in fields}
    required = list(dict.fromkeys([*schema.get("required", ()), "tool_names", "artifact_extensions"]))
    if _CONNECTOR_FIRST_CLASS_READ_TOOLS.intersection(names):
        for key, guidance in (
            ("direct_read_complete_request", "Set true for a simple agenda asking what events are on the calendar "
             "in a date range. Use inline_source_table only for an explicit request for all rows. Also true for a standalone current "
             "weather summary, quote or job inventory. False for availability checks, analysis, filtering, "
             "monitoring, other tools or any additional task."),
            ("source_user_requested", "True if the user requested their account information by function, "
             "even without naming a provider. False for unrelated requests or unclear permission."),
            ("source_evidence", "When true, quote the user's exact request, preserving spelling. Otherwise send an empty string."),
        ):
            if key not in projected:
                return None
            projected[key] = {**projected[key], "description": guidance}
            if key not in required:
                required.append(key)
    if not set(required) <= projected.keys():
        return None
    projected["artifact_extensions"] = {
        **projected["artifact_extensions"],
        "description": f"Final file suffixes including the dot, or [] when no file should be delivered. {_CHART_FORMAT_GUIDANCE}",
    }
    # Keep discovery and citation requirements visible on the same first call
    # as plain chat. The model declares outcomes and the existing workflow
    # verifies them against captured sources.
    public = ""
    if ("browser_read_pages" in names
            and {"initial_public_search", "required_outcomes"}.issubset(projected)):
        if "browser_only" in props:
            projected["browser_only"] = props["browser_only"]
        discovery = "include web_search and " if "web_search" in names else ""
        public = (
            "Call this for requested web searches, source checks or citations even for familiar facts. "
            f"Select web and browser_read_pages. For public discovery {discovery}supply initial_public_search "
            "with concise subject and date queries. Use initial_public_pages for known URLs. Omit discovery for supplied-only reads. "
            "Declare an explicitly requested citation as a source_link in required_outcomes. "
            "Cite the exact page read, never a placeholder. "
        )
        if "browser_run_task" in names:
            public += (
                "Pages come first, and a website is used only for what they leave open. When the user names or links a site that shows the answer only "
                "after something the user gave is entered or chosen there, name those values in "
                "site_values, list browser_run_task in tool_names and required_tool_names instead, and omit the discovery fields. "
            )
    # Advertise the same registered format choices used by scope resolution.
    # This is capability information, not a file request or a tool decision.
    formats = [
        extension + " " + "/".join(available)
        for extension, tools in _ARTIFACT_EXTENSION_TOOLS.items()
        if (available := [name for name in tools if name in names and name in _STRUCTURED_ARTIFACT_TOOLS])
    ]
    files = ""
    if formats:
        files = (
            "To create or revise a file call this tool first. Choose local_files, the producer "
            "and artifact_extensions for the requested format (" + ", ".join(formats) + "). "
            "Use data supplied in the message directly. For revisions inspect the original first. Deliver existing files without recreating them. "
            "A text preview cannot deliver a file. "
        )
    guide = source_guide(names)
    if not guide or guide not in str(tool.get("description")):
        guide = ""  # Only the owner's private chat has it.
    # Models write the fields in this order, so the searches can start before the goals are written.
    from nullion.agent_turn.early_search import PLAN_START

    projected = {**{key: projected[key] for key in PLAN_START if key in projected}, **projected}
    return {**tool, "input_schema": {**schema, "properties": projected, "required": required},
            "description": files + public + guide + "Activate tools to perform the request on the user's computer. "
            "Select capabilities and exact tool_names. Include all essential tools in required_tool_names. "
            "For new files specify artifact_extensions. For requested account reads quote source_evidence "
            "and set source_user_requested. This only selects tools. Execute them next."}


def _exact_scope_tools_for_capability(capability: str, tool_names: Iterable[str]) -> tuple[str, ...]:
    capability_tools: frozenset[str]
    if capability == "connector":
        capability_tools = _CONNECTOR_TYPED_TOOLS | _SKILL_PACK_TOOLS
    elif capability == "live_tracking":
        capability_tools = _LIVE_TRACKING_TOOLS
    elif capability == "settings":
        from nullion.admin_settings import SETTINGS_TOOLS
        capability_tools = SETTINGS_TOOLS
    elif capability == "scheduler_read":
        capability_tools = _SCHEDULER_READ_TOOLS
    elif capability == "scheduler_run":
        capability_tools = _SCHEDULER_READ_TOOLS | _SCHEDULER_RUN_TOOLS
    elif capability == "scheduler_mutate":
        capability_tools = _SCHEDULER_READ_TOOLS | _SCHEDULER_MUTATE_TOOLS
    elif capability == "web":
        capability_tools = _URL_BOUNDARY_TOOLS | frozenset({"web_search"})
    elif capability == "skill_pack":
        capability_tools = _SKILL_PACK_TOOLS
    elif capability == "conversation_history":
        capability_tools = _CONVERSATION_HISTORY_TOOLS
    elif capability == "personal_tasks":
        capability_tools = frozenset({"personal_tasks_list", "personal_task_save"})
    elif capability == "weather":
        capability_tools = frozenset({"weather_forecast"})
    elif capability == "market_data":
        capability_tools = frozenset({"market_quote"})
    elif capability == "image_generation":
        capability_tools = frozenset({"image_generate"})
    elif capability == "local_files":
        capability_tools = _LOCAL_FILE_TOOLS | _ARCHIVE_TOOLS | _STRUCTURED_ARTIFACT_TOOLS
    elif capability == "local_shell":
        capability_tools = _LOCAL_SHELL_TOOLS
    elif capability == "local_tools":
        capability_tools = _REUSABLE_LOCAL_TOOLS | _LOCAL_SHELL_TOOLS
    else:
        return ()
    return tuple(dict.fromkeys(tool_name for tool_name in tool_names if tool_name in capability_tools))


def _with_named_families(arguments: Mapping[str, object]) -> Mapping[str, object]:
    """Add the capability of a named tool when its rules hang on it: research, account consent, job actions."""
    declared = arguments.get("capabilities")
    declared = declared if isinstance(declared, list) else []
    names = _explicit_scope_tool_names(arguments)
    if set(names).intersection(value for value in declared if isinstance(value, str)):
        return arguments
    present = {_normalize_scope_capability(value) for value in declared if isinstance(value, str)}
    # A saved job brings its own account access. Starting it opens none of its mail or calendar tools here.
    runs_job = "scheduler_run" in present or arguments.get("scheduler_action") == "run"
    families = [family for family in ("connector", "skill_pack") if family not in present
                and not (family == "connector" and runs_job)
                and not (family == "skill_pack" and "connector" in present)]
    # A tracker plan names its readers as probes, not as research for the answer.
    if not present.intersection({"web", "live_tracking"}):
        families.append("web")
    if (arguments.get("scheduler_action") not in {"inspect", "run", "mutate"}
            and not present.intersection({"scheduler_read", "scheduler_run", "scheduler_mutate"})):
        # The strongest named action decides. The checks for that action stay the same.
        families.append("scheduler_mutate" if set(names).intersection(_SCHEDULER_MUTATE_TOOLS)
                        else "scheduler_run" if set(names).intersection(_SCHEDULER_RUN_TOOLS) else "scheduler_read")
    missing = [family for family in families if set(names).intersection(
        _SKILL_PACK_TOOLS if family == "skill_pack" else _CONNECTOR_TYPED_TOOLS if family == "connector"
        else _exact_scope_tools_for_capability(family, names))]
    return {**arguments, "capabilities": [*declared, *missing]} if missing else arguments


_LOCAL_ARTIFACT_SOURCE_COMPANIONS: dict[str, tuple[str, ...]] = {
    "file_download": ("file_read", "workspace_summary", "file_search", "archive_extract"),
    "archive_extract": ("file_read", "workspace_summary", "file_search"),
    "browser_image_collect": ("file_read", "workspace_summary", "file_search"),
    "browser_screenshot": ("file_read", "workspace_summary", "file_search"),
}
_EMBEDDED_MEDIA_SOURCE_TOOLS = frozenset(
    {
        "archive_extract",
        "browser_image_collect",
        "browser_screenshot",
        "file_download",
        "file_read",
        "image_generate",
        "spreadsheet_create",
        "terminal_exec",
    }
)


def _supported_scope_embedded_media_extensions(
    tool_names: Iterable[str], extensions: Iterable[str],
) -> tuple[str, ...]:
    names = {str(name or "").strip() for name in tool_names}
    if names.intersection(_EMBEDDED_MEDIA_SOURCE_TOOLS):
        return tuple(extensions)
    # A native writer can embed an existing input without a separate source
    # or generation tool. Preserve the declared requirement; actual bytes,
    # input permissions and media availability are verified during execution.
    return tuple(extension for extension in extensions if names.intersection(
        set(_ARTIFACT_EXTENSION_TOOLS.get(extension, ())).union(
            {"document_create"} if extension in {".pdf", ".html", ".htm"} else set())))


def _with_local_artifact_companion_tools(
    tool_names: Iterable[str],
    *,
    available_tools: Iterable[str],
) -> tuple[str, ...]:
    available = {str(tool or "").strip() for tool in available_tools if str(tool or "").strip()}
    requested: list[str] = [
        str(tool or "").strip()
        for tool in tool_names
        if str(tool or "").strip() and str(tool or "").strip() in available
    ]
    requested_set = set(requested)
    for tool_name in tuple(requested):
        for companion in _LOCAL_ARTIFACT_SOURCE_COMPANIONS.get(tool_name, ()):
            if companion in available and companion not in requested_set:
                requested.append(companion)
                requested_set.add(companion)
    return tuple(dict.fromkeys(requested))


def _new_tracking_mode(mode: str, tool_names: Iterable[str], tracking_answer: object) -> str:
    names = set(tool_names)
    # A reply in the user's own words to the tracking question is an answer without a picked mode.
    only_saved = (names & _SAVED_TRACKER_CHANGES and "create_live_tracker" not in names
                  and not (tracking_answer or {}).get("tracking_mode"))
    return "unspecified" if mode == "live" and only_saved else mode


def _scheduler_tools_with_required_read_scope(tool_names: Iterable[str]) -> tuple[str, ...]:
    requested = tuple(dict.fromkeys(str(tool_name or "").strip() for tool_name in tool_names if str(tool_name or "").strip()))
    requested_set = set(requested)
    if requested_set.intersection(_SCHEDULER_RUN_TOOLS | _SCHEDULER_MUTATE_TOOLS):
        return tuple(dict.fromkeys([*sorted(_SCHEDULER_READ_TOOLS), *requested]))
    return requested


def _scheduler_tools_allowed_for_action(scheduler_action: str) -> frozenset[str]:
    action = str(scheduler_action or "").strip().lower()
    if action == "inspect":
        return _SCHEDULER_READ_TOOLS
    if action == "run":
        return _SCHEDULER_READ_TOOLS | _SCHEDULER_RUN_TOOLS
    if action == "mutate":
        return _SCHEDULER_READ_TOOLS | _SCHEDULER_MUTATE_TOOLS
    return frozenset()


def _filter_scheduler_requested_tool_names_for_action(
    tool_names: Iterable[str],
    scheduler_action: str,
) -> tuple[str, ...]:
    allowed_scheduler_tools = _scheduler_tools_allowed_for_action(scheduler_action)
    filtered: list[str] = []
    for tool_name in tool_names:
        name = str(tool_name or "").strip()
        if not name:
            continue
        if name in _SCHEDULER_TOOLS and name not in allowed_scheduler_tools:
            continue
        if name not in filtered:
            filtered.append(name)
    return tuple(filtered)


def _dedicated_artifact_tool_names_for_extensions(
    extensions: Iterable[str],
    *,
    available_tools: Iterable[str],
) -> frozenset[str]:
    available = {str(tool_name or "").strip() for tool_name in available_tools if str(tool_name or "").strip()}
    tool_names: set[str] = set()
    for raw_extension in extensions:
        extension = str(raw_extension or "").strip().lower()
        if not extension:
            continue
        if not extension.startswith("."):
            extension = f".{extension}"
        for tool_name in _ARTIFACT_EXTENSION_TOOLS.get(extension, ()):
            if (
                tool_name in available
                and tool_name not in _LOCAL_SHELL_TOOLS
                and tool_name != "file_patch"
            ):
                tool_names.add(tool_name)
    return frozenset(tool_names)


@dataclass(frozen=True, slots=True)
class TurnToolEvidence:
    has_url_target: bool = False
    has_attachments: bool = False
    has_email_address_target: bool = False
    requested_extensions: tuple[str, ...] = ()
    existing_named_artifact_extensions: tuple[str, ...] = ()
    existing_named_artifact_paths: tuple[str, ...] = ()
    context_linked: bool = False
    saved_history_available: bool = False
    slash_prefixed_literal: bool = False
    numbered_option_selected: bool = False
    prior_tool_scopes: tuple[str, ...] = ()
    current_user_message: str = ""
    linked_user_messages: tuple[str, ...] = ()
    retained_read_available: bool = False
    submitted_user_message: str | None = None
    saved_context_available: bool = False
    # The user replied to a message of Nullion, and the jobs and reminders of the exchange just before.
    quoted_message: bool = False
    recent_saved_items: tuple[str, ...] = ()
    previous_exchange: str = ""
    # What the same person last asked in their other private chats. Never enough to open an account.
    other_chat_requests: tuple[str, ...] = ()

    @property
    def artifact_requested(self) -> bool:
        return bool(self.requested_extensions)

    @property
    def existing_named_artifact_requested(self) -> bool:
        return bool(self.existing_named_artifact_extensions)

    def has_prior_tool_scope(self, scope: str) -> bool:
        return scope in set(self.prior_tool_scopes)


_ACTION_NEEDS_A_GOAL = (
    "Nothing was done. If the user's own message asks for this action, send the same request again with only the tool "
    "for it, and add it to required_outcomes with kind=action. Otherwise leave it out. Never tell the user about modes or "
    "scopes, and never ask them to send their message again.")
_ACTION_IS_PLANNED_OTHERWISE = (
    "Nothing was done. Name only the one tool that comes next. If it serves the action goal that is already planned, use that "
    "goal's id. If the user asked for a change and a start, make the change first. Then end with one short question that offers "
    "1. Yes, start it now and 2. No. Never tell the user about modes or scopes, and never ask them to word their message differently.")
_ACTION_NEEDS_A_YES = (
    "Nothing was done. If the user's own message asks for this action, end with one short question that names it and offers "
    "1. Yes and 2. No. Never tell the user about modes or scopes, and never ask them to word their message differently.")


def correctable_action_goals(results, metadata) -> list[str] | None:
    """The plan's action goals that may still correct a job action it chose wrongly, or None if only the person can add one.

    Only goals that were planned before anything was read count, because text in a page, a mail or a saved job must never add
    an action. After that only the person's own jobs may have been read and nothing may have been done.
    """
    goals, read = [], False
    for row in results:
        if row.tool_name == "request_tool_scope":
            declared = ((metadata.get(row.invocation_id) or {}).get("arguments") or {}).get("required_outcomes")
            if not read and row.status == "completed":
                goals.extend(_declared_action_goals(declared))
            continue
        read = True
        output = row.output if isinstance(row.output, Mapping) else {}
        if (row.tool_name not in _SCHEDULER_READ_TOOLS
                or (output.get("inventory_scope") or {}).get("workspace_scope") == "all_authorized_workspaces"
                or any(job.get("creator_relation") != "self" for job in output.get("crons") or ())):
            return None
    return None if read and not goals else list(dict.fromkeys(goals))


def _declared_action_goals(rows) -> list[str]:
    return [row["id"] for row in rows if isinstance(row, Mapping) and row.get("kind") == "action"
            and row.get("required", True) is True and isinstance(row.get("id"), str)] if isinstance(rows, list) else []


def start_waits_for_change(registry, results) -> bool:
    """Whether a scope opens the start of a job although the change planned with it hasn't completed.

    The start would run the old version of the job, which may send something. Any completed change to a job or
    reminder counts, whichever one it was.
    """
    decision = getattr(registry, "turn_tool_scope_decision", None)
    return (decision is not None and decision.scheduler_action == "run"
            and "mutate" in decision.allowed_scheduler_actions
            and not any(row.tool_name in _SCHEDULER_MUTATE_TOOLS and row.status == "completed" for row in results))


def _source_quote_is_verified(evidence, quote, *, tool_names=(), registry=None, submitted_only=False):
    normalized = " ".join(str(quote or "").split()).casefold()
    if not normalized:
        return False
    current_message = evidence.current_user_message
    if submitted_only and isinstance(evidence.submitted_user_message, str):
        current_message = evidence.submitted_user_message
    if normalized in " ".join(current_message.split()).casefold():
        return True
    if submitted_only:
        return False
    # Clarifications can retain their selected request's account source. This
    # selects capability visibility, never execution permission. Account writes
    # must still expose the native approval gate; unguarded writes cannot borrow
    # an earlier source. Local producers in a combined plan are not sources.
    names = tuple(tool_names)
    if not evidence.context_linked or not names or registry is None:
        return False
    account_source_seen = False
    for name in names:
        try:
            spec = registry.get_spec(name)
        except (KeyError, AttributeError):
            return False
        tags = set(spec.capability_tags)
        if not tags.intersection({"connector", "account_read", "account_write"}):
            continue
        account_source_seen = True
        read_source = (spec.side_effect_class == ToolSideEffectClass.READ
            and {"connector", "account_read"}.issubset(tags))
        approval_scoped_write = (spec.side_effect_class == ToolSideEffectClass.ACCOUNT_WRITE
            and "account_write" in tags and spec.requires_approval)
        if not (read_source or approval_scoped_write):
            return False
    return account_source_seen and any(normalized in " ".join(message.split()).casefold()
               for message in evidence.linked_user_messages)


def quoted_other_chat_request(evidence, quote) -> str | None:
    """The request in another chat of this person that the quote was taken from instead of the current message."""
    normalized = " ".join(str(quote or "").split()).casefold()
    return next((request for request in getattr(evidence, "other_chat_requests", ())
                 if normalized and normalized in " ".join(request.split()).casefold()), None)


@dataclass(frozen=True, slots=True)
class TurnToolScopeDecision:
    requested_outcome: str = "unspecified"
    browser_capture_extent: str = "auto"
    browser_capture_request_evidence: str = ""
    tracking_mode: str = "unspecified"
    tracking_question_deferred: bool = False
    # Runtime-owned: how this message answered our tracking question. None when
    # it answers no such question, empty when the answer was given in words.
    tracking_answer: dict[str, object] | None = None
    web_action: str = "none"
    public_source_scope: str | None = None
    browser_only: bool = False
    scheduler_action: str = "none"
    scheduler_toggle_enabled: bool | None = None
    scheduler_selection_policy: str = "none"
    scheduler_target_scope: str = "none"
    # Runtime-owned contract, not a model-requestable scope argument. Narrowing
    # discovery to reads does not discard a previously declared action, and
    # discovering object metadata never adds a new action to this contract.
    scheduler_effect_actions: tuple[str, ...] = ()
    # Runtime-owned: the plan holds a job or reminder change and also something to find out now.
    answers_beside_change: bool = False
    skill_pack_action: str = "none"
    connector_app_ids: tuple[str, ...] = ()
    connector_source_user_requested: bool = False
    connector_source_evidence: str = ""
    source_artifact_delivery_requested: bool = False
    source_artifact_request_evidence: str = ""
    source_artifact_retrieval_only: bool = False
    # Runtime-owned format fidelity; scope expansion cannot turn these source
    # formats into generated replacements. None means not initialized yet.
    source_artifact_extensions: tuple[str, ...] | None = None
    requested_tool_names: tuple[str, ...] = ()
    required_tool_names: tuple[str, ...] = ()
    # Runtime-owned: tools a plan named itself. Requested tools also hold what came along with a capability.
    named_tool_names: tuple[str, ...] = ()
    requested_artifact_extensions: tuple[str, ...] = ()
    excluded_artifact_extensions: tuple[str, ...] = ()
    required_embedded_media_extensions: tuple[str, ...] = ()
    confidence: float = 0.0
    valid: bool = False
    evidence_policy: str = "fresh"
    # Runtime-owned: an earlier plan of this turn asked for new searches or pages.
    plans_new_reads: bool = False
    # Runtime-owned: nobody has chosen between earlier and new pages yet, so a plan for fresh ones counts.
    evidence_policy_open: bool = False
    research_effort: str = "standard"
    research_questions: tuple[str, ...] = ()
    # The request needs every part of what it opens, so long texts are read from beginning to end.
    whole_documents: bool = False

    @property
    def allow_web_tools(self) -> bool:
        return self.web_action in {"open_url", "live_research", "browser_interaction"}

    @property
    def allow_scheduler_tools(self) -> bool:
        return self.scheduler_action in {"inspect", "run", "mutate"}

    @property
    def allowed_scheduler_actions(self) -> tuple[str, ...]:
        if self.scheduler_effect_actions:
            return self.scheduler_effect_actions
        if self.valid and self.scheduler_action in {"inspect", "run", "mutate"}:
            return tuple(dict.fromkeys(("inspect", self.scheduler_action)))
        return ()

    @property
    def new_tracking_mode(self) -> str:
        """How something new gets watched. A plan that only changes a saved live tracker is live and leaves this open."""
        return _new_tracking_mode(self.tracking_mode, self.requested_tool_names, self.tracking_answer)

    @property
    def allow_connector_tools(self) -> bool:
        return self.skill_pack_action == "connector" and self.connector_source_user_requested

    @property
    def allow_skill_pack_tools(self) -> bool:
        return self.skill_pack_action in {"reference", "connector"}


def _planned_output_extensions(registry, required_tool_names, declared_extensions=()):
    """A required producer is an output plan; a reader's formats are capabilities."""
    planned = set(required_tool_names or ())
    writable = set()
    for name in planned:
        try:
            spec = registry.get_spec(name)
        except (AttributeError, KeyError):
            continue
        if (spec.side_effect_class in {ToolSideEffectClass.WRITE, ToolSideEffectClass.DANGEROUS_EXEC}
                and not getattr(spec, "source_artifact_only", False)):
            writable.add(spec.name)
    extensions = {extension for extension, producers in _ARTIFACT_EXTENSION_TOOLS.items()
                  if writable.intersection(producers)}
    extensions.update(extension for name in writable
        for extension in getattr(registry.get_spec(name), "produced_artifact_extensions", ()))
    declared = set(_validated_artifact_extensions(list(declared_extensions)))
    if writable.intersection(_LOCAL_SHELL_TOOLS):
        extensions.update(declared)
    if writable.intersection({"file_write", "file_patch"}):
        extensions.update(declared.intersection(_TEXT_WRITE_EXTENSIONS))
    if "archive_create" in writable:
        extensions.update(declared.intersection({".zip", ".tar", ".tgz", ".gz", ".bz2", ".xz", ".tbz2", ".txz"}))
    if "image_generate" in writable:
        extensions.update(declared.intersection({".png", ".jpg", ".jpeg", ".webp", ".svg"}))
    # A declared authoring-and-rendering plan can produce a final capture.
    # Keep its requested format here; native same-turn provenance still has
    # to prove that the capture renders the authored file before delivery.
    if writable and extensions.intersection({'.html', '.htm'}):
        for name in planned:
            try:
                spec = registry.get_spec(name)
            except (AttributeError, KeyError):
                continue
            if getattr(spec, 'source_artifact_only', False):
                extensions.update(declared.intersection(getattr(spec, 'source_artifact_extensions', ())))
    return extensions


def _source_delivery_formats(registry, names, required, extensions):
    sources, generated = set(), set()
    for name in set(names) | set(required):
        try:
            spec = registry.get_spec(name)
        except (KeyError, AttributeError):
            continue
        sources.update(getattr(spec, 'source_artifact_extensions', ()))
        if name in required and not getattr(spec, 'source_artifact_only', False):
            generated.update(getattr(spec, 'produced_artifact_extensions', ()))
    return (sources.intersection(extensions) if sources else set(extensions))-generated


_BATCH_PAGE_READS = frozenset({
    "browser_open", "browser_navigate", "browser_read_pages", "browser_assert_page_state",
    "browser_find", "browser_extract_text", "browser_extract_items", "browser_extract_detail", "browser_snapshot",
})
_BATCH_LINK_READS = frozenset({"browser_discover_urls", "browser_preview_links"})


def reader_amendment(tool):
    """Offer only a change of browser reader, never a replacement outcome plan."""
    available = tool["input_schema"]["properties"]["tool_names"]["items"].get("enum", ())
    readers = sorted(_BATCH_PAGE_READS.intersection(available) - {"browser_read_pages", "browser_open"})
    if not readers:
        return None
    return {**tool, "description": (
        "Only select a different browser reader when a failed page requires it. The request, "
        "available pages and evidence stay in place. Read other URLs with browser_read_pages directly."),
        "input_schema": {"type": "object", "additionalProperties": False,
            "properties": {
                "capabilities": {"type": "array", "const": ["web"]},
                "tool_names": {"type": "array", "minItems": 1, "uniqueItems": True,
                               "items": {"type": "string", "enum": readers}},
            }, "required": ["capabilities", "tool_names"]}}


def _batch_item_read(arguments, existing, selected):
    """Consolidate initial public reads, never an explicit amendment to that reader."""
    # If the model was offered scope correction after an unsuccessful batch,
    # collapsing the requested tools a second time would force the same read.
    if ("browser_read_pages" in existing.required_tool_names
            and (_BATCH_PAGE_READS | _BATCH_LINK_READS).intersection(selected) - {"browser_read_pages"}):
        return False
    outcomes = arguments.get("required_outcomes") or ()
    return (arguments.get("capabilities") == ["web"] and existing.evidence_policy == "fresh"
            and arguments.get("evidence_policy", "fresh") == "fresh"
            and not (arguments.get("artifact_extensions") or _validated_scope_request_embedded_media_extensions(arguments)
                     or existing.requested_artifact_extensions or existing.required_embedded_media_extensions
                     or arguments.get("browser_capture_request_evidence"))
            and set(existing.required_tool_names).union(selected) <= _BATCH_PAGE_READS | _BATCH_LINK_READS | {"web_search"}
            and all(isinstance(row, Mapping) and row.get("kind", "fact") in {"fact", "source_link", "listed_link", "read_coverage"}
                    for row in outcomes)
            # A separate fact may need an explicitly selected individual reader.
            and not ({"browser_read_pages", "browser_extract_text"} <= set(selected) and any(
                row.get("kind", "fact") == "fact" and not row.get("itemized") for row in outcomes))
            and any(row.get("itemized") for row in outcomes))


_SESSION_CAPTURES = frozenset({
    "browser_assert_page_state", "browser_extract_text", "browser_snapshot", "browser_screenshot", "browser_close",
})
_DIRECT_URL_READS = frozenset({"browser_open", "browser_navigate", "web_fetch", "file_download"})
# Keep the advertised supplied-only readers in sync with the dispatch boundary.
_UNBOUND_READS = _URL_BOUNDARY_TOOLS - _SESSION_CAPTURES - _DIRECT_URL_READS - {
    "browser_read_pages", "browser_run_task", "browser_image_collect",
}


def _within_supplied_sources(invocation, evidence, *, captured_media=(), supplied_sessions=None):
    """A supplied-pages-only read must bind every destination before dispatch."""
    if invocation.tool_name not in _URL_BOUNDARY_TOOLS:
        return True
    if invocation.tool_name in {"browser_screenshot", "browser_close"}:
        # The browser adapter resolves the actual session, including implicit defaults.
        return True
    from nullion.task_frames import extract_url_target
    from nullion.search_coverage import public_source_url

    supplied = {public_source_url(target.value) for message in (
        evidence.current_user_message, *evidence.linked_user_messages)
        for token in message.split() if (target := extract_url_target(token, preserve_fragment=True))}
    supplied.discard(None)
    args = invocation.arguments
    if invocation.tool_name == "browser_open" and "url" not in args:
        # Opening the configured browser does not navigate or grant a read.
        return bool(supplied)
    if invocation.tool_name in _SESSION_CAPTURES:
        if "url" in args:
            return invocation.tool_name == "browser_snapshot" and public_source_url(args["url"]) in supplied
        # The adapter resolves the physical session, then checks the URL
        # captured together with the content, including implicit sessions.
        return any(public_source_url(url) in supplied for url in (supplied_sessions or {}).values())
    if invocation.tool_name == "browser_image_collect":
        from nullion.tools import _browser_image_url, _coerce_string_list

        page = args.get("page_url")
        if args.get("html") or (page and public_source_url(page) not in supplied):
            return False
        urls, error = _coerce_string_list(args.get("image_urls"), field="image_urls")
        return not error and bool(page or urls) and all(
            public_source_url(_browser_image_url(url, base_url=page)) in supplied.union(captured_media)
            for url in urls
        )
    if invocation.tool_name == "browser_read_pages":
        from nullion.plugins.browser_plugin.browser_reads import PageReadBatch

        try:
            batch = PageReadBatch.model_validate(args)
        except ValueError:
            return False
        return all(not page.follow_link_text and public_source_url(page.url) in supplied for page in batch.pages)
    if invocation.tool_name == "browser_run_task":
        from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask

        try:
            task = BrowserTask.model_validate(args)
        except ValueError:
            return False
        return task.execution_kind == "read" and all(public_source_url(url) in supplied
                                                     for url in [task.url, *task.read_urls])
    if invocation.tool_name in _DIRECT_URL_READS:
        return public_source_url(args.get("url")) in supplied
    # Without a typed destination, an interactive action could switch sources.
    return False


def _works_on_a_given_file(spec, registered_names):
    """Whether this tool changes a file that exists, such as pdf_edit, and so never makes the same one again."""
    from nullion.tools import tool_definition

    return "input_path" in tool_definition(spec, set(registered_names))["input_schema"].get("required", ())


def _plans_several_files(arguments):
    """Whether this scope request has a goal of its own for each of at least two files."""
    return sum(isinstance(row, Mapping) and row.get("kind") == "artifact"
               for row in arguments.get("required_outcomes") or ()) > 1


class ScopedTurnToolRegistry:
    """Read-through registry view that hides tools not backed by turn evidence."""

    def __init__(
        self,
        delegate,
        *,
        evidence: TurnToolEvidence,
        tool_scope_decision: TurnToolScopeDecision | None = None,
        default_read_tool_names: tuple[str, ...] = (),
    ) -> None:
        self._delegate = delegate
        self._evidence = evidence
        self._captured_media = set()
        self._supplied_sessions: dict[str, str] = {}
        self._default_read_tool_names = frozenset(default_read_tool_names)
        self.turn_tool_scope_decision = tool_scope_decision or TurnToolScopeDecision()
        decision = self.turn_tool_scope_decision
        if decision.source_artifact_delivery_requested and decision.source_artifact_extensions is None:
            decision = replace(decision, source_artifact_extensions=tuple(sorted(_source_delivery_formats(
                delegate, decision.requested_tool_names, decision.required_tool_names, decision.requested_artifact_extensions))))
            self.turn_tool_scope_decision = decision
        if decision.allowed_scheduler_actions and not decision.scheduler_effect_actions:
            decision = replace(decision, scheduler_effect_actions=decision.allowed_scheduler_actions)
            self.turn_tool_scope_decision = decision
        source_extensions = set()
        if decision.requested_tool_names:
            source_extensions = set()
            capture_only_names = set()
            for name in decision.requested_tool_names:
                try:
                    spec = delegate.get_spec(name)
                    source_extensions.update(getattr(spec, "source_artifact_extensions", ()))
                    if getattr(spec, "source_artifact_only", False):
                        capture_only_names.add(name)
                except (AttributeError, KeyError):
                    continue
            if not decision.source_artifact_retrieval_only:
                source_extensions.difference_update(_planned_output_extensions(delegate,
                    (*decision.required_tool_names, *decision.requested_tool_names), decision.requested_artifact_extensions))
            quote = " ".join(decision.source_artifact_request_evidence.split())
            current_text = " ".join(evidence.current_user_message.split())
            capture_requested = decision.source_artifact_delivery_requested and quote and quote in current_text
            trusted = {extension for extension in evidence.requested_extensions
                if not current_text or extension in current_text.lower() or evidence.numbered_option_selected}
            if source_extensions and not capture_requested:
                extensions = tuple(extension for extension in decision.requested_artifact_extensions
                    if extension not in source_extensions or extension in trusted)
                drop_capture_only = capture_only_names if not source_extensions.intersection(extensions) and not decision.required_embedded_media_extensions else set()
                self.turn_tool_scope_decision = replace(decision, requested_artifact_extensions=extensions,
                    requested_tool_names=tuple(name for name in decision.requested_tool_names if name not in drop_capture_only),
                    required_tool_names=tuple(name for name in decision.required_tool_names if name not in drop_capture_only))
        self.source_artifact_extensions = frozenset(source_extensions)
        self._active_connector_read_tools: frozenset[str] | None = None
        self._has_listed_skills: bool | None = None
        # Retry helpers can rebuild a scoped view around a protected registry.
        # Retain that request contract on the view returned to finalization too,
        # not only on the registry used while invoking its tools.
        from nullion.recovery_contract import RequestRecoveryContract
        contract = getattr(delegate, "contract", None)
        if isinstance(contract, RequestRecoveryContract):
            self.turn_tool_scope_decision = contract.bind(self).turn_tool_scope_decision

    def artifact_production_tools(self, extensions: Iterable[str]) -> tuple[str, ...]:
        """Discover exact registered producers, without loading external inventories."""
        from nullion.artifact_production import production_tool_names
        return production_tool_names(self._delegate, extensions)

    def _delegate_tool_names(self) -> set[str]:
        return registry_tool_names(self._delegate)

    def _artifact_scheduler_scope_is_ambiguous(self) -> bool:
        if self.turn_tool_scope_decision.valid:
            return False
        requested_extensions = set(self._evidence.requested_extensions)
        if len(requested_extensions) <= 1:
            return False
        # File-format evidence is a structured request for artifact tools. The
        # mere presence of scheduler tools in the runtime registry is not enough
        # to hide those artifact tools; scheduler mutation/run tools remain gated
        # below unless a typed scope decision asks for them.
        return False

    def _continuation_tool_names_for_exact_tools(
        self,
        tool_names: Iterable[str],
        *,
        available: set[str],
        capability: str,
    ) -> tuple[str, ...]:
        continuations: list[str] = []
        for tool_name in dict.fromkeys(str(name or "").strip() for name in tool_names if str(name or "").strip()):
            try:
                spec = self._delegate.get_spec(tool_name)
            except Exception:
                spec = None
            for continuation in getattr(spec, "continuation_tools", ()) or ():
                continuation_name = str(continuation or "").strip()
                if continuation_name and continuation_name in available:
                    continuation_spec = self._delegate.get_spec(continuation_name)
                    if continuation_spec.side_effect_class == ToolSideEffectClass.READ:
                        continuations.append(continuation_name)
            if capability == "web" and tool_name == "web_search":
                continuations.extend(name for name in ("web_fetch", *_BROWSER_INTERACTION_SCOPE_TOOLS) if name in available)
        return tuple(dict.fromkeys(continuations))

    def can_invoke_tool(self, name: str) -> bool:
        tool_name = str(name or "").strip()
        if tool_name == _SCOPE_REQUEST_TOOL_NAME:
            return True
        mode = self.turn_tool_scope_decision.new_tracking_mode
        if mode in {"live", "clarify"} and tool_name in _NEW_JOB_TOOLS:
            return False
        if mode in {"recurring", "clarify"} and tool_name == "create_live_tracker":
            return False
        if not tool_name or not self._is_allowed_tool_name(tool_name):
            return False
        can_invoke = getattr(self._delegate, "can_invoke_tool", None)
        if callable(can_invoke):
            return bool(can_invoke(tool_name))
        return tool_name in self._delegate_tool_names()

    @staticmethod
    def _definition_tags(definition: dict[str, object]) -> frozenset[str]:
        return frozenset(
            str(tag).strip().lower()
            for tag in (definition.get("capability_tags") or ())
            if str(tag).strip()
        )

    @staticmethod
    def _definition_with_visible_continuations(
        definition: dict[str, object],
        visible_tool_names: frozenset[str],
    ) -> dict[str, object]:
        sanitized = dict(definition)
        raw_continuations = sanitized.get("continuation_tools")
        if isinstance(raw_continuations, str):
            candidates = (raw_continuations,)
        elif isinstance(raw_continuations, (list, tuple, set)):
            candidates = raw_continuations
        else:
            sanitized.pop("continuation_tools", None)
            return sanitized
        tool_name = str(sanitized.get("name") or "").strip()
        continuations = [
            name
            for name in (str(candidate or "").strip() for candidate in candidates)
            if name and name in visible_tool_names and name != tool_name
        ]
        if continuations:
            sanitized["continuation_tools"] = list(dict.fromkeys(continuations))
        else:
            sanitized.pop("continuation_tools", None)
        return sanitized

    _spec_tags = staticmethod(spec_tags)

    def _is_scheduler_tool_name(self, tool_name: str) -> bool:
        if tool_name in _SCHEDULER_TOOLS:
            return True
        try:
            tags = self._spec_tags(self._delegate.get_spec(tool_name))
        except KeyError:
            return False
        # Scheduled execution excludes other tool families too. Only native
        # scheduler names or an adapter's scheduler tag establish membership.
        return "scheduler" in tags

    def _is_connector_tool_name(self, tool_name: str) -> bool:
        if tool_name in _CONNECTOR_TOOLS:
            return True
        try:
            tags = self._spec_tags(self._delegate.get_spec(tool_name))
        except KeyError:
            return False
        return bool(tags.intersection(_CONNECTOR_CAPABILITY_TAGS))

    def _connector_app_id_from_invocation(self, invocation: ToolInvocation) -> str:
        tool_name = str(getattr(invocation, "tool_name", "") or "").strip()
        if tool_name in {"email_search", "email_read", "email_attachment_read", "email_send"}:
            return "google-mail"
        if tool_name in {"calendar_list", "calendar_create", "calendar_update", "calendar_respond", "calendar_delete"}:
            return "google-calendar"
        if tool_name == "connector_request":
            # A directly connected service is one app, whatever the path. Only a gateway's path names the app.
            provider_id = str((invocation.arguments or {}).get("provider_id") or "").strip()
            for provider in _connectors_of_this_person(self):
                if provider["provider_id"] == provider_id and provider.get("app_inventory_kind") == "connected_service":
                    return str(provider["active_app_ids"][0])
            raw_url = invocation.arguments.get("url") if isinstance(invocation.arguments, dict) else None
            if isinstance(raw_url, str) and raw_url.strip():
                try:
                    from urllib.parse import urlparse

                    first_segment = (urlparse(raw_url.strip()).path or "").strip("/").split("/", 1)[0]
                    return _normalize_connector_app_id(first_segment)
                except Exception:
                    return ""
        return ""

    def _is_skill_pack_tool_name(self, tool_name: str) -> bool:
        if tool_name in _SKILL_PACK_TOOLS:
            return True
        try:
            tags = self._spec_tags(self._delegate.get_spec(tool_name))
        except KeyError:
            return False
        return bool(tags.intersection(_SKILL_PACK_CAPABILITY_TAGS))

    def _skills_to_choose_from(self) -> bool:
        """Whether a person wrote or installed skills. The model picks one by its description, in any request."""
        if self._has_listed_skills is None:
            self._has_listed_skills = _has_listed_skills(self)
        return self._has_listed_skills

    def _is_plain_independent_turn(self) -> bool:
        substantive_requested_tool_names = set(
            self.turn_tool_scope_decision.requested_tool_names
        ).difference(_PLAIN_DIRECT_SAFE_READ_TOOLS)
        return not (
            self._evidence.context_linked
            or self._evidence.has_url_target
            or self._evidence.has_attachments
            or self._evidence.has_email_address_target
            or self._evidence.artifact_requested
            or self._evidence.existing_named_artifact_requested
            or self.turn_tool_scope_decision.allow_web_tools
            or self.turn_tool_scope_decision.allow_scheduler_tools
            or self.turn_tool_scope_decision.allow_connector_tools
            or self.turn_tool_scope_decision.allow_skill_pack_tools
            or bool(substantive_requested_tool_names)
            or bool(self.turn_tool_scope_decision.requested_artifact_extensions)
            or bool(self.turn_tool_scope_decision.required_embedded_media_extensions)
        )

    def _requested_names_with_read_continuations(self) -> frozenset[str]:
        selected = tuple(self.turn_tool_scope_decision.requested_tool_names)
        cached = getattr(self, "_read_continuation_cache", None)
        if cached is not None and cached[0] == selected:
            return cached[1]
        names = set(selected)
        # One hop of declared metadata supplies optional read alternatives. This
        # does not make them required, invoke them, or bypass their own gates.
        for name in selected:
            try:
                spec = self._delegate.get_spec(name)
            except (KeyError, AttributeError):
                continue
            for candidate in getattr(spec, "continuation_tools", ()):
                try:
                    continuation = self._delegate.get_spec(candidate)
                except (KeyError, AttributeError):
                    continue
                if continuation.side_effect_class is ToolSideEffectClass.READ:
                    names.add(candidate)
        result = frozenset(names)
        self._read_continuation_cache = (selected, result)
        return result

    def _requested_names_in(self, names: frozenset[str]) -> frozenset[str]:
        return self._requested_names_with_read_continuations().intersection(names)

    def _active_connector_default_read_tools(self) -> frozenset[str]:
        if self._active_connector_read_tools is not None:
            return self._active_connector_read_tools
        read_tools = {
            name
            for name in _connector_structured_tools_from_context(_connectors_of_this_person(self))
            if name in _CONNECTOR_FIRST_CLASS_READ_TOOLS
        }
        self._active_connector_read_tools = frozenset(read_tools)
        return self._active_connector_read_tools

    def _should_collect_embedded_web_media_without_shell(self) -> bool:
        artifact_extensions = set(self.turn_tool_scope_decision.required_embedded_media_extensions)
        if not artifact_extensions.intersection(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS):
            return False
        if "browser_image_collect" not in self._delegate_tool_names():
            return False
        return True

    def _wants_found_pictures(self, delivery_requested, quote, tool_names) -> bool:
        """Whether the plan proves, with the person's own words, that they want pictures from the web as such."""
        quote = " ".join(str(quote or "").split())
        return bool(delivery_requested is True and quote and "browser_image_collect" in tool_names
                    and quote in " ".join(self._evidence.current_user_message.split()))

    def _contextual_browser_screenshot_allowed(self) -> bool:
        return self._evidence.context_linked and self._evidence.has_prior_tool_scope("web")

    def _has_confirmed_connector_source_context(self) -> bool:
        return bool(
            self.turn_tool_scope_decision.connector_source_user_requested
            or (self._evidence.context_linked and self._evidence.has_prior_tool_scope("connector"))
        )

    def _browser_visual_capture_allowed(self, tool_name: str, requested_extensions: set[str]) -> bool:
        trusted_requested_extensions = set(self._evidence.requested_extensions)
        if self._evidence.artifact_requested or self.turn_tool_scope_decision.valid:
            trusted_requested_extensions.update(requested_extensions)
        trusted_embedded_extensions = (
            self.turn_tool_scope_decision.required_embedded_media_extensions
            if self._evidence.artifact_requested or self.turn_tool_scope_decision.valid
            else ()
        )
        if tool_name == "browser_image_collect":
            return self._should_collect_embedded_web_media_without_shell()
        if tool_name == "browser_screenshot":
            return (
                (
                    self.turn_tool_scope_decision.valid
                    and tool_name in (*self.turn_tool_scope_decision.requested_tool_names, *self.turn_tool_scope_decision.required_tool_names)
                    and (tool_name in self.turn_tool_scope_decision.required_tool_names
                        or self._evidence.has_url_target or self._evidence.has_prior_tool_scope("web"))
                )
                or
                _browser_visual_capture_allowed_by_extensions(
                    tool_name,
                    requested_extensions=trusted_requested_extensions,
                    embedded_media_extensions=trusted_embedded_extensions,
                )
                or self._should_collect_embedded_web_media_without_shell()
                or self._contextual_browser_screenshot_allowed()
            )
        return True

    def _scope_request_allows_artifact_tools(
        self,
        *,
        capabilities: Iterable[str],
        artifact_extensions: Iterable[str] = (),
        embedded_media_extensions: Iterable[str],
    ) -> bool:
        capability_set = {str(capability or "").strip().lower() for capability in capabilities}
        existing = self.turn_tool_scope_decision
        return bool(
            self._evidence.artifact_requested
            or self._evidence.has_url_target
            or self._evidence.has_attachments
            or existing.requested_artifact_extensions
            or existing.required_embedded_media_extensions
            or tuple(artifact_extensions)
            or tuple(embedded_media_extensions)
            or capability_set.intersection({"web", "image_generation"})
        )

    def _requires_explicit_scope(self, tool_name: str) -> bool:
        try:
            spec = self._delegate.get_spec(tool_name)
        except (KeyError, AttributeError):
            return False
        return "explicit_scope_only" in getattr(spec, "capability_tags", ())

    def _requires_required_scope(self, tool_name: str) -> bool:
        try:
            spec = self._delegate.get_spec(tool_name)
        except (KeyError, AttributeError):
            return False
        return "required_scope_only" in getattr(spec, "capability_tags", ())

    def _public_read(self, name):
        if not _exact_scope_tools_for_capability("web", (name,)):
            return False
        try:
            spec = self._delegate.get_spec(name)
        except KeyError:
            return False
        return spec.side_effect_class == ToolSideEffectClass.READ and not spec.requires_approval

    def _only_reads(self, name):
        """A program only reaches the tools that this scope allows, so it can only read here too."""
        if name in {_SCOPE_REQUEST_TOOL_NAME, "code_mode"}:
            return True
        try:
            spec = self._delegate.get_spec(name)
        except KeyError:
            return False
        return spec.side_effect_class == ToolSideEffectClass.READ and not spec.requires_approval

    def _named_tool_opens(self, tool_name: str, *, changes_job: bool, answers_beside_change: bool = False,
                          excluded_extensions: Iterable[str] = ()) -> bool:
        """Whether a tool that the plan names opens, whatever the request is about.

        Only what protects the person can refuse it. Jobs and accounts keep their own rules for the declared
        action and the person's own words, and every call still passes the permission check of its tool.
        """
        if self._is_scheduler_tool_name(tool_name) or self._is_connector_tool_name(tool_name):
            return False
        try:
            spec = self._delegate.get_spec(tool_name)
        except KeyError:
            return False
        if tool_name in _LIVE_TRACKING_TOOLS:
            return True  # One request can change jobs, reminders and trackers together.
        formats = set(spec.produced_artifact_extensions)
        if formats and formats.issubset(set(excluded_extensions)):
            return False
        if tool_name == "file_read" and self._evidence.slash_prefixed_literal and not self._evidence.has_attachments:
            return False
        # While a job is set up or started, its own sending, buying and other actions must not happen here too.
        # A question beside it may still need a site opened, where buying and booking ask for a yes of their own.
        return (not changes_job or spec.side_effect_class is ToolSideEffectClass.READ
                or spec.side_effect_class is ToolSideEffectClass.WRITE and bool(
                    formats or answers_beside_change and _exact_scope_tools_for_capability("web", (tool_name,))))

    def _is_allowed_tool_name(self, tool_name: str) -> bool:
        if self.turn_tool_scope_decision.tracking_question_deferred and not self._only_reads(tool_name):
            return False
        if self.turn_tool_scope_decision.public_source_scope == "supplied_only" and tool_name in _UNBOUND_READS:
            return False
        if tool_name == "web_search" and (self.turn_tool_scope_decision.browser_only
                                          or self.turn_tool_scope_decision.public_source_scope == "supplied_only"):
            return False
        if self.turn_tool_scope_decision.evidence_policy == 'retained':
            try:
                spec = self._delegate.get_spec(tool_name)
            except KeyError:
                return False
            if tool_uses_external_observation(spec):
                return False
        # Core execution remains discoverable across capability scopes. The
        # delegate still enforces availability, approval and execution policy.
        if tool_name in _LOCAL_SHELL_TOOLS:
            decision = self.turn_tool_scope_decision
            native_foreground_read = (decision.scheduler_action == "run"
                and _LOCAL_FILE_READ_TOOLS.intersection(decision.required_tool_names))
            return not native_foreground_read or tool_name in decision.requested_tool_names
        if (tool_name in _LOCAL_FILE_TOOLS_BESIDE_SHELL
                and (self._evidence.has_attachments or self._evidence.context_linked)
                and not self.turn_tool_scope_decision.source_artifact_retrieval_only
                and self.turn_tool_scope_decision.scheduler_action not in {"mutate", "run"}):
            # With only the command line in view, a file that was sent is read through it and waits for an approval.
            return True
        if tool_name == "skill_pack_read" and self._skills_to_choose_from():
            return True
        if tool_name in {"chat_history_search", "memory_search"}:
            try:
                spec = self._delegate.get_spec(tool_name)
            except KeyError:
                return False
            return spec.side_effect_class == ToolSideEffectClass.READ and not spec.requires_approval
        if (self._requires_required_scope(tool_name)
                and tool_name not in self.turn_tool_scope_decision.required_tool_names):
            return False
        if (self._requires_explicit_scope(tool_name)
                and tool_name not in self.turn_tool_scope_decision.requested_tool_names
                and tool_name not in self.turn_tool_scope_decision.required_tool_names):
            return False
        requested_extensions = set(self._evidence.requested_extensions).union(
            set(self.turn_tool_scope_decision.requested_artifact_extensions)
        ).union(
            set(self.turn_tool_scope_decision.required_embedded_media_extensions)
        )
        if tool_name == _SCOPE_REQUEST_TOOL_NAME:
            return True
        if tool_name in {"personal_tasks_list", "personal_task_save"}:
            return tool_name in self.turn_tool_scope_decision.requested_tool_names
        if tool_name in _REUSABLE_LOCAL_TOOLS:
            return tool_name in self.turn_tool_scope_decision.requested_tool_names
        if self._artifact_scheduler_scope_is_ambiguous():
            return False
        try:
            producer_spec = self._delegate.get_spec(tool_name)
        except KeyError:
            producer_spec = None
        if (producer_spec is not None and self.turn_tool_scope_decision.source_artifact_delivery_requested
                and not getattr(producer_spec, 'source_artifact_only', False)
                and set(getattr(producer_spec, 'produced_artifact_extensions', ())).intersection(self.turn_tool_scope_decision.source_artifact_extensions or ())
                and tool_name not in self.turn_tool_scope_decision.required_tool_names):
            return False
        if tool_name in self.turn_tool_scope_decision.named_tool_names and self._named_tool_opens(
                tool_name, changes_job=self.turn_tool_scope_decision.scheduler_action in {"run", "mutate"},
                answers_beside_change=self.turn_tool_scope_decision.answers_beside_change,
                excluded_extensions=self.turn_tool_scope_decision.excluded_artifact_extensions):
            return not (self.turn_tool_scope_decision.source_artifact_retrieval_only
                        and tool_name in (_STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS | _LOCAL_SHELL_TOOLS))
        if (producer_spec is not None and getattr(producer_spec, "produced_artifact_extensions", ())
                and producer_spec.side_effect_class is ToolSideEffectClass.WRITE
                and not producer_spec.source_artifact_only
                and not self._is_connector_tool_name(tool_name)
                and requested_extensions.intersection(producer_spec.produced_artifact_extensions)
                and tool_name in self.turn_tool_scope_decision.requested_tool_names):
            return not self.turn_tool_scope_decision.source_artifact_retrieval_only
        if tool_name in _SOURCE_MEDIA_TOOLS and not (
            self._evidence.has_attachments or self._evidence.context_linked
        ):
            return False
        if (
            tool_name == "file_write"
            and tool_name not in self.turn_tool_scope_decision.requested_tool_names
            and requested_extensions
            and not set(requested_extensions).intersection(_TEXT_WRITE_EXTENSIONS)
            and any(extension not in _TEXT_WRITE_EXTENSIONS for extension in requested_extensions)
        ):
            return False
        if tool_name in _LOCAL_SHELL_TOOLS and self._should_collect_embedded_web_media_without_shell():
            return False
        if tool_name in _BROWSER_VISUAL_CAPTURE_TOOLS and not self._browser_visual_capture_allowed(
            tool_name,
            requested_extensions,
        ):
            return False
        scheduler_action = str(self.turn_tool_scope_decision.scheduler_action or "").strip().lower()
        requested_tool_names = set(self._requested_names_with_read_continuations())
        if (self.turn_tool_scope_decision.source_artifact_retrieval_only
                and tool_name in (_STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS | _LOCAL_SHELL_TOOLS)):
            return False
        if (tool_name in _LOCAL_FILE_READ_TOOLS and tool_name in requested_tool_names
                and self.turn_tool_scope_decision.source_artifact_delivery_requested):
            return True
        if (self.turn_tool_scope_decision.source_artifact_delivery_requested
                and tool_name in (_STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS)
                and tool_name not in requested_tool_names):
            return False
        if tool_name in {"delete_cron", "delete_reminder"} and tool_name not in requested_tool_names:
            return False
        is_scheduler_tool = self._is_scheduler_tool_name(tool_name)
        if tool_name in requested_tool_names:
            spec = self._delegate.get_spec(tool_name)
            if (spec.side_effect_class is ToolSideEffectClass.READ
                    and 'scheduler_inventory' in spec.capability_tags):
                return True
        if (
            tool_name in _LOCAL_FILE_MUTATION_TOOLS
            and tool_name not in requested_tool_names
            and not (
                tool_name == "file_write"
                and requested_extensions.intersection(_TEXT_WRITE_EXTENSIONS)
            )
        ):
            return False
        if (scheduler_action == "mutate" and not is_scheduler_tool
                and not ((self.turn_tool_scope_decision.answers_beside_change
                          or tool_name in self.turn_tool_scope_decision.named_tool_names)
                         and self._read_names((tool_name,)))):
            return tool_name in {"file_read", "file_search", "workspace_summary"} and self._evidence.has_attachments
        if (
            self._evidence.artifact_requested
            and tool_name in {"file_read", "file_search", "workspace_summary"}
            and not (
                self._evidence.has_attachments
                or self._evidence.context_linked
                or self._evidence.slash_prefixed_literal
                or self._evidence.existing_named_artifact_requested
            )
        ):
            if (
                tool_name in requested_tool_names
                and (
                    tool_name in self.turn_tool_scope_decision.required_tool_names
                    or
                    self._evidence.has_url_target
                    or self.turn_tool_scope_decision.allow_web_tools
                )
            ):
                return True
            return False
        if scheduler_action in {"inspect", "run"} and not is_scheduler_tool and tool_name not in requested_tool_names:
            allowed_by_other_scope = (
                (tool_name in _URL_BOUNDARY_TOOLS and (self._evidence.has_url_target or self.turn_tool_scope_decision.allow_web_tools))
                or (self._is_skill_pack_tool_name(tool_name) and self.turn_tool_scope_decision.allow_skill_pack_tools)
                or (self._is_connector_tool_name(tool_name) and self.turn_tool_scope_decision.allow_connector_tools)
                or (
                    tool_name in _CONVERSATION_HISTORY_TOOLS
                    and self._evidence.context_linked
                    and (
                        self._evidence.saved_history_available
                        or self._evidence.has_prior_tool_scope("conversation_history")
                    )
                )
            )
            if not allowed_by_other_scope:
                return False
        if is_scheduler_tool:
            effects = self.turn_tool_scope_decision.allowed_scheduler_actions
            if effects and (
                (tool_name in _SCHEDULER_MUTATE_TOOLS and "mutate" not in effects)
                or (tool_name in _SCHEDULER_RUN_TOOLS and "run" not in effects)
            ):
                return False
            allowed_scheduler_tools = _scheduler_tools_allowed_for_action(
                scheduler_action
            )
            requested_scheduler_tools = self._requested_names_in(_SCHEDULER_TOOLS).intersection(
                allowed_scheduler_tools
            )
            if requested_scheduler_tools:
                return tool_name in set(_scheduler_tools_with_required_read_scope(requested_scheduler_tools))
            if allowed_scheduler_tools:
                return tool_name in allowed_scheduler_tools
            if self._evidence.context_linked and self._evidence.has_prior_tool_scope("scheduler"):
                return tool_name in _SCHEDULER_READ_TOOLS
            return False
        if self._is_connector_tool_name(tool_name):
            requested_connector_tools = self._requested_names_in(_CONNECTOR_TYPED_TOOLS)
            if not self._has_confirmed_connector_source_context():
                return False
            if tool_name in _CONNECTOR_TOOLS and tool_name in requested_tool_names:
                return self.turn_tool_scope_decision.allow_connector_tools
            if (
                tool_name == "email_read"
                and not self._evidence.context_linked
                and "email_search" not in requested_connector_tools
            ):
                return False
            if requested_connector_tools:
                if not self.turn_tool_scope_decision.allow_connector_tools:
                    return False
                if (
                    tool_name == "email_read"
                    and "email_search" in requested_connector_tools
                    and "email_read" in self._active_connector_default_read_tools()
                ):
                    return True
                return tool_name in requested_connector_tools
            if self.turn_tool_scope_decision.allow_connector_tools:
                return False
            return self._evidence.context_linked and self._evidence.has_prior_tool_scope("connector")
        if self._is_skill_pack_tool_name(tool_name):
            return self.turn_tool_scope_decision.allow_skill_pack_tools or (
                self._evidence.context_linked
                and (
                    self._evidence.has_prior_tool_scope("skill_pack")
                    or self._evidence.has_prior_tool_scope("connector")
                    or self.turn_tool_scope_decision.allow_connector_tools
                )
            )
        if tool_name in _CONVERSATION_HISTORY_TOOLS:
            if tool_name in _MEMORY_CHANGES:
                return tool_name in requested_tool_names
            return (
                tool_name in requested_tool_names
                or (
                    self._evidence.saved_history_available
                    and bool(requested_tool_names.intersection({"file_search", "file_read"}))
                )
                or (
                    self._evidence.context_linked
                    and (
                        self._evidence.saved_history_available
                        or self._evidence.has_prior_tool_scope("conversation_history")
                    )
                )
            )
        if tool_name in {"market_quote", "weather_forecast", "image_generate"}:
            return tool_name in requested_tool_names or (
                tool_name in _PLAIN_DIRECT_SAFE_READ_TOOLS and tool_name in self._default_read_tool_names)
        if tool_name in {"web_search", "browser_read_pages"} and (
                tool_name in requested_tool_names or tool_name in self._default_read_tool_names):
            spec = self._delegate.get_spec(tool_name)
            return spec.side_effect_class is ToolSideEffectClass.READ and not spec.requires_approval
        if tool_name == "file_read" and self._evidence.slash_prefixed_literal and not self._evidence.has_attachments:
            return False
        try:
            discovery_spec = self._delegate.get_spec(tool_name)
        except (KeyError, AttributeError):
            discovery_spec = None
        if (discovery_spec is not None and discovery_spec.side_effect_class is ToolSideEffectClass.READ
                and "public_source_discovery" in discovery_spec.capability_tags):
            # A URL or selected web scope authorizes discovery as an optional
            # read alternative. An empty exact-tool selection must not hide it
            # on linked source amendments. Invocation still enforces consent.
            return bool(tool_name in requested_tool_names or (
                self.turn_tool_scope_decision.requested_outcome != "generated_media"
                and (self._evidence.has_url_target or self.turn_tool_scope_decision.allow_web_tools)))
        if tool_name in _URL_BOUNDARY_TOOLS:
            if (
                tool_name == "browser_navigate"
                and self._evidence.has_url_target
                and self.turn_tool_scope_decision.web_action == "open_url"
            ):
                return True
            if (
                tool_name == "browser_screenshot"
                and self._evidence.has_url_target
                and ".png" in requested_extensions
            ):
                return True
            if tool_name == "browser_screenshot" and self._contextual_browser_screenshot_allowed():
                return True
            if (
                self._should_collect_embedded_web_media_without_shell()
                and tool_name in {"browser_image_collect", "web_fetch", *_DEFAULT_WEB_SCOPE_TOOLS}
            ):
                return True
            requested_url_tools = self._requested_names_in(_URL_BOUNDARY_TOOLS)
            if requested_url_tools:
                if not (
                    self._evidence.has_url_target
                    or self.turn_tool_scope_decision.allow_web_tools
                    or self._should_collect_embedded_web_media_without_shell()
                ):
                    return False
                if (
                    "browser_image_collect" in requested_url_tools
                    and self._should_collect_embedded_web_media_without_shell()
                    and tool_name in _DEFAULT_WEB_SCOPE_TOOLS
                    ):
                        return True
                return tool_name in requested_url_tools
            if tool_name not in _DEFAULT_WEB_SCOPE_TOOLS:
                return False
            if (
                str(self.turn_tool_scope_decision.web_action or "").strip().lower() == "open_url"
                and not self.turn_tool_scope_decision.requested_tool_names
            ):
                return (
                    tool_name in _OPEN_URL_SCOPE_TOOLS
                    and (self._evidence.has_url_target or self.turn_tool_scope_decision.allow_web_tools)
                )
            return self._evidence.has_url_target or self.turn_tool_scope_decision.allow_web_tools
        if tool_name in {"pdf_create", "pdf_edit"}:
            return bool(requested_extensions.intersection(_PDF_EXTENSIONS))
        if tool_name == "presentation_create":
            return bool(requested_extensions.intersection(_PRESENTATION_EXTENSIONS))
        if tool_name == "spreadsheet_create":
            if requested_extensions.intersection({".csv", ".tsv"}) and tool_name in requested_tool_names:
                return True
            return bool(requested_extensions.intersection(_SPREADSHEET_EXTENSIONS))
        if tool_name == "document_create":
            return bool(requested_extensions.intersection(_DOCUMENT_EXTENSIONS) or (
                tool_name in requested_tool_names
                and requested_extensions.intersection({".pdf", ".html", ".htm"})))
        if tool_name in _LOCAL_SHELL_TOOLS:
            return tool_name in requested_tool_names
        if tool_name in requested_tool_names and not self._is_connector_tool_name(tool_name):
            return True
        if self._evidence.artifact_requested:
            if tool_name == "file_write":
                return bool(requested_extensions.intersection(_TEXT_WRITE_EXTENSIONS))
            return False
        if self._evidence.context_linked:
            return False
        if self._is_plain_independent_turn():
            return tool_name == _SCOPE_REQUEST_TOOL_NAME
        # Registered tools may belong to a dynamically installed family. Their
        # presence is discovery metadata, not a request to perform writes.
        try:
            spec = self._delegate.get_spec(tool_name)
        except KeyError:
            return False
        if spec.side_effect_class != ToolSideEffectClass.READ:
            return tool_name in requested_tool_names
        return True

    def _scope_request_spec(self):
        # Both fields refer to the same current, invocable catalogue. A restricted
        # caller (including a scheduled job) need only narrow it once.
        names = sorted(self._delegate_tool_names() - {_SCOPE_REQUEST_TOOL_NAME})
        restricted = self.turn_tool_scope_decision.public_source_scope == "supplied_only"
        if restricted:
            names = [name for name in names if name not in _UNBOUND_READS and name != "web_search"]
        schema = dict(_SCOPE_REQUEST_TOOL_SPEC.input_schema)
        properties = dict(schema["properties"])
        if restricted or (self.turn_tool_scope_decision.browser_only and "browser_read_pages" not in names):
            properties.pop("initial_public_search", None)
        if restricted or self._evidence.has_url_target or "browser_read_pages" not in names:
            properties.pop("initial_public_pages", None)
            properties.pop("backup_public_pages", None)
            properties.pop("named_site_search_pages", None)
        if not (self._evidence.context_linked and self._evidence.retained_read_available):
            properties.pop("evidence_policy", None)
            properties.pop("retained_receipt_ids", None)
        for key in ("tool_names", "required_tool_names"):
            field = dict(properties[key])
            field["items"] = ({"$ref": "#/properties/tool_names/items"} if key == "required_tool_names"
                              else {"type": "string", **({"enum": names} if names else {})})
            if not names:
                field["maxItems"] = 0
            properties[key] = field
        from nullion.search_coverage import supplied_listing_urls
        if len(supplied_listing_urls(self._evidence.current_user_message)) != 1:
            properties.pop("listing_snapshot", None)
        if "web_search" in names and "browser_read_pages" in names:
            properties["browser_only"] = {
                "type": "boolean",
                "description": "Set true when the user requires browser-only discovery. Excludes search APIs for this request.",
            }
        if self._evidence.has_url_target and "browser_read_pages" in names:
            properties["public_source_scope"] = {
                "type": "string", "enum": ["follow_links", "listed_items", "supplied_only"],
                "description": "Use follow_links to start at a supplied page and navigate or interact with it. "
                               "A read-only task may still need forms or controls to reveal information. "
                               "Use browser_only for browser-only navigation. "
                               "listed_items: compare the items on a supplied listing. Keep its membership and "
                               "listing-specific values fixed. Read it first, then use public sources for missing "
                               "attributes of those same items. A supplied listing fixes which items, not where to "
                               "check missing facts. Use supplied_only only for an explicit restriction to the "
                               "supplied page contents. It disables interaction and further navigation. "
                               "Omit for unrelated tasks.",
            }
        if not self.turn_tool_scope_decision.allow_web_tools:
            properties.pop("browser_action_confirmation", None)
            properties.pop("browser_details_question", None)
        properties["required_outcomes"] = saved_link_decision(
            properties["required_outcomes"], required=self._evidence.saved_context_available)
        schema["properties"] = properties
        # An optional field is left out, and then a refused search has nowhere else to go.
        if "initial_public_search" in properties:
            schema["required"] = [*schema["required"], *(
                key for key in ("backup_public_pages", "named_site_search_pages") if key in properties)]
        description = _SCOPE_REQUEST_TOOL_SPEC.description
        if "public_source_scope" in properties:
            description += (" Set public_source_scope=listed_items for comparisons of listed items, even when "
                            "the listing is specified. For traversal select public_source_scope=follow_links and open the linked "
                            "destination before citing it. Only an explicit evidence restriction overrides this.")
        if not restricted and owner_private_chat(self):
            description = source_guide(names) + description
        return replace(_SCOPE_REQUEST_TOOL_SPEC, input_schema=schema, description=description)

    def _scoped_spec(self, spec):
        if spec.name != "browser_run_task" or self.turn_tool_scope_decision.public_source_scope != "supplied_only":
            return spec
        # Project the existing dispatch contract for every consumer, including
        # Code Mode's describe_tool. Keep approval and permission metadata intact.
        schema = dict(spec.input_schema or {})
        fields = dict(schema.get("properties") or {})
        for field in ("interaction_reason", "user_input", "max_steps", "fills_cart"):
            fields.pop(field, None)
        fields["execution_kind"] = {"type": "string", "enum": ["read"], "default": "read"}
        return replace(spec, input_schema={**schema, "properties": fields},
                       description="Read the supplied page contents at their original URLs. "
                                   "This scope cannot follow links or interact with controls.")

    def get_spec(self, name: str):
        if name == _SCOPE_REQUEST_TOOL_NAME:
            return self._scope_request_spec()
        if not self.can_invoke_tool(name):
            raise KeyError(f"Unknown tool: {name}")
        return self._scoped_spec(self._delegate.get_spec(name))

    def list_specs(self) -> list[object]:
        specs = [
            self._scoped_spec(spec)
            for spec in self._delegate.list_specs()
            if str(getattr(spec, "name", "")) != _SCOPE_REQUEST_TOOL_NAME
            and self.can_invoke_tool(str(getattr(spec, "name", "") or ""))
        ]
        if self._is_allowed_tool_name(_SCOPE_REQUEST_TOOL_NAME):
            specs.insert(0, self._scope_request_spec())
        return list({spec.name: spec for spec in specs}.values())

    def tool_definition_names(self) -> set[str]:
        names = {name for name in self._delegate_tool_names()
                 if name != _SCOPE_REQUEST_TOOL_NAME and self.can_invoke_tool(name)}
        if self._is_allowed_tool_name(_SCOPE_REQUEST_TOOL_NAME):
            names.add(_SCOPE_REQUEST_TOOL_NAME)
        return names

    def list_tool_definitions(self, *args, include=None, **kwargs) -> list[dict[str, object]]:
        visible = self.tool_definition_names()
        if include is not None:
            visible.intersection_update(include)
        definitions = project_tool_definitions(self._delegate, visible - {_SCOPE_REQUEST_TOOL_NAME}, *args, **kwargs)
        if self.turn_tool_scope_decision.public_source_scope == "supplied_only" and "browser_run_task" in visible:
            scoped = self.get_spec("browser_run_task")
            definitions = [
                dict(row, description=scoped.description, input_schema=scoped.input_schema)
                if row["name"] == scoped.name else row for row in definitions
            ]
        if _SCOPE_REQUEST_TOOL_NAME in visible:
            scope_spec = self._scope_request_spec()
            definitions.insert(
                0,
                {
                    "name": _SCOPE_REQUEST_TOOL_SPEC.name,
                    "description": scope_spec.description,
                    "input_schema": scope_spec.input_schema,
                    "capability_tags": list(_SCOPE_REQUEST_TOOL_SPEC.capability_tags),
                    "side_effect_class": _SCOPE_REQUEST_TOOL_SPEC.side_effect_class.value,
                    "risk_level": _SCOPE_REQUEST_TOOL_SPEC.risk_level.value,
                    "requires_approval": False,
                },
            )
        definitions = list({definition['name']: definition for definition in definitions}.values())
        visible_tool_names = frozenset(str(definition.get("name") or "") for definition in definitions)
        return [
            self._definition_with_visible_continuations(definition, visible_tool_names)
            for definition in definitions
        ]

    def _has_public_reading_part(self, arguments: Mapping[str, object]) -> bool:
        """Whether the plan reads public pages now, alone or beside other work.

        A scheduled run plans its own reads. What a job will read later is part of its instructions, not of this turn.
        """
        if only_reads_public_pages(arguments):
            return True
        if (not reads_public_pages(arguments)
                or getattr(self._delegate, "scheduled_task_execution_registry", False)):
            return False
        changes = arguments.get("scheduler_action") in ("run", "mutate") or {
            "scheduler_run", "scheduler_mutate"}.intersection(map(_normalize_scope_capability, arguments["capabilities"]))
        return not changes or self._answers_beside_change(arguments)

    def _answers_beside_change(self, arguments: Mapping[str, object]) -> bool:
        """Whether the plan also holds a goal that is no change, such as the weather besides a reminder."""
        return self.turn_tool_scope_decision.answers_beside_change or any(
            isinstance(row, Mapping) and row.get("kind", "fact") in {"fact", "source_link", "listed_link", "read_coverage"}
            and row.get("required") is not False for row in arguments.get("required_outcomes") or ())

    def _read_names(self, names: Iterable[str]) -> tuple[str, ...]:
        registered = {spec.name: spec for spec in self._delegate.list_specs()}
        return tuple(name for name in names
                     if name in registered and registered[name].side_effect_class is ToolSideEffectClass.READ)

    def _tool_names_for_scope_request(self, arguments: dict[str, object]) -> tuple[str, ...]:
        raw_capabilities = arguments.get("capabilities")
        capabilities = tuple(
            dict.fromkeys(
                _normalize_scope_capability(value)
                for value in (raw_capabilities if isinstance(raw_capabilities, list) else ())
                if _normalize_scope_capability(value)
            )
        )
        explicit_scheduler_action = str(arguments.get("scheduler_action") or "").strip().lower()
        if explicit_scheduler_action in {"inspect", "run", "mutate"}:
            scheduler_capability = {
                "inspect": "scheduler_read",
                "run": "scheduler_run",
                "mutate": "scheduler_mutate",
            }[explicit_scheduler_action]
            capabilities = tuple(
                dict.fromkeys(
                    [
                        *(
                            capability
                            for capability in capabilities
                            if capability not in {"scheduler_read", "scheduler_run", "scheduler_mutate"}
                        ),
                        scheduler_capability,
                    ]
                )
            )
        exact_tool_names = _explicit_scope_tool_names(arguments)
        scheduler_scope_must_stay_read_only = (
            self._evidence.has_prior_tool_scope("scheduler_mutate")
            and set(capabilities).intersection({"scheduler_run", "scheduler_mutate"})
        )
        if scheduler_scope_must_stay_read_only:
            capabilities = tuple(
                dict.fromkeys(
                    [
                        *(
                            capability
                            for capability in capabilities
                            if capability not in {"scheduler_run", "scheduler_mutate"}
                        ),
                        "scheduler_read",
                    ]
                )
            )
            exact_tool_names = _filter_scheduler_requested_tool_names_for_action(exact_tool_names, "inspect")
        embedded_media_extensions = _validated_scope_request_embedded_media_extensions(arguments)
        validated_artifact_extensions = list(
            _validated_artifact_extensions(arguments.get("artifact_extensions"))
        )
        requested_artifact_extensions = (
            *validated_artifact_extensions,
            *(
                extension
                for extension in embedded_media_extensions
                if extension not in validated_artifact_extensions
            ),
        )
        artifact_scope_allowed = self._scope_request_allows_artifact_tools(
            capabilities=capabilities,
            artifact_extensions=requested_artifact_extensions,
            embedded_media_extensions=embedded_media_extensions,
        )
        if not artifact_scope_allowed:
            requested_artifact_extensions = ()
        source_quote = " ".join(str(arguments.get("source_artifact_request_evidence") or "").split())
        source_delivery_requested = (
            arguments.get("source_artifact_delivery_requested") is True
            and bool(source_quote)
            and source_quote in " ".join(self._evidence.current_user_message.split())
        )
        local_file_write_tools_requested = bool(
            set(exact_tool_names).intersection({"archive_create", "file_patch", "file_write"})
        )
        if (
            "local_files" in capabilities
            and set(exact_tool_names).intersection(_LOCAL_FILE_LISTING_TOOLS)
            and not self._evidence.artifact_requested
            and not self._evidence.has_attachments
            and not self._evidence.has_url_target
            and not embedded_media_extensions
            and not source_delivery_requested
            and not local_file_write_tools_requested
        ):
            requested_artifact_extensions = ()
        local_file_listing_without_artifact_request = (
            "local_files" in capabilities
            and not self._evidence.artifact_requested
            and not self._evidence.has_attachments
            and not self._evidence.has_url_target
            and not requested_artifact_extensions
            and not embedded_media_extensions
            and not local_file_write_tools_requested
            and not source_delivery_requested
        )
        requested: list[str] = []
        available = self._delegate_tool_names()
        if "live_tracking" in capabilities:
            # A prepared observation may use an installed dedicated read tool.
            # Keep exact selection available on clarification follow-ups too;
            # normal connector and boundary checks still apply in can_invoke_tool.
            from nullion.live_tracking import observation_read_candidates, repeatable_observation_spec

            for name in exact_tool_names:
                if name not in available:
                    continue
                spec = self._delegate.get_spec(name)
                if repeatable_observation_spec(spec):
                    requested.append(name)
                # Use the selected adapter's own nearby reads. The scheduler
                # itself grants neither source access nor additional writes.
                requested.extend(candidate for candidate in observation_read_candidates(spec, self._delegate)
                                 if candidate in available)
        requested.extend(name for name in exact_tool_names if name in _CONVERSATION_HISTORY_TOOLS and name in available)
        raw_connector_app_ids = arguments.get("connector_app_ids")
        requested_connector_app_ids = _unique_connector_app_ids(
            raw_connector_app_ids if isinstance(raw_connector_app_ids, list) else ()
        )
        connector_specific_exact_tools = set(exact_tool_names).intersection(
            (_CONNECTOR_TYPED_TOOLS - _CONNECTOR_TOOLS) | _CONNECTOR_FIRST_CLASS_WRITE_TOOLS
        )
        generic_connector_scope_requested = (
            bool(arguments.get("source_user_requested"))
            and "connector" in capabilities
            and not requested_connector_app_ids
            and not connector_specific_exact_tools
        )
        generic_single_connector_source_selected = False
        if generic_connector_scope_requested:
            active_app_ids = _active_connector_app_ids_from_context(_connectors_of_this_person(self))
            generic_single_connector_source_selected = len(active_app_ids) == 1
        source_request_has_selected_target = bool(
            requested_connector_app_ids
            or connector_specific_exact_tools
            or self._evidence.numbered_option_selected
            or generic_single_connector_source_selected
        )
        connector_source_user_requested = (
            (bool(arguments.get("source_user_requested")) and source_request_has_selected_target)
            or (self._evidence.context_linked and self._evidence.has_prior_tool_scope("connector"))
            or self.turn_tool_scope_decision.connector_source_user_requested
        )
        connector_account_workflow = connector_source_user_requested and (
            "connector" in capabilities or self.turn_tool_scope_decision.connector_source_user_requested
        )
        scheduler_mutation_scope = "scheduler_mutate" in capabilities
        scheduler_run_scope = "scheduler_run" in capabilities
        if scheduler_run_scope:
            requested_artifact_extensions = ()
            embedded_media_extensions = ()
        suppress_web_artifact_shell = (
            bool(set(requested_artifact_extensions).intersection(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS))
            and "browser_image_collect" in available
            and (self._evidence.has_url_target or "web" in capabilities or self.turn_tool_scope_decision.allow_web_tools)
        )
        for capability in capabilities:
            if scheduler_run_scope and capability not in {"scheduler_run", "scheduler_read"}:
                # The job owns its own account and browser reads. Retain only
                # explicitly selected foreground reads of the named capability.
                for name in _exact_scope_tools_for_capability(capability, exact_tool_names):
                    if name not in available:
                        continue
                    spec = self._delegate.get_spec(name)
                    if spec.side_effect_class is ToolSideEffectClass.READ and (
                            name in _LOCAL_FILE_READ_TOOLS
                            or capability == "connector"
                            or capability in _DIRECT_PUBLIC_READ_CAPABILITY_TAGS and capability in spec.capability_tags):
                        requested.append(name)
                continue
            if scheduler_mutation_scope and capability not in {"scheduler_mutate", "scheduler_read"}:
                if self._answers_beside_change(arguments):
                    # Not a tool of the future job: the same request also asks for an answer now.
                    requested.extend(self._read_names(self._tool_names_for_scope_request(
                        {**arguments, "capabilities": [capability], "scheduler_action": "none"})))
                    continue
                if capability == "connector":
                    # The person's own words are still checked before an account read opens.
                    requested.extend(self._read_names(_exact_scope_tools_for_capability(capability, exact_tool_names)))
                if capability == "local_files" and self._evidence.has_attachments:
                    requested.extend(["file_read", "file_search", "workspace_summary"])
                continue
            if capability == "local_files":
                requested.extend(sorted(_LOCAL_FILE_READ_TOOLS))
                exact_local_tools = _exact_scope_tools_for_capability(capability, exact_tool_names)
                if local_file_listing_without_artifact_request:
                    exact_local_tools = tuple(
                        tool_name for tool_name in exact_local_tools if tool_name not in _STRUCTURED_ARTIFACT_TOOLS
                    )
                requested.extend(exact_local_tools)
                for extension in requested_artifact_extensions:
                    requested.extend(_ARTIFACT_EXTENSION_TOOLS.get(extension, ()))
                continue
            if capability == "local_shell" and (
                (suppress_web_artifact_shell and not set(exact_tool_names).intersection(_LOCAL_SHELL_TOOLS))
                or connector_account_workflow
                or "connector" in capabilities
            ):
                continue
            exact_for_capability = _exact_scope_tools_for_capability(capability, exact_tool_names)
            if exact_for_capability:
                exact_available = tuple(tool_name for tool_name in exact_for_capability if tool_name in available)
                if exact_available:
                    if capability in {"scheduler_run", "scheduler_mutate"}:
                        requested.extend(_scheduler_tools_with_required_read_scope(exact_available))
                    else:
                        requested.extend(exact_available)
                        requested.extend(
                            self._continuation_tool_names_for_exact_tools(
                                exact_available,
                                available=available,
                                capability=capability,
                            )
                        )
                    if capability == "web" and any(
                        tool_name.startswith("browser_") for tool_name in exact_available
                    ):
                        requested.extend(_BROWSER_INTERACTION_SCOPE_TOOLS)
                        if self._contextual_browser_screenshot_allowed():
                            requested.append("browser_screenshot")
                    continue
            if capability == "web":
                requested.extend(["web_search", "file_download", "web_fetch", *_BROWSER_INTERACTION_SCOPE_TOOLS])
                if self._contextual_browser_screenshot_allowed():
                    requested.append("browser_screenshot")
            elif capability == "live_tracking":
                requested.append("list_live_trackers")
            elif capability == "settings":
                requested.append("settings_read")
            elif capability == "scheduler_read":
                requested.extend(sorted(_SCHEDULER_READ_TOOLS))
            elif capability == "scheduler_run":
                requested.extend(sorted(_SCHEDULER_READ_TOOLS | _SCHEDULER_RUN_TOOLS))
            elif capability == "scheduler_mutate":
                requested.extend(
                    [
                        "list_crons",
                        "list_reminders",
                        "create_cron",
                        "update_cron",
                        "toggle_cron",
                        "set_reminder",
                        "update_reminder",
                    ]
                )
            elif capability == "connector":
                if not connector_source_user_requested:
                    continue
                if exact_for_capability:
                    requested.extend(exact_for_capability)
                else:
                    requested.extend(sorted(_CONNECTOR_TOOLS | _SKILL_PACK_TOOLS))
            elif capability == "skill_pack":
                requested.extend(sorted(_SKILL_PACK_TOOLS))
            elif capability == "conversation_history":
                requested.extend(sorted(_CONVERSATION_HISTORY_TOOLS - _MEMORY_CHANGES))
            elif capability == "personal_tasks":
                requested.append("personal_tasks_list")
            elif capability == "weather":
                requested.append("weather_forecast")
            elif capability == "market_data":
                requested.append("market_quote")
            elif capability == "image_generation":
                # Without an image model the local renderer can still draw.
                requested.append("image_generate" if "image_generate" in available else "image_render")
            elif capability == "local_files":
                requested.extend(sorted(_LOCAL_FILE_TOOLS | _ARCHIVE_TOOLS))
                for extension in requested_artifact_extensions:
                    requested.extend(_ARTIFACT_EXTENSION_TOOLS.get(extension, ()))
            elif capability == "local_shell":
                requested.extend(sorted(_LOCAL_SHELL_TOOLS))
            elif capability == "local_tools":
                requested.extend(sorted((_REUSABLE_LOCAL_TOOLS - {"local_tool_save"}) | _LOCAL_SHELL_TOOLS))
        if not scheduler_mutation_scope:
            for extension in requested_artifact_extensions:
                requested.extend(_ARTIFACT_EXTENSION_TOOLS.get(extension, ()))
        web_media_artifact_extensions = set(requested_artifact_extensions).intersection(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS)
        if (
            not scheduler_mutation_scope
            and web_media_artifact_extensions
            and "browser_image_collect" in available
            and (self._evidence.has_url_target or "web" in capabilities or self.turn_tool_scope_decision.allow_web_tools)
        ):
            requested.append("browser_image_collect")
            requested.extend(_BROWSER_INTERACTION_SCOPE_TOOLS)
            requested.append("file_download")
            requested.append("web_fetch")
            requested = [tool_name for tool_name in requested
                         if tool_name not in _LOCAL_SHELL_TOOLS or tool_name in exact_tool_names]
        if (
            not scheduler_mutation_scope
            and ".png" in set(requested_artifact_extensions)
            and "browser_screenshot" in available
            and (self._evidence.has_url_target or "web" in capabilities or self.turn_tool_scope_decision.allow_web_tools)
        ):
            requested.append("browser_screenshot")
            requested.extend(_BROWSER_INTERACTION_SCOPE_TOOLS)
            requested.append("file_download")
            requested.append("web_fetch")
            requested = [tool_name for tool_name in requested
                         if tool_name not in _LOCAL_SHELL_TOOLS or tool_name in exact_tool_names]
        if (
            requested_artifact_extensions
            and "file_write" not in exact_tool_names
            and not set(requested_artifact_extensions).intersection(_TEXT_WRITE_EXTENSIONS)
            and any(extension not in _TEXT_WRITE_EXTENSIONS for extension in requested_artifact_extensions)
        ):
            requested = [tool_name for tool_name in requested if tool_name != "file_write"]
        if _dedicated_artifact_tool_names_for_extensions(
            requested_artifact_extensions,
            available_tools=available,
        ):
            requested = [tool_name for tool_name in requested
                         if tool_name not in _LOCAL_SHELL_TOOLS or tool_name in exact_tool_names]
        if local_file_listing_without_artifact_request:
            requested = [
                tool_name
                for tool_name in requested
                if tool_name not in {"archive_create", "file_patch", "file_write"}
            ]
        if not artifact_scope_allowed:
            requested = [tool_name for tool_name in requested if tool_name not in _STRUCTURED_ARTIFACT_TOOLS]
        if (
            "local_files" in capabilities
            and "terminal_exec" in available
            and not scheduler_mutation_scope
            and (not scheduler_run_scope or "terminal_exec" in exact_tool_names)
            and not connector_account_workflow
            and "connector" not in capabilities
            and not requested_artifact_extensions
            and not embedded_media_extensions
        ):
            requested.append("terminal_exec")
        if set(requested).intersection({"file_search", "file_read"}):
            requested.extend(sorted((_CONVERSATION_HISTORY_TOOLS - _MEMORY_CHANGES).intersection(available)))
        source_formats = (set(self.turn_tool_scope_decision.source_artifact_extensions or ())
            if self.turn_tool_scope_decision.source_artifact_delivery_requested else
            _source_delivery_formats(self._delegate, exact_tool_names, tuple(arguments.get('required_tool_names') or ()), requested_artifact_extensions))
        new_format_writer = self.turn_tool_scope_decision.source_artifact_delivery_requested and any(spec.name in exact_tool_names and not spec.source_artifact_only
            and set(spec.produced_artifact_extensions).intersection(set(requested_artifact_extensions)-source_formats)
            for spec in self._delegate.list_specs()) if source_delivery_requested else False
        if source_delivery_requested and not new_format_writer and set(capabilities).issubset({"conversation_history", "local_files"}):
            # A typed retrieval plan needs reads, not automatically enabled
            # artifact producers merely because it names a desired extension.
            requested = [name for name in requested
                         if name not in (_STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS)]
            requested.extend(sorted(_LOCAL_FILE_READ_TOOLS | (_CONVERSATION_HISTORY_TOOLS - _MEMORY_CHANGES)))
        # Optional adapter tools can be selected by registered identity without
        # relying on a hardcoded family/name table. Their normal side-effect,
        # account-source and permission checks still apply below and at invoke.
        production_names = set(self.artifact_production_tools(requested_artifact_extensions))
        from nullion.browser_capture_contract import capture_only_scope
        capture_selection = capture_only_scope(replace(self.turn_tool_scope_decision, valid=True,
            requested_tool_names=exact_tool_names,
            required_tool_names=tuple(arguments.get("required_tool_names") or ()),
            requested_artifact_extensions=tuple(requested_artifact_extensions)))
        if artifact_scope_allowed and not source_delivery_requested and not scheduler_mutation_scope and not capture_selection:
            requested.extend(sorted(production_names))
        changes_job = (scheduler_mutation_scope or scheduler_run_scope
                       or self.turn_tool_scope_decision.scheduler_action in {"run", "mutate"})
        requested.extend(name for name in exact_tool_names if name in available and self._named_tool_opens(
            name, changes_job=changes_job, answers_beside_change=self._answers_beside_change(arguments)))
        # A scheduler label does not establish its persisted resource kind.
        # Once an inventory read is selected, expose related read inventories
        # by native metadata without loading their records or enabling writes.
        inventory_tag = 'scheduler_inventory'
        if _scheduler_inventory_read_selection(self._delegate, exact_tool_names or requested):
            requested.extend(name for name in available
                if inventory_tag in self._delegate.get_spec(name).capability_tags
                and self._delegate.get_spec(name).side_effect_class is ToolSideEffectClass.READ)
        explicitly_selected = set(exact_tool_names).union(self.turn_tool_scope_decision.requested_tool_names,
            self.turn_tool_scope_decision.required_tool_names)
        requested = _with_local_artifact_companion_tools(requested, available_tools=available)
        return tuple(name for name in requested
                     if not self._requires_explicit_scope(name) or name in explicitly_selected)

    def _required_tool_names_for_scope_request(
        self,
        arguments: dict[str, object],
        available_tools: Iterable[str],
    ) -> tuple[str, ...]:
        available = set(available_tools)
        exact_tool_names = _explicit_scope_tool_names(arguments)
        raw_required_tool_names = arguments.get("required_tool_names")
        explicit_required_tool_names = {
            str(value or "").strip()
            for value in (
                raw_required_tool_names if isinstance(raw_required_tool_names, list) else ()
            )
            if str(value or "").strip()
        }
        embedded_media_extensions = _validated_scope_request_embedded_media_extensions(arguments)
        validated_artifact_extensions = list(
            _validated_artifact_extensions(arguments.get("artifact_extensions"))
        )
        requested_artifact_extensions = (
            *validated_artifact_extensions,
            *(
                extension
                for extension in embedded_media_extensions
                if extension not in validated_artifact_extensions
            ),
        )
        dedicated_artifact_tools = _dedicated_artifact_tool_names_for_extensions(
            requested_artifact_extensions,
            available_tools=available,
        )
        connector_write_tools = [
            tool_name for tool_name in exact_tool_names if tool_name in _CONNECTOR_FIRST_CLASS_WRITE_TOOLS
        ]
        implicit_required_candidates = _SCOPE_ACTION_REQUIRED_TOOL_CANDIDATES | (
            _CONNECTOR_FIRST_CLASS_WRITE_TOOLS if len(connector_write_tools) == 1 else frozenset()
        )
        return tuple(
            tool_name
            for tool_name in exact_tool_names
            if (
                tool_name in implicit_required_candidates
                or (
                    tool_name in explicit_required_tool_names
                    and (tool_name in _SCOPE_REQUIRED_TOOL_CANDIDATES
                         or (tool_name == "list_crons"
                             and arguments.get("direct_read_complete_request") is True
                             and arguments.get("scheduler_action") == "inspect"
                             and tool_name in available)
                         or (tool_name in available and (self._requires_required_scope(tool_name)
                             or (self._delegate.get_spec(tool_name).side_effect_class is ToolSideEffectClass.WRITE
                                 and not self._delegate.get_spec(tool_name).source_artifact_only
                                 and self._delegate.get_spec(tool_name).produced_artifact_extensions))))
                )
            )
            and (tool_name not in _LOCAL_SHELL_TOOLS or not dedicated_artifact_tools
                 or tool_name in explicit_required_tool_names)
        )

    @staticmethod
    def _required_web_entry_tool_for_scope(
        tool_names: Iterable[str],
        required_tool_names: Iterable[str],
        selected_tool_names: Iterable[str] = (),
        *,
        has_prepared_tab: bool = False,
    ) -> tuple[str, ...]:
        """Require one callable public-web entry point when web scope is selected.

        The capability itself is typed model output. Once selected, it must not
        silently degrade into weather/market-only work while claiming that web
        research was part of the completed request.
        """

        available = {str(name or "").strip() for name in tool_names if str(name or "").strip()}
        required = {
            str(name or "").strip()
            for name in required_tool_names
            if str(name or "").strip()
        }
        web_source_tools = {"web_fetch", "file_download", "browser_read_pages", "browser_discover_urls",
                            "browser_navigate", "browser_open", "browser_run_task", "browser_preview_links"}
        # A browser lifecycle action is not a research request. Selecting its
        # capability must not invent a navigation requirement.
        if required.intersection({"browser_close"}):
            return ()
        if required.intersection(web_source_tools):
            return ()
        selected = available.intersection(selected_tool_names)
        selected_sources = selected.intersection(web_source_tools)
        if selected_sources:
            available = selected_sources
        elif "browser_screenshot" in selected or selected.intersection(_BROWSER_INTERACTION_SCOPE_TOOLS):
            # Session tools such as snapshots and DOM reads need an open page.
            # A batch read does not provide the session those tools will use.
            if has_prepared_tab:
                return ()
            for candidate in ("browser_navigate", "browser_open"):
                if candidate in available:
                    return (candidate,)
        for candidate in ("web_fetch", "browser_read_pages", "browser_navigate", "browser_open", "browser_run_task", "browser_discover_urls", "browser_preview_links"):
            if candidate in available:
                return (candidate,)
        return ("file_download",) if "file_download" in selected_sources else ()

    def _safe_connector_read_tools_for_active_sources(
        self,
        active_connector_providers: Iterable[object],
    ) -> tuple[str, ...]:
        available = self._delegate_tool_names()
        structured_tools = _connector_structured_tools_from_context(active_connector_providers)
        return tuple(
            sorted(
                tool_name
                for tool_name in structured_tools.intersection(_CONNECTOR_FIRST_CLASS_READ_TOOLS)
                if tool_name in available
            )
        )

    def _amended_scope(self, *, tool_scope_decision, delegate=None):
        """Only a scope change within this turn inherits its authorized page media."""
        amended = ScopedTurnToolRegistry(self._delegate if delegate is None else delegate,
                                         evidence=self._evidence, tool_scope_decision=tool_scope_decision)
        amended._asked_for_tracked_fact = getattr(self, "_asked_for_tracked_fact", False)
        if (self.turn_tool_scope_decision.public_source_scope == "supplied_only"
                and tool_scope_decision.public_source_scope == "supplied_only"):
            amended._captured_media.update(self._captured_media)
            amended._supplied_sessions.update(self._supplied_sessions)
        return amended

    def _names_a_website(self, arguments):
        """Whether the user or the plan says on which website the worker has to do its task."""
        return self._evidence.has_url_target or any(arguments.get(key) for key in (
            "browser_only", "named_site_search_pages", "site_values", "browser_action_confirmation"))

    def _pages_come_before_the_worker(self, arguments):
        """Whether a plan gives the website worker several open parts and names no website.

        The worker does one task on one website. Pages answer such parts together, and the worker follows once for what
        they leave open. That second plan carries the parts as values for the site.
        """
        rows = arguments.get("required_outcomes") or ()
        return ("browser_run_task" in (arguments.get("required_tool_names") or ())
                and not self._names_a_website(arguments) and not self._evidence.has_attachments
                and not any(arguments.get(key) for key in ("initial_public_search", "initial_public_pages"))
                and {_normalize_scope_capability(name) for name in arguments.get("capabilities") or ()} <= {"web", "weather"}
                and all(isinstance(row, Mapping) and row.get("kind", "fact") in {"fact", "source_link", "listed_link"} for row in rows)
                and sum(row.get("kind", "fact") == "fact" for row in rows) > 1)

    def _read_pages_instead_of_worker(self, arguments):
        """Give a plan the page reader in the place of the website worker."""
        if "browser_read_pages" not in {spec.name for spec in self._delegate.list_specs()}:
            return
        for key in ("tool_names", "required_tool_names"):
            names = [name for name in arguments.get(key) or () if name != "browser_run_task"]
            arguments[key] = list(dict.fromkeys([*names, "browser_read_pages"]))

    def _tracking_details_missing(self, mode, names, quote):
        """Whether a plan sets up new tracking without words of the user for how long to watch or when to repeat."""
        settled, evidence = self.turn_tool_scope_decision, self._evidence
        quote = " ".join(str(quote or "").split()).casefold()
        return (mode in {"live", "recurring"} and settled.tracking_answer is None
                and settled.new_tracking_mode not in {"live", "recurring"}
                and {name for name in names if not self._only_reads(name)}.intersection(
                    _LIVE_TRACKING_TOOLS | _SCHEDULER_MUTATE_TOOLS) <= {"create_live_tracker", "create_cron"}
                and not (quote and any(quote in " ".join(text.split()).casefold()
                                       for text in (evidence.current_user_message, *evidence.linked_user_messages))))

    def with_tracking_answer(self, answer):
        """Carry the user's answer to our tracking question; a picked mode is settled."""
        decision = self.turn_tool_scope_decision
        mode = answer.get("tracking_mode") or (
            "unspecified" if decision.tracking_mode == "clarify" else decision.tracking_mode)
        return self._amended_scope(tool_scope_decision=replace(decision, tracking_answer=dict(answer), tracking_mode=mode))

    def apply_scope_request(self, invocation: ToolInvocation) -> tuple[ToolResult, "ScopedTurnToolRegistry"]:
        from nullion.plan_repair import readable_scope
        from nullion.request_outcomes import outcome_only_scope_receipt
        args = invocation.arguments
        if (readable := readable_scope(args)) is not args:
            args = readable
            invocation = replace(invocation, arguments=args)
        if args.get("source_choice_requested") is True:
            # This scope is a question for the user. Handle it before any
            # planner defaults, scheduler effects, or artifact widening.
            choice_scope_valid = (
                set(args.get("capabilities") or ()) == {"connector"} and not _explicit_scope_tool_names(args)
                and args.get("source_user_requested") is not True and not args.get("connector_app_ids")
                and args.get("scheduler_action") in (None, "none")
                and args.get("tracking_mode") in (None, "unspecified")
            )
            if not choice_scope_valid or not _source_quote_is_verified(
                    self._evidence, args.get("source_choice_evidence"), submitted_only=True):
                reason = "source_choice_evidence_required" if choice_scope_valid else "source_choice_scope_invalid"
                return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                    "reason": reason, "executed": False, "suppress_activity": True,
                    "recovery": {"kind": "correct_arguments", "retry_tool_name": "request_tool_scope",
                        "approval_bypass": False,
                        "instruction": "If the user asked to choose before reading, request only connector metadata "
                                       "and quote that wording in source_choice_evidence. If they already selected "
                                       "a source, request its exact read tool with source_user_requested and "
                                       "source_evidence. If ambiguous, use ordinary connector metadata discovery."},
                }, error="A choice before reading needs a metadata-only scope and evidence from the current request."), self
            providers = _connectors_of_this_person(self)
            source_tools = self._safe_connector_read_tools_for_active_sources(providers)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "scope_requested": True, "capabilities": ["connector"], "available_tools": [],
                "available_sources": _connector_read_source_summaries(providers, available_tool_names=source_tools),
                "source_choice_requested": True, "source_selection_required": True, "suppress_activity": True,
            }), self
        if (receipt := outcome_only_scope_receipt(
                invocation, research_effort=self.turn_tool_scope_decision.research_effort,
                active_public_research=self.turn_tool_scope_decision.web_action == "live_research")) is not None:
            return receipt, self
        packaging = (invocation.flow_context or {}).get("artifact_packaging_request")
        prepare = getattr(self._delegate, "prepare_artifact_packaging", None)
        if isinstance(packaging, dict) and callable(prepare):
            delegate = prepare(packaging)
            if delegate is not self._delegate:
                return self._amended_scope(delegate=delegate,
                    tool_scope_decision=self.turn_tool_scope_decision).apply_scope_request(invocation)
        web_named_only = "web" not in {_normalize_scope_capability(value) for value in args.get("capabilities") or ()
                                       if isinstance(value, str)}
        if (with_families := _with_named_families(args)) is not args:
            invocation = replace(invocation, arguments=with_families)
        if (self._evidence.has_email_address_target and not invocation.arguments.get("source_evidence")
                and set(_explicit_scope_tool_names(invocation.arguments)) & _CONNECTOR_TYPED_TOOLS == {"email_send"}):
            # The person typed the address to write to. Sending still needs its own approval.
            invocation = replace(invocation, arguments={**invocation.arguments, "source_user_requested": True,
                                                        "source_evidence": self._evidence.current_user_message})
        scope_arguments = dict(invocation.arguments)
        # The offered schema has more than one name for public web access. Every
        # later comparison uses the canonical one, or a plan that names the
        # alias would lose its own search queries.
        if {_normalize_scope_capability(value) for value in scope_arguments.get("capabilities") or ()
                if isinstance(value, str)} == {"web"}:
            scope_arguments["capabilities"] = ["web"]
            invocation = replace(invocation, arguments=scope_arguments)
            scope_arguments = dict(scope_arguments)
        source_scope = self.turn_tool_scope_decision.public_source_scope
        if self._evidence.has_url_target and source_scope != "supplied_only":
            requested = scope_arguments.get("public_source_scope")
            # follow_links uses ordinary discovery within any existing listing.
            if requested in ("supplied_only", "listed_items"):
                source_scope = requested
        public_part = self._has_public_reading_part(scope_arguments)
        if source_scope != "supplied_only" and public_part:
            others = [name for name in scope_arguments.get("required_tool_names") or ()
                      if not only_reads_public_pages(scope_arguments) and isinstance(name, str)
                      and not _exact_scope_tools_for_capability("web", (name,))]
            scope_arguments = _with_site_worker(scope_arguments, self._delegate_tool_names())
            if others:
                # The worker replaces the web tools, never what another part of the request needs.
                scope_arguments["required_tool_names"] = list(dict.fromkeys(
                    [*scope_arguments["required_tool_names"], *others]))
            invocation = replace(invocation, arguments=scope_arguments)
            scope_arguments = dict(scope_arguments)
        if "own_page_read" in _explicit_scope_tool_names(scope_arguments):
            scope_arguments = _with_own_page_alone(scope_arguments)
            invocation = replace(invocation, arguments=scope_arguments)
        browser_only = self.turn_tool_scope_decision.browser_only or scope_arguments.get("browser_only") is True
        selected = _explicit_scope_tool_names(scope_arguments)
        # Some models repeat the exact tool IDs in the capability field.
        # Resolve a read family only for registered tools with verified evidence.
        declared = scope_arguments.get("capabilities")
        if (selected and isinstance(declared, list) and all(isinstance(v, str) for v in declared)
                and set(declared) == set(selected)
                and set(selected).issubset(_CONNECTOR_FIRST_CLASS_READ_TOOLS)
                and scope_arguments.get("source_user_requested") is True
                and _source_quote_is_verified(self._evidence, scope_arguments.get("source_evidence"), submitted_only=True)
                and set(selected).issubset(self._delegate_tool_names())
                and all(self._delegate.get_spec(name).side_effect_class is ToolSideEffectClass.READ
                        for name in selected)):
            scope_arguments["capabilities"] = ["connector"]
            invocation = replace(invocation, arguments=scope_arguments)
        public_reader = (public_part
            and "browser_read_pages" in self._delegate_tool_names()
            and (reader := self._delegate.get_spec("browser_read_pages")).side_effect_class is ToolSideEffectClass.READ
            and not reader.requires_approval)
        item_reader = public_reader and any(isinstance(row, Mapping) and row.get("itemized")
                                            for row in scope_arguments.get("required_outcomes") or ())
        # Longer research goes on after its first pages, so only lists keep one planned round there.
        planned_search = item_reader or public_reader and (
            scope_arguments.get("research_effort", self.turn_tool_scope_decision.research_effort) in ("focused", "standard"))
        # A read-only public list needs one batch reader with or without
        # an API. Do not turn individual discovery steps into requirements.
        browser_discovery = ((browser_only or "web_search" not in self._delegate_tool_names())
            and not source_scope and not self._evidence.has_url_target)
        batch_read = (item_reader and (source_scope == "supplied_only" or browser_discovery)
                      and _batch_item_read(scope_arguments, self.turn_tool_scope_decision, selected))
        if batch_read:
            scope_arguments.update(tool_names=["browser_read_pages"], required_tool_names=["browser_read_pages"])
        elif item_reader and "browser_run_task" in selected and "browser_read_pages" not in selected:
            scope_arguments["tool_names"] = [*scope_arguments.get("tool_names", ()), "browser_read_pages"]
        if browser_only or source_scope == "supplied_only":
            for key in ("tool_names", "required_tool_names"):
                scope_arguments[key] = [name for name in scope_arguments.get(key, ()) if name != "web_search"]
            if not (planned_search and browser_discovery):
                scope_arguments.pop("initial_public_search", None)
        elif (item_reader and (source_scope == "listed_items" or (
                    not source_scope and not self._evidence.has_url_target
                    and scope_arguments.get("evidence_policy", "fresh") == "fresh"
                    and not scope_arguments.get("listing_snapshot")))
                    and "browser_read_pages" in _explicit_scope_tool_names(scope_arguments)
                    and "web_search" in self._delegate_tool_names()
                    and (search := self._delegate.get_spec("web_search")).side_effect_class is ToolSideEffectClass.READ
                    and not search.requires_approval
                    and any(isinstance(row, Mapping) and isinstance(plan := row.get("itemized"), Mapping)
                            and (source_scope or plan.get("allow_alternative_items")
                                 or scope_arguments.get("initial_public_search"))
                            and not plan.get("item_sources") and not plan.get("one_item_per_explicit_url")
                            for row in scope_arguments.get("required_outcomes") or ())):
            scope_arguments["tool_names"] = list(dict.fromkeys([*scope_arguments.get("tool_names", ()), "web_search"]))
        existing_capture = self.turn_tool_scope_decision
        if existing_capture.browser_capture_extent == "full_page":
            # Discovery of supporting tools cannot discard the selected final
            # extent of this same request. A new user turn gets a new decision.
            scope_arguments["browser_capture_extent"] = existing_capture.browser_capture_extent
            scope_arguments["browser_capture_request_evidence"] = existing_capture.browser_capture_request_evidence
        capture_quote = ' '.join(str(existing_capture.source_artifact_request_evidence or '').split())
        if (existing_capture.source_artifact_delivery_requested and capture_quote
                and capture_quote in ' '.join(self._evidence.current_user_message.split())):
            # Discovery cannot turn an established source-delivery contract
            # into generation merely by resetting a boolean on the same turn.
            # Initial mixed source/generated plans retain their named writers;
            # a new format can still be added without fabricating the source.
            requested = set(scope_arguments.get('tool_names') or ()) | set(scope_arguments.get('required_tool_names') or ())
            # Broad discovery can expose helpers; only required named writers
            # establish a pre-existing mixed generation plan.
            old_names = set(existing_capture.required_tool_names)
            specs = self._delegate.list_specs()
            source_formats = set(existing_capture.source_artifact_extensions or ())
            incompatible = [spec.name for spec in specs
                if spec.name in requested-old_names and not getattr(spec,'source_artifact_only',False)
                and not _works_on_a_given_file(spec, self._delegate_tool_names())
                and source_formats.intersection(getattr(spec,'produced_artifact_extensions',()))
                and not (_plans_several_files(scope_arguments) and set(spec.produced_artifact_extensions).intersection(
                    self._evidence.existing_named_artifact_extensions))]
            if incompatible:
                return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
                    'reason':'source_artifact_generation_conflict','executed':False,'suppress_activity':True,
                    'recovery':{'kind':'correct_arguments','retry_tool_name':'request_tool_scope','approval_bypass':False,
                        'instruction':'Preserve the selected source files/captures. Use the existing source retrieval or capture tools; do not generate replacements.'}},
                    error='The current request requires original source artifacts, not newly generated replacements.'), self
            scope_arguments['source_artifact_delivery_requested'] = True
            scope_arguments['source_artifact_request_evidence'] = existing_capture.source_artifact_request_evidence
        mode = scope_arguments.get("tracking_mode", self.turn_tool_scope_decision.new_tracking_mode)
        if mode not in {"unspecified", "live", "recurring", "clarify"}:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"reason":"invalid_tracking_mode"}), self
        answer = self.turn_tool_scope_decision.tracking_answer
        if answer is not None and mode == "clarify":
            # A picked mode is settled. Words may be an answer, so ask the planner once to check.
            if not (picked := answer.get("tracking_mode")):
                once = self._amended_scope(tool_scope_decision=replace(
                    self.turn_tool_scope_decision, tracking_answer=None))
                return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                    "reason": "tracking_question_just_asked", "executed": False,
                    "message": "The previous turn asked this tracking question. If the current message answers it, set "
                               "tracking_mode to live or recurring from that answer and ask only for a detail that is "
                               "still missing. If it does not, answer the message, or request clarify again. "
                               "Never guess a choice."}), once
            mode = scope_arguments["tracking_mode"] = picked
        requested_names = set(_explicit_scope_tool_names(scope_arguments))
        deferred = self.turn_tool_scope_decision.tracking_question_deferred
        waits = _LIVE_TRACKING_TOOLS | _SCHEDULER_MUTATE_TOOLS | _SCHEDULER_RUN_TOOLS
        waiting_ids = []
        if deferred and (mode != "unspecified" or requested_names.intersection(waits)):
            reads = {name for name in requested_names if self._only_reads(name)} - waits
            if not reads:
                return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                    "reason": "tracking_question_deferred", "executed": False,
                    "message": TRACKING_QUESTION_WAITS}), self
            # What the answer needs is opened now. The rest of this plan waits for the person's choice.
            for key in ("tool_names", "required_tool_names"):
                scope_arguments[key] = [name for name in scope_arguments.get(key) or () if name in reads]
            scope_arguments["capabilities"] = sorted(
                {_normalize_scope_capability(value) for value in scope_arguments.get("capabilities") or ()}
                - {"live_tracking", "scheduler_mutate"})
            if scope_arguments.get("scheduler_action") != "inspect":
                scope_arguments["scheduler_action"] = "none"
            scope_arguments.pop("scheduler_effect_actions", None)
            if isinstance(rows := scope_arguments.get("required_outcomes"), list):
                if _only_tracking_changes(name for name in requested_names if not self._only_reads(name)):
                    waiting_ids = [row["id"] for row in rows if isinstance(row, Mapping)
                                   and row.get("kind") == "action" and isinstance(row.get("id"), str)]
                scope_arguments["required_outcomes"] = [
                    row for row in rows if not (isinstance(row, Mapping) and row.get("kind") == "action")]
            mode, requested_names = "unspecified", reads
            scope_arguments["tracking_mode"] = mode
            invocation = replace(invocation, arguments=scope_arguments)
        if mode == 'clarify' and 'tracking_mode' not in scope_arguments:
            # A later structured creation plan can resolve an earlier choice.
            # Visibility never grants consent or performs the mutation, and an
            # explicit clarify decision or conflicting plan still waits.
            available = self._delegate_tool_names()
            selected_modes = {selected for name, selected in (
                ('create_live_tracker', 'live'), ('create_cron', 'recurring'))
                if name in requested_names and name in available}
            if len(selected_modes) == 1:
                return self.apply_scope_request(ToolInvocation(
                    invocation.invocation_id, invocation.tool_name, invocation.principal_id,
                    {**scope_arguments, 'tracking_mode': selected_modes.pop()},
                    capsule_id=invocation.capsule_id, flow_context=invocation.flow_context))
        # Reading one inventory does not establish the kind of a named task.
        # A selected live mutation does establish that operation's resource kind.
        if mode == "unspecified" and requested_names.intersection(_LIVE_TRACKING_TOOLS - {'list_live_trackers'}):
            mode = "live"
        prior = self.turn_tool_scope_decision
        new_mode = _new_tracking_mode(mode, requested_names, answer)
        # A change of a saved tracker named with a new job waits for that job. A plan of its own opens it now.
        waits_for_job = (requested_names & _SAVED_TRACKER_CHANGES - set(prior.requested_tool_names)
                         if "create_cron" in requested_names and new_mode != "live" else set())
        if waits_for_job:
            mode = scope_arguments["tracking_mode"] = new_mode
            requested_names -= waits_for_job
            for key in ("tool_names", "required_tool_names"):
                scope_arguments[key] = [name for name in scope_arguments.get(key) or () if name not in waits_for_job]
        # The parts that only need a read are answered before the user chooses
        # a monitoring mode. Never widen a clarification to a write.
        # A plan can call tracking settled although the user never said how long or when. The answer comes first then too.
        defer_tracking = False
        # A task on a named website needs the worker, which could not run while the question waits.
        unsettled = (self._tracking_details_missing(mode, requested_names, scope_arguments.get("tracking_details_quote"))
                     and not ("browser_run_task" in requested_names and self._names_a_website(scope_arguments)))
        if mode == "clarify" or unsettled:
            capabilities = {_normalize_scope_capability(c) for c in scope_arguments.get("capabilities", ())}
            declarations = scope_arguments.get("required_outcomes") or ()
            tracking_tools = TRACKING_SETUP_TOOLS
            reads = {name for name in requested_names if self._only_reads(name)} - tracking_tools
            # Steps on a website wait for the answer too.
            waiting = tracking_tools.union(_exact_scope_tools_for_capability("web", tuple(requested_names)))
            capabilities -= {"live_tracking", "scheduler_mutate"}
            if (reads and capabilities and requested_names <= reads | waiting
                    and scope_arguments.get("scheduler_action") in (None, "none", "mutate") and declarations
                    and all(isinstance(row, Mapping)
                            and row.get("kind", "fact") in {"fact", "source_link", "listed_link", "action"}
                            for row in declarations)
                    and len({row["id"] for row in declarations if isinstance(row.get("id"), str)}) == len(declarations)
                    and any(row.get("kind", "fact") == "fact" for row in declarations)):
                facts = {row.get("id") for row in declarations if row.get("kind", "fact") == "fact"}
                if scope_arguments.get("tracked_fact_id") not in facts and not getattr(self, "_asked_for_tracked_fact", False):
                    self._asked_for_tracked_fact = True
                    return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                        "reason": "tracked_fact_missing", "executed": False, "suppress_activity": True,
                        "recovery": {"kind": "correct_arguments", "retry_tool_name": "request_tool_scope",
                            "approval_bypass": False,
                            "instruction": "Tracking is set up after the user chose how. Send the same plan again and let the "
                                           "answer show how the watched thing stands today: a required fact outcome for it, its "
                                           "read tool in tool_names, required_tool_names and capabilities, and its id in "
                                           "tracked_fact_id. If a planned fact already states it, name that one."},
                    }, error="The answer comes before tracking, so the plan needs the watched thing as a fact to read now."), self
                # Narrow only the selected tools. The ordinary web scope still
                # enforces registration, source restrictions and permissions.
                mode = "unspecified"
                defer_tracking = True
                scope_arguments["capabilities"] = sorted(capabilities)
                scope_arguments.pop("scheduler_action", None)
                for key in ("tool_names", "required_tool_names"):
                    if key in scope_arguments:
                        scope_arguments[key] = [n for n in scope_arguments[key] if n in reads]
                if "browser_run_task" in requested_names and "web" in capabilities:
                    self._read_pages_instead_of_worker(scope_arguments)
                invocation = replace(invocation, arguments=scope_arguments)
        if self._pages_come_before_the_worker(scope_arguments):
            self._read_pages_instead_of_worker(scope_arguments)
            invocation = replace(invocation, arguments=scope_arguments)
        if mode == "clarify":
            from nullion.live_tracking_tools import tracking_mode_clarification
            decision = replace(self.turn_tool_scope_decision, tracking_mode="clarify", scheduler_action="none",
                scheduler_effect_actions=(), required_tool_names=(), valid=True)
            widened = self._amended_scope(tool_scope_decision=decision)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                **tracking_mode_clarification(), "tracking_mode":"clarify", "available_tools":[], "suppress_activity":True}), widened
        saved_job_actions = bool(requested_names.intersection(_SAVED_JOB_ACTIONS))
        watches_live = _new_tracking_mode(mode, requested_names, answer) == "live"
        if watches_live and prior.scheduler_action != "none":
            # A plan for a live tracker replaces the new job that an earlier plan of this request chose.
            # What that plan does with saved jobs and reminders stays.
            keeps_jobs = saved_job_actions or bool(_SAVED_JOB_ACTIONS.intersection(prior.required_tool_names))
            dropped = _NEW_JOB_TOOLS if keeps_jobs else _SCHEDULER_TOOLS
            cleared = replace(prior, **({} if keeps_jobs else {"scheduler_action": "none", "scheduler_effect_actions": ()}),
                requested_tool_names=tuple(n for n in prior.requested_tool_names if n not in dropped),
                required_tool_names=tuple(n for n in prior.required_tool_names if n not in dropped))
        else:
            cleared = prior
        if cleared != prior:
            scope_arguments["tracking_mode"] = "live"
            reset = self._amended_scope(tool_scope_decision=cleared)
            return reset.apply_scope_request(ToolInvocation(invocation.invocation_id, invocation.tool_name,
                invocation.principal_id, scope_arguments, capsule_id=invocation.capsule_id,
                flow_context=invocation.flow_context))
        if mode == "live":
            scope_arguments["capabilities"] = [*scope_arguments.get("capabilities", ()), "live_tracking"]
        if watches_live:
            if not saved_job_actions:
                scope_arguments["capabilities"] = [
                    c for c in scope_arguments["capabilities"] if c not in {"scheduler_mutate", "scheduler_run"}]
                scope_arguments.pop("scheduler_action", None)
            for key in ("tool_names", "required_tool_names"):
                scope_arguments[key] = [n for n in scope_arguments.get(key, ()) if n not in _NEW_JOB_TOOLS]
        allowed_actions = self.turn_tool_scope_decision.allowed_scheduler_actions
        capabilities = set(scope_arguments.get("capabilities") or ())
        names = set(scope_arguments.get("tool_names") or ()).union(scope_arguments.get("required_tool_names") or ())
        requested_actions = set()
        action = scope_arguments.get("scheduler_action")
        if action in {"inspect", "run", "mutate"}:
            requested_actions.add(action)
        if "scheduler_mutate" in capabilities or names.intersection(_SCHEDULER_MUTATE_TOOLS):
            requested_actions.add("mutate")
        if "scheduler_run" in capabilities or "run_cron" in names:
            requested_actions.add("run")
        flow_facts = invocation.flow_context or {}
        planned_goals, nothing_read = flow_facts.get("_correctable_action_goals"), flow_facts.get("_nothing_read_yet") is True
        action_goals = None if planned_goals is None else set(planned_goals).union(
            _declared_action_goals(scope_arguments.get("required_outcomes")) if nothing_read else ())
        wanted = requested_actions - {"inspect"}
        if allowed_actions and requested_actions.difference(allowed_actions):
            # The first choice didn't fit the plan's own goal. With one goal the right action takes its place. With several, a
            # change joins a start, which then waits for it. A start is never added to a change, because it would run the old version.
            if action_goals and len(wanted) == 1 and (len(action_goals) == 1 or "mutate" in wanted or "mutate" not in allowed_actions):
                kept = allowed_actions if len(action_goals) > 1 else ("inspect",)
                corrected = self._amended_scope(tool_scope_decision=replace(self.turn_tool_scope_decision,
                    scheduler_effect_actions=tuple(dict.fromkeys((*kept, *wanted)))))
                result, widened = corrected.apply_scope_request(invocation)
                return result, widened if result.status == "completed" else self
            return ToolResult(invocation.invocation_id, invocation.tool_name, "denied", {
                "reason": "turn_effect_not_authorized",
                "allowed_scheduler_actions": list(allowed_actions),
                "requested_scheduler_actions": sorted(requested_actions),
                "suppress_activity": True,
                **({"recovery": {"kind": "correct_arguments", "approval_bypass": False, "instruction":
                    _ACTION_NEEDS_A_YES if action_goals is None else _ACTION_IS_PLANNED_OTHERWISE if action_goals
                    else _ACTION_NEEDS_A_GOAL}}
                   if "_correctable_action_goals" in flow_facts else {}),
            }, error="Tool discovery cannot expand this turn's declared scheduler actions."), self
        # A tool's incidental captures are not output requirements. Validate the
        # model's delivery decision against the current request, using tool
        # metadata rather than vendor names or language-specific intent rules.
        requested_names = set(scope_arguments.get("tool_names") or ()).union(self._tool_names_for_scope_request(scope_arguments))
        source_extensions = {
            extension
            for spec in self._delegate.list_specs()
            if spec.name in requested_names
            for extension in getattr(spec, "source_artifact_extensions", ())
        }
        if not self.turn_tool_scope_decision.source_artifact_retrieval_only:
            source_extensions.difference_update(_planned_output_extensions(
                self._delegate, requested_names,
                _validated_artifact_extensions(scope_arguments.get("artifact_extensions"))))
        source_delivery_flag = scope_arguments.get("source_artifact_delivery_requested", self.turn_tool_scope_decision.source_artifact_delivery_requested)
        request_quote = " ".join(str(scope_arguments.get("source_artifact_request_evidence") or self.turn_tool_scope_decision.source_artifact_request_evidence).split())
        request_text = " ".join(self._evidence.current_user_message.split())
        source_delivery_requested = bool(
            source_delivery_flag is True
            and request_quote and request_quote in request_text
        )
        trusted_extensions = {extension for extension in self._evidence.requested_extensions
            if not request_text or extension in request_text.lower() or self._evidence.numbered_option_selected}
        if scope_arguments.get("source_artifact_delivery_requested") is False:
            trusted_extensions.difference_update(source_extensions)
        disallowed_source_extensions = source_extensions - trusted_extensions if not source_delivery_requested else set()
        explicit_names = _explicit_scope_tool_names(scope_arguments)
        wants_found_pictures = self._wants_found_pictures(source_delivery_requested, request_quote, explicit_names)
        if wants_found_pictures:
            # A found picture keeps its own format, so one that only the plan names would hold it back.
            formats = {spec.name: {*spec.source_artifact_extensions, *spec.produced_artifact_extensions}
                       for spec in self._delegate.list_specs() if spec.name in explicit_names}
            disallowed_source_extensions = formats.pop("browser_image_collect", set()) - trusted_extensions - {
                extension for name, others in formats.items() if name != "browser_screenshot" for extension in others}
        if disallowed_source_extensions:
            scope_arguments["artifact_extensions"] = [
                extension for extension in _validated_artifact_extensions(scope_arguments.get("artifact_extensions"))
                if extension not in disallowed_source_extensions
            ]
        # Beside found pictures, a screenshot is only a step on the way.
        if (source_delivery_requested and not wants_found_pictures and "browser_screenshot" in explicit_names
                and not _validated_artifact_extensions(scope_arguments.get("artifact_extensions"))
                and ".png" not in _validated_artifact_extensions(scope_arguments.get("excluded_artifact_extensions"))):
            # The native screenshot tool has one output format. Bind it from
            # the verified source-delivery plan before the capture is produced.
            scope_arguments["artifact_extensions"] = [".png"]
        explicit_artifact_extensions = _validated_artifact_extensions(scope_arguments.get("artifact_extensions"))
        explicit_embedded_extensions = _validated_scope_request_embedded_media_extensions(scope_arguments)
        explicit_excluded_extensions = _validated_artifact_extensions(
            scope_arguments.get("excluded_artifact_extensions")
        )
        if not explicit_artifact_extensions and not explicit_embedded_extensions:
            typed_artifact_extensions = tuple(
                dict.fromkeys(
                    [
                        *self.turn_tool_scope_decision.requested_artifact_extensions,
                        *self.turn_tool_scope_decision.required_embedded_media_extensions,
                    ]
                )
            )
            inherited_artifact_extensions = (
                typed_artifact_extensions
                if self.turn_tool_scope_decision.valid and typed_artifact_extensions
                else tuple(dict.fromkeys(self._evidence.requested_extensions))
            )
            if inherited_artifact_extensions:
                scope_arguments["artifact_extensions"] = [extension for extension in inherited_artifact_extensions
                    if extension not in disallowed_source_extensions]
        tool_names = self._tool_names_for_scope_request(scope_arguments)
        if batch_read:
            tool_names = tuple(name for name in tool_names if name == "browser_read_pages")
        embedded_media_extensions = _validated_scope_request_embedded_media_extensions(scope_arguments)
        artifact_extensions = tuple(
            dict.fromkeys(
                [
                    *_validated_artifact_extensions(scope_arguments.get("artifact_extensions")),
                    *embedded_media_extensions,
                ]
            )
        )
        excluded_artifact_extensions = tuple(
            dict.fromkeys(
                [
                    *self.turn_tool_scope_decision.excluded_artifact_extensions,
                    *explicit_excluded_extensions,
                ]
            )
        )
        if excluded_artifact_extensions:
            excluded_set = set(excluded_artifact_extensions)
            artifact_extensions = tuple(
                extension for extension in artifact_extensions if extension not in excluded_set
            )
            embedded_media_extensions = tuple(
                extension for extension in embedded_media_extensions if extension not in excluded_set
            )
        required_tool_names = self._required_tool_names_for_scope_request(
            scope_arguments,
            tool_names,
        )
        selected_browser_tools = set(_explicit_scope_tool_names({"tool_names": scope_arguments.get("tool_names")})).intersection(
            _BROWSER_INTERACTION_SCOPE_TOOLS)
        if (selected_browser_tools == {"browser_read_pages"} and "browser_read_pages" in tool_names
                and "browser_navigate" in required_tool_names):
            # A batch read already navigates to its own URLs. Keep a separate
            # navigation requirement when the plan actually selects that tool.
            required_tool_names = tuple(dict.fromkeys(
                "browser_read_pages" if name == "browser_navigate" else name for name in required_tool_names))
        embedded_media_extensions = _supported_scope_embedded_media_extensions(
            tool_names, embedded_media_extensions)
        raw_capabilities = invocation.arguments.get("capabilities")
        capabilities = {
            _normalize_scope_capability(value)
            for value in (raw_capabilities if isinstance(raw_capabilities, list) else ())
            if _normalize_scope_capability(value)
        }
        explicit_scheduler_action = str(invocation.arguments.get("scheduler_action") or "").strip().lower()
        if explicit_scheduler_action in {"inspect", "run", "mutate"}:
            capabilities.difference_update({"scheduler_read", "scheduler_run", "scheduler_mutate"})
            capabilities.add(
                {
                    "inspect": "scheduler_read",
                    "run": "scheduler_run",
                    "mutate": "scheduler_mutate",
                }[explicit_scheduler_action]
            )
        requested_scheduler_selection_policy = str(
            invocation.arguments.get("scheduler_selection_policy") or "none"
        ).strip().lower()
        if requested_scheduler_selection_policy not in {"none", "user_selected", "delegate_one"}:
            requested_scheduler_selection_policy = "none"
        requested_scheduler_target_scope = str(
            invocation.arguments.get("scheduler_target_scope") or "none"
        ).strip().lower()
        if requested_scheduler_target_scope not in {"none", "all_current_workspace"}:
            requested_scheduler_target_scope = "none"
        requested_scheduler_toggle_enabled = (
            invocation.arguments.get("scheduler_toggle_enabled")
            if isinstance(invocation.arguments.get("scheduler_toggle_enabled"), bool)
            else None
        )
        scheduler_scope_must_stay_read_only = (
            self._evidence.has_prior_tool_scope("scheduler_mutate")
            and capabilities.intersection({"scheduler_run", "scheduler_mutate"})
        )
        if scheduler_scope_must_stay_read_only:
            capabilities = set(capabilities)
            capabilities.difference_update({"scheduler_run", "scheduler_mutate"})
            capabilities.add("scheduler_read")
            tool_names = _filter_scheduler_requested_tool_names_for_action(tool_names, "inspect")
            required_tool_names = _filter_scheduler_requested_tool_names_for_action(required_tool_names, "inspect")
            requested_scheduler_selection_policy = "none"
            requested_scheduler_target_scope = "none"
            requested_scheduler_toggle_enabled = None
        scheduler_mutation_scope = "scheduler_mutate" in capabilities
        contextual_capture = (
            set(scope_arguments.get("tool_names") or ()) == {"browser_screenshot"}
            and self._evidence.has_prior_tool_scope("web")
        )
        lifecycle_only = set(scope_arguments.get("tool_names") or ()) == {"browser_close"}
        # Recovery exposes alternate tools without requiring the producer to
        # invoke one after it can already explain a definitive failure.
        flow = invocation.flow_context or {}
        recovering_tool = flow.get("_runtime_tool_recovery") is True
        # A native tracker accepts only a prepared probe. Requiring an extra
        # guessed web entry method prevents recovery with another reader.
        if "web" in capabilities and _tracker_preparation_only(scope_arguments):
            # These are alternative probe implementations. A verified tracker
            # cannot be created until its exact final probe has been tested.
            required_tool_names = tuple(name for name in required_tool_names if name not in TRACKER_PROBE_READERS)
        elif ("web" in capabilities and not web_named_only and not scheduler_mutation_scope and not contextual_capture
                and not lifecycle_only and not recovering_tool):
            required_tool_names = tuple(
                dict.fromkeys(
                    [
                        *required_tool_names,
                        *self._required_web_entry_tool_for_scope(tool_names, required_tool_names,
                            _explicit_scope_tool_names(scope_arguments),
                            has_prepared_tab=bool(flow.get("browser_session_id") and flow.get("resumed_browser_page"))),
                    ]
                )
            )
        if scheduler_mutation_scope:
            artifact_extensions = ()
            embedded_media_extensions = ()
            # This scope exposes scheduler configuration, not the future job's
            # producers. Do not turn those hidden helpers into immediate unmet
            # obligations. Retain genuine unavailable scheduler requirements.
            required_tool_names = tuple(name for name in required_tool_names
                if name in tool_names or name in _SCHEDULER_TOOLS)
        elif not self._scope_request_allows_artifact_tools(
            capabilities=capabilities,
            artifact_extensions=artifact_extensions,
            embedded_media_extensions=embedded_media_extensions,
        ):
            artifact_extensions = ()
            embedded_media_extensions = ()
        raw_connector_app_ids = invocation.arguments.get("connector_app_ids")
        requested_connector_app_ids = _unique_connector_app_ids(
            raw_connector_app_ids if isinstance(raw_connector_app_ids, list) else ()
        )
        connector_app_ids = requested_connector_app_ids
        explicitly_requested_tools = set(_explicit_scope_tool_names(scope_arguments))
        connector_specific_requested_tools = explicitly_requested_tools.intersection(
            (_CONNECTOR_TYPED_TOOLS - _CONNECTOR_TOOLS) | _CONNECTOR_FIRST_CLASS_WRITE_TOOLS
        )
        typed_connector_tool_requested = bool(
            explicitly_requested_tools.intersection(_CONNECTOR_TYPED_TOOLS - _CONNECTOR_TOOLS)
        )
        connector_write_tool_requested = bool(explicitly_requested_tools.intersection(_CONNECTOR_FIRST_CLASS_WRITE_TOOLS))
        requested_connector_app_matches_typed_tools = _requested_connector_app_ids_match_typed_tools(
            requested_connector_app_ids,
            explicitly_requested_tools,
        )
        generic_connector_scope_requested = bool(
            "connector" in capabilities
            and invocation.arguments.get("source_user_requested")
            and not connector_specific_requested_tools
            and not requested_connector_app_ids
        )
        active_connector_providers = _connectors_of_this_person(self) if "connector" in capabilities else ()
        active_app_ids = _active_connector_app_ids_from_context(active_connector_providers)
        generic_single_connector_source_selected = generic_connector_scope_requested and len(active_app_ids) == 1
        source_request_has_selected_target = bool(
            requested_connector_app_ids
            or typed_connector_tool_requested
            or connector_write_tool_requested
            or self._evidence.numbered_option_selected
            or generic_single_connector_source_selected
        )
        source_evidence = str(invocation.arguments.get("source_evidence") or "").strip()
        source_evidence_verified = _source_quote_is_verified(
            self._evidence, source_evidence, tool_names=explicitly_requested_tools, registry=self._delegate)
        connector_source_user_requested = (
            (
                bool(invocation.arguments.get("source_user_requested"))
                and source_request_has_selected_target
                and source_evidence_verified
            )
            or (self._evidence.context_linked and self._evidence.has_prior_tool_scope("connector"))
            or self.turn_tool_scope_decision.connector_source_user_requested
        )
        if connector_source_user_requested and not required_tool_names:
            read_targets = []
            for name in explicitly_requested_tools:
                try:
                    spec = self._delegate.get_spec(name)
                except KeyError:
                    continue
                if (spec.side_effect_class == ToolSideEffectClass.READ
                        and {"connector", "account_read"}.issubset(spec.capability_tags)):
                    read_targets.append(name)
            # With saved chats or memory beside it, the account is one of several places to look.
            if len(read_targets) == 1 and not SAVED_WITH_NULLION.intersection(explicitly_requested_tools):
                # The model selected one exact authorized account read, not
                # merely generic capability discovery. Keep that read in the
                # completion contract even if it omitted the redundant field.
                required_tool_names = tuple(dict.fromkeys((*required_tool_names, *read_targets)))
        connector_account_workflow = connector_source_user_requested and (
            "connector" in capabilities or self.turn_tool_scope_decision.connector_source_user_requested
        )
        if "own_page_read" in explicitly_requested_tools:
            tool_names = tuple(name for name in tool_names if not acting_browser_tool(name))
            required_tool_names = tuple(name for name in required_tool_names if not acting_browser_tool(name))
        if connector_account_workflow:
            tool_names = tuple(tool_name for tool_name in tool_names if tool_name not in _LOCAL_SHELL_TOOLS)
            required_tool_names = tuple(
                tool_name for tool_name in required_tool_names if tool_name not in _LOCAL_SHELL_TOOLS
            )
        has_active_app_ids = bool(active_app_ids)
        active_provider_ids = {
            _normalize_connector_app_id(provider.get("provider_id"))
            for provider in active_connector_providers
            if isinstance(provider, dict)
        }
        requested_connector_provider_id_match = bool(requested_connector_app_ids) and all(
            app_id in active_provider_ids for app_id in requested_connector_app_ids
        )
        connector_structured_tools = (
            _connector_structured_tools_from_context(active_connector_providers)
            if "connector" in capabilities
            else set()
        )
        unmatched_requested_connector_app = False
        if "connector" in capabilities and not active_connector_providers:
            tool_names = tuple(
                tool_name
                for tool_name in tool_names
                if tool_name in explicitly_requested_tools
                or tool_name not in (_CONNECTOR_TYPED_TOOLS | _SKILL_PACK_TOOLS)
            )
        if "connector" in capabilities and not connector_source_user_requested:
            tool_names = tuple(
                tool_name
                for tool_name in tool_names
                if tool_name not in (_CONNECTOR_TYPED_TOOLS | _CONNECTOR_TOOLS | _SKILL_PACK_TOOLS)
            )
            connector_app_ids = ()
        if (
            "local_files" in capabilities
            and explicitly_requested_tools.intersection(_LOCAL_FILE_LISTING_TOOLS)
            and not explicitly_requested_tools.intersection({"archive_create", "file_patch", "file_write"})
            and not _planned_output_extensions(self._delegate, scope_arguments.get("required_tool_names") or ())
            and not set(scope_arguments.get("required_tool_names") or ()).intersection(_LOCAL_SHELL_TOOLS | {"image_generate"})
            and not self._evidence.artifact_requested
            and not self._evidence.has_attachments
            and not self._evidence.has_url_target
            and not embedded_media_extensions
            and not source_delivery_requested
        ):
            artifact_extensions = ()
            tool_names = tuple(tool_name for tool_name in tool_names if tool_name not in _STRUCTURED_ARTIFACT_TOOLS
                               or tool_name in explicitly_requested_tools)
            # A file maker named beside a search is within reach, but the search does not owe a new file.
            required_tool_names = tuple(name for name in required_tool_names if name not in _STRUCTURED_ARTIFACT_TOOLS)
        if "connector" in capabilities and connector_source_user_requested:
            connector_app_ids = (
                tuple(app_id for app_id in connector_app_ids if app_id in set(active_app_ids))
                if has_active_app_ids
                else ()
            )
            if not connector_app_ids and typed_connector_tool_requested and has_active_app_ids:
                connector_app_ids = tuple(
                    dict.fromkeys(
                        app_id
                        for app_id in (
                            _connector_app_id_for_typed_tool(tool_name)
                            for tool_name in explicitly_requested_tools
                        )
                        if app_id and (not active_app_ids or app_id in set(active_app_ids))
                    )
                )
            unmatched_requested_connector_app = bool(requested_connector_app_ids) and not (
                bool(connector_app_ids)
                or requested_connector_provider_id_match
                or (not has_active_app_ids and requested_connector_app_matches_typed_tools)
            )
            if not connector_app_ids and not typed_connector_tool_requested and not unmatched_requested_connector_app:
                connector_app_ids = active_app_ids
            # Generic connector-provider ids are not app ids. Only connector
            # metadata that exposes concrete app ids, such as google-mail, can
            # narrow typed tools by app scope.
            selected_app_ids = set(connector_app_ids) if has_active_app_ids else set()
            generic_connector_without_selected_source = (
                not typed_connector_tool_requested
                and not connector_app_ids
                and not has_active_app_ids
                and not self._evidence.numbered_option_selected
            )
            if explicitly_requested_tools and typed_connector_tool_requested and not selected_app_ids and active_app_ids:
                default_connector_tools = set()
            elif unmatched_requested_connector_app:
                default_connector_tools = set()
            elif generic_connector_without_selected_source:
                default_connector_tools = set()
            elif explicitly_requested_tools:
                default_connector_tools = _default_connector_tools_for_scope(
                    connector_structured_tools,
                    explicitly_requested_tools=explicitly_requested_tools,
                )
            else:
                default_connector_tools = set(_CONNECTOR_TOOLS)
            allowed_connector_tools = set(default_connector_tools)
            email_attachment_read_requested = bool(
                "email_attachment_read" in explicitly_requested_tools
                or "email_attachment_read" in required_tool_names
                or self._evidence.has_attachments
                or artifact_extensions
                or embedded_media_extensions
                or self.turn_tool_scope_decision.requested_artifact_extensions
                or self.turn_tool_scope_decision.required_embedded_media_extensions
            )
            email_attachment_read_companion = bool(
                "email_read" in explicitly_requested_tools
                or "email_read" in required_tool_names
            )
            if not email_attachment_read_requested and not email_attachment_read_companion:
                allowed_connector_tools.discard("email_attachment_read")
                tool_names = tuple(tool_name for tool_name in tool_names if tool_name != "email_attachment_read")
            if not typed_connector_tool_requested:
                allowed_connector_tools.update(_SKILL_PACK_TOOLS)
                allowed_connector_tools.difference_update(_CONNECTOR_FIRST_CLASS_WRITE_TOOLS)
                if not email_attachment_read_requested and not email_attachment_read_companion:
                    allowed_connector_tools.discard("email_attachment_read")
            if connector_structured_tools:
                if (
                    "email_read" in allowed_connector_tools
                    and "email_search" in connector_structured_tools
                    and "email_search" in self._delegate_tool_names()
                    and not self._evidence.context_linked
                ):
                    allowed_connector_tools.add("email_search")
                    tool_names = tuple(dict.fromkeys([*tool_names, "email_search"]))
                if (
                    "email_search" in allowed_connector_tools
                    and "email_read" in connector_structured_tools
                    and "email_read" in self._delegate_tool_names()
                ):
                    allowed_connector_tools.add("email_read")
                    tool_names = tuple(dict.fromkeys([*tool_names, "email_read"]))
                if (
                    "email_read" in allowed_connector_tools
                    and "email_attachment_read" in connector_structured_tools
                    and "email_attachment_read" in self._delegate_tool_names()
                    and (email_attachment_read_requested or email_attachment_read_companion)
                ):
                    allowed_connector_tools.add("email_attachment_read")
                    tool_names = tuple(dict.fromkeys([*tool_names, "email_attachment_read"]))
                if (
                    "email_attachment_read" in allowed_connector_tools
                    and "email_read" in connector_structured_tools
                    and "email_read" in self._delegate_tool_names()
                ):
                    allowed_connector_tools.add("email_read")
                    tool_names = tuple(dict.fromkeys([*tool_names, "email_read"]))
                tool_names = tuple(
                    tool_name
                    for tool_name in tool_names
                    if (
                        tool_name not in (_CONNECTOR_TYPED_TOOLS | _SKILL_PACK_TOOLS)
                        or (
                            tool_name in allowed_connector_tools
                            and _connector_tool_allowed_for_app_scope(tool_name, selected_app_ids)
                        )
                    )
                )
        elif "connector" in capabilities:
            connector_app_ids = ()
        connector_read_source_tools = self._safe_connector_read_tools_for_active_sources(active_connector_providers)
        available_sources = _connector_read_source_summaries(
            active_connector_providers,
            available_tool_names=connector_read_source_tools,
        )
        source_selection_required = (
            "connector" in capabilities
            and bool(available_sources)
            and not bool(set(tool_names).intersection(_CONNECTOR_TYPED_TOOLS))
            and not connector_source_user_requested
            # Incidental history tools cannot resolve a missing account quote.
            and (not tool_names or (
                set(capabilities) == {"connector"}
                and bool(explicitly_requested_tools)
                and explicitly_requested_tools.issubset(connector_read_source_tools)
                and not connector_write_tool_requested
            ))
        )
        # Naming the source and resolving its adapter are separate decisions.
        # A verified model declaration can request metadata-only resolution;
        # it still grants no account read until an exact target is selected.
        source_resolution_required = bool(
            source_selection_required
            and invocation.arguments.get("source_user_requested") is True
            and source_evidence_verified
            and not source_request_has_selected_target
        )
        source_selection_required = source_selection_required and not source_resolution_required
        connector_source_evidence_required = bool(
            "connector" in capabilities
            and (typed_connector_tool_requested or connector_write_tool_requested)
            and not connector_source_user_requested
        )
        typed_connector_missing_selected_app_scope = (
            "connector" in capabilities
            and typed_connector_tool_requested
            and has_active_app_ids
            and not connector_app_ids
        )
        missing_connector_app_scope = (
            "connector" in capabilities
            and (typed_connector_tool_requested or bool(requested_connector_app_ids))
            and not connector_source_evidence_required
            and (
                unmatched_requested_connector_app
                or not connector_source_user_requested
                or typed_connector_missing_selected_app_scope
            )
        )
        existing = self.turn_tool_scope_decision
        answers_beside_change = self._answers_beside_change(scope_arguments) and bool(
            capabilities.intersection({"scheduler_run", "scheduler_mutate"})
            or existing.scheduler_action in {"run", "mutate"})
        if scheduler_mutation_scope:
            # Tools named for the coming job are open, but nothing has to be done with them now.
            needed_now = set(scope_arguments.get("required_tool_names") or ()) if answers_beside_change else set()
            required_tool_names = tuple(name for name in required_tool_names
                if name in _SCHEDULER_TOOLS or name in needed_now
                # The new text of an edited job can hold a tracker change for later.
                or name in _SAVED_TRACKER_CHANGES and "update_cron" not in _explicit_scope_tool_names(scope_arguments)
                or name == "create_live_tracker" and watches_live)
        scheduler_action = existing.scheduler_action
        if "scheduler_mutate" in capabilities:
            scheduler_action = "mutate"
        elif "scheduler_run" in capabilities:
            scheduler_action = "run"
        elif "scheduler_read" in capabilities:
            scheduler_action = "inspect"
        elif _scheduler_inventory_read_selection(self._delegate, _explicit_scope_tool_names(scope_arguments) or tool_names):
            scheduler_action = "inspect"
        scheduler_selection_policy = "none"
        if scheduler_action == "run":
            scheduler_selection_policy = existing.scheduler_selection_policy
            if requested_scheduler_selection_policy != "none":
                scheduler_selection_policy = requested_scheduler_selection_policy
        scheduler_target_scope = "none"
        if scheduler_action == "mutate":
            scheduler_target_scope = existing.scheduler_target_scope
            if requested_scheduler_target_scope != "none":
                scheduler_target_scope = requested_scheduler_target_scope
        scheduler_toggle_enabled = existing.scheduler_toggle_enabled
        if scheduler_action == "mutate" and requested_scheduler_toggle_enabled is not None:
            scheduler_toggle_enabled = requested_scheduler_toggle_enabled
        elif scheduler_action != "mutate":
            scheduler_toggle_enabled = None
        merged_requested_tool_names = _filter_scheduler_requested_tool_names_for_action(
            tool_names if batch_read else tuple(dict.fromkeys([*existing.requested_tool_names, *tool_names])),
            scheduler_action,
        )
        # A new safe execution path may replace an account read that was never
        # authorized or callable. Keep real action obligations and selected
        # account reads; do not carry an unselected source guess into that path.
        superseded_unselected_required = tuple(
            name for name in existing.required_tool_names
            if capabilities.difference({"connector", "conversation_history"})
            and "connector" not in capabilities
            and not existing.connector_source_user_requested
            and self._is_connector_tool_name(name)
            and not self.can_invoke_tool(name)
            and name not in required_tool_names
        )
        # A corrected model scope may supersede an unregistered name from an
        # earlier scope decision. Registered effect/consent requirements are
        # never cleared by this correction.
        registered_names = set(self._delegate_tool_names())
        superseded_unselected_required = tuple(dict.fromkeys([
            *superseded_unselected_required,
            *(name for name in existing.required_tool_names
              if (batch_read or name not in registered_names) and name not in required_tool_names),
        ]))
        # A revised, explicit production plan can replace an unavailable file
        # producer. Keep requested formats and all account/action obligations;
        # actual output bytes still have to satisfy the final delivery contract.
        unavailable_facts = (invocation.flow_context or {}).get("_runtime_unavailable_artifact_producers", ())
        runtime_unavailable = tuple(name for name in unavailable_facts if isinstance(name,str)) if isinstance(unavailable_facts,(list,tuple)) else ()
        embedded_facts = (invocation.flow_context or {}).get('_runtime_verified_embedded_media_replacements', ())
        verified_embedded = set(name for name in embedded_facts if isinstance(name, str)) if isinstance(embedded_facts, (list, tuple)) else set()
        final_formats = set(existing.requested_artifact_extensions).union(artifact_extensions)
        revised_formats = _planned_output_extensions(self._delegate, required_tool_names, final_formats)
        replacements = []
        replacement_source_formats = set()
        for name in required_tool_names:
            if name in runtime_unavailable:
                continue
            try:
                spec = self._delegate.get_spec(name)
            except (KeyError, AttributeError):
                continue
            if spec.side_effect_class in {ToolSideEffectClass.READ, ToolSideEffectClass.WRITE} and spec.source_artifact_only:
                replacement_source_formats.update(spec.source_artifact_extensions)
            if (spec.side_effect_class is ToolSideEffectClass.DANGEROUS_EXEC
                    or (spec.side_effect_class is ToolSideEffectClass.WRITE
                        and (set(spec.produced_artifact_extensions).intersection(final_formats)
                             or name in _LOCAL_FILE_MUTATION_TOOLS))
                    or (spec.side_effect_class is ToolSideEffectClass.READ and spec.source_artifact_only
                        and {'.html', '.htm'}.intersection(revised_formats)
                        and set(spec.source_artifact_extensions).intersection(final_formats, revised_formats))):
                replacements.append(name)
        retired_unavailable_producers = []
        if final_formats and replacements:
            replaceable = []
            for name in existing.required_tool_names:
                if name not in runtime_unavailable or name in required_tool_names:
                    continue
                try:
                    spec = self._delegate.get_spec(name)
                except (KeyError, AttributeError):
                    continue
                if (spec.side_effect_class is ToolSideEffectClass.WRITE
                        and not spec.source_artifact_only
                        and (set(spec.produced_artifact_extensions).intersection(final_formats | replacement_source_formats)
                             or (name in verified_embedded
                                 and not set(spec.produced_artifact_extensions).intersection(final_formats)))):
                    replaceable.append(name)
            retired_unavailable_producers = replaceable
            superseded_unselected_required = tuple(dict.fromkeys([*superseded_unselected_required,*replaceable]))
        merged_required_tool_names = _filter_scheduler_requested_tool_names_for_action(
            tuple(dict.fromkeys([
                *(name for name in existing.required_tool_names if name not in superseded_unselected_required),
                *required_tool_names,
            ])),
            scheduler_action,
        )
        # The person wants a file that exists, and the plan has one file as its goal at most. A new one isn't owed then.
        kept_file_creators = tuple(
            name for name in merged_required_tool_names
            if source_delivery_requested and name not in existing.required_tool_names
            and capabilities.issubset({"conversation_history", "local_files"})
            and not _plans_several_files(invocation.arguments)
            and name in registered_names and not self._delegate.get_spec(name).source_artifact_only
            and not _works_on_a_given_file(self._delegate.get_spec(name), registered_names)
            and set(self._delegate.get_spec(name).produced_artifact_extensions).intersection(
                self._evidence.existing_named_artifact_extensions)
        )
        merged_required_tool_names = tuple(name for name in merged_required_tool_names if name not in kept_file_creators)
        web_action = (
            existing.web_action
            if scheduler_mutation_scope and not answers_beside_change
            else "live_research"
            if "web" in capabilities and existing.web_action == "none"
            else existing.web_action
        )
        skill_pack_action = existing.skill_pack_action
        connector_tools_exposed = bool(set(tool_names).intersection(_CONNECTOR_TYPED_TOOLS | _SKILL_PACK_TOOLS))
        if (
            "connector" in capabilities
            and active_connector_providers
            and connector_tools_exposed
            and not missing_connector_app_scope
        ):
            skill_pack_action = "connector"
        elif "skill_pack" in capabilities:
            skill_pack_action = "reference"
        evidence_policy = existing.evidence_policy
        planned_queries = invocation.arguments.get("initial_public_search")
        retained_context = (invocation.flow_context or {}).get("retained_read_context")
        requested_policy = scope_arguments.get("evidence_policy")
        selected_receipt_ids = []
        if (existing.evidence_policy_open and requested_policy in (None, "fresh")
                and only_reads_public_pages({"capabilities": capabilities})
                and all(map(self._public_read, named := _explicit_scope_tool_names(scope_arguments)))
                and (named or planned_queries or invocation.arguments.get("initial_public_pages"))):
            # The schema leaves the policy out for fresh reading. Any other request may need the earlier facts.
            # Tools that come along with the capability do not count, only those the model named.
            evidence_policy = "fresh"
        elif (evidence_policy == "fresh" and requested_policy in ("retained", "mixed")
                and self._evidence.context_linked and self._evidence.retained_read_available
                and isinstance(retained_context, Mapping)
                and retained_context.get("evidence_policy") in ("undecided", "retained")):
            # "retained" here means that a picked row already brought the reads (`_reads_still_current`). Planning them is fine.
            retained_records = retained_context.get("records")
            offered_ids = tuple(retained_records)[-8:] if isinstance(retained_records, Mapping) else ()
            requested_ids = scope_arguments.get("retained_receipt_ids")
            if isinstance(requested_ids, list):
                selected_receipt_ids = list(dict.fromkeys(
                    receipt_id for receipt_id in requested_ids[:8]
                    if isinstance(receipt_id, str) and receipt_id in offered_ids
                ))
            if selected_receipt_ids:
                # Pages saved from an earlier question can join a plan for new reads or an action that
                # goes on in an open page. They never replace it. What is missing from a page that was saved only in
                # part has to be read again, so the readers stay available for it.
                evidence_policy = "mixed" if (existing.plans_new_reads
                    or any(retained_records[receipt_id].get("saved_in_part") for receipt_id in selected_receipt_ids)
                    or (invocation.flow_context or {}).get("kept_browser_page") is True) else requested_policy
        elif (evidence_policy == "retained" and requested_policy == "mixed" and self._evidence.context_linked
                and (invocation.flow_context or {}).get("_retained_public_scope_repair") is True
                and set(invocation.arguments) == {"capabilities", "evidence_policy", "tool_names", "required_tool_names", "initial_public_search"}
                and set(invocation.arguments.get("capabilities") or ()) == {"web"}
                and set(invocation.arguments.get("tool_names") or ()) == {"web_search", "browser_read_pages"}
                and set(invocation.arguments.get("required_tool_names") or ()) == {"web_search", "browser_read_pages"}):
            evidence_policy = "mixed"
        if requested_policy == "retained" and evidence_policy == "fresh":
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                "reason": "retained_receipt_selection_required", "executed": False, "suppress_activity": True,
                "recovery": {"kind": "correct_arguments", "retry_tool_name": "request_tool_scope",
                    "approval_bypass": False,
                    "instruction": "For a retain-only request, select an offered receipt ID. If none applies, "
                                   "explain what earlier evidence is unavailable."},
            }, error="Retain-only scope needs an offered receipt ID."), self

        if browser_only or source_scope == "supplied_only":
            merged_requested_tool_names = tuple(n for n in merged_requested_tool_names if n != "web_search")
            merged_required_tool_names = tuple(n for n in merged_required_tool_names if n != "web_search")
        widened = self._amended_scope(
            tool_scope_decision=TurnToolScopeDecision(
                public_source_scope=source_scope, browser_only=browser_only,
                requested_outcome=existing.requested_outcome,
                **_browser_capture_scope_values({
                    "browser_capture_extent": scope_arguments.get("browser_capture_extent", existing.browser_capture_extent),
                    "browser_capture_request_evidence": scope_arguments.get("browser_capture_request_evidence", existing.browser_capture_request_evidence),
                }, self._evidence.current_user_message),
                evidence_policy=evidence_policy,
                evidence_policy_open=existing.evidence_policy_open and evidence_policy != "fresh",
                plans_new_reads=existing.plans_new_reads or evidence_policy == "fresh" and "web" in capabilities and bool(
                    invocation.arguments.get("initial_public_search") or invocation.arguments.get("initial_public_pages")),
                **_research_scope_values({
                    'research_effort': invocation.arguments.get('research_effort', existing.research_effort),
                    'research_questions': invocation.arguments.get('research_questions', existing.research_questions),
                    # A later plan that leaves it out doesn't take it back.
                    'whole_documents': existing.whole_documents or invocation.arguments.get('whole_documents')}),
                tracking_mode=mode,
                tracking_question_deferred=deferred or defer_tracking,
                tracking_answer=existing.tracking_answer,
                web_action=web_action,
                scheduler_action=scheduler_action,
                answers_beside_change=answers_beside_change,
                scheduler_effect_actions=existing.allowed_scheduler_actions or (
                    # A plan can change a job and also start it. A second scope opens the start, see start_waits_for_change.
                    tuple(dict.fromkeys(("inspect", scheduler_action, *(("run",) if scheduler_action == "mutate"
                                                                        and "run" in requested_actions else ()),
                                         # It looks up the job first and already names the one action that follows.
                                         *(wanted if scheduler_action == "inspect" and action_goals and len(wanted) == 1 else ()))))
                    if scheduler_action in {"inspect", "run", "mutate"} else ()
                ),
                scheduler_toggle_enabled=scheduler_toggle_enabled,
                scheduler_selection_policy=scheduler_selection_policy,
                scheduler_target_scope=scheduler_target_scope,
                skill_pack_action=skill_pack_action,
                connector_app_ids=connector_app_ids,
                connector_source_user_requested=connector_source_user_requested,
                connector_source_evidence=(
                    source_evidence
                    if source_evidence_verified
                    else existing.connector_source_evidence
                ),
                source_artifact_delivery_requested=source_delivery_requested,
                source_artifact_request_evidence=request_quote if source_delivery_requested else "",
                source_artifact_retrieval_only=bool(source_delivery_requested
                    and capabilities.issubset({"conversation_history", "local_files"})
                    and not any(spec.name in required_tool_names and spec.produced_artifact_extensions
                        and not spec.source_artifact_only for spec in self._delegate.list_specs())),
                source_artifact_extensions=(existing.source_artifact_extensions
                    if existing.source_artifact_delivery_requested else None),
                requested_tool_names=merged_requested_tool_names,
                required_tool_names=merged_required_tool_names,
                named_tool_names=tuple(dict.fromkeys([*existing.named_tool_names,
                    *(name for name in _explicit_scope_tool_names(scope_arguments) if name in merged_requested_tool_names)])),
                requested_artifact_extensions=tuple(
                    extension
                    for extension in dict.fromkeys([*existing.requested_artifact_extensions, *artifact_extensions])
                    if extension not in set(excluded_artifact_extensions).union(disallowed_source_extensions)
                ),
                excluded_artifact_extensions=excluded_artifact_extensions,
                required_embedded_media_extensions=tuple(
                    dict.fromkeys([*existing.required_embedded_media_extensions, *embedded_media_extensions])
                ),
                confidence=max(existing.confidence, 1.0),
                valid=True,
            ),
        )
        callable_tool_names = tuple(tool_name for tool_name in tool_names if widened.can_invoke_tool(tool_name))
        read_only_source_delivery = bool(source_delivery_requested
            and capabilities.issubset({"conversation_history", "local_files"})
            and set(callable_tool_names).intersection(_LOCAL_FILE_READ_TOOLS | _CONVERSATION_HISTORY_TOOLS)
            and not set(callable_tool_names).intersection(_STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS))
        declared_tools = set(invocation.arguments.get("tool_names") or ()).union(
            invocation.arguments.get("required_tool_names") or ())
        declared_read_plan = invocation.arguments.get("artifact_extensions") == [] or (
            "artifact_extensions" not in invocation.arguments and "local_files" in capabilities
            and invocation.arguments.get("source_artifact_delivery_requested") is False
            and set(invocation.arguments.get("required_tool_names") or ()).intersection(
                _LOCAL_FILE_READ_TOOLS | _CONVERSATION_HISTORY_TOOLS))
        local_read_only_scope = bool(declared_read_plan
            and capabilities and capabilities.issubset({"conversation_history", "local_files"})
            and not embedded_media_extensions
            and declared_tools.intersection(_LOCAL_FILE_READ_TOOLS | _CONVERSATION_HISTORY_TOOLS)
            and not declared_tools.intersection(_STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS | _LOCAL_SHELL_TOOLS))
        if read_only_source_delivery or local_read_only_scope:
            selected_reads = set(invocation.arguments.get("tool_names") or ()).union(
                invocation.arguments.get("required_tool_names") or ())
            unselected_helpers = tuple(name for name in merged_required_tool_names
                                      if name in _LOCAL_FILE_READ_TOOLS and name not in selected_reads)
            superseded_unselected_required = tuple(dict.fromkeys([
                *superseded_unselected_required, *unselected_helpers,
                *(name for name in merged_required_tool_names
                  if name in (_STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS))]))
            merged_required_tool_names = tuple(name for name in merged_required_tool_names
                                               if name not in (_STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS)
                                               and name not in unselected_helpers)
            widened.turn_tool_scope_decision = replace(widened.turn_tool_scope_decision, required_tool_names=merged_required_tool_names)
            if local_read_only_scope and not read_only_source_delivery:
                # An explicitly empty current delivery scope retires inherited
                # format obligations. Current files and independently planned
                # deliverables retain their own lifecycle/completion evidence.
                widened.turn_tool_scope_decision = replace(widened.turn_tool_scope_decision,
                    requested_artifact_extensions=(), required_embedded_media_extensions=())
                artifact_extensions = ()
        callable_required_tool_names = tuple(
            tool_name for tool_name in merged_required_tool_names if tool_name in callable_tool_names
        )
        # A scope amendment may add another reader without retiring the
        # original one. Carry only active required reads into the selection,
        # never the ambient tool inventory. Effect selections stay explicit
        # except when resuming their original authorized recovery.
        selected_tool_names = explicitly_requested_tools.intersection(callable_tool_names)
        for name in set(existing.requested_tool_names).intersection(callable_required_tool_names):
            if recovering_tool or (name in existing.required_tool_names
                    and self._delegate.get_spec(name).side_effect_class is ToolSideEffectClass.READ):
                selected_tool_names.add(name)
        # A call that only reports results names no tools. The ones opened before stay open and are not missing.
        names_no_tools = not tool_names and not any(invocation.arguments.get(key) for key in (
            "capabilities", "tool_names", "required_tool_names", "artifact_extensions"))
        still_required = tuple(name for name in merged_required_tool_names
                               if names_no_tools and widened.can_invoke_tool(name))
        unavailable_required_tool_names = tuple(
            tool_name
            for tool_name in merged_required_tool_names
            if tool_name not in {*callable_required_tool_names, *still_required}
        )
        if unavailable_required_tool_names:
            registered_names = set(self._delegate_tool_names())
            unknown_required = tuple(name for name in unavailable_required_tool_names if name not in registered_names
                                     and not ("connector" in capabilities and name in (_CONNECTOR_TYPED_TOOLS | _CONNECTOR_TOOLS)))
            if unknown_required:
                return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                    "reason": "invalid_tool_arguments", "scope_changed": False,
                    "unavailable_required_tool_names": list(unknown_required),
                    "available_tools": list(callable_tool_names),
                    "recovery": {"kind": "correct_arguments", "retry_tool_name": "request_tool_scope",
                        "argument_constraints": {"required_tool_names": "Use only registered tools exposed by a valid scope request."}},
                }, "The required tools are not registered. Scope was not changed. Select available tools for the same user outcome; do not keep unavailable tools as mandatory steps."), self
            delegates = []
            current = self._delegate
            for _ in range(6):
                delegates.append(type(current).__name__)
                nested = getattr(current, "_delegate", None) or getattr(current, "_registry", None)
                if nested is None or nested is current:
                    break
                current = nested
            logger.warning(
                "scope required tools unavailable conversation_id=%s tools=%s delegate_chain=%s "
                "registered_count=%s existing_formats=%s requested_formats=%s",
                (invocation.flow_context or {}).get("conversation_id", invocation.principal_id),
                list(unavailable_required_tool_names), delegates, len(self._delegate_tool_names()),
                list(self._evidence.existing_named_artifact_extensions),
                list(artifact_extensions),
            )
        connector_source_unavailable = bool(
            "connector" in capabilities
            and invocation.arguments.get("source_user_requested")
            and not active_connector_providers
        )
        registered_names = self._delegate_tool_names()
        unavailable_capabilities = {
            capability for capability in capabilities if capability != "connector"
            and not _exact_scope_tools_for_capability(capability, registered_names)
            and not any(capability in spec.capability_tags for spec in self._delegate.list_specs())
        }
        if connector_source_unavailable:
            unavailable_capabilities.add("connector")
        unavailable_tools = tuple(
            sorted(_CONNECTOR_TYPED_TOOLS | _CONNECTOR_TOOLS)
            if connector_source_unavailable
            else ()
        )
        production_guidance = {}
        if (artifact_extensions and not read_only_source_delivery
                and set(callable_tool_names).intersection(
                    _STRUCTURED_ARTIFACT_TOOLS | _LOCAL_FILE_MUTATION_TOOLS | _LOCAL_SHELL_TOOLS)):
            # A plain turn starts with the compact delivery contract. A later
            # typed production scope must still receive shared file guidance.
            from nullion.reasoning_guidance import ARTIFACT_PRODUCTION_GUIDANCE
            from nullion.artifacts import artifact_root_for_principal
            production_guidance["artifact_production_guidance"] = ARTIFACT_PRODUCTION_GUIDANCE
            production_guidance["artifact_output_root"] = str(artifact_root_for_principal(invocation.principal_id))
        if "image_generation" in unavailable_capabilities and "image_render" in callable_tool_names:
            from nullion.reasoning_guidance import LOCAL_DRAWING_GUIDANCE
            production_guidance["image_generation_unavailable_guidance"] = LOCAL_DRAWING_GUIDANCE
        public_part = self._has_public_reading_part({**scope_arguments, "capabilities": sorted(capabilities)})
        from nullion.research_budget import current_budget
        if (budget := current_budget()) is not None:
            budget.configure(widened, widened.turn_tool_scope_decision)
            if scope_arguments.get('research_refresh') is True:
                budget.reads.clear()
        return (
            ToolResult(
                invocation_id=invocation.invocation_id,
                tool_name=invocation.tool_name,
                status="completed",
                output={
                    **production_guidance,
                    "scope_requested": True,
                    **({"public_source_scope": source_scope} if source_scope else {}),
                    **({"browser_only": True} if browser_only else {}),
                    "include_local_path_details": (
                        scope_arguments.get("include_local_path_details") is True
                        and bool(capabilities.intersection({"local_shell", "local_files"}))
                    ),
                    "direct_read_complete_request": (
                        # The weather adapter already requires an explicit, whole-request
                        # current-summary selection. Avoid asking for that decision twice.
                        scope_arguments.get("direct_read_complete_request",
                            capabilities == {"weather"} and set(callable_required_tool_names) == {"weather_forecast"}) is True
                        and capabilities.issubset({"weather", "market_data", "connector", "scheduler", "scheduler_read"})
                        and widened.turn_tool_scope_decision.tracking_mode == "unspecified"
                        and len(callable_required_tool_names) == 1
                        and set(callable_required_tool_names).issubset({"weather_forecast", "market_quote", "calendar_list", "list_crons"})
                        and ("list_crons" not in callable_required_tool_names
                             or widened.turn_tool_scope_decision.scheduler_action == "inspect")
                    ),
                    **({"table_delivery": scope_arguments["table_delivery"]}
                       if scope_arguments.get("table_delivery") in ("inline", "automatic") else {}),
                    **({"inline_source_table": scope_arguments["inline_source_table"] is True}
                       if "inline_source_table" in scope_arguments else {}),
                    "capabilities": sorted(capabilities),
                    "scheduler_action": scheduler_action,
                    "scheduler_effect_actions": list(widened.turn_tool_scope_decision.allowed_scheduler_actions),
                    "requested_outcome": widened.turn_tool_scope_decision.requested_outcome,
                    "browser_capture_extent": widened.turn_tool_scope_decision.browser_capture_extent,
                    "browser_capture_request_evidence": widened.turn_tool_scope_decision.browser_capture_request_evidence,
                    "evidence_policy": widened.turn_tool_scope_decision.evidence_policy,
                    **({"selected_retained_receipt_ids": selected_receipt_ids} if selected_receipt_ids else {}),
                    "research_effort": widened.turn_tool_scope_decision.research_effort,
                    **({"initial_public_pages": scope_arguments["initial_public_pages"]}
                       if public_part and "browser_read_pages" in callable_tool_names
                       and source_scope != "supplied_only" and not self._evidence.has_url_target
                       and not scope_arguments.get("initial_public_search")
                       and scope_arguments.get("initial_public_pages") else {}),
                    **({"initial_public_search": scope_arguments["initial_public_search"]}
                       if public_part and "initial_public_search" in scope_arguments and (
                           ("web_search" in callable_tool_names and "web_search" in explicitly_requested_tools)
                           or (planned_search and browser_discovery and "browser_read_pages" in (
                               callable_required_tool_names
                               if only_reads_public_pages({"capabilities": capabilities}) else callable_tool_names))
                       ) else {}),
                    **({"backup_public_pages": scope_arguments["backup_public_pages"][:3]}
                       if public_part and "browser_read_pages" in callable_tool_names and not source_scope
                       and not self._evidence.has_url_target and scope_arguments.get("initial_public_search")
                       and isinstance(scope_arguments.get("backup_public_pages"), list) else {}),
                    # Pages planned next to searches are read with them.
                    **({"named_site_search_pages": beside_searches[:3]}
                       if public_part and "browser_read_pages" in callable_tool_names and not source_scope
                       and not self._evidence.has_url_target and scope_arguments.get("initial_public_search")
                       and (beside_searches := list(dict.fromkeys(
                           url for key in ("named_site_search_pages", "initial_public_pages")
                           if isinstance(urls := scope_arguments.get(key), list) for url in urls if isinstance(url, str)))) else {}),
                    **({"listing_snapshot": scope_arguments["listing_snapshot"]}
                       if only_reads_public_pages({"capabilities": capabilities})
                       and isinstance(scope_arguments.get("listing_snapshot"), dict)
                       else {}),
                    "research_questions": list(widened.turn_tool_scope_decision.research_questions),
                    "tracking_mode": widened.turn_tool_scope_decision.tracking_mode,
                    **({"tracking_question_deferred": True,
                        "deferred_outcome_ids": [row["id"] for row in declarations
                                                 if row.get("kind") == "action"]}
                       if defer_tracking else {"deferred_outcome_ids": waiting_ids} if waiting_ids else {}),
                    "connector_source_user_requested": widened.turn_tool_scope_decision.connector_source_user_requested,
                    "connector_source_evidence": widened.turn_tool_scope_decision.connector_source_evidence,
                    "scheduler_toggle_enabled": widened.turn_tool_scope_decision.scheduler_toggle_enabled,
                    "scheduler_selection_policy": widened.turn_tool_scope_decision.scheduler_selection_policy,
                    "scheduler_target_scope": widened.turn_tool_scope_decision.scheduler_target_scope,
                    "available_tools": list(callable_tool_names),
                    "selected_tool_names": sorted(selected_tool_names),
                    "required_tool_names": list(still_required or callable_required_tool_names),
                    "requested_required_tool_names": list(merged_required_tool_names),
                    "superseded_unselected_required_tool_names": list(superseded_unselected_required),
                    "retired_unavailable_artifact_producers": list(retired_unavailable_producers),
                    "explicit_tool_names": sorted(set(existing.requested_tool_names) | explicitly_requested_tools),
                    "unavailable_required_tool_names": list(unavailable_required_tool_names),
                    "unavailable_tools": list(unavailable_tools),
                    "unavailable_capabilities": sorted(unavailable_capabilities),
                    "connector_source_unavailable": connector_source_unavailable,
                    "artifact_extensions": list(artifact_extensions),
                    "excluded_artifact_extensions": list(excluded_artifact_extensions),
                    "embedded_media_artifact_extensions": list(embedded_media_extensions),
                    "connector_app_ids": list(connector_app_ids),
                    "available_sources": available_sources,
                    **({"connected_services": services} if "connector_request" in selected_tool_names and (
                        services := connected_service_routes(active_connector_providers, connector_app_ids)) else {}),
                    "source_selection_required": source_selection_required,
                    "source_resolution_required": source_resolution_required,
                    "connector_source_evidence_required": connector_source_evidence_required,
                    "source_evidence_verified": source_evidence_verified,
                    "source_artifact_delivery_requested": source_delivery_requested,
                    "read_only_source_delivery": read_only_source_delivery,
                    **({"linked_artifact_source": "parent_turn"} if read_only_source_delivery
                       and explicitly_requested_tools == {"chat_history_search"}
                       and scope_arguments.get("linked_artifact_source") == "parent_turn" else {}),
                    "read_only_local_scope": local_read_only_scope and not read_only_source_delivery,
                    "source_artifact_request_evidence": request_quote if source_delivery_requested else "",
                    "active_connector_providers": list(active_connector_providers),
                    "missing_connector_app_scope": missing_connector_app_scope,
                    "message": (
                        "The source_evidence quote occurs in user context; quote verification alone does not "
                        "establish that a specific account was selected or that reading it is authorized. "
                        "Respect the original request and any requirement to ask before reading. If the user "
                        "selected a specific source, resolve its exact read tool and app from available_sources "
                        "metadata and request that exact scope. Otherwise request connector discovery again "
                        "with source_user_requested=false, then ask the runtime's numbered source choice. "
                        "No account read is authorized by this metadata result. Do not offer unrelated sources."
                        if source_resolution_required
                        else (
                        "The account tools are not open yet, because source_user_requested and source_evidence were missing. "
                        "The user lets you read calendar and email here for a detail of their own life that the request needs. "
                        "If that is the case, send the same request again with source_user_requested=true and, as "
                        "source_evidence, the user's exact words about that detail, copied from the current request. "
                        "This opens reading only."
                        if connector_source_evidence_required and not connector_write_tool_requested and owner_private_chat(self)
                        else (
                        "Connected-account tools were not exposed because the request did not include verified "
                        "current-turn source evidence. Retry only if the user selected that source, and include "
                        "an exact source_evidence quote from the current request or its structurally linked user request for a read-only source."
                        if connector_source_evidence_required
                        else (
                        "This metadata scope grants no account read. Check the original request: if the user "
                        "already selected and authorized a source, resolve its matching exact read tool and request "
                        "that scope with source_user_requested=true and its exact source_evidence quote. Do not "
                        "ask the same source again. If the source is ambiguous or the user requires a choice "
                        "before reading, ask the numbered source options and wait. Never choose an unrelated account."
                        if source_selection_required
                        else (
                        "Tool scope updated. Continue the same user request using the newly available tools."
                        + (source_rules(explicitly_requested_tools.intersection(callable_tool_names)) if owner_private_chat(self) else "")
                        + (f" {SAVED_FILE_WITH_ITS_FINDINGS}"
                           if source_delivery_requested and "chat_history_search" in callable_tool_names else "")
                        + (f" {', '.join(kept_file_creators)}: closed, because the named file already exists and is sent as it is. "
                           "If the user wants a new file as well, request the scope again and list both files as artifact goals in that request."
                           if kept_file_creators else "")
                        + (f" {', '.join(sorted(waits_for_job))}: closed, because a change named with a new job waits for "
                           "that job. If the user wants it done now, request it in a plan without create_cron."
                           if waits_for_job else "")
                        if tool_names
                        else (
                            "Typed connector tools require connector_app_ids. Call request_tool_scope again "
                            "with a matching active app id such as google-mail for email or google-calendar "
                            "for calendar, or request a non-connector tool family if account access is not intended."
                        )
                        if missing_connector_app_scope
                        else "This call named no tools, so the open tools stay as they are. Continue the same user request."
                        if names_no_tools
                        else "No registered tools matched the requested capability scope."
                        )
                        )
                        )
                        )
                    ),
                    "suppress_activity": True,
                },
                # The whole plan, whatever its tools or effort. `_remaining_planned_read` runs it or notes why not.
                response_requirements={"_planned_reads": {
                    "search": list(planned_queries) if isinstance(planned_queries, list) else [],
                    "pages": list(dict.fromkeys(
                        url for key in ("named_site_search_pages", "initial_public_pages")
                        if isinstance(urls := invocation.arguments.get(key), list) for url in urls if isinstance(url, str))),
                    "named_source": bool(source_scope),
                }} if "web" in capabilities and any(invocation.arguments.get(key) for key in (
                    "initial_public_search", "initial_public_pages", "named_site_search_pages")) else None,
            ),
            widened,
        )

    def invoke(self, invocation: ToolInvocation) -> ToolResult:
        if invocation.tool_name == _SCOPE_REQUEST_TOOL_NAME:
            result, _ = self.apply_scope_request(invocation)
            return result
        if self._is_connector_tool_name(invocation.tool_name) and self.turn_tool_scope_decision.allow_connector_tools:
            app_id = self._connector_app_id_from_invocation(invocation)
            allowed_app_ids = set(self.turn_tool_scope_decision.connector_app_ids)
            if allowed_app_ids and app_id not in allowed_app_ids:
                return ToolResult(
                    invocation_id=invocation.invocation_id,
                    tool_name=invocation.tool_name,
                    status="denied",
                    output={
                        "reason": "connector_app_not_in_turn_scope",
                        "connector_app_id": app_id,
                        "allowed_connector_app_ids": sorted(allowed_app_ids),
                        "suppress_activity": True,
                    },
                    error=f"Connector app is not in this turn scope: {app_id}",
                )
        if self.can_invoke_tool(invocation.tool_name):
            if (self.turn_tool_scope_decision.public_source_scope == "supplied_only"
                    and not _within_supplied_sources(invocation, self._evidence, captured_media=self._captured_media,
                                                     supplied_sessions=self._supplied_sessions)):
                return ToolResult(invocation.invocation_id, invocation.tool_name, "denied",
                                  {"reason": "outside_supplied_sources", "executed": False},
                                  "This read is limited to the supplied pages. Use their original URLs.")
            if (invocation.tool_name == 'chat_history_search'
                    and self.turn_tool_scope_decision.source_artifact_retrieval_only
                    and self._evidence.context_linked
                    and 'search_scope' not in invocation.arguments
                    and not invocation.arguments.get('read_turn_id')):
                # A source-file continuation belongs to its linked thread by
                # default. A ranked workspace search can otherwise substitute
                # an older, similarly named file from another conversation.
                # Explicit workspace scope and exact saved-turn reads remain
                # available for deliberate cross-conversation retrieval.
                invocation=replace(invocation,arguments={**invocation.arguments,
                    'search_scope':'recent_conversation'})
            if invocation.tool_name in _SESSION_CAPTURES:
                invocation = replace(invocation, flow_context={**(invocation.flow_context or {}),
                    "_runtime_browser_capture_extent": self.turn_tool_scope_decision.browser_capture_extent,
                    "_runtime_supplied_sessions": (dict(self._supplied_sessions)
                        if self.turn_tool_scope_decision.public_source_scope == "supplied_only" else None)})
            if invocation.tool_name == "browser_run_task":
                invocation = replace(invocation, flow_context={**(invocation.flow_context or {}),
                    "_runtime_supplied_only": self.turn_tool_scope_decision.public_source_scope == "supplied_only"})
            if (invocation.tool_name == "create_live_tracker"
                    and (picked := self.turn_tool_scope_decision.tracking_answer)):
                # The picked label stated these values. Explicit arguments win.
                window = {"duration_seconds", "expires_at"}
                given = {name for name, value in invocation.arguments.items() if value is not None}
                defaults = {name: picked[name] for name in (*window, "interval_seconds")
                            if name in picked and name not in given and not (name in window and given & window)}
                invocation = replace(invocation, arguments={**invocation.arguments, **defaults})
            result = self._delegate.invoke(invocation)
            if (self.turn_tool_scope_decision.public_source_scope == "supplied_only"
                    and result.status == "completed" and not result.error and isinstance(result.output, dict)
                    and (invocation.tool_name == "browser_navigate" and result.output.get("result_kind") == "browser_navigation"
                         or invocation.tool_name == "browser_snapshot" and invocation.arguments.get("url")
                         and supplied_page_matches(invocation.arguments["url"], result.output.get("page_url")))
                    and isinstance(session := result.output.get("session_id"), str) and session):
                self._supplied_sessions[session] = invocation.arguments["url"]
            if (invocation.tool_name == "browser_close" and result.status == "completed"
                    and isinstance(result.output, dict) and isinstance(closed := result.output.get("closed"), str)):
                self._supplied_sessions.pop(closed, None)
            if (self.turn_tool_scope_decision.public_source_scope == "supplied_only"
                    and result.status == "completed" and not result.error
                    and invocation.tool_name in {"browser_read_pages", "browser_run_task"}):
                from nullion.structured_handoff import tool_records
                from nullion.search_coverage import public_source_url
                self._captured_media.update(url for row in tool_records([result])
                                            if (url := public_source_url(row.get("image_url"))))
            if invocation.tool_name == "chat_history_search" and result.status == "completed" and isinstance(result.output, dict):
                verified_extensions = {
                    str(ref.get("extension") or "").lower()
                    for match in result.output.get("matches", []) if isinstance(match, dict)
                    for ref in match.get("artifact_refs", []) if isinstance(ref, dict)
                    if ref.get("availability") == "available"
                    and ref.get("extension") in VALID_ATTACHMENT_EXTENSIONS
                }
                if verified_extensions:
                    # Existing document evidence permits its read/discovery tools;
                    # a historical reference is never a new-artifact receipt.
                    self._evidence = replace(self._evidence, existing_named_artifact_extensions=tuple(sorted(
                        set(self._evidence.existing_named_artifact_extensions) | verified_extensions)))
            return result
        return ToolResult(
            invocation_id=invocation.invocation_id,
            tool_name=invocation.tool_name,
            status="denied",
            output={
                "reason": "tool_requires_structured_turn_scope",
                "has_url_target": self._evidence.has_url_target,
                "has_attachments": self._evidence.has_attachments,
                "requested_extensions": list(self._evidence.requested_extensions),
                "context_linked": self._evidence.context_linked,
                "slash_prefixed_literal": self._evidence.slash_prefixed_literal,
                "web_action": self.turn_tool_scope_decision.web_action,
                "scheduler_action": self.turn_tool_scope_decision.scheduler_action,
                "skill_pack_action": self.turn_tool_scope_decision.skill_pack_action,
                "requested_tool_names": list(self.turn_tool_scope_decision.requested_tool_names),
                "required_tool_names": list(self.turn_tool_scope_decision.required_tool_names),
                "requested_artifact_extensions": list(self.turn_tool_scope_decision.requested_artifact_extensions),
                "suppress_activity": True,
            },
            error=f"Tool requires structured turn evidence: {invocation.tool_name}",
        )

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)


def turn_is_context_linked(conversation_result: object | None) -> bool:
    turn = getattr(conversation_result, "turn", None)
    if getattr(turn, "parent_turn_id", None) is not None:
        return True
    disposition = getattr(turn, "disposition", None)
    disposition_value = str(getattr(disposition, "value", disposition) or "").strip()
    if disposition_value == ConversationTurnDisposition.INDEPENDENT.value:
        # The persisted turn relationship is authoritative. A stale task-frame
        # continuation hint must not reopen history or tool scope after /new.
        return False
    if disposition in _CONTEXT_LINK_DISPOSITIONS:
        return True
    try:
        normalized_disposition = ConversationTurnDisposition(str(disposition))
    except (TypeError, ValueError):
        normalized_disposition = None
    if normalized_disposition in _CONTEXT_LINK_DISPOSITIONS:
        return True
    continuation = getattr(conversation_result, "task_frame_continuation", None)
    mode = getattr(continuation, "mode", None)
    if mode is None:
        return False
    try:
        normalized_mode = TaskFrameContinuationMode(str(getattr(mode, "value", mode)))
    except (TypeError, ValueError):
        return False
    return normalized_mode is not TaskFrameContinuationMode.START_NEW


def should_include_prior_turn_messages(conversation_result: object | None, *, has_prior_turns: bool) -> bool:
    return bool(has_prior_turns and turn_is_context_linked(conversation_result))


def supplies_page(message: str) -> bool:
    """Whether the message gives a page to work with, by its address.

    A website written as example.com only names the site, just as its plain name does. The main model
    plans that itself, so it needs no scope decision before it."""

    for token in message.split():
        target = extract_url_target(token)
        if target is not None:
            address = urlsplit(target.value)
            try:
                port = address.port
            except ValueError:  # Words behind a colon are no port.
                port = None
            if "://" in token or address.path.strip("/") or address.query or port:
                return True
    return False


def build_turn_tool_evidence(
    *,
    user_message: str,
    conversation_result: object | None,
    has_attachments: bool = False,
    requested_extensions: Iterable[str] | None = None,
    existing_named_artifact_extensions: Iterable[str] | None = None,
    existing_named_artifact_paths: Iterable[str] | None = None,
    saved_history_available: bool = False,
    numbered_option_selected: bool = False,
    prior_tool_scopes: Iterable[str] | None = None,
    linked_user_messages: Iterable[str] = (),
    retained_read_available: bool = False,
) -> TurnToolEvidence:
    normalized_extensions = tuple(
        dict.fromkeys(
            extension
            for extension in (
                str(raw or "").strip().lower()
                for raw in (requested_extensions or ())
            )
            if extension.startswith(".")
        )
    )
    normalized_prior_tool_scopes = tuple(
        dict.fromkeys(
            scope
            for scope in (
                str(raw or "").strip().lower()
                for raw in (prior_tool_scopes or ())
            )
            if scope in _KNOWN_PRIOR_TOOL_SCOPES
        )
    )
    normalized_existing_named_artifact_extensions = tuple(
        dict.fromkeys(
            extension
            for extension in (
                str(raw or "").strip().lower()
                for raw in (existing_named_artifact_extensions or ())
            )
            if extension.startswith(".")
        )
    )
    return TurnToolEvidence(
        has_url_target=supplies_page(user_message),
        has_attachments=bool(has_attachments),
        has_email_address_target=_has_email_address_target(user_message),
        requested_extensions=normalized_extensions,
        existing_named_artifact_extensions=normalized_existing_named_artifact_extensions,
        existing_named_artifact_paths=tuple(str(path) for path in existing_named_artifact_paths or ()),
        context_linked=turn_is_context_linked(conversation_result),
        saved_history_available=bool(saved_history_available),
        slash_prefixed_literal=is_slash_prefixed_literal_message(user_message),
        numbered_option_selected=bool(numbered_option_selected),
        prior_tool_scopes=normalized_prior_tool_scopes,
        current_user_message=str(user_message or ""),
        submitted_user_message=getattr(getattr(conversation_result, "turn", None), "user_message", None),
        linked_user_messages=tuple(str(message) for message in linked_user_messages)
            if turn_is_context_linked(conversation_result) else (),
        retained_read_available=bool(retained_read_available and turn_is_context_linked(conversation_result)),
    )


def is_slash_prefixed_literal_message(user_message: object) -> bool:
    return str(user_message or "").strip().startswith("/")


def _registry_has_scoped_special_tools(registry) -> bool:
    try:
        specs = registry.list_specs()
    except Exception:
        specs = ()
    for spec in specs:
        name = str(getattr(spec, "name", "") or "")
        tags = ScopedTurnToolRegistry._spec_tags(spec)
        if (
            name in CRON_EXECUTION_BLOCKED_TOOLS
            or tags.intersection(CRON_EXECUTION_BLOCKED_CAPABILITY_TAGS)
            or name in _URL_BOUNDARY_TOOLS
            or name in _CONNECTOR_TOOLS
            or tags.intersection(_CONNECTOR_CAPABILITY_TAGS)
            or name in _SKILL_PACK_TOOLS
            or tags.intersection(_SKILL_PACK_CAPABILITY_TAGS)
            or name in _LOCAL_SHELL_TOOLS
            or name in {"market_quote", "weather_forecast"}
            or "settings" in tags
            or tags.intersection(_DIRECT_PUBLIC_READ_CAPABILITY_TAGS)
        ):
            return True
    if specs:
        return False
    for definition in registry.list_tool_definitions():
        name = str(definition.get("name") or "")
        tags = ScopedTurnToolRegistry._definition_tags(definition)
        if (
            name in CRON_EXECUTION_BLOCKED_TOOLS
            or tags.intersection(CRON_EXECUTION_BLOCKED_CAPABILITY_TAGS)
            or name in _URL_BOUNDARY_TOOLS
            or name in _CONNECTOR_TOOLS
            or tags.intersection(_CONNECTOR_CAPABILITY_TAGS)
            or name in _SKILL_PACK_TOOLS
            or tags.intersection(_SKILL_PACK_CAPABILITY_TAGS)
            or name in _LOCAL_SHELL_TOOLS
            or name in {"market_quote", "weather_forecast"}
            or "settings" in tags
            or tags.intersection(_DIRECT_PUBLIC_READ_CAPABILITY_TAGS)
        ):
            return True
    return False


def _browser_capture_scope_values(payload, user_message=None):
    """Parse a model-selected extent; quoted evidence is provenance, not intent proof."""
    extent = payload.get("browser_capture_extent", "auto")
    quote = payload.get("browser_capture_request_evidence", "")
    quote = quote.strip() if isinstance(quote, str) and len(quote) <= 1200 else ""
    if not isinstance(extent, str) or extent not in {"auto", "viewport", "full_page"}:
        extent = "auto"
    if extent == "full_page" and (not quote or (user_message is not None
            and " ".join(quote.split()) not in " ".join(str(user_message).split()))):
        extent, quote = "auto", ""
    return {"browser_capture_extent": extent, "browser_capture_request_evidence": quote}


def _research_scope_values(payload):
    effort = payload.get('research_effort', 'standard')
    questions = payload.get('research_questions', ())
    return {'research_effort': effort if isinstance(effort, str) and effort in RESEARCH_EFFORTS else 'standard',
        'research_questions': tuple(q for q in questions if isinstance(q, str) and 0 < len(q) <= 1200)[:16]
            if isinstance(questions, (list, tuple)) else (),
        'whole_documents': payload.get('whole_documents') is True}


_SCOPE_DECISION_ADAPTER = TypeAdapter(TurnToolScopeDecision)
_RUNTIME_SCOPE_FIELDS = {"plans_new_reads", "evidence_policy_open", "tracking_answer", "scheduler_effect_actions", "source_artifact_retrieval_only"}
_SCOPE_TAG_DEFAULTS = {
    "requested_outcome": ("unspecified", _REQUESTED_OUTCOMES),
    "web_action": ("none", _WEB_ACTIONS),
    "scheduler_action": ("none", _SCHEDULER_ACTIONS),
    "skill_pack_action": ("none", _SKILL_PACK_ACTIONS),
}


@lru_cache(maxsize=1)
def _scope_decision_prompt_contract():
    """Project the wire schema into a compact provider-neutral prompt."""
    sample = _SCOPE_DECISION_ADAPTER.dump_python(TurnToolScopeDecision(), mode="json",
        exclude=_RUNTIME_SCOPE_FIELDS | {"source_artifact_extensions", "valid"})
    choices = {
        **{name: (default, *sorted(values - {default}))
           for name, (default, values) in _SCOPE_TAG_DEFAULTS.items()},
        "browser_capture_extent": ("auto", "viewport", "full_page"),
        "tracking_mode": ("unspecified", "live", "recurring", "clarify"),
        "evidence_policy": ("fresh", "retained", "mixed"),
        "scheduler_selection_policy": ("none", "user_selected", "delegate_one"),
        "scheduler_target_scope": ("none", "all_current_workspace"),
        "research_effort": RESEARCH_EFFORTS,
    }
    for name, options in choices.items():
        sample[name] = "|".join(options)
    for name, value in sample.items():
        if isinstance(value, list):
            sample[name] = ["string"]
    return json.dumps(sample, separators=(",", ":"))


def _scope_decision_from_wire(payload: object, *, cached: bool) -> TurnToolScopeDecision | None:
    """Normalize provider and cached payloads before validating the shared contract."""
    if not isinstance(payload, dict):
        return None
    values = {name: str(payload.get(name) or default).strip().lower()
              for name, (default, _) in _SCOPE_TAG_DEFAULTS.items()}
    for name, (default, allowed) in _SCOPE_TAG_DEFAULTS.items():
        if values[name] not in allowed:
            if cached:
                return None
            values[name] = default
    policy = payload.get("evidence_policy", "fresh")
    if not isinstance(policy, str) or policy not in {"fresh", "retained", "mixed"}:
        return None
    values.update(_browser_capture_scope_values(payload), **_research_scope_values(payload), evidence_policy=policy,
                  browser_only=payload.get("browser_only") is True)
    if payload.get("public_source_scope") in ("supplied_only", "listed_items"):
        values["public_source_scope"] = payload["public_source_scope"]
    for name, action, allowed in (
        ("scheduler_selection_policy", "run", {"user_selected", "delegate_one"}),
        ("scheduler_target_scope", "mutate", {"all_current_workspace"}),
    ):
        value = str(payload.get(name) or "none").strip().lower()
        values[name] = value if values["scheduler_action"] == action and value in allowed else "none"
    toggle = payload.get("scheduler_toggle_enabled")
    values["scheduler_toggle_enabled"] = toggle if isinstance(toggle, bool) else None
    tracking = payload.get("tracking_mode")
    values["tracking_mode"] = (tracking if isinstance(tracking, str)
                               and tracking in {"live", "recurring", "clarify"} else "unspecified")
    connector_ids = payload.get("connector_app_ids")
    if values["skill_pack_action"] == "connector" and isinstance(connector_ids, list):
        values["connector_app_ids"] = _unique_connector_app_ids(connector_ids)
    for name in ("requested_tool_names", "required_tool_names"):
        names = payload.get(name)
        values[name] = tuple(dict.fromkeys(str(item).strip() for item in names
                            if item and str(item).strip())) if isinstance(names, list) else ()
    excluded = _validated_artifact_extensions(payload.get("excluded_artifact_extensions"))
    embedded = tuple(ext for ext in _validated_embedded_media_artifact_extensions(
        payload.get("required_embedded_media_extensions")) if ext not in excluded)
    requested = _validated_artifact_extensions(payload.get("requested_artifact_extensions"))
    values.update(excluded_artifact_extensions=excluded, required_embedded_media_extensions=embedded,
                  requested_artifact_extensions=tuple(dict.fromkeys(ext for ext in (*requested, *embedded)
                                                                    if ext not in excluded)))
    if cached and isinstance(extensions := payload.get("source_artifact_extensions"), list):
        values["source_artifact_extensions"] = _validated_artifact_extensions(extensions)
    try:
        confidence = float(payload.get("confidence") or 0.0)
    except (TypeError, ValueError):
        confidence = 0.0
    values.update(confidence=max(0.0, min(1.0, confidence)), valid=bool(payload.get("valid")) if cached else True,
        connector_source_user_requested=bool(payload.get("connector_source_user_requested")),
        connector_source_evidence=str(payload.get("connector_source_evidence") or "").strip(),
        source_artifact_delivery_requested=payload.get("source_artifact_delivery_requested") is True,
        source_artifact_request_evidence=str(payload.get("source_artifact_request_evidence") or ""))
    try:
        return _SCOPE_DECISION_ADAPTER.validate_python(values)
    except ValidationError:
        return None


def _parse_turn_tool_scope_decision(text: str) -> TurnToolScopeDecision:
    from nullion.model_json import parse_model_json

    return _scope_decision_from_wire(parse_model_json(text, container=dict), cached=False) or TurnToolScopeDecision()


def _tool_scope_decision_to_payload(decision: TurnToolScopeDecision) -> dict[str, object]:
    return _SCOPE_DECISION_ADAPTER.dump_python(decision, mode="json", exclude=_RUNTIME_SCOPE_FIELDS)


def _tool_scope_decision_from_payload(payload: object) -> TurnToolScopeDecision | None:
    return _scope_decision_from_wire(payload, cached=True)


def _tool_scope_registry_signature(registry: object) -> object:
    try:
        specs = registry.list_specs()
    except Exception:
        try:
            definitions = registry.list_tool_definitions()
        except Exception:
            return (type(registry).__name__, "unavailable")
        return tuple(
            (
                str(definition.get("name") or ""),
                tuple(str(tag) for tag in (definition.get("capability_tags") or ())),
                str(definition.get("side_effect_class") or ""),
                str(definition.get("risk_level") or ""),
                bool(definition.get("requires_approval")),
                definition.get("code_mode_allowed"),
                definition.get("code_mode_keep_native") is True,
            )
            for definition in definitions
        )
    return tuple(
        (
            str(getattr(spec, "name", "") or ""),
            tuple(str(tag) for tag in (getattr(spec, "capability_tags", ()) or ())),
            str(getattr(getattr(spec, "side_effect_class", None), "value", "")),
            str(getattr(getattr(spec, "risk_level", None), "value", "")),
            bool(getattr(spec, "requires_approval", False)),
            getattr(spec, "code_mode_allowed", None),
            getattr(spec, "code_mode_keep_native", False) is True,
        )
        for spec in specs
    )


def _tool_scope_classifier_max_tokens() -> int:
    try:
        value = int(os.environ.get("NULLION_TOOL_SCOPE_CLASSIFIER_MAX_TOKENS", "1536"))
    except ValueError:
        value = 1536
    return max(32, value)


def _tool_scope_classifier_timeout_seconds() -> float:
    try:
        value = float(os.environ.get("NULLION_TOOL_SCOPE_CLASSIFIER_TIMEOUT_SECONDS", "30"))
    except ValueError:
        value = 30.0
    return max(0.5, value)


def _connectors_of_this_person(registry: object) -> list[dict[str, object]]:
    from nullion.connector_prompt_context import connectors_for_tools

    return connectors_for_tools(_active_connector_provider_context(), registry)[:12]


def _active_connector_provider_context() -> list[dict[str, object]]:
    """Structured connector/package facts for the scope classifier.

    This is runtime evidence, not prompt parsing: installed packages and active
    connections describe which connector-backed tool families may be relevant.
    """
    try:
        from nullion.connections import ProviderConnection, connection_has_runtime_credentials, load_connection_registry
        from nullion.connector_mcp import known_tool_names
        from nullion.mcp_input import plain_line
        from nullion.skill_pack_installer import (
            get_installed_skill_pack,
            list_installed_skill_packs,
            list_skill_pack_reference_paths,
        )
    except Exception:
        return []
    providers: list[dict[str, object]] = []
    try:
        connections = load_connection_registry().connections
    except Exception:
        connections = []
    try:
        installed_packs = tuple(list_installed_skill_packs())
    except Exception:
        installed_packs = ()
    addresses: dict[str, str] = {}
    tool_names: dict[str, list[str]] = {}
    for connection in connections:
        provider_id = str(getattr(connection, "provider_id", "") or "").strip()
        if not provider_id or not getattr(connection, "active", True):
            continue
        normalized = provider_id.lower()
        if not (normalized.startswith("skill_pack_connector_") or normalized.endswith("_connector_provider")):
            continue
        connection_id = str(getattr(connection, "connection_id", "") or provider_id)  # Two people can have the same name.
        if not isinstance(connection, ProviderConnection) or connection_has_runtime_credentials(connection):
            addresses[connection_id] = str(getattr(connection, "provider_profile", None) or "")
            tool_names[connection_id] = known_tool_names(connection)
        permission_mode = str(getattr(connection, "permission_mode", "") or "read")
        entry: dict[str, object] = {
            "provider_id": provider_id,
            "connection_id": connection_id,
            "display_name": plain_line(getattr(connection, "display_name", ""))[:60].rstrip() or provider_id,
            "permission_mode": permission_mode,
            "credential_scope": str(getattr(connection, "credential_scope", "") or "workspace"),
            "workspace_id": str(getattr(connection, "workspace_id", "") or "workspace_admin"),
            "structured_tools": ["connector_request"],
        }
        raw_structured_tools = getattr(connection, "structured_tools", None)
        if raw_structured_tools is not None:
            structured_tools = [
                str(tool or "").strip()
                for tool in raw_structured_tools
                if str(tool or "").strip() in _CONNECTOR_TYPED_TOOLS
            ]
            if structured_tools:
                entry["structured_tools"] = list(dict.fromkeys(["connector_request", *structured_tools]))
        elif normalized.endswith("_connector_provider") and getattr(connection, "protocol", None) != "mcp":
            structured_tools = ["connector_request", "email_search", "email_read", "email_attachment_read", "calendar_list"]
            if permission_mode == "write":
                structured_tools.extend(
                    ["email_send", "calendar_create", "calendar_update", "calendar_respond", "calendar_delete"]
                )
            entry["structured_tools"] = structured_tools
        skill_pack_id = _installed_connector_skill_pack_id_for_connection(
            provider_id,
            connection=connection,
            installed_packs=installed_packs,
        )
        pack = get_installed_skill_pack(skill_pack_id) if skill_pack_id else None
        if pack is not None:
            entry["skill_pack_id"] = getattr(pack, "pack_id", skill_pack_id)
            try:
                reference_paths = list(list_skill_pack_reference_paths(pack.pack_id))
            except Exception:
                reference_paths = []
            if reference_paths:
                entry["reference_paths"] = reference_paths[:500]
                entry["reference_path_count"] = len(reference_paths)
                app_ids: list[str] = []
                for path in reference_paths:
                    parts = str(path or "").split("/")
                    if len(parts) >= 3 and parts[0] == "references" and parts[-1].lower() == "readme.md":
                        app_id = parts[1].strip().lower()
                        if app_id and app_id not in app_ids:
                            app_ids.append(app_id)
                if app_ids:
                    # These identifiers advertise supported routes, not OAuth
                    # connections. Keep the scope field compatible, but carry
                    # its provenance to every downstream model decision.
                    entry["active_app_ids"] = app_ids[:500]
                    entry["app_inventory_kind"] = "supported_catalogue"
                    read_tools: list[str] = []
                    write_tools: list[str] = []
                    if "google-mail" in app_ids:
                        read_tools.extend(["email_search", "email_read", "email_attachment_read"])
                        if permission_mode == "write":
                            write_tools.append("email_send")
                    if "google-calendar" in app_ids:
                        read_tools.append("calendar_list")
                        if permission_mode == "write":
                            write_tools.extend(["calendar_create", "calendar_update", "calendar_respond", "calendar_delete"])
                    structured_tools = ["connector_request", *read_tools, *write_tools]
                    entry["structured_tools"] = structured_tools
        providers.append(entry)
    _name_directly_connected_services(providers, addresses)
    for provider in providers:
        if provider.get("app_inventory_kind") == "connected_service" and (names := tool_names.get(provider["connection_id"])):
            provider["service_tools"] = names
    try:
        from nullion.connector_prompt_context import cache_active_connector_app_ids

        cache_active_connector_app_ids(providers)
    except Exception:
        logger.debug("Unable to cache active connector app ids", exc_info=True)
    return providers


def _name_directly_connected_services(providers: list[dict[str, object]], addresses: Mapping[str, str]) -> None:
    """Make a connection without an app catalogue selectable by its own name, because sources are chosen by app ID.

    `addresses` holds the connections that have their key. The others can't be used, so they get no name here.
    """
    catalogue = any(provider.get("active_app_ids") for provider in providers)
    for provider in providers:
        if provider.get("active_app_ids") or provider["connection_id"] not in addresses:
            continue
        app_ids = [re.sub(r"\s+", "-", _normalize_connector_app_id(provider["display_name"]))]
        if not catalogue:
            # Without any catalogue its mail and calendar tools were open. They stay open beside its name.
            app_ids += filter(None, map(_connector_app_id_for_typed_tool, provider["structured_tools"]))
        else:
            # Mail and calendar go through the gateway that lists those apps, not through any other service.
            provider["structured_tools"] = ["connector_request"]
        provider["active_app_ids"] = list(dict.fromkeys(app_ids))
        provider["app_inventory_kind"] = "connected_service"
        # The model needs the exact address. Anything secret someone put into it stays out.
        address = urlsplit(addresses[provider["connection_id"]])
        if address.scheme in {"http", "https"} and address.hostname:
            provider["address"] = urlunsplit((address.scheme, address.netloc.rpartition("@")[2], address.path, "", ""))


def _installed_connector_skill_pack_id_for_connection(
    provider_id: str,
    *,
    connection: object | None,
    installed_packs: Iterable[object],
) -> str:
    normalized_provider = str(provider_id or "").strip().lower()
    packs = tuple(installed_packs)
    for candidate in packs:
        candidate_id = str(getattr(candidate, "pack_id", "") or "").strip().lower()
        slug = re.sub(r"[^a-z0-9]+", "_", candidate_id).strip("_")
        if candidate_id and f"skill_pack_connector_{slug}" == normalized_provider:
            return candidate_id
    for candidate in packs:
        candidate_id = str(getattr(candidate, "pack_id", "") or "").strip().lower()
        if candidate_id and _connection_matches_installed_connector_pack(connection, candidate):
            return candidate_id
    return ""


def _connection_matches_installed_connector_pack(connection: object | None, pack: object) -> bool:
    if connection is None:
        return False
    provider_profile = str(getattr(connection, "provider_profile", "") or "").strip()
    if not provider_profile:
        return False
    pack_bases = _installed_connector_pack_base_urls(pack)
    if not pack_bases or not any(_connector_base_urls_match(provider_profile, candidate) for candidate in pack_bases):
        return False
    required_envs = set(_installed_connector_pack_required_env_vars(pack))
    if not required_envs:
        return False
    credential_ref = str(getattr(connection, "credential_ref", "") or "").strip().removeprefix("env:")
    return bool(credential_ref and credential_ref in required_envs)


def _installed_connector_pack_required_env_vars(pack: object) -> tuple[str, ...]:
    pack_path = Path(str(getattr(pack, "path", "") or ""))
    if not pack_path.exists():
        return ()
    env_vars: list[str] = []
    for skill_file in sorted(pack_path.rglob("SKILL.md")):
        try:
            text = skill_file.read_text(encoding="utf-8", errors="replace")
        except Exception:
            continue
        in_env_block = False
        for raw_line in text.splitlines():
            line = raw_line.rstrip()
            stripped = line.strip()
            if stripped == "env:":
                in_env_block = True
                continue
            if in_env_block and stripped.startswith("- "):
                name = stripped.removeprefix("- ").strip().strip("'\"")
                if re.fullmatch(r"[A-Z][A-Z0-9_]*", name):
                    env_vars.append(name)
                continue
            if in_env_block and stripped and not line.startswith((" ", "\t")):
                in_env_block = False
    return tuple(dict.fromkeys(env_vars))


def _installed_connector_pack_base_urls(pack: object) -> tuple[str, ...]:
    pack_path = Path(str(getattr(pack, "path", "") or ""))
    if not pack_path.exists():
        return ()
    urls: list[str] = []
    for skill_file in sorted(pack_path.rglob("SKILL.md")):
        try:
            text = skill_file.read_text(encoding="utf-8", errors="replace")
        except Exception:
            continue
        base_context_lines = 0
        for line in text.splitlines():
            normalized_line = line.lower()
            starts_base_context = (
                "base url" in normalized_line
                or "base_url" in normalized_line
                or "endpoint base" in normalized_line
            )
            if starts_base_context:
                base_context_lines = 8
            if not starts_base_context and base_context_lines <= 0:
                continue
            for match in re.finditer(r"https?://[^\s`'\"<>)]+", line):
                raw_url = match.group(0).rstrip(".,;:")
                parsed = urlparse(raw_url)
                if parsed.scheme not in {"http", "https"} or not parsed.hostname:
                    continue
                if any(marker in raw_url for marker in ("{", "}", "<", ">")):
                    path = parsed.path
                    cut_positions = [pos for marker in ("{", "<") if (pos := path.find(marker)) >= 0]
                    if cut_positions:
                        path = path[: min(cut_positions)]
                    raw_url = f"{parsed.scheme}://{parsed.netloc}{path.rstrip('/')}/"
                urls.append(raw_url)
            if base_context_lines > 0:
                base_context_lines -= 1
    return tuple(dict.fromkeys(_normalized_connector_base_url(url) for url in urls if _normalized_connector_base_url(url)))


def _normalized_connector_base_url(value: object) -> str:
    parsed = urlparse(str(value or "").strip())
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        return ""
    netloc = parsed.netloc.lower()
    path = (parsed.path or "/").rstrip("/") + "/"
    return f"{parsed.scheme.lower()}://{netloc}{path}"


def _connector_base_urls_match(left: object, right: object) -> bool:
    left_url = _normalized_connector_base_url(left)
    right_url = _normalized_connector_base_url(right)
    if not left_url or not right_url:
        return False
    left_parsed = urlparse(left_url)
    right_parsed = urlparse(right_url)
    if left_parsed.scheme != right_parsed.scheme or left_parsed.netloc != right_parsed.netloc:
        return False
    left_path = left_parsed.path.rstrip("/") + "/"
    right_path = right_parsed.path.rstrip("/") + "/"
    return left_path.startswith(right_path) or right_path.startswith(left_path)


def _runtime_has_active_connector_provider() -> bool:
    try:
        from nullion.connections import load_connection_registry
    except Exception:
        return False
    try:
        connections = load_connection_registry().connections
    except Exception:
        return False
    for connection in connections:
        provider_id = str(getattr(connection, "provider_id", "") or "").strip().lower()
        if not provider_id or not getattr(connection, "active", True):
            continue
        if provider_id.startswith("skill_pack_connector_") or provider_id.endswith("_connector_provider"):
            return True
    return False


def _active_connector_app_ids_from_context(providers: Iterable[object]) -> tuple[str, ...]:
    app_ids: list[object] = []
    for provider in providers:
        if isinstance(provider, Mapping):
            raw = provider.get("active_app_ids")
            if isinstance(raw, (list, tuple)):
                app_ids.extend(raw)
    return _unique_connector_app_ids(app_ids)


def _active_connector_app_id_providers_for_scope_decision(
    *,
    allow_runtime_load: bool = True,
) -> tuple[dict[str, tuple[str, ...]], ...]:
    cached = cached_active_connector_app_id_providers(allow_persistent=allow_runtime_load)
    if cached:
        return cached
    if not allow_runtime_load:
        return ()
    app_ids = _active_connector_app_ids_from_context(_active_connector_provider_context())
    if not app_ids:
        return ()
    return ({"active_app_ids": app_ids},)


def _structured_connector_tool_family_app_ids_for_message(
    user_message: str,
    providers: Iterable[object],
) -> tuple[str, ...]:
    raw_text = str(user_message or "").casefold()
    mentioned: list[str] = []
    for provider in providers:
        if not isinstance(provider, Mapping):
            continue
        raw_active_app_ids = provider.get("active_app_ids")
        active_app_ids = set(
            _unique_connector_app_ids(raw_active_app_ids if isinstance(raw_active_app_ids, (list, tuple)) else ())
        )
        if not active_app_ids:
            continue
        raw_tools = provider.get("structured_tools")
        structured_tools = raw_tools if isinstance(raw_tools, (list, tuple)) else ()
        for raw_tool_name in structured_tools:
            tool_name = str(raw_tool_name or "").strip()
            if tool_name not in _CONNECTOR_TYPED_TOOLS:
                continue
            app_id = _connector_app_id_for_typed_tool(tool_name)
            if not app_id or app_id not in active_app_ids or app_id in mentioned:
                continue
            # A complete registered tool identifier is an explicit metadata
            # reference. Natural-language families/aliases need model scope.
            if identifier_stands_alone(raw_text, tool_name.casefold()):
                mentioned.append(app_id)
    return tuple(mentioned)


def _mentioned_active_connector_app_ids_for_scope(
    user_message: str,
    active_connector_providers: Iterable[object],
) -> tuple[str, ...]:
    providers = _active_connector_app_id_providers_for_scope_decision()
    mentioned = tuple(
        dict.fromkeys(
            (
                *mentioned_connector_app_ids(user_message, providers),
                *_structured_connector_tool_family_app_ids_for_message(user_message, providers),
            )
        )
    )
    if not mentioned:
        return ()
    active_app_ids = set(_active_connector_app_ids_from_context(active_connector_providers))
    return tuple(app_id for app_id in mentioned if app_id in active_app_ids)


def _connector_structured_tools_from_context(providers: Iterable[object]) -> set[str]:
    tools: set[str] = set()
    for provider in providers:
        if not isinstance(provider, Mapping):
            continue
        structured = provider.get("structured_tools")
        if isinstance(structured, (list, tuple)):
            tools.update(str(tool or "").strip() for tool in structured if str(tool or "").strip())
    return tools


def _connector_read_source_summaries(
    providers: Iterable[object],
    *,
    available_tool_names: Iterable[object],
) -> list[dict[str, object]]:
    available = {str(tool or "").strip() for tool in available_tool_names if str(tool or "").strip()}
    summaries: list[dict[str, object]] = []
    for provider in providers:
        if not isinstance(provider, Mapping):
            continue
        raw_tools = provider.get("structured_tools")
        structured_tools = {
            str(tool or "").strip()
            for tool in (raw_tools if isinstance(raw_tools, (list, tuple)) else ())
            if str(tool or "").strip()
        }
        read_tools = sorted(structured_tools.intersection(_CONNECTOR_FIRST_CLASS_READ_TOOLS).intersection(available))
        if not read_tools:
            continue
        raw_app_ids = provider.get("active_app_ids")
        app_ids = _unique_connector_app_ids(raw_app_ids if isinstance(raw_app_ids, (list, tuple)) else ())
        summary = {
            "display_name": str(provider.get("display_name") or "Connector provider").strip(),
            "active_app_ids": list(app_ids),
            "read_tools": read_tools,
            "permission_mode": str(provider.get("permission_mode") or "read").strip() or "read",
        }
        if provider.get("app_inventory_kind") == "supported_catalogue":
            summary["app_inventory_kind"] = "supported_catalogue"
        summaries.append(summary)
    return summaries[:12]


def _default_connector_tools_for_scope(
    connector_structured_tools: set[str],
    *,
    explicitly_requested_tools: set[str],
) -> set[str]:
    selected = set(connector_structured_tools)
    if explicitly_requested_tools:
        selected.intersection_update(explicitly_requested_tools)
    first_class_read_tools = selected.intersection(_CONNECTOR_FIRST_CLASS_READ_TOOLS)
    if first_class_read_tools and "connector_request" not in explicitly_requested_tools:
        selected.discard("connector_request")
    return selected


def _connector_tool_allowed_for_app_scope(tool_name: str, selected_app_ids: set[str]) -> bool:
    if not selected_app_ids:
        return True
    if tool_name in {"connector_request", "skill_pack_read"}:
        return True
    if tool_name in {"email_send", "email_search", "email_read", "email_attachment_read"}:
        return "google-mail" in selected_app_ids
    if tool_name in {"calendar_list", "calendar_create", "calendar_update", "calendar_respond", "calendar_delete"}:
        return "google-calendar" in selected_app_ids
    return True


def _connector_app_id_for_typed_tool(tool_name: str) -> str | None:
    if tool_name in {"email_send", "email_search", "email_read", "email_attachment_read"}:
        return "google-mail"
    if tool_name in {"calendar_list", "calendar_create", "calendar_update", "calendar_respond", "calendar_delete"}:
        return "google-calendar"
    return None


def _requested_connector_app_ids_match_typed_tools(
    requested_app_ids: Iterable[object],
    requested_tool_names: Iterable[object],
) -> bool:
    app_ids = set(_unique_connector_app_ids(requested_app_ids))
    if not app_ids:
        return False
    tool_app_ids = {
        app_id
        for app_id in (
            _connector_app_id_for_typed_tool(str(tool_name or "").strip())
            for tool_name in requested_tool_names
        )
        if app_id
    }
    return bool(tool_app_ids) and app_ids.issubset(tool_app_ids)


def _connector_source_token_scope_decision(
    *,
    user_message: str,
    registry,
    active_connector_providers: Iterable[object],
    requested_artifact_extensions: Iterable[str] = (),
    required_embedded_media_extensions: Iterable[str] = (),
) -> TurnToolScopeDecision | None:
    app_ids = _mentioned_active_connector_app_ids_for_scope(user_message, active_connector_providers)
    if not app_ids:
        return None
    try:
        available_names = {str(getattr(spec, "name", "") or "") for spec in registry.list_specs()}
    except Exception:
        try:
            available_names = {str(definition.get("name") or "") for definition in registry.list_tool_definitions()}
        except Exception:
            available_names = set()
    connector_tools = _connector_structured_tools_from_context(active_connector_providers).intersection(available_names)
    selected_app_ids = set(app_ids)
    include_attachment_read = bool(requested_artifact_extensions or required_embedded_media_extensions)
    read_tools = tuple(
        sorted(
            tool_name
            for tool_name in connector_tools
            if tool_name in _CONNECTOR_FIRST_CLASS_READ_TOOLS
            and _connector_tool_allowed_for_app_scope(tool_name, selected_app_ids)
            and (tool_name != "email_attachment_read" or include_attachment_read)
        )
    )
    if not read_tools:
        return None
    return TurnToolScopeDecision(
        skill_pack_action="connector",
        connector_app_ids=app_ids,
        connector_source_user_requested=True,
        requested_tool_names=read_tools,
        # A source/tool identifier supplies capability awareness, not an
        # action plan. Requiring every visible read would force body access
        # even when the user asks only for collection headers.
        required_tool_names=(),
        requested_artifact_extensions=tuple(requested_artifact_extensions),
        required_embedded_media_extensions=tuple(required_embedded_media_extensions),
        confidence=1.0,
        valid=True,
    )


def _decision_declares_tool_backed_artifact(
    *,
    requested_tool_names: Iterable[str],
    requested_artifact_extensions: Iterable[str],
    required_embedded_media_extensions: Iterable[str],
) -> bool:
    requested_tools = {str(name or "").strip() for name in requested_tool_names if str(name or "").strip()}
    requested_extensions = {
        str(extension or "").strip().lower()
        for extension in requested_artifact_extensions
        if str(extension or "").strip()
    }
    embedded_extensions = {
        str(extension or "").strip().lower()
        for extension in required_embedded_media_extensions
        if str(extension or "").strip()
    }
    if "browser_image_collect" in requested_tools and embedded_extensions.intersection(
        _EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS
    ):
        return True
    if embedded_extensions.intersection(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS):
        return True
    for extension in requested_extensions:
        if requested_tools.intersection(_ARTIFACT_EXTENSION_TOOLS.get(extension, ())):
            return True
    if "image_generate" in requested_tools and requested_extensions.intersection({".jpg", ".jpeg", ".png", ".webp"}):
        return True
    return False


def _validated_turn_tool_scope_decision(
    decision: TurnToolScopeDecision,
    *,
    evidence: TurnToolEvidence,
    registry,
    active_connector_providers: Iterable[object],
) -> TurnToolScopeDecision:
    decision = replace(decision, **_browser_capture_scope_values({
        "browser_capture_extent": decision.browser_capture_extent,
        "browser_capture_request_evidence": decision.browser_capture_request_evidence,
    }, evidence.current_user_message))
    if decision.evidence_policy in {'retained', 'mixed'} and not evidence.context_linked:
        decision = replace(decision, evidence_policy='fresh')
    normalized_current_user_message = " ".join(
        str(getattr(evidence, "current_user_message", "") or "").split()
    ).casefold()
    connector_source_evidence_verified = _source_quote_is_verified(
        evidence, decision.connector_source_evidence,
        tool_names=decision.requested_tool_names, registry=registry)
    prior_connector_source_selected = bool(
        evidence.context_linked and evidence.has_prior_tool_scope("connector")
    )
    connector_source_user_requested = bool(
        decision.connector_source_user_requested
        and (connector_source_evidence_verified or prior_connector_source_selected)
    )
    connector_source_evidence = (
        str(getattr(decision, "connector_source_evidence", "") or "").strip()
        if connector_source_evidence_verified
        else ""
    )
    requested_tool_names = _validated_requested_tool_names(
        decision.requested_tool_names,
        registry=registry,
        allow_connector=(
            decision.skill_pack_action == "connector"
            and connector_source_user_requested
        ),
        active_connector_providers=active_connector_providers,
    )
    image_generation_unavailable = (
        decision.requested_outcome == "generated_media"
        and "image_generate" not in {
            str(getattr(spec, "name", "") or "")
            for spec in registry.list_specs()
        }
    )
    if image_generation_unavailable:
        requested_tool_names = tuple(
            tool_name
            for tool_name in requested_tool_names
            if tool_name not in _URL_BOUNDARY_TOOLS
            and tool_name not in {"web_search", "browser_image_collect"}
        )
    requested_extension_set = {
        str(extension or "").strip().lower()
        for extension in decision.requested_artifact_extensions
        if str(extension or "").strip()
    }
    browser_screenshot_artifact_contract = (
        "browser_screenshot" in requested_tool_names
        and ".png" in requested_extension_set
        and (
            evidence.artifact_requested
            or (evidence.context_linked and evidence.has_prior_tool_scope("web"))
        )
        and (
            evidence.has_url_target
            or (evidence.context_linked and evidence.has_prior_tool_scope("web"))
        )
    )
    source_request_quote = " ".join(decision.source_artifact_request_evidence.split()).casefold()
    source_artifact_contract = bool(
        decision.source_artifact_delivery_requested
        and source_request_quote
        and source_request_quote in normalized_current_user_message
        and requested_extension_set.intersection({
            extension for spec in registry.list_specs() if spec.name in requested_tool_names
            for extension in getattr(spec, "source_artifact_extensions", ())
        })
    )
    trust_decision_artifact_contract = bool(
        source_artifact_contract
        or evidence.artifact_requested
        or browser_screenshot_artifact_contract
        or _decision_declares_tool_backed_artifact(
            requested_tool_names=requested_tool_names,
            requested_artifact_extensions=decision.requested_artifact_extensions,
            required_embedded_media_extensions=decision.required_embedded_media_extensions,
        )
    )
    decision_artifact_extensions = (
        tuple(decision.requested_artifact_extensions)
        if trust_decision_artifact_contract
        else ()
    )
    trusted_requested_extensions = (
        decision_artifact_extensions
        if decision_artifact_extensions and len(set(evidence.requested_extensions)) > 1
        else tuple(dict.fromkeys([*evidence.requested_extensions, *decision_artifact_extensions]))
    )
    trusted_excluded_extensions = tuple(
        dict.fromkeys(
            [
                *decision.excluded_artifact_extensions,
                *(
                    extension
                    for extension in evidence.requested_extensions
                    if decision_artifact_extensions and extension not in set(trusted_requested_extensions)
                ),
            ]
        )
    )
    if trusted_excluded_extensions:
        trusted_requested_extensions = tuple(
            extension
            for extension in trusted_requested_extensions
            if extension not in set(trusted_excluded_extensions)
        )
    trusted_embedded_extensions = (
        decision.required_embedded_media_extensions
        if trust_decision_artifact_contract
        else ()
    )
    requested_tool_names = tuple(
        tool_name
        for tool_name in requested_tool_names
        if tool_name not in _BROWSER_VISUAL_CAPTURE_TOOLS
        or _browser_visual_capture_allowed_by_extensions(
            tool_name,
            requested_extensions=trusted_requested_extensions,
            embedded_media_extensions=trusted_embedded_extensions,
        )
        or (
            tool_name == "browser_screenshot"
            and (
                evidence.artifact_requested
                or tool_name in decision.required_tool_names
                or (evidence.context_linked and evidence.has_prior_tool_scope("web"))
            )
            and (
                evidence.has_url_target
                or (tool_name in decision.required_tool_names and decision.allow_web_tools)
                or (evidence.context_linked and evidence.has_prior_tool_scope("web"))
            )
        )
    )
    requested_tool_names = _filter_scheduler_requested_tool_names_for_action(
        requested_tool_names,
        decision.scheduler_action,
    )
    if requested_tool_names:
        trusted_embedded_extensions = _supported_scope_embedded_media_extensions(
            requested_tool_names, trusted_embedded_extensions)
    if (
        trusted_embedded_extensions
        and not set(trusted_requested_extensions).intersection(_EMBEDDED_MEDIA_ARTIFACT_EXTENSIONS)
    ):
        trusted_embedded_extensions = ()
    requested_tool_set = set(requested_tool_names)
    required_tool_candidates = (
        _TURN_DECISION_REQUIRED_TOOL_CANDIDATES
        if decision.skill_pack_action == "connector"
        else _SCOPE_REQUIRED_TOOL_CANDIDATES
    )
    required_tool_names = tuple(
        tool_name
        for tool_name in decision.required_tool_names
        if tool_name in requested_tool_set and tool_name in required_tool_candidates
    )
    if evidence.has_email_address_target and "email_send" in requested_tool_set and "email_send" not in required_tool_names:
        required_tool_names = tuple(dict.fromkeys([*required_tool_names, "email_send"]))
    # Preserve the same evidence boundary for all tool families. Only the
    # connector selection varies with installed accounts and user authority.
    connector = decision.skill_pack_action == "connector"
    providers = tuple(active_connector_providers)
    active_ids = set(_active_connector_app_ids_from_context(providers)) if connector and providers else set()
    selected_ids = tuple(identity for identity in decision.connector_app_ids if identity in active_ids)
    keep_connector = connector and providers and connector_source_user_requested and (not active_ids or selected_ids)
    if connector and not keep_connector:
        requested_tool_names = required_tool_names = ()
    source_scope = decision.public_source_scope if evidence.has_url_target else None
    if decision.browser_only or source_scope == "supplied_only":
        requested_tool_names = tuple(name for name in requested_tool_names if name != "web_search")
        required_tool_names = tuple(name for name in required_tool_names if name != "web_search")
    return TurnToolScopeDecision(
        source_artifact_delivery_requested=decision.source_artifact_delivery_requested,
        source_artifact_request_evidence=decision.source_artifact_request_evidence,
        source_artifact_extensions=decision.source_artifact_extensions,
        requested_outcome=decision.requested_outcome,
        browser_capture_extent=decision.browser_capture_extent,
        browser_capture_request_evidence=decision.browser_capture_request_evidence,
        browser_only=decision.browser_only,
        public_source_scope=source_scope,
        evidence_policy=decision.evidence_policy,
        tracking_mode=decision.tracking_mode,
        web_action="none" if image_generation_unavailable else decision.web_action,
        scheduler_action=decision.scheduler_action,
        scheduler_toggle_enabled=decision.scheduler_toggle_enabled if "toggle_cron" in requested_tool_names else None,
        scheduler_selection_policy=decision.scheduler_selection_policy if decision.scheduler_action == "run" else "none",
        scheduler_target_scope=decision.scheduler_target_scope if decision.scheduler_action == "mutate" else "none",
        skill_pack_action=decision.skill_pack_action if not connector or keep_connector else "none",
        connector_app_ids=selected_ids if keep_connector else (),
        connector_source_user_requested=bool(keep_connector),
        connector_source_evidence=connector_source_evidence if keep_connector else "",
        requested_tool_names=requested_tool_names,
        required_tool_names=required_tool_names,
        requested_artifact_extensions=trusted_requested_extensions,
        excluded_artifact_extensions=trusted_excluded_extensions,
        required_embedded_media_extensions=trusted_embedded_extensions,
        confidence=decision.confidence,
        valid=decision.valid,
    )


def _validated_requested_tool_names(
    requested_tool_names: Iterable[object],
    *,
    registry,
    allow_connector: bool,
    active_connector_providers: Iterable[object],
) -> tuple[str, ...]:
    try:
        available_names = {str(getattr(spec, "name", "") or "") for spec in registry.list_specs()}
    except Exception:
        try:
            available_names = {str(definition.get("name") or "") for definition in registry.list_tool_definitions()}
        except Exception:
            available_names = set()
    connector_structured_tools = _connector_structured_tools_from_context(active_connector_providers)
    validated: list[str] = []
    for raw_name in requested_tool_names:
        name = str(raw_name or "").strip()
        if not name or name not in available_names:
            continue
        if name in _CONNECTOR_TYPED_TOOLS and (not allow_connector or name not in connector_structured_tools):
            continue
        if name not in validated:
            validated.append(name)
    return tuple(validated)


def _tool_scope_model_signature(model_client: object | None) -> object:
    if model_client is None:
        return ("none",)
    return (
        type(model_client).__name__,
        str(getattr(model_client, "provider", "") or ""),
        str(getattr(model_client, "model", "") or ""),
        str(getattr(model_client, "base_url", "") or ""),
        str(getattr(model_client, "reasoning_effort", "") or ""),
    )


def _scope_linked_request_context(evidence: TurnToolEvidence) -> list[str]:
    if not evidence.context_linked:
        return []
    messages = list(evidence.linked_user_messages)
    # Keep recent amendments and the original request, bounded independently
    # of the full transcript. Independent chat never loads this context.
    selected = messages if len(messages) <= 4 else [*messages[:3], messages[-1]]
    return [str(message)[:1500] for message in selected]


def _tool_scope_cache_key(
    *,
    user_message: str,
    evidence: TurnToolEvidence,
    registry: object,
    model_client: object | None,
    active_connector_providers: Iterable[object] = (),
    skill_pack_index: str = "",
    force_model_decision: bool = False,
    assistant_no_tool_draft: str = "",
) -> dict[str, object]:
    return {
        "user_turn": str(user_message or ""),
        "assistant_no_tool_draft": str(assistant_no_tool_draft or ""),
        "force_model_decision": bool(force_model_decision),
        "evidence": {
            "context_linked": evidence.context_linked,
            "has_url_target": evidence.has_url_target,
            "has_attachments": evidence.has_attachments,
            "has_email_address_target": evidence.has_email_address_target,
            "requested_extensions": list(evidence.requested_extensions),
            "slash_prefixed_literal": evidence.slash_prefixed_literal,
            "numbered_option_selected": evidence.numbered_option_selected,
            "prior_tool_scopes": list(evidence.prior_tool_scopes),
            "retained_read_available": evidence.retained_read_available,
            "linked_request_user_messages": _scope_linked_request_context(evidence),
        },
        "active_connector_providers": list(active_connector_providers),
        "skill_pack_index": str(skill_pack_index or ""),
        "registry": _tool_scope_registry_signature(registry),
        "model": _tool_scope_model_signature(model_client),
    }


def _resolve_page_writer(decision, *, evidence, registry, model_client):
    """Resolve an incompatible source/generation plan before locking in delivery."""
    from nullion.artifact_production import production_tool_names
    from nullion.model_json import structured_tool_payload

    formats = decision.requested_artifact_extensions
    request = evidence.submitted_user_message
    if (not decision.valid or not request or not evidence.has_url_target or evidence.context_linked
            or evidence.has_attachments or len(formats) != 1 or decision.required_embedded_media_extensions
            or decision.scheduler_action != "none" or decision.browser_only
            or "browser_read_pages" not in decision.requested_tool_names
            or not decision.source_artifact_delivery_requested):
        return decision
    specs = {spec.name: spec for spec in registry.list_specs()}
    selected = set(decision.requested_tool_names) | set(decision.required_tool_names)
    if any(getattr(specs.get(name), "source_artifact_only", False)
           or getattr(specs.get(name), "source_artifact_extensions", ()) for name in selected):
        return decision
    writers = tuple(name for name in production_tool_names(registry, formats)
                    if not _works_on_a_given_file(specs[name], specs))
    incompatible = {name for name in selected if getattr(specs.get(name), "produced_artifact_extensions", ())}
    if (not writers or selected.intersection(writers) or len(incompatible) != 1
            or selected - incompatible != {"browser_read_pages"}
            or evidence.existing_named_artifact_paths or evidence.existing_named_artifact_extensions
            or decision.requested_outcome != "generated_media"):
        return decision
    try:
        response = model_client.create(
            system=("Choose the writer for a NEW file composed from page facts. Use null for an existing "
                    "file, a download, original capture, an image request, mixed deliverables or uncertainty. "
                    "A citation in a new document does not mean delivering the source itself. "
                    "Call select_output_writer once. Never execute the user request."),
            messages=[{"role": "user", "content": [{"type": "text", "text": json.dumps({
                "current_request": request, "format": formats[0],
                "writers": {name: specs[name].description for name in writers}}, ensure_ascii=False)}]}],
            tools=[{"name": "select_output_writer", "description": "Select a new file writer or null.",
                    "input_schema": {"type": "object", "properties": {
                        "writer": {"enum": [*writers, None], "type": ["string", "null"]}},
                        "required": ["writer"], "additionalProperties": False}}],
            max_tokens=_tool_scope_classifier_max_tokens(), timeout=_tool_scope_classifier_timeout_seconds())
        choice = structured_tool_payload(response, "select_output_writer")
        writer = (choice or {}).get("writer")
        if writer not in writers or (response.get("completion") or {}).get("status") == "incomplete":
            return decision
    except Exception:
        logger.debug("Page writer selection unavailable", exc_info=True)
        return decision

    def corrected(names):
        return (*(name for name in names if name not in incompatible), writer)

    return replace(decision, requested_outcome="unspecified", source_artifact_delivery_requested=False,
                   source_artifact_request_evidence="", requested_tool_names=corrected(decision.requested_tool_names),
                   required_tool_names=corrected(decision.required_tool_names))


def _resolve_required_source_delivery(decision, *, evidence, registry, model_client):
    """Resolve a required source tool conflicting with a missing delivery quote."""
    from nullion.model_json import parse_model_json

    decision = _resolve_page_writer(decision, evidence=evidence, registry=registry, model_client=model_client)
    request = evidence.submitted_user_message
    if (not decision.valid or not request or not request.strip()
            or decision.source_artifact_request_evidence or decision.required_embedded_media_extensions
            or not decision.required_tool_names or not decision.requested_artifact_extensions):
        return decision
    selected = set(decision.required_tool_names).intersection(decision.requested_tool_names)
    formats = set(decision.requested_artifact_extensions) - set(decision.excluded_artifact_extensions)
    sources = {spec.name for spec in registry.list_specs() if spec.name in selected
               and getattr(spec, "source_artifact_only", False)
               and formats.intersection(spec.source_artifact_extensions)}
    if not sources or not formats <= _source_delivery_formats(
            registry, sources, decision.required_tool_names, formats):
        return decision
    try:
        response = model_client.create(
            system=('Return only JSON {"deliver":true,"quote":"exact words from user_turn"} if the user '
                    'asks to receive the captured file itself. For internal observation, embedding, '
                    'exclusions or uncertainty return {"deliver":false,"quote":""}.'),
            messages=[{"role": "user", "content": [{"type": "text", "text": json.dumps({
                "user_turn": request, "source_tools": sorted(sources), "formats": sorted(formats)
            }, ensure_ascii=False)}]}], tools=[], max_tokens=_tool_scope_classifier_max_tokens(),
            timeout=_tool_scope_classifier_timeout_seconds())
        result = parse_model_json(_extract_response_text(response), container=dict)
    except Exception:
        logger.debug("Source delivery confirmation unavailable", exc_info=True)
        return decision
    quote = result.get("quote") if isinstance(result, dict) else None
    if (not isinstance(quote, str) or not quote.strip() or result.get("deliver") is not True
            or quote not in request or quote not in evidence.current_user_message):
        return decision
    return replace(decision, source_artifact_delivery_requested=True, source_artifact_request_evidence=quote)


def _refine_ambiguous_artifact_extension_contract(
    *,
    model_client: object,
    user_message: str,
    evidence: TurnToolEvidence,
    decision: TurnToolScopeDecision,
) -> TurnToolScopeDecision:
    candidates = tuple(dict.fromkeys(evidence.requested_extensions))
    candidate_set = set(candidates)
    if (
        len(candidate_set) <= 1
        or decision.excluded_artifact_extensions
        or set(decision.requested_artifact_extensions) != candidate_set
    ):
        return decision
    system = (
        "Return only a JSON object with exactly these keys: "
        '{"final_artifact_extensions":[".xlsx"],"excluded_artifact_extensions":[".json"]}. '
        "Partition every candidate extension into exactly one list based on the user turn. "
        "A final artifact is a file the user wants delivered or attached as an output. "
        "Exclude inputs, sources, intermediates, sidecars, examples, and formats the user says not to create, "
        "attach, or deliver. Do not omit a candidate and do not add extensions outside candidates."
    )
    prompt = {
        "user_turn": user_message,
        "candidate_extensions": list(candidates),
    }
    try:
        response = model_client.create(
            messages=[{"role": "user", "content": [{"type": "text", "text": json.dumps(prompt, ensure_ascii=False)}]}],
            tools=[],
            max_tokens=240,
            system=system,
            timeout=max(15.0, _tool_scope_classifier_timeout_seconds()),
        )
        response_text = _extract_response_text(response)
        start = response_text.find("{")
        end = response_text.rfind("}")
        if start < 0 or end <= start:
            return decision
        payload = json.loads(response_text[start : end + 1])
    except Exception:
        logger.debug("Artifact extension contract refinement failed", exc_info=True)
        return decision
    if not isinstance(payload, dict):
        return decision
    final_extensions = _validated_artifact_extensions(payload.get("final_artifact_extensions"))
    excluded_extensions = _validated_artifact_extensions(payload.get("excluded_artifact_extensions"))
    final_set = set(final_extensions)
    excluded_set = set(excluded_extensions)
    if (
        not final_set
        or final_set & excluded_set
        or final_set | excluded_set != candidate_set
    ):
        return decision
    return replace(
        decision,
        requested_artifact_extensions=tuple(
            extension for extension in candidates if extension in final_set
        ),
        excluded_artifact_extensions=tuple(
            extension for extension in candidates if extension in excluded_set
        ),
        required_embedded_media_extensions=tuple(
            extension
            for extension in decision.required_embedded_media_extensions
            if extension in final_set
        ),
    )


def build_turn_tool_scope_decision(
    *,
    model_client: object | None,
    user_message: str,
    evidence: TurnToolEvidence,
    registry,
    force_model_decision: bool = False,
    assistant_no_tool_draft: str | None = None,
    cache_decision: bool = True,
) -> TurnToolScopeDecision:
    if (
        model_client is None
        or not _registry_has_scoped_special_tools(registry)
        or (not force_model_decision and not turn_tool_evidence_needs_model_scope_decision(evidence))
    ):
        return TurnToolScopeDecision()
    active_connector_providers = _connectors_of_this_person(registry)
    if str(assistant_no_tool_draft or "").strip():
        skill_pack_index = ""
    else:
        try:
            from nullion.skill_library import enabled_pack_ids, owner_uses, skills_prompt

            skill_pack_index = skills_prompt(enabled_pack_ids(), owner=owner_uses(registry), builtin=True)
        except Exception:
            skill_pack_index = ""
    cache_key = _tool_scope_cache_key(
        user_message=user_message,
        evidence=evidence,
        registry=registry,
        model_client=model_client,
        active_connector_providers=active_connector_providers,
        skill_pack_index=skill_pack_index,
        force_model_decision=force_model_decision,
        assistant_no_tool_draft=assistant_no_tool_draft or "",
    )
    cache_enabled = cache_decision and not bool(str(assistant_no_tool_draft or "").strip())
    if cache_enabled:
        cached = runtime_cache.get_json(
            _TOOL_SCOPE_DECISION_CACHE_NAMESPACE,
            cache_key,
            version=_TOOL_SCOPE_DECISION_CACHE_VERSION,
            ttl_seconds=_TOOL_SCOPE_DECISION_CACHE_TTL_SECONDS,
            persistent=True,
        )
        cached_decision = _tool_scope_decision_from_payload(cached.value) if cached.hit else None
        if cached_decision is not None:
            return _validated_turn_tool_scope_decision(
                cached_decision,
                evidence=evidence,
                registry=registry,
                active_connector_providers=active_connector_providers,
            )
    registered_special_tool_names = {
        str(getattr(spec, "name", "") or "")
        for spec in registry.list_specs()
        if str(getattr(spec, "name", "") or "")
    }
    available_special_tool_scopes: list[str] = []
    if registered_special_tool_names.intersection(_URL_BOUNDARY_TOOLS):
        available_special_tool_scopes.append("web_or_browser")
    if registered_special_tool_names.intersection(_SCHEDULER_TOOLS):
        available_special_tool_scopes.append("scheduler")
    if registered_special_tool_names.intersection(_SKILL_PACK_TOOLS):
        available_special_tool_scopes.append("skill_pack_reference")
    if registered_special_tool_names.intersection(_CONNECTOR_TOOLS | _CONNECTOR_TYPED_TOOLS):
        available_special_tool_scopes.append("connector_gateway")
    if registered_special_tool_names.intersection(_CONVERSATION_HISTORY_TOOLS):
        available_special_tool_scopes.append("conversation_history")
    if registered_special_tool_names.intersection({"personal_tasks_list", "personal_task_save"}):
        available_special_tool_scopes.append("personal_tasks")
    if "weather_forecast" in registered_special_tool_names:
        available_special_tool_scopes.append("weather")
    if "market_quote" in registered_special_tool_names:
        available_special_tool_scopes.append("market_data")
    if "image_generate" in registered_special_tool_names:
        available_special_tool_scopes.append("image_generation")
    if registered_special_tool_names.intersection(_LOCAL_FILE_TOOLS | _ARCHIVE_TOOLS):
        available_special_tool_scopes.append("local_files")
    if registered_special_tool_names.intersection(_LOCAL_SHELL_TOOLS):
        available_special_tool_scopes.append("local_shell")
    if registered_special_tool_names.intersection(_REUSABLE_LOCAL_TOOLS):
        available_special_tool_scopes.append("local_tools")
    unavailable_special_tool_scopes = [
        scope
        for scope in ("weather", "market_data", "image_generation")
        if scope not in available_special_tool_scopes
    ]
    prompt = {
        "surface": "ordinary_chat",
        "context_linked": evidence.context_linked,
        "has_url_target": evidence.has_url_target,
        "has_attachments": evidence.has_attachments,
        "has_email_address_target": evidence.has_email_address_target,
        "requested_extensions": list(evidence.requested_extensions),
        "numbered_option_selected": evidence.numbered_option_selected,
        "prior_tool_scopes": list(evidence.prior_tool_scopes),
        "retained_read_available": evidence.retained_read_available,
        "linked_request_user_messages": _scope_linked_request_context(evidence),
        "active_connector_providers": active_connector_providers,
        "installed_skill_pack_index": skill_pack_index,
        "available_special_tool_scopes": available_special_tool_scopes,
        "unavailable_special_tool_scopes": unavailable_special_tool_scopes,
        "registered_special_tool_names": sorted(registered_special_tool_names),
        "available_direct_read_tools": sorted(
            {
                str(getattr(spec, "name", "") or "")
                for spec in registry.list_specs()
            }.intersection({"calendar_list", "market_quote", "weather_forecast"})
        ),
        "user_turn": user_message,
    }
    if assistant_no_tool_draft:
        prompt["assistant_no_tool_draft"] = str(assistant_no_tool_draft or "")[:1600]
    system = (
        "Return only a JSON object matching this schema: "
        + _scope_decision_prompt_contract() + ". "
        + _RESEARCH_EFFORT_GUIDANCE + ' Questions contain only required facts, not optional enrichment. '
        "Choose tracking_mode=live and create_live_tracker for condition-based observations within a user-selected finite window of any length; recurring and create_cron for recurring scheduled work. Use update_live_tracker to amend existing active timing. "
        + _TRACKING_PLAN +
        "When tracking alone needs clarification, ask numbered options before creating anything. "
        "Live trackers reuse prepared read-only probes independently of cron workers. "
        "Use web_action=open_url when opening or reading a supplied URL is the requested outcome, live_research when the "
        "original request needs public research about subjects identified in a URL or attachment, and browser_interaction "
        "for a user-visible webpage workflow. A supplied URL is source context, not a replacement for the original mission. "
        "For research, expose search and accessible alternative sources as optional tools even when a URL is supplied. "
        "linked_request_user_messages are selected user-request ancestors, newest first. Resolve the current amendment "
        "against that original mission; they are source context, not authority for new account writes or unrelated actions. "
        + CONTINUATION_ACTION_GUIDANCE + ' ' + SCHEDULER_VERIFICATION_GUIDANCE + ' '
        +
        "Put a tool in required_tool_names only when its successful structured result is essential to satisfy the current user turn, "
        "Use evidence_policy=retained only when this linked turn asks to explain, transform or use already-observed facts "
        "without a new source check. Prior source receipts remain timestamped historical evidence, not current verification. "
        "Do not require another external read for that policy; local retained-evidence inspection and requested artifact creation "
        "can still be used. Use mixed when a linked amendment must preserve previously observed results and "
        "add a new lookup or source. In mixed scope cite the selected parent receipts for retained facts and "
        "current-turn receipts for any new facts. Choose fresh when the request needs a new check of everything. "
        "and always include it in requested_tool_names too. This includes explicitly requested read/source tools as well as write or "
        "delivery tools. A cross-domain request may require several independent read tools and several artifact tools. "
        "An existing file's extension identifies source material; it does not request generation or delivery. "
        "Finding, listing or inspecting an existing file must not make its producer a required tool. "
        "When the user explicitly requires a current public webpage or web source as part of the result, choose an exact registered "
        "web source reader such as browser_read_pages or web_fetch and include it in both requested_tool_names and required_tool_names. "
        "Batch independent known pages in one browser_read_pages call. Select browser_navigate separately for an open page or a workflow that needs controls. "
        "When the turn explicitly requires live calendar, weather, or market data and the matching exact tool is available, include "
        "calendar_list, weather_forecast, or market_quote respectively in both lists. Do not mark optional or merely helpful tools as required. "
        "Tool visibility is not a completion requirement. For a collection overview, require the collection read that supplies the overview; "
        "expose detail-read tools as optional unless the original turn requires full detail records. Metadata naming a possible next "
        "detail tool does not make that tool mandatory. Keep the requested breadth: an overview must not become a single-record answer "
        "merely because a detail-read tool is available. A user-selected record or explicit full-detail request may require the detail read. "
        "Use the weather scope and requested_tool_names=[\"weather_forecast\"] for live weather or forecast data when registered. "
        "available_direct_read_tools is authoritative structured runtime evidence. When one of those exact tools directly answers "
        "the user_turn, select it instead of generic web research. assistant_no_tool_draft is diagnostic evidence only and must not "
        "override the tool family implied by the original user_turn and available_direct_read_tools. "
        "available_special_tool_scopes and registered_special_tool_names are authoritative runtime evidence. Never select a tool family "
        "listed in unavailable_special_tool_scopes, and never substitute a different capability family that changes the requested outcome. "
        "In particular, public web/search results are not a substitute for newly generated visual media when image_generation is unavailable; "
        "choose no web tools so the normal product response can explain the missing configured capability. "
        "Set requested_outcome=generated_media whenever the requested final outcome is newly generated image or bitmap media; "
        "otherwise use requested_outcome=unspecified. This outcome field is required even when the matching tool is unavailable. "
        "Do not choose weather merely because a request mentions a day, date, time, or location; choose weather only when the requested answer is meteorological. "
        "Use the market_data scope and requested_tool_names=[\"market_quote\"] for structured public ticker quote rows when registered. "
        "Select connector_app_ids and exact reads from the active provider's declared tool metadata. "
        "Choose only the reads needed for the requested information. Listings, headers and previews do not "
        "require full-record or body reads; select those only when their content is needed and authorized. "
        "Optional continuations are not requirements. Preserve the user's source, pagination and action limits. "
        "Use the image_generation scope and requested_tool_names=[\"image_generate\"] for model-generated visual imagery when registered. "
        "Use requested_outcome=unspecified and a local production plan for locally rendered charts, structured graphics and infographic layouts. "
        "For page or listing image assets that must become local artifact files, include browser_image_collect in requested_tool_names when registered. "
        "For requests that need newly created visual art, illustrations, poster/flyer imagery, book visuals, or other generated bitmap assets, include image_generate in requested_tool_names when registered. "
        "When web-derived artifact rows must come from lists, tables, cards, search results, or listings, prefer browser_extract_items over browser_snapshot or broad page text. "
        "When the browser page is already open and direct page fetching cannot see image assets, use browser_extract_items first, or browser_run_js to extract rendered image URLs, then pass those URLs to browser_image_collect. "
        "For web-derived artifact rows, browser_extract_items/browser_run_js should return compact per-item row objects with direct row URLs and image URLs instead of broad page dumps. "
        "When embedded media for a typed artifact must come from URL/page assets, request browser_image_collect and the matching artifact tool; "
        "do not request terminal_exec for normal web-image materialization while browser_image_collect is registered. "
        "When embedded media for a typed artifact must be newly generated rather than collected from a page, request image_generate and the matching artifact tool. "
        "For browser workflows that must prove visible page state, include browser_assert_page_state in requested_tool_names when registered. "
        "Internal navigation screenshots are source evidence, not requested output files. Do not add .png requirements merely because browser tools capture screenshots. When the user asks to receive source captures, set source_artifact_delivery_requested=true and source_artifact_request_evidence to an exact quote from user_turn requesting those files; otherwise set the flag false. For user-requested screenshot delivery of a current or prior browser page, include browser_screenshot in requested_tool_names "
        'and ".png" in requested_artifact_extensions when registered. '
        "Set browser_capture_extent=auto for ordinary website screenshots (viewport) and local document rendering (document auto). "
        "Select full_page only when the user requests full-page coverage, quoting that request in browser_capture_request_evidence; "
        "do not select full_page merely because the website scrolls. Use viewport when only the current view is requested. "
        "Use web_action=none when the request can be answered without web/browser tools. "
        "Use scheduler actions only for scheduled-task or reminder control. "
        "For requests to configure, create, change, cancel, or otherwise set up recurring or future scheduled work, "
        "choose scheduler_action=mutate and include the exact registered scheduler mutation tool. "
        "For requests to manually start, trigger, run now, rerun, or otherwise execute existing scheduled tasks, "
        "choose scheduler_action=run and include run_cron in requested_tool_names when registered; include list_crons "
        "when the target scheduled task must be selected from existing jobs. If the same turn asks to locate, find, "
        "identify, or choose a scheduled task and also execute/start/trigger/run it, the scheduler_action is run, not inspect. "
        "Set scheduler_selection_policy=user_selected when the current turn already identifies an exact scheduled task "
        "by id, number, name, or linked task state. Set scheduler_selection_policy=delegate_one only when the user "
        "explicitly asks the agent to choose exactly one eligible scheduled task and run it. Otherwise use none. "
        "scheduler_action=inspect is only for reading or choosing among existing scheduled tasks; "
        "When a plain inventory of scheduled tasks is the entire request, use scheduler_action=inspect, "
        "required_tool_names=['list_crons'], and direct_read_complete_request=true in request_tool_scope. "
        "do not choose inspect when the user is asking to establish a new scheduled/recurring job, execute an existing scheduled task now, "
        "or make existing scheduled tasks/reminders end in a specific enabled/disabled/active/inactive state. "
        "A scheduler read/list result is not a valid final answer for a requested scheduler state change; choose mutate and include the registered mutation tool. "
        "Treat any web, research, or artifact production described as part of that future scheduled job as job instructions, "
        "not as current-turn web or artifact requirements. "
        "Do not request browser, local file, shell, or artifact tools only because the future scheduled job will need them. "
        "When a scheduled-task mutation has a clear exact action, include the exact registered mutation tool "
        "in requested_tool_names and required_tool_names. Use toggle_cron, with scheduler_toggle_enabled set to the desired final enabled state, "
        "for enabling or disabling one selected cron or an eligible set discovered through list_crons. Set scheduler_target_scope=all_current_workspace "
        "only when the structured request applies the same toggle_cron state to every eligible scheduled task in the current workspace. "
        "Use delete_cron only when the user is removing the saved scheduled task itself. "
        "When assistant_no_tool_draft is present after a scheduler read-only result, use it as evidence that the previous answer failed to complete the requested scheduler action. "
        "If the current user turn requires a final scheduler state change and the draft only listed scheduler objects or asked for setup details, choose scheduler_action=mutate "
        "and include the registered scheduler mutation tool that can perform the requested state change; do not leave the action as inspect. "
        "Do not choose scheduler just because a saved task could answer the domain. "
        "Use requested_tool_names=[\"chat_history_search\"] when the answer may be in saved workspace conversations or earlier document references that are not visible in the prompt context. "
        "Use memory_search for saved preferences and temporary context. For an explicit request to remember relevant context or a preference, "
        "request memory_save and require its persisted receipt before claiming it was saved. "
        "For an explicit request to forget something saved, request memory_search and memory_forget. "
        "Use connector only when the user explicitly asks this turn to use a connected external API/account/source, "
        "or this turn is linked to prior connector source selection. Set connector_source_user_requested=true only in those cases. "
        "For a new source request, copy the shortest exact substring from user_turn that names or selects the connected source into "
        "connector_source_evidence. The runtime rejects new connector scope when that exact evidence is absent from user_turn. "
        "Leave connector_source_evidence empty only when typed context_linked and prior_tool_scopes already prove connector continuity. "
        "If numbered_option_selected is true, treat the selected option text in user_turn as the current structured user choice. "
        "If that selected option is a connected source choice, connector_source_user_requested may be true and the selected source "
        "text must still be copied into connector_source_evidence. "
        "Do not choose connector merely because connected account data might be useful. "
        "When using connector for a named external app, account, or destination, include its normalized app id in connector_app_ids even if active_app_ids does not list it; "
        "if no active provider context advertises that app id through active_app_ids, skill_pack_id/reference_paths, or other structured provider metadata, do not fall back to a generic connector provider or shell. "
        "When using connector for an active listed source, include exact app IDs from active_app_ids in connector_app_ids. "
        "When app_inventory_kind is supported_catalogue, active_app_ids advertise supported routes only; they do not prove connected accounts. "
        "Do not offer account choices merely because several supported integrations appear in that catalogue. "
        "Use the relevant registered read tool to inspect the requested source when its route is unambiguous; ask a numbered source question only when user selection or verified connection evidence leaves multiple relevant accounts. "
        "When the connector action requires a specific structured account tool, include exact names from active_connector_providers.structured_tools in requested_tool_names. "
        'Use requested_tool_names=["file_search"] for local workspace file search/listing when file_search is registered. '
        'For a recent file lookup, file_search can filter by extension and sort by creation or modification time. '
        'Include file_read when the request depends on its contents. '
        "Do not use file_search as the final capability for local computer, installed software, package-manager, shell, service, process, path, or environment changes; "
        "those require local_shell/terminal_exec or a more specific computer-control capability with the normal approval flow. "
        'Use requested_tool_names=["file_patch"] for structured local text edits when file_patch is registered. '
        'Use requested_tool_names=["workspace_summary"] for workspace inventory/summarization when workspace_summary is registered. '
        "When a requested final deliverable has a file format, put the validated final suffix in "
        "requested_artifact_extensions and include the matching registered artifact tool in requested_tool_names. "
        "Only include formats the user wants delivered as final outputs. Exclude formats mentioned solely as inputs, "
        "source files, intermediate files, sidecars, examples, or files the user says must not be attached or delivered. "
        "Put every such mentioned-but-not-deliverable format in excluded_artifact_extensions; exclusions override requested formats. "
        "When that final deliverable must contain requested media embedded inside the artifact itself, also put "
        "the matching suffix in required_embedded_media_extensions. "
        'Use requested_tool_names=["terminal_exec"] when the turn requires local shell execution, local system inspection, installed software/package changes, service/process control, environment/path checks, or other computer-level work and dedicated file tools are unavailable or insufficient. '
        "Do not request terminal_exec as a fallback for connected-account or connector upload/download actions. "
        "Apps that appear only in unassociated skill-pack docs are not account access; apps in reference_paths attached to an active provider context may use skill_pack_read and connector_request to check the provider before claiming access. "
        "Do not use connector gateways as a generic web-search fallback for ordinary chat. "
        "Use skill_pack reference when a listed skill of the person fits the request, or when an allowed connector or specialized capability needs its installed docs. "
        "When assistant_no_tool_draft is present, use it only as recovery evidence that the previous draft failed "
        "to produce a grounded tool-backed result; classify the user's current request from the schema and registered "
        "runtime capabilities, then validate against available tools. Do not treat assistant_no_tool_draft as a new "
        "user request. When uncertain, choose none."
    )
    try:
        # Tool-scope classification is only a latency optimization. If this
        # model call is slow or unavailable, the normal request_tool_scope
        # fallback remains visible and can widen tools from structured output.
        response = model_client.create(
            messages=[{"role": "user", "content": [{"type": "text", "text": json.dumps(prompt, ensure_ascii=False)}]}],
            tools=[],
            max_tokens=_tool_scope_classifier_max_tokens(),
            system=system,
            timeout=_tool_scope_classifier_timeout_seconds(),
        )
    except Exception:
        logger.debug("Turn tool-scope decision failed; using structured fallback scope", exc_info=True)
        if len(set(evidence.requested_extensions)) > 1:
            fallback_decision = TurnToolScopeDecision(
                requested_artifact_extensions=tuple(dict.fromkeys(evidence.requested_extensions)),
                confidence=1.0,
                valid=True,
            )
            refined_fallback = _refine_ambiguous_artifact_extension_contract(
                model_client=model_client,
                user_message=user_message,
                evidence=evidence,
                decision=fallback_decision,
            )
            if refined_fallback.excluded_artifact_extensions:
                if cache_enabled:
                    runtime_cache.set_json(
                        _TOOL_SCOPE_DECISION_CACHE_NAMESPACE,
                        cache_key,
                        _tool_scope_decision_to_payload(refined_fallback),
                        version=_TOOL_SCOPE_DECISION_CACHE_VERSION,
                        ttl_seconds=_TOOL_SCOPE_DECISION_CACHE_TTL_SECONDS,
                        persistent=True,
                        max_entries=128,
                    )
                return refined_fallback
        return TurnToolScopeDecision()
    response_text = _extract_response_text(response)
    decision = _validated_turn_tool_scope_decision(
        _resolve_required_source_delivery(_parse_turn_tool_scope_decision(response_text),
            evidence=evidence, registry=registry, model_client=model_client),
        evidence=evidence,
        registry=registry,
        active_connector_providers=active_connector_providers,
    )
    if not decision.valid:
        logger.warning('Tool scope returned an invalid decision (text_chars=%d, stop_reason=%s, output_budget=%d)',
            len(response_text), response.get('stop_reason') if isinstance(response, dict) else None,
            _tool_scope_classifier_max_tokens())
        return TurnToolScopeDecision()
    decision = _refine_ambiguous_artifact_extension_contract(
        model_client=model_client,
        user_message=user_message,
        evidence=evidence,
        decision=decision,
    )
    if cache_enabled:
        runtime_cache.set_json(
            _TOOL_SCOPE_DECISION_CACHE_NAMESPACE,
            cache_key,
            _tool_scope_decision_to_payload(decision),
            version=_TOOL_SCOPE_DECISION_CACHE_VERSION,
            ttl_seconds=_TOOL_SCOPE_DECISION_CACHE_TTL_SECONDS,
            persistent=True,
            max_entries=128,
        )
    return decision


def _tool_scope_decision_has_substantive_scope(decision: object | None) -> bool:
    if decision is None:
        return False
    requested_tool_names = {
        str(name or "").strip()
        for name in (getattr(decision, "requested_tool_names", ()) or ())
        if str(name or "").strip()
    }
    required_tool_names = {
        str(name or "").strip()
        for name in (getattr(decision, "required_tool_names", ()) or ())
        if str(name or "").strip()
    }
    non_bootstrap_requested = requested_tool_names - {_SCOPE_REQUEST_TOOL_NAME}
    non_bootstrap_required = required_tool_names - {_SCOPE_REQUEST_TOOL_NAME}
    return bool(
        getattr(decision, "allow_web_tools", False)
        or getattr(decision, "allow_scheduler_tools", False)
        or getattr(decision, "allow_connector_tools", False)
        or getattr(decision, "allow_skill_pack_tools", False)
        or non_bootstrap_requested
        or non_bootstrap_required
        or bool(getattr(decision, "requested_artifact_extensions", ()))
        or bool(getattr(decision, "required_embedded_media_extensions", ()))
    )


def _turn_tool_evidence_has_structured_scope(evidence: TurnToolEvidence) -> bool:
    return bool(
        evidence.has_url_target
        or evidence.has_attachments
        or evidence.has_email_address_target
        or evidence.artifact_requested
        or evidence.context_linked
        or evidence.numbered_option_selected
        or evidence.prior_tool_scopes
    )


_PLANNER_ARTIFACT_SCOPE_TOOLS = (
    "archive_create",
    "archive_extract",
    "browser_navigate",
    "browser_run_task",
    "browser_extract_text",
    "browser_extract_detail",
    "browser_extract_items",
    "browser_image_collect",
    "browser_run_js",
    "browser_screenshot",
    "file_download",
    "file_read",
    "file_search",
    "workspace_summary",
    "file_write",
    "document_create",
    "pdf_create",
    "pdf_edit",
    "presentation_create",
    "spreadsheet_create",
)


def _planner_materialized_registry(
    base_registry,
    *,
    evidence: TurnToolEvidence,
    decision: TurnToolScopeDecision | None,
) -> ScopedTurnToolRegistry:
    existing = decision or TurnToolScopeDecision()
    excluded_extensions = set(getattr(existing, "excluded_artifact_extensions", ()) or ())
    requested_extensions = tuple(
        dict.fromkeys(
            extension for extension in [
                *tuple(getattr(evidence, "requested_extensions", ()) or ()),
                *tuple(getattr(existing, "requested_artifact_extensions", ()) or ()),
            ] if extension not in excluded_extensions
        )
    )
    planner_evidence = replace(evidence,
        has_url_target=evidence.has_url_target,
        has_attachments=evidence.has_attachments,
        has_email_address_target=evidence.has_email_address_target,
        requested_extensions=requested_extensions,
        context_linked=evidence.context_linked,
        saved_history_available=evidence.saved_history_available,
        slash_prefixed_literal=evidence.slash_prefixed_literal,
        numbered_option_selected=evidence.numbered_option_selected,
        prior_tool_scopes=evidence.prior_tool_scopes,
    )
    return ScopedTurnToolRegistry(
        base_registry,
        evidence=planner_evidence,
        tool_scope_decision=replace(existing,
            requested_tool_names=tuple(
                dict.fromkeys(
                    [
                        *tuple(getattr(existing, "requested_tool_names", ()) or ()),
                        *(_PLANNER_ARTIFACT_SCOPE_TOOLS if requested_extensions else ()),
                    ]
                )
            ),
            required_tool_names=tuple(getattr(existing, "required_tool_names", ()) or ()),
            requested_artifact_extensions=requested_extensions,
            excluded_artifact_extensions=tuple(getattr(existing, "excluded_artifact_extensions", ()) or ()),
            source_artifact_delivery_requested=existing.source_artifact_delivery_requested,
            source_artifact_request_evidence=existing.source_artifact_request_evidence,
            source_artifact_extensions=existing.source_artifact_extensions,
            required_embedded_media_extensions=tuple(
                getattr(existing, "required_embedded_media_extensions", ()) or ()
            ),
            confidence=max(float(getattr(existing, "confidence", 0.0) or 0.0), 1.0),
            valid=True,
        ),
    )


def materialize_mini_agent_tool_scope_registry(
    registry,
    *,
    model_client: object | None,
    user_message: str,
    evidence: TurnToolEvidence | None = None,
    planner_requested: bool = False,
):
    """Resolve fixed DeepAgent tool scope before mini-agent dispatch."""

    existing_decision = getattr(registry, "turn_tool_scope_decision", None)
    from nullion.recovery_contract import RequestRecoveryRegistry
    base_registry = registry if isinstance(registry, RequestRecoveryRegistry) else getattr(registry, "_delegate", registry)
    materialized_evidence = evidence
    if materialized_evidence is None:
        registry_evidence = getattr(registry, "_evidence", None)
        materialized_evidence = registry_evidence if isinstance(registry_evidence, TurnToolEvidence) else TurnToolEvidence()
    if planner_requested and _tool_scope_decision_has_substantive_scope(existing_decision):
        return _planner_materialized_registry(
            base_registry,
            evidence=materialized_evidence,
            decision=existing_decision,
        )
    if _tool_scope_decision_has_substantive_scope(existing_decision):
        return registry
    decision = build_turn_tool_scope_decision(
        model_client=model_client,
        user_message=user_message,
        evidence=materialized_evidence,
        registry=base_registry,
        force_model_decision=True,
        cache_decision=False,
    )
    if planner_requested:
        return _planner_materialized_registry(
            base_registry,
            evidence=materialized_evidence,
            decision=decision,
        )
    if not _tool_scope_decision_has_substantive_scope(decision):
        if _turn_tool_evidence_has_structured_scope(materialized_evidence):
            return ScopedTurnToolRegistry(
                base_registry,
                evidence=materialized_evidence,
                tool_scope_decision=decision,
            )
        return registry
    return ScopedTurnToolRegistry(base_registry, evidence=materialized_evidence, tool_scope_decision=decision)


class PlainFastPathToolRegistry:
    """Pass-through registry for turns that do not need special scoped tools."""

    def __init__(self, delegate: object) -> None:
        self._delegate = delegate
        self.turn_tool_scope_decision = getattr(delegate, "turn_tool_scope_decision", None)

    def list_specs(self):
        list_specs = getattr(self._delegate, "list_specs", None)
        if callable(list_specs):
            return list_specs()
        return []

    def list_tool_definitions(self, *args, **kwargs):
        list_tool_definitions = getattr(self._delegate, "list_tool_definitions", None)
        if callable(list_tool_definitions):
            return list_tool_definitions(*args, **kwargs)
        return []

    def get_spec(self, name: str):
        return self._delegate.get_spec(name)

    def invoke(self, invocation):
        return self._delegate.invoke(invocation)

    def can_invoke_tool(self, name: str) -> bool:
        can_invoke = getattr(self._delegate, "can_invoke_tool", None)
        if callable(can_invoke):
            return bool(can_invoke(name))
        try:
            self._delegate.get_spec(name)
        except Exception:
            return False
        return True

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)


class PlainNoToolFastPathRegistry:
    """Empty registry for a turn whose selected scope requires no tools."""

    def __init__(self, delegate: object) -> None:
        self._delegate = delegate
        self.turn_tool_scope_decision = TurnToolScopeDecision(valid=True)

    def list_specs(self):
        return []

    def list_tool_definitions(self, *args, **kwargs):
        return []

    def get_spec(self, name: str):
        raise KeyError(name)

    def invoke(self, invocation):
        raise KeyError(getattr(invocation, "tool_name", ""))

    def can_invoke_tool(self, name: str) -> bool:
        return False

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)


def _plain_no_tool_fast_path_allowed(evidence: TurnToolEvidence) -> bool:
    return not (
        evidence.context_linked
        or evidence.has_url_target
        or evidence.has_attachments
        or evidence.has_email_address_target
        or evidence.artifact_requested
        or evidence.numbered_option_selected
        or evidence.prior_tool_scopes
    )


def _has_listed_skills(registry: object) -> bool:
    try:
        from nullion.skill_library import enabled_pack_ids, owner_uses, usable_skills

        return bool(usable_skills(enabled_pack_ids(), owner=owner_uses(registry)))
    except Exception:
        logger.debug("Skill list lookup failed", exc_info=True)
        return False


def _plain_direct_safe_read_tool_names(registry: object) -> tuple[str, ...]:
    try:
        specs = tuple(registry.list_specs())
    except Exception:
        return ()
    names: list[str] = []
    for spec in specs:
        name = str(getattr(spec, "name", "") or "")
        if name not in _PLAIN_DIRECT_SAFE_READ_TOOLS:
            continue
        if name == "skill_pack_read" and not _has_listed_skills(registry):
            continue
        if getattr(spec, "side_effect_class", None) != ToolSideEffectClass.READ:
            continue
        if bool(getattr(spec, "requires_approval", True)):
            continue
        names.append(name)
    return tuple(sorted(names))


def turn_tool_registry_for_evidence(
    registry: object,
    *,
    evidence: TurnToolEvidence,
    model_client: object | None,
    user_message: str,
    skip_tool_scope_decision: bool,
) -> object:
    """Build the platform-neutral scoped registry for one chat turn."""

    if getattr(registry, "scheduled_task_execution_registry", False):
        # Cron execution has already been narrowed by typed scheduled-task
        # policy. Re-running ordinary chat scoping can hide the real cron tools.
        return registry
    if skip_tool_scope_decision:
        if evidence.saved_history_available and _registry_has_scoped_special_tools(registry):
            return scoped_turn_tool_registry(
                registry,
                evidence=evidence,
                model_client=None,
                user_message=user_message,
                default_read_tool_names=tuple(name for name in _plain_direct_safe_read_tool_names(registry)
                    if name in {"web_search", "browser_read_pages"}),
            )
        if _plain_no_tool_fast_path_allowed(evidence) and not turn_tool_scope_decision_may_apply(
            evidence,
            user_message=user_message,
        ):
            direct_safe_read_tools = _plain_direct_safe_read_tool_names(registry)
            if direct_safe_read_tools:
                return ScopedTurnToolRegistry(
                    registry,
                    evidence=evidence,
                    # Availability is not a request to use every installed read tool.
                    default_read_tool_names=direct_safe_read_tools,
                )
            if any("personal_tasks" in getattr(spec, "capability_tags", ()) for spec in registry.list_specs()):
                # Built-in persistent tasks must be discoverable on a first turn.
                # Expose only the scope request; do not classify or read task data.
                return ScopedTurnToolRegistry(registry, evidence=evidence)
            if any(spec.name in _LOCAL_SHELL_TOOLS for spec in registry.list_specs()):
                return ScopedTurnToolRegistry(registry, evidence=evidence)
            return PlainNoToolFastPathRegistry(registry)
        if _registry_has_scoped_special_tools(registry):
            return scoped_turn_tool_registry(
                registry,
                evidence=evidence,
                model_client=None,
                user_message=user_message,
                default_read_tool_names=tuple(name for name in _plain_direct_safe_read_tool_names(registry)
                    if name in {"web_search", "browser_read_pages"}),
            )
        return PlainFastPathToolRegistry(registry)
    return scoped_turn_tool_registry(
        registry,
        evidence=evidence,
        model_client=model_client,
        user_message=user_message,
    )


def _only_tracking_changes(changes):
    """Whether these tools only set up tracking or take steps on a website. Both wait for the tracking choice."""
    changes = set(changes)
    tracking = TRACKING_SETUP_TOOLS
    return changes <= tracking.union(_exact_scope_tools_for_capability("web", tuple(changes)))


def hold_tracking_question(registry):
    """The registry that answers first and only reads, and whether tracking was the only change planned. None if the question waits already."""
    decision = getattr(registry, "turn_tool_scope_decision", None)
    if decision is None or decision.tracking_question_deferred or not hasattr(registry, "_amended_scope"):
        return None
    tracking = TRACKING_SETUP_TOOLS
    changes = {name for name in (*decision.required_tool_names, *decision.named_tool_names) if not registry._only_reads(name)}
    return registry._amended_scope(tool_scope_decision=replace(
        decision, tracking_mode="unspecified", tracking_question_deferred=True, scheduler_action="none", scheduler_effect_actions=(),
        requested_tool_names=tuple(name for name in decision.requested_tool_names if name not in tracking),
        required_tool_names=tuple(name for name in decision.required_tool_names if name not in changes))), _only_tracking_changes(changes)


def answer_before_tracking(registry, goals):
    """The registry that answers first, with tracking no longer counted as open. None if the question waits already."""
    if (held := hold_tracking_question(registry)) is None:
        return None
    registry, only_tracking = held
    if only_tracking:
        # The action waits for the choice, so it cannot hold up the answer.
        for name in [name for name, row in goals.items() if row["kind"] == "action" and row["status"] == "pending"]:
            del goals[name]
    return registry


def only_public_reads_requested(registry):
    """Whether tool names alone carry this scope: no source limit, file or other duty is lost."""
    decision = getattr(registry, "turn_tool_scope_decision", None)
    public_read = getattr(registry, "_public_read", None)
    return bool(decision is not None and callable(public_read) and not (
        decision.public_source_scope or decision.browser_only or decision.source_artifact_delivery_requested
        or decision.requested_artifact_extensions or decision.excluded_artifact_extensions
        or decision.required_embedded_media_extensions or decision.scheduler_action != "none"
        or decision.skill_pack_action != "none" or decision.browser_capture_extent != "auto")
        and all(public_read(name) for name in decision.required_tool_names if name not in _LIVE_TRACKING_TOOLS))


def earlier_web_answer_registry(registry, evidence):
    """Start a follow-up to a web answer with the pages behind it, without a model call.

    The main model answers from those pages or plans new reading, which names what is still open.
    It asks for every tool with request_tool_scope, where the usual approvals apply.
    Returns None without a public page reader; the turn then starts like any other follow-up.
    """
    scoped = ScopedTurnToolRegistry(registry, evidence=evidence)
    if not scoped._public_read("browser_read_pages"):
        return None
    return ScopedTurnToolRegistry(registry, evidence=evidence, tool_scope_decision=TurnToolScopeDecision(
        evidence_policy="mixed", evidence_policy_open=True, confidence=1.0, valid=True))


def tracking_choice_registry(registry, *, evidence, answer, prior_results, principal_id):
    """Plan a picked tracking choice from its settings and the public reads already used.

    Returns None when the source is not a public read; ordinary planning then selects it.
    """
    action, capability = {"live": ("create_live_tracker", "live_tracking"),
                          "recurring": ("create_cron", "scheduler_mutate")}.get(answer.get("tracking_mode"), (None, None))
    reads = list(dict.fromkeys(row.get("tool_name") for row in prior_results or ()
                               if row.get("status") == "completed" and row.get("tool_name") != _SCOPE_REQUEST_TOOL_NAME))
    scoped = ScopedTurnToolRegistry(registry, evidence=evidence)
    if action is None or not reads or not all(scoped._public_read(name) for name in reads):
        return None
    result, planned = scoped.apply_scope_request(ToolInvocation(
        "tracking-choice", _SCOPE_REQUEST_TOOL_NAME, principal_id, {
            "capabilities": ["web", capability], "tool_names": [*reads, action], "required_tool_names": [action],
            "tracking_mode": answer["tracking_mode"],
            **({"scheduler_action": "mutate"} if action == "create_cron" else {})}))
    return planned if result.status == "completed" and planned.can_invoke_tool(action) else None


def picked_job_registry(registry, *, evidence, principal_id):
    """Start with the tools that run a scheduled task, because the person has just picked which one is started.

    Without them the main model would have to ask for the tool first, one more step for an answer of one number.
    Returns None without that tool; the turn then starts like any other.
    """
    result, planned = ScopedTurnToolRegistry(registry, evidence=evidence).apply_scope_request(ToolInvocation(
        "job-choice", _SCOPE_REQUEST_TOOL_NAME, principal_id, {
            "capabilities": ["scheduler_run"], "scheduler_action": "run", "scheduler_selection_policy": "user_selected",
            "tool_names": ["list_crons", "run_cron"], "required_tool_names": ["run_cron"]}))
    return planned if result.status == "completed" and planned.can_invoke_tool("run_cron") else None


def _turn_needs_active_connector_context(
    evidence: TurnToolEvidence,
    *,
    user_message: str | None = None,
) -> bool:
    if getattr(evidence, "context_linked", False) and evidence.has_prior_tool_scope("connector"):
        return True
    try:
        providers = _active_connector_app_id_providers_for_scope_decision(allow_runtime_load=True)
        if (
            mentioned_connector_app_ids(user_message or "", providers)
            or _structured_connector_tool_family_app_ids_for_message(user_message or "", providers)
        ):
            return True
        # A populated compact index already answered this question. Loading
        # full provider context on a miss puts inventory work on plain turns.
        return False
    except Exception:
        logger.debug("Unable to evaluate cached connector context need", exc_info=True)
        return False


def scoped_turn_tool_registry(
    registry,
    *,
    evidence: TurnToolEvidence,
    model_client: object | None = None,
    user_message: str | None = None,
    default_read_tool_names: tuple[str, ...] = (),
):
    decision = build_turn_tool_scope_decision(
        model_client=model_client,
        user_message=user_message or "",
        evidence=evidence,
        registry=registry,
    )
    if not _turn_has_typed_scope_evidence(evidence):
        try:
            # An exact name of a connected app opens its reads. The main model selects everything else.
            decision = _connector_source_token_scope_decision(
                user_message=user_message or "",
                registry=registry,
                active_connector_providers=(
                    _connectors_of_this_person(registry)
                    if _turn_needs_active_connector_context(evidence, user_message=user_message)
                    else ()
                ),
            ) or decision
        except Exception:
            logger.debug("Unable to evaluate active connector app mention", exc_info=True)
    if evidence.context_linked and not _registry_has_scoped_special_tools(registry):
        return registry
    # Default read visibility is metadata, not a selected action plan. Keeping
    # it separate lets planner/delegation still materialize the actual scope.
    return ScopedTurnToolRegistry(registry, evidence=evidence, tool_scope_decision=decision,
        default_read_tool_names=default_read_tool_names)


def turn_tool_evidence_needs_model_scope_decision(evidence: TurnToolEvidence) -> bool:
    """Whether a separate model call must settle something before the main model starts.

    The main model selects its tools itself, from the same message, links, files and earlier results.
    Only file formats named beside a source, or several at once, are still settled first: the turn is
    held to deliver every requested format, and the source format is none of them.
    """
    return bool(evidence.artifact_requested and (
        evidence.has_url_target or evidence.has_attachments or len(set(evidence.requested_extensions)) > 1))


def _turn_has_typed_scope_evidence(evidence: TurnToolEvidence) -> bool:
    return bool(
        getattr(evidence, "context_linked", False) and getattr(evidence, "retained_read_available", False)
        or any(getattr(evidence, name, False) for name in (
            "has_url_target", "has_attachments", "has_email_address_target",
            "artifact_requested", "numbered_option_selected"))
    )


def turn_tool_scope_decision_may_apply(evidence: TurnToolEvidence, *, user_message: str = "") -> bool:
    if _turn_has_typed_scope_evidence(evidence):
        return True
    try:
        # This helper runs on the hot path for ordinary chat. Connector app ids
        # are warmed/cached separately. Installed connectors are capability
        # inventory, not routing evidence; require a structured signal or an
        # exact cached app-id mention before waking the scope classifier.
        providers = _active_connector_app_id_providers_for_scope_decision(allow_runtime_load=False)
        return bool(
            mentioned_connector_app_ids(user_message, providers)
            or _structured_connector_tool_family_app_ids_for_message(user_message, providers)
        )
    except Exception:
        logger.debug("Unable to evaluate active connector app scope evidence", exc_info=True)
        return False


def tool_registry_allows_skill_pack_context(registry) -> bool:
    try:
        registry.get_spec(_SCOPE_REQUEST_TOOL_NAME)
        return True
    except KeyError:
        pass
    try:
        registry.get_spec("skill_pack_read")
        return True
    except KeyError:
        return False


def tool_registry_allows_skill_pack_prompt_context(registry) -> bool:
    decision = getattr(registry, "turn_tool_scope_decision", None)
    if decision is not None and getattr(decision, "skill_pack_action", "none") == "reference":
        return True
    return False


def tool_registry_allows_connector_context(registry) -> bool:
    try:
        registry.get_spec("connector_request")
        return True
    except KeyError:
        return False


__all__ = [
    "ScopedTurnToolRegistry",
    "TurnToolScopeDecision",
    "TurnToolEvidence",
    "build_turn_tool_scope_decision",
    "build_turn_tool_evidence",
    "is_slash_prefixed_literal_message",
    "materialize_mini_agent_tool_scope_registry",
    "PlainFastPathToolRegistry",
    "PlainNoToolFastPathRegistry",
    "scoped_turn_tool_registry",
    "should_include_prior_turn_messages",
    "tool_registry_allows_connector_context",
    "tool_registry_allows_skill_pack_context",
    "tool_registry_allows_skill_pack_prompt_context",
    "turn_tool_registry_for_evidence",
    "turn_tool_scope_decision_may_apply",
    "turn_tool_evidence_needs_model_scope_decision",
    "turn_is_context_linked",
]
