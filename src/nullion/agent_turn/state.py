"""Shared graph state and public result types for agent turns."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Annotated, Any, Callable, Literal, Mapping, NamedTuple, NotRequired, TypedDict

from langgraph.channels import EphemeralValue

from nullion.tools import ToolRegistry, ToolResult

logger = logging.getLogger(__name__)


def preference_plan_id(outcomes):
    from nullion.workflow_recovery import fingerprint

    return fingerprint({key: row['itemized'] for key, row in outcomes.items() if row.get('itemized')})


def preference_attempted(state, outcomes):
    attempted = state.get('itemized_preference_plan')
    return bool(attempted and attempted == preference_plan_id(outcomes))


@dataclass(frozen=True, slots=True)
class _CompletionReviewMaterialRequirement:
    requirement_id: str
    requirement: str
    requirement_kind: str
    satisfied: bool
    draft_covered: bool
    evidence_invocation_ids: tuple[str, ...] = ()
    blocking_failure_invocation_ids: tuple[str, ...] = ()
    draft_contradicted: bool = False


@dataclass(frozen=True, slots=True)
class _CompletionReviewSupportedFinding:
    text: str
    evidence_invocation_ids: tuple[str, ...]
    kind: str = "finding"
    presentation: str | None = None
    section: str | None = None
    requirement_ids: tuple[str, ...] = ()
    message_format: str | None = None
    draft_relation: str = "replacement"
    is_report: bool = False


@dataclass(frozen=True, slots=True)
class _CompletionReviewDecision:
    disposition: str
    unresolved_requirements: tuple[str, ...] = ()
    retry_tool_names: tuple[str, ...] = ()
    all_material_requirements_enumerated: bool | None = None
    material_requirements: tuple[_CompletionReviewMaterialRequirement, ...] = ()
    review_error: str | None = None
    source_presentation_valid: bool | None = None
    user_facing_failure: str | None = None  # Internal diagnostic; never publication copy.
    clarification_question: str | None = None
    clarification_options: tuple[str, ...] = ()
    review_timed_out: bool = False
    scheduled_alert_delivery: tuple[str, str] | None = None
    supported_findings: tuple[_CompletionReviewSupportedFinding, ...] = ()
    runtime_failure_code: str | None = None
    # Runtime-derived evidence coverage, independent of draft presentation.
    execution_satisfied: bool | None = None
    search_coverage: dict[str, object] | None = None
    search_coverage_errors: tuple[str, ...] = ()
    reply_target: str = "draft"
    corrected_reply: str | None = None  # Runtime-rendered, grounded reviewer correction.
    report_layout_required: bool = False
    report_layout_fallback: bool = False


@dataclass(frozen=True, slots=True)
class _CompletionReviewHandoff:
    # Request-local, internal state only. This carries a requirement contract
    # and correction guidance, never a completion or permission grant.
    requirement_contract_cache: dict[str, object]
    latest_review: _CompletionReviewDecision | None = None
    recovery_checkpoint: object | None = None




class _ItemizedSearchGap(TypedDict):
    gap_id: str
    slot: NotRequired[int]
    subject: str | None
    source_url: NotRequired[str]
    outcome: str
    field: str
    evidence_needed: str
    kind: NotRequired[str]
    captured_details: list[dict[str, str]]
    previous_evidence_issue: NotRequired[str]
    qualifies_item: NotRequired[bool]
    date_window: NotRequired[dict[str, str]]
    remaining_items: NotRequired[int]


class _ListingSelection(NamedTuple):
    source: tuple
    outcome_spec: tuple
    limit: int
    choices: list
    headings: dict
    optional: bool


@dataclass(slots=True)
class TurnResult:
    turn_id: str
    final_text: str | None
    tool_results: list[ToolResult] = field(default_factory=list)
    suspended_for_approval: bool = False
    approval_id: str | None = None
    artifacts: list[str] = field(default_factory=list)
    thinking_text: str | None = None
    reached_iteration_limit: bool = False
    raw_tool_payload_blocked: bool = False
    response_fulfilled: bool | None = None
    model_timed_out: bool = False
    artifact_delivery_required: bool = False
    artifact_delivery_satisfied: bool = True
    required_artifact_extensions: list[str] = field(default_factory=list)
    response_presentation: dict[str, object] = field(default_factory=dict)
    messages_snapshot: list[dict[str, Any]] = field(default_factory=list)
    completed_invocation_signatures: list[str] = field(default_factory=list)
    completed_action_results: dict[str, ToolResult] = field(default_factory=dict)
    completion_failure_reply: str | None = None
    workflow_checkpoint: dict[str, object] = field(default_factory=dict)
    outcome_review_receipt: object | None = None
    completion_review_handoff: _CompletionReviewHandoff | None = None
    work_usage: dict[str, int] = field(default_factory=dict)
    completed_read_results: dict[str, ToolResult] = field(default_factory=dict)
    invocation_metadata: dict[str, dict[str, Any]] = field(default_factory=dict)
    completion_checkpoint: object | None = None
    prepared_answer: object | None = None

    retained_read_context: dict[str, object] = field(default_factory=dict)
    code_mode_session_id: str | None = None
    model_response_failed: bool = False
    approval_checkpoint_error: Literal["missing", "invalid"] | None = None
    research_budget_pause: dict[str, Any] | None = None
    research_browser_resume: tuple[str, str] | None = None
    expired_browser_receipts: tuple[str, ...] = ()
    budget_continuation_scope: dict[str, object] = field(default_factory=dict)
    budget_continuation_request: str | None = None


@dataclass(frozen=True, slots=True)
class TurnContinuationEvidence:
    conversation_id: str
    principal_id: str
    parent_turn_ids: tuple[str, ...]
    tool_results: tuple[ToolResult, ...]
    # Trusted, request-local recovery carries receipts before validation. An
    # in-flight amendment still inherits completed read evidence only.
    same_request_retry: bool = False
    user_message: str | None = None
    artifacts: tuple[str, ...] = ()
    completed_invocation_signatures: tuple[str, ...] = ()
    completed_action_results: dict[str, ToolResult] = field(default_factory=dict)
    workflow_checkpoint: dict[str, object] = field(default_factory=dict)
    work_usage: dict[str, int] = field(default_factory=dict)
    completed_read_results: dict[str, ToolResult] = field(default_factory=dict)
    invocation_metadata: dict[str, dict[str, Any]] = field(default_factory=dict)
    completion_review_handoff: object | None = None
    prepared_answer: object | None = None
    retained_read_context: dict[str, object] = field(default_factory=dict)
    code_mode_session_id: str | None = None


@dataclass(slots=True)
class MissionResult:
    mission_id: str
    status: str
    completed_steps: int
    total_steps: int
    final_summary: str | None
    artifacts: list[str] = field(default_factory=list)
    tool_results: list[ToolResult] = field(default_factory=list)
    suspended_approval_id: str | None = None
    interrupt_handled: object | None = None
    completed_replies: list[str] = field(default_factory=list)
    response_presentation: dict[str, Any] = field(default_factory=dict)


def _completed_history(history, flow):
    end = (flow or {}).get("completed_history_end", len(history))
    if type(end) is not int or not 0 <= end <= len(history):
        return ()
    return tuple(row for row in history[:end] if row.get("role") not in ("system", "developer"))


def merge_itemized_layout(previous: dict, update: dict) -> dict:
    """Merge graph drafts. A user opt-out survives every revision of this turn."""
    merged = {**previous, **update}
    if "captions" in previous or "captions" in update:
        merged["captions"] = {**previous.get("captions", {}), **update.get("captions", {})}
    if previous.get("next_steps") == "user_opt_out":
        merged["next_steps"] = "user_opt_out"
    return merged


def answer_headline(state, layout) -> str | None:
    """The line on top of a list. A job's message has its own title, so it gets none."""
    if (state.get("tool_flow_context") or {}).get("scheduled_task_run"):
        return None
    return (layout or {}).get("headline") or ""


class _ControlHandoff(NamedTuple):
    kind: Literal["preflight", "cached_preflight", "released_controls", "pending_controls", "controls", "discovery"]
    invocation_id: str
    refresh_session: str | None = None
    continuation: dict | None = None


class _ControlReview(TypedDict):
    invocation_id: str
    refresh_call_id: NotRequired[str]
    control_capture_id: NotRequired[str]
    ended_early: NotRequired[bool]


class _AgentTurnGraphState(TypedDict, total=False):
    workspace_id: str
    turn_id: str
    inline_draft_submission: dict
    request_started_utc: str
    completed_history: tuple[dict, ...]
    research_evidence_incomplete: bool
    research_answer_applied: bool
    research_final_text: bool
    research_final_closed_tools: tuple[str, ...]
    code_mode_validation_failures: int
    code_mode_unavailable_tools: list[str]
    code_mode_session_id: str | None
    completion_preparer: Any
    completion_prepared_answer: object
    completion_preparation_claim: bool | None
    completion_content_receipt: object
    completion_preparation_failure: object
    completion_composition_count: int
    publication_after_controls: _ControlReview
    completion_recovery_pending: bool
    pending_tool_batch: list[dict[str, Any]] | None
    scheduler_selection_receipt: dict[str, dict[str, str]] | None
    artifact_refresh_nudged: bool
    related_observation_scope_retried: bool
    written_tool_call_retried: bool
    answered_menu_retried: bool
    single_cron_nudged: bool
    personal_lookup_nudged: bool
    refused_proof_warned: str
    refused_alert_proof: dict[str, object]
    public_destination_recovery_attempted: bool
    destination_research_draft: str
    # The last answer that was handed in, until the request ends. See `held_answer.py`.
    held_answer: dict | None
    # What the writer has already asked for before it wrote: linked pages, a search, its one website.
    extra_looks: tuple[str, ...]
    # What it wanted from the website, while the pages already read are checked for it.
    missing_part: str
    retained_itemized_results: tuple
    itemized_layout: Annotated[dict, merge_itemized_layout]
    public_search_pages: tuple[str, ...]
    # The planned reads belong to a request that goes on with other tools, so their end does not close the research.
    public_reads_stay_open: bool
    # Capture reference -> local search subject and (outcome, field) leads.
    public_candidates: dict[str, tuple[str, tuple[tuple[str, str], ...]]]
    public_read_batch: tuple[Literal["sources", "details", "linked"], tuple[str, ...]] | None
    # Pages opened from a list's item links. Their own links are not followed.
    public_item_pages: tuple[str, ...]
    itemized_follow_up_started: bool
    itemized_stalled_gaps: tuple[str, ...]
    itemized_search_plan: tuple[_ItemizedSearchGap, ...]
    itemized_lookup_requested: Annotated[bool, EphemeralValue(bool)]
    itemized_review_after_read: Annotated[bool, EphemeralValue(bool)]
    itemized_reviewed_evidence: tuple[str, ...]
    itemized_considered_search_gaps: tuple[str, ...]
    itemized_dispatched_gaps: tuple[_ItemizedSearchGap, ...]
    itemized_preference_plan: str | None
    itemized_fact_search_id: str | None
    itemized_fact_read_ids: tuple[str, ...]
    itemized_alternate_read_attempted: bool
    itemized_fact_search_terminal_if_empty: bool
    itemized_fact_search_targets: dict[str, str | None]
    retained_public_scope_repair: Literal["pending", "requested", "attempted"]
    completion_interruption: Mapping[str, object]
    workflow_profile_required: bool
    runtime_recovery_context_receipt: dict[str, object]
    work_usage: dict[str, int]
    research_resume: bool
    completed_read_results: dict[str, ToolResult]
    retained_inspection_available: bool
    retained_context_expected: bool
    undecided_parent_results: list[ToolResult]
    parent_observation_selection_message: dict[str, object]
    is_request_recovery: bool
    workflow_checkpoint: Any
    workflow_checkpoint_snapshot: dict[str, object]
    orchestrator: Any
    conversation_id: str
    principal_id: str
    user_message: str
    source_reference_media_blocks: list[dict[str, Any]]
    expired_browser_receipts: set[str]
    tool_visual_reference_blocks: list[dict[str, Any]]
    code_mode_visual_reference_blocks: list[dict[str, Any]]
    messages: list[dict[str, Any]]
    tool_registry: ToolRegistry
    runtime_store: Any
    max_iterations: int | None
    pdf_page_repair: dict[str, object]
    tool_result_callback: Callable[[ToolResult], None] | None
    foreground_event_callback: Callable[[dict[str, object]], None] | None
    text_delta_callback: Callable[[str], None] | None
    cancellation_checker: Callable[[], bool] | None
    tool_flow_context: dict[str, object] | None
    cleanup_scope: str
    tool_results: list[ToolResult]
    artifacts: list[str]
    foreground_tool_ack_emitted: bool
    iterations: int
    doctor_threshold: int
    next_doctor_notice_at: int
    post_tool_delivery_nudged: bool
    short_answer_asked: bool
    delivery_retry_keys: tuple[str, ...]
    delivery_retry_focus: tuple[int, tuple[str, ...]]
    artifact_tool_delivery_nudged: bool
    raw_tool_payload_nudge_count: int
    email_answer_recovery_count: int
    found_file_nudged: bool
    message_only_reply_repair: Literal["pending", "attempted"]
    message_only_reply_draft: str
    scheduled_verified_delivery: bool
    verified_artifact_summary: bool
    terminal_recovery_code: str
    scope_stall_repair_key: str
    file_held_back: list[int]
    source_continuation_nudges: int
    source_resolution_nudge_count: int
    scheduled_read_retried: bool
    history_artifact_lookup_nudges: int
    source_selection_recall_nudged: bool
    artifact_selection_nudged: bool
    artifact_selection_pending: bool
    artifact_selection_candidates: list[str]
    artifact_selection_signatures: dict[str, tuple[int, int]]
    verified_package_selection: tuple[str, ...]
    verified_package_outcome_bindings: dict[str, str]
    artifact_selection_versions: dict[str, str]
    artifact_selection_count: int
    artifact_selection_draft_reply: str | None
    artifact_selection_answer: str | None
    artifact_selection_validation_nudged: bool
    artifact_packaging_request: dict[str, object]
    artifact_packaging_selection_required: bool
    artifact_packaging_attempt_count: int
    artifact_packaging_start_iteration: int
    artifact_repair_attempt_count: int
    artifact_required_html_variants: list[str]
    scheduled_artifact_recovery: dict[str, Any]
    artifact_missing_html_variants: list[str]
    artifact_terminal_selection_only: bool
    completion_requirement_contract_cache: dict[str, object]
    repeated_failure_limit: int
    failure_fingerprints: dict[str, int]
    tool_recovery_scopes_attempted: list[str]
    completed_invocation_signatures: list[str]
    stalled_read_signatures: set[str]
    completed_action_results: dict[str, ToolResult]
    prepared_observations: dict[str, object]
    observation_preparations: dict[str, dict]
    thinking_parts: list[str]
    initial_tool_content: list[dict[str, Any]] | None
    resumed_program_approval_id: str
    pending_tool_receipts: dict[str, dict[str, Any]]
    pending_approval_invocations: dict[str, dict[str, Any]]
    invocation_metadata: dict[str, dict[str, Any]]
    enable_repeated_failure_guard: bool
    enable_doctor_notifications: bool
    use_authoritative_completion_text: bool
    response: dict[str, Any]
    content: list[dict[str, Any]]
    stop_reason: str | None
    response_presentation: dict[str, object]
    result: TurnResult


def _agent_turn_thinking_text(state: _AgentTurnGraphState) -> str | None:
    return "\n\n".join(state.get("thinking_parts") or []) or None


def _agent_turn_was_cancelled(state: _AgentTurnGraphState) -> bool:
    checker = state.get("cancellation_checker")
    if checker is None:
        return False
    try:
        return bool(checker())
    except Exception:
        logger.debug("Agent turn cancellation checker failed", exc_info=True)
        return False


def _workflow_model_client(orchestrator):
    """Reviews and action preflights use the configured workflow profile."""
    return getattr(orchestrator, "workflow_model_client", None) or getattr(orchestrator, "model_client", None)


def _messaging_target_from_conversation_id(conversation_id: str) -> str | None:
    from nullion.users import parse_messaging_chat

    if (chat := parse_messaging_chat(conversation_id)) is not None and (chat.place or chat.chat):
        # The chat stays the full conversation, so an approval returns to the one it came from.
        return conversation_id
    if ":" in conversation_id:
        return conversation_id.split(":", 1)[1] or None
    return None


def _serialize_pending_tool_calls(
    tool_results: list[ToolResult],
    invocation_metadata: Mapping[str, dict[str, Any]] | None = None,
    *,
    workflow_checkpoint: dict[str, object] | None = None,
    work_usage: dict[str, int] | None = None,
    tool_registry=None,
    capture_step_scope=False,
) -> list[dict[str, object]]:
    from nullion.producer_completion import without_review_receipts
    from nullion.research_budget import (
        approved_limits_from_usage,
        capture_research_scope,
        current_budget,
    )

    if work_usage is not None and (budget := current_budget()) is not None:
        work_usage = {**work_usage, **budget.usage()}
    research_scope = (
        capture_research_scope(tool_registry)
        if tool_registry is not None
        and (capture_step_scope or (work_usage and approved_limits_from_usage(work_usage)))
        else None
    )
    return [
        {
            "invocation_id": result.invocation_id,
            **({"work_usage": dict(work_usage)} if index == 0 and work_usage else {}),
            **({"workflow_checkpoint": workflow_checkpoint} if index == 0 and workflow_checkpoint else {}),
            **({"research_scope": research_scope} if index == 0 and research_scope is not None else {}),
            "tool_name": result.tool_name,
            "status": result.status,
            "output": result.output,
            "error": result.error,
            **({"recovered_by": list(result.recovered_by)} if result.recovered_by else {}),
            **({"response_requirements": result.response_requirements} if result.response_requirements else {}),
            **dict((invocation_metadata or {}).get(result.invocation_id) or {}),
        }
        for index, result in enumerate(without_review_receipts(tool_results))
    ]


@dataclass
class DispatchResult:
    """Returned immediately by dispatch_request() before any task completes."""

    group_id: str
    acknowledgment: str  # "Working on N tasks: ..." or final reply (single-task)
    task_count: int
    is_single_task: bool = False  # True when the fast path (run_turn) was used
    dispatched: bool = True  # False when caller requested fallback for a single-task group
    planner_summary: str = ""
    planner_metadata: dict[str, object] | None = None
    task_titles: list[str] | None = None
    task_status_detail: str = ""
    status_delivered: bool = False
    planner_card: dict[str, object] | None = None
