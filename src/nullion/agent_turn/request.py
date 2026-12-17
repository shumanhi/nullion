"""Typed inputs and outputs exchanged by the model step."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Literal, Mapping, NamedTuple, TypedDict

from nullion.agent_turn.artifacts import _turn_has_artifact_delivery_contract
from nullion.agent_turn.policy import _state_is_scheduled_task_run
from nullion.agent_turn.state import _AgentTurnGraphState, _ListingSelection
from nullion.research_budget import ResearchBudget
from nullion.tools import ToolRegistry, ToolResult


class _ResumeModel(NamedTuple):
    update: dict


@dataclass(slots=True)
class _ModelRequest:
    """Inputs for one logical model step, shared by retries of that step."""

    state: _AgentTurnGraphState
    budget: ResearchBudget | None
    listing: _ListingSelection | None
    scheduled_recovery: object
    pending_report_outcomes: object
    iterations: int
    max_iterations: int | None
    scope_correction: bool = False
    registry: ToolRegistry | None = field(init=False)
    results: list[ToolResult] = field(init=False)
    recovery_scopes: list = field(init=False)
    checkpoint: Any = field(init=False)
    usage: dict = field(init=False)

    def __post_init__(self):
        self.state = {**self.state, "completion_recovery_pending": False}
        self.registry = self.state.get("tool_registry")
        self.results = list(self.state.get("tool_results") or ())
        self.recovery_scopes = list(self.state.get("tool_recovery_scopes_attempted") or ())
        self.checkpoint = self.state.get("workflow_checkpoint")
        self.usage = self.state.setdefault("work_usage", {})

    @property
    def compact_listing(self):
        return self.listing if self.listing is not None and not self.listing.optional else None

    @property
    def verified_delivery(self):
        return self.state.get("scheduled_verified_delivery") is True


@dataclass(slots=True)
class _SourceContext:
    """Receipts, gaps and available reads for this step. Never persisted as the next turn’s registry."""

    registry: ToolRegistry | None = None
    messages: list[dict] = field(default_factory=list)
    notes: list[dict] = field(default_factory=list)
    discovery_message: dict | None = None
    ledger: dict | None = None
    evidence_start: int = 0
    metadata: Mapping = field(default_factory=dict)
    evidence_budget: int | None = None
    inspection_available: bool = False
    public_handoff: bool = False
    stop_repeating_inspections: bool = False
    repeated_without_new_evidence: bool = False
    needs_destination: bool = False
    pending_fact_destination: bool = False
    unopened_links: set[str] = field(default_factory=set)
    recovery_pending: bool = False
    failed_pages: list | None = None
    multi_source_handoff: bool = False
    public_read_ready: bool = False
    supplied_pages_read: bool = False
    item_pending: bool = False
    requested_link_pending: bool = False
    stalled_reads: bool = False
    stalled_destination_selection: bool = False
    scope: dict = field(default_factory=dict)
    published_links: list = field(default_factory=list)
    itemized: bool = False

    def advise(self, text: str) -> None:
        self.messages = [*self.messages, {"role": "user", "content": [{"type": "text", "text": text}]}]


@dataclass(slots=True)
class _ModelPrompt:
    """Base provider payload. Each attempt works from a separate shallow copy."""

    first_discovery_read: bool = False
    destination_research: bool = False
    reader_correction: bool = False
    options: dict[str, Any] = field(default_factory=dict)
    destination_handoff: bool = False
    candidates: dict[str, str] = field(default_factory=dict)
    destination_packet: dict | None = None
    reader: dict | None = None
    deferred_observation: bool = False
    retained_scope_repair: str | None = None
    message_only_repair: bool = False
    production: bool = False


@dataclass(slots=True)
class _WriterPlan:
    """What can be written from the current checkpoint and which gaps still justify discovery."""

    inline_draft: dict | None = None
    required_action: bool = False
    tool: dict | None = None
    retained_scope_option: bool = False
    sections: Any = None
    inline_table: bool = False
    mismatched_file_outcomes: frozenset = frozenset()
    fresh_links: bool = False
    captured_items: bool = False
    itemized: bool = False
    discovery_allowed: bool = False
    bounded: bool = False
    items: list[dict] = field(default_factory=list)
    articles_as_items: bool = False
    open_shortlist: bool = False
    lookup: str | None = None
    browser_lookup: bool = False
    named_comparison: bool = False
    browser_discovery: bool = False
    listing: bool = False
    batch_recovery: bool = False
    discovery_ready: bool = False
    cited_scope: tuple | None = None
    search_plan: tuple = ()


@dataclass(slots=True)
class _WriterEvidence:
    """References shown to the writer during exactly one attempt."""

    compact: bool = False
    skip: str | None = None
    metrics: dict = field(default_factory=dict)
    excerpts: dict = field(default_factory=dict)
    displayed: dict = field(default_factory=dict)
    candidates: dict = field(default_factory=dict)
    links: dict = field(default_factory=dict)
    publication: Any = None
    catalog: dict | None = None


@dataclass(slots=True)
class _ModelProvider:
    workflow: Any = None
    client: Any = None
    progress: Callable | None = None
    promoted: bool = False
    compact_retry: bool = False
    calls: int = 0


@dataclass(slots=True)
class _ModelAttempt:
    evidence: _WriterEvidence = field(default_factory=_WriterEvidence)
    profile: dict = field(default_factory=dict)
    tools: tuple = ()
    options: dict = field(default_factory=dict)
    phase: str | None = None
    timeout: float | None = None
    retry_assignments: tuple[tuple[str, dict, dict], ...] | None = None
    planning_lookup: bool = False
    review_alternatives: bool = False
    reviewed_evidence: set = field(default_factory=set)
    publish_items: bool = False
    started: float = 0.0
    response: dict = field(default_factory=dict)


@dataclass(slots=True)
class _ModelAnswer:
    content: list[dict] = field(default_factory=list)
    stop_reason: str | None = None
    errors: list = field(default_factory=list)
    accepted: bool = False
    findings: list = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _PreparedModel:
    turn: _ModelRequest
    source: _SourceContext
    prompt: _ModelPrompt
    writer: _WriterPlan
    provider: _ModelProvider


@dataclass(frozen=True, slots=True)
class _ModelReply:
    plan: _PreparedModel
    attempt: _ModelAttempt


class _ModelStep(TypedDict, total=False):
    turn: dict
    delta: dict
    request: _ModelRequest | None
    reply: _ModelReply | None
    route: Literal["prepare", "execute", "publish", "done"]


def _committed_public_findings(
    turn: _ModelRequest,
    source: _SourceContext,
    checkpoint,
    *,
    require_only_remaining_links=True,
):
    if (
        checkpoint is None
        or set(source.scope.get("capabilities") or ()) != {"web"}
        or source.scope.get("evidence_policy") != "fresh"
        or any(
            source.scope.get(key)
            for key in (
                "source_selection_required",
                "source_resolution_required",
                "unavailable_required_tool_names",
                "missing_connector_app_scope",
            )
        )
        or _state_is_scheduled_task_run(turn.state)
        or _turn_has_artifact_delivery_contract(turn.state)
    ):
        return []
    remaining = [
        row["kind"] for row in checkpoint.outcomes.values() if row["required"] and row["status"] != "verified"
    ]
    if not remaining or (
        require_only_remaining_links and any(kind not in {"source_link", "listed_link"} for kind in remaining)
    ):
        return []
    from nullion.request_outcomes import verified_research_passages

    return verified_research_passages(checkpoint, turn.results)
