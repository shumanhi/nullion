"""Choose writer inputs and retain the supporting evidence for cited answers."""

from __future__ import annotations

import json
import logging
import re
from collections import Counter
from dataclasses import replace
from typing import Mapping

from nullion.agent_turn.artifacts import _turn_has_artifact_delivery_contract
from nullion.agent_turn.completion import (
    _complete_agent_turn,
    _finish_itemized_research,
)
from nullion.agent_turn.destinations import (
    _RETAINED_PUBLIC_RECOVERY_SCOPE,
    _captured_item_scope,
    _companion_account_sources,
    _public_destination_candidates,
    _current_completed_receipts,
    _explicit_read_targets,
    _fresh_public_link_research,
    _new_gap_destinations,
    _public_research_scope,
    _publication_receipts,
    _required_public_document_urls,
    _unrestricted_comparison,
)
from nullion.agent_turn.discovery import (
    _captured_item_gap_links,
    _item_details_ready,
    _itemized_gap_tool,
    _itemized_lookup_route,
    _item_queries,
)
from nullion.agent_turn.policy import (
    _completion_review_original_request,
    _required_tool_names_from_turn_scope,
    _state_is_scheduled_task_run,
)
from nullion.agent_turn.reports import (
    _completion_review_request_context,
    _source_reference_media_blocks,
)
from nullion.agent_turn.request import (
    _committed_public_findings,
    _ModelAttempt,
    _ModelRequest,
    _PreparedModel,
    _WriterPlan,
)
from nullion.agent_turn.state import preference_attempted, _agent_turn_was_cancelled
from nullion.agent_turn.telemetry import _message_payload_shape
from nullion.prompt_injection import (
    UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
    UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START,
)
from nullion.redaction import redact_value
from nullion.search_coverage import BROWSER_LISTING_TOOLS, browser_page_collection
from nullion.tools import ToolSideEffectClass

logger = logging.getLogger(__name__)


def _inline_terminal_state(turn: _ModelRequest, writer: _WriterPlan):
    from nullion.request_outcomes import project_inline_terminal_scope

    terminal_state = {**turn.state, "tool_results": turn.results}
    if writer.inline_table and writer.sections and writer.mismatched_file_outcomes:
        checkpoint = replace(
            turn.checkpoint,
            revision=turn.checkpoint.revision + 1,
            outcomes={
                key: row
                for key, row in turn.checkpoint.outcomes.items()
                if key not in writer.mismatched_file_outcomes
            },
        )
        terminal_state.update(
            tool_results=project_inline_terminal_scope(turn.results, checkpoint), workflow_checkpoint=checkpoint
        )
    return terminal_state


def _render_captured_rows(turn: _ModelRequest, capture):
    from nullion.request_outcomes import (
        captured_research_sections_reply,
        ground_research_links,
    )

    return ground_research_links(
        captured_research_sections_reply(capture),
        turn.results,
        turn.budget.source_completed,
        turn.checkpoint.discovered_sources,
    )


def _cited_document_scope(turn: _ModelRequest, writer: _WriterPlan):
    from nullion.retained_work_context import INSPECT_TOOL

    if (
        not writer.bounded
        or writer.sections
        or writer.required_action
        or _state_is_scheduled_task_run(turn.state)
        or _turn_has_artifact_delivery_contract(turn.state)
    ):
        return None
    outcomes = turn.checkpoint.outcomes
    if any(row.get("itemized") or row["kind"] not in {"fact", "source_link"} for row in outcomes.values()):
        return None
    request = _completion_review_original_request(turn.state)
    targets = _explicit_read_targets(request)
    if not targets:
        return None
    source_urls = _required_public_document_urls(request, turn.results, turn.budget.source_completed)
    current_reads = [row for row in _current_completed_receipts(turn.results) if turn.budget.source_completed(row)]
    if len(source_urls) != len(targets) or len(current_reads) != 1:
        return None
    (read,) = current_reads
    documents = read.output.get("documents") if isinstance(read.output, Mapping) else None
    if (
        not browser_page_collection(read)
        or not isinstance(documents, list)
        or len(documents) != len(targets)
        or any(
            not isinstance(doc, Mapping)
            or doc.get("atomic_text_capture") is not True
            or doc.get("truncated") is not False
            for doc in documents
        )
        or any(not isinstance(doc.get("url"), str) for doc in documents)
        or {doc["url"] for doc in documents} != source_urls
    ):
        return None
    batch = len(documents) > 1
    # Plain document batches support whole-scope findings. Rendered
    # comparisons need the individual panel and page passages instead.
    if batch != any(doc.get("observed_text") for doc in documents):
        return None
    if not batch and any(row.tool_name == INSPECT_TOOL for row in turn.results):
        return None
    source_ids = [key for key, row in outcomes.items() if row["kind"] == "source_link"]
    if batch and len(source_ids) > 1:
        return None  # Separate link objectives need an explicit assignment.
    facts = {key: row for key, row in outcomes.items() if row["kind"] == "fact"}
    return (facts, source_ids, source_urls) if facts else None


def _plan_writer(prepared: _PreparedModel):
    turn = prepared.turn
    source = prepared.source
    prompt = prepared.prompt
    writer = prepared.writer
    from nullion.research_item_review import _open_itemized_shortlist
    from nullion.request_outcomes import (
        captured_research_sections,
        inline_draft_definition,
        inline_source_table_requested,
        mismatched_source_file_outcome_ids,
        pending,
        research_answer_definition,
        research_has_account_reads,
        source_table_read_scope,
    )

    writer.inline_draft = (
        inline_draft_definition(turn.checkpoint)
        if not turn.verified_delivery and not prompt.production and not turn.state.get("verified_artifact_summary")
        else None
    )
    executable_outcome_kinds = {"action"}
    if turn.budget is not None and turn.budget.effort == "focused":
        # A bounded source plan may still owe a local deliverable, including
        # when the outcome is typed but its attachment format is undecided.
        executable_outcome_kinds.update(
            {"artifact", "inline_draft", "setup_preparation", "schedule_disabled", "scheduled_delivery"}
        )
    writer.required_action = (
        turn.budget is not None
        and turn.checkpoint is not None
        and any(row["kind"] in executable_outcome_kinds for row in pending(turn.checkpoint.outcomes).values())
    )
    from nullion.source_context_projection import partial_mail_read

    can_compose = (
        turn.budget is not None
        and not prompt.production
        and not prompt.message_only_repair
        and not turn.state.get("verified_artifact_summary")
    )
    companions = _companion_account_sources(turn.checkpoint, turn.results, turn.registry) if can_compose else ()
    partial_companion = any(partial_mail_read(row) for row in companions) and any(
        row["required"] and row.get("itemized") for row in turn.checkpoint.outcomes.values()
    )
    writer.tool = (
        research_answer_definition(
            turn.checkpoint,
            account_reads=research_has_account_reads(turn.results, turn.budget.source_completed, turn.registry),
        )
        if can_compose and (partial_companion or any(turn.budget.source_completed(row) for row in turn.results))
        else None
    )
    if (
        writer.tool is not None
        and prompt.deferred_observation
        and prompt.retained_scope_repair in (None, "pending")
        and not writer.required_action
        and turn.budget.native_calls + 2 <= turn.budget.limits()["native_calls"]
        and getattr(getattr(turn.registry, "turn_tool_scope_decision", None), "evidence_policy", None)
        == "retained"
        and any(
            row["required"] and row["kind"] == "source_link" for row in pending(turn.checkpoint.outcomes).values()
        )
    ):
        from nullion.tools import native_tool_metadata

        writer.retained_scope_option = all(
            (spec := native_tool_metadata(turn.registry, name)) is not None
            and spec.side_effect_class == ToolSideEffectClass.READ
            and not spec.requires_approval
            for name in ("web_search", "browser_read_pages")
        )
    if (
        writer.tool is not None
        and not _state_is_scheduled_task_run(turn.state)
        and not turn.state.get("artifacts")
    ):
        writer.inline_table = (
            inline_source_table_requested(turn.results)
            and source_table_read_scope(turn.checkpoint, turn.results, registry=turn.registry) is not None
        )
        writer.mismatched_file_outcomes = mismatched_source_file_outcome_ids(
            turn.checkpoint, turn.results, registry=turn.registry
        )
        if writer.inline_table or writer.mismatched_file_outcomes:
            writer.sections = captured_research_sections(
                _completion_review_original_request(turn.state), turn.results, turn.budget.source_completed
            )
    mixed_reads = writer.tool is not None and bool(companions)
    public_link_research = (
        writer.tool is not None
        and not mixed_reads
        and _public_research_scope(source.scope, turn.checkpoint.outcomes, include_listed_links=True)
    )
    writer.fresh_links = public_link_research and source.scope.get("evidence_policy") == "fresh"
    writer.captured_items = (
        writer.tool is not None
        and not public_link_research
        and not writer.required_action
        and _captured_item_scope(
            source.scope,
            turn.checkpoint.outcomes,
            turn.results,
            turn.budget.source_completed,
            _required_tool_names_from_turn_scope(turn.registry),
            account_read=partial_companion or any(turn.budget.source_completed(row) for row in companions),
        )
    )
    writer.itemized = writer.captured_items or (
        public_link_research
        and not prompt.production
        and any(row.get("itemized") for row in turn.checkpoint.outcomes.values())
    )
    writer.discovery_allowed = (
        writer.itemized and public_link_research and source.scope.get("evidence_policy") != "retained"
    )
    writer.bounded = (
        writer.itemized
        or writer.fresh_links
        or (
            writer.tool is not None
            and _fresh_public_link_research(turn.results, turn.checkpoint.outcomes, allow_fact_only=True)
        )
    )
    writer.items = (
        [row["itemized"] for row in turn.checkpoint.outcomes.values() if row["required"] and row.get("itemized")]
        if writer.itemized
        else []
    )
    if writer.itemized:
        # Retained answers can have a complete page index without any new reads.
        # Their pending items need the same publication schema as a fresh answer.
        source.item_pending = any(
            row.get("itemized") and row["required"] for row in pending(turn.checkpoint.outcomes).values()
        )
    writer.articles_as_items = bool(writer.items) and all(plan.get("articles_as_items") for plan in writer.items)
    explicit_sources = (
        _explicit_read_targets(_completion_review_original_request(turn.state)) if writer.itemized else ()
    )
    writer.open_shortlist = (
        writer.itemized
        and not explicit_sources
        and any(
            _open_itemized_shortlist(row.get("itemized") or {})
            for row in pending(turn.checkpoint.outcomes).values()
        )
    )
    writer.lookup = (
        _itemized_lookup_route(
            source.scope,
            explicit_targets=explicit_sources,
            browser_available=prompt.reader is not None,
            stalled=source.stalled_reads,
            results=turn.results,
        )
        if writer.discovery_allowed
        else None
    )
    writer.browser_lookup = writer.lookup == "browser"
    writer.named_comparison = not explicit_sources and _unrestricted_comparison(writer.items)
    writer.browser_discovery = (
        writer.browser_lookup
        and not explicit_sources
        and (writer.open_shortlist or any(plan.get("requested_subjects") for plan in writer.items))
    )
    writer.listing = (
        writer.discovery_allowed
        and not (
            _state_is_scheduled_task_run(turn.state)
            or _turn_has_artifact_delivery_contract(turn.state)
            or _agent_turn_was_cancelled(turn.state)
        )
        and any(not plan.get("one_item_per_explicit_url") for plan in writer.items)
    )
    # Itemized publication can contribute a supported item or select another
    # source in the same tool call. A failed read must not hide other captures
    # from that workflow, including reads executed through Code Mode.
    writer.batch_recovery = bool(
        writer.itemized
        and source.recovery_pending
        and (source.item_pending or turn.state.get("retained_itemized_results"))
        and not any(result.status == "approval_required" for result in turn.results)
    )
    writer.discovery_ready = bool(
        writer.itemized
        and turn.state.get("itemized_follow_up_started")
        and (
            writer.batch_recovery
            or turn.results
            and turn.results[-1].tool_name == "web_search"
            or writer.browser_lookup
            and turn.state.get("itemized_fact_read_id")
            and source.unopened_links
        )
    )
    # An explicit title selection needs the captured link choices. The
    # dedicated passage writer accepts only section and inspection tools.
    writer.cited_scope = _cited_document_scope(turn, writer) if turn.listing is None else None
    writer.search_plan = turn.state.get("itemized_search_plan") or ()


def _record_projection_options(outcomes, exact_source_urls):
    """Derive capture options once for live publication and recorded receipt replay."""
    return dict(
        prefer_table_records=not exact_source_urls and any(row.get("itemized") for row in outcomes),
        preserve_synthesis_passages=any(
            field.get("presentation") == "synthesis" and field.get("required", True)
            for row in outcomes
            if row["required"]
            for field in row.get("itemized", {}).get("fields", ())
        ),
        include_schedule=any(
            field.get("date_window", {}).get("match") == "schedule"
            for row in outcomes
            for field in row.get("itemized", {}).get("fields", ())
        ),
        include_table_date_context=any(
            field.get("order_by_date") or (field.get("date_window") and "match" not in field["date_window"])
            for row in outcomes
            for field in row.get("itemized", {}).get("fields", ())
        ),
    )


def _compact_public_research_messages(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    *,
    phase,
    can_inspect,
    original_message_chars,
    omitted_opened_documents,
):
    turn = prepared.turn
    source = prepared.source
    prompt = prepared.prompt
    writer = prepared.writer
    provider = prepared.provider
    indexed = attempt.evidence
    from nullion.request_outcomes import (
        _account_read_receipt,
        research_item_source_bindings,
    )
    from nullion.retained_work_context import (
        INSPECT_TOOL,
        fresh_inspection_ids,
        publication_evidence_chars,
        research_document_context,
    )

    final_publication = (
        (writer.fresh_links or writer.itemized)
        and not prompt.production
        and (phase == "final_answer" or phase == "writing" and writer.itemized)
    )
    if not (writer.itemized or source.public_handoff or final_publication):
        return None
    from nullion.request_outcomes import required_itemized_source_urls

    request = _completion_review_original_request(turn.state)
    explicit_targets = _explicit_read_targets(request)
    exact_source_urls = required_itemized_source_urls(turn.checkpoint, request)
    if (
        writer.sections
        or writer.inline_table
        or turn.scope_correction
        or provider.compact_retry
        or writer.required_action
        or _source_reference_media_blocks(turn.state)
        or turn.state.get("is_request_recovery")
    ):
        indexed.skip = "workflow_requires_full_context"
        return None
    if (
        source.recovery_pending
        and not (final_publication or writer.batch_recovery or writer.captured_items)
        and (source.failed_pages is None or not (source.multi_source_handoff or source.unopened_links))
    ):
        indexed.skip = "source_recovery_pending"
        return None
    request_context = _completion_review_request_context(turn.state)
    request_context.pop("report_presentation_contract", None)
    # Native receipts below already carry the retained source evidence.
    request_context.pop("retained_read_context", None)
    scope = source.scope
    if scope.get("evidence_policy") == "fresh":
        from nullion.request_lineage import deduplicate_research_lineage

        request_context = deduplicate_research_lineage(request_context)
    selected = request_context.get("selected_request_context") or {}
    packet_request = request
    if (
        scope.get("evidence_policy") == "fresh"
        and isinstance(selected.get("original_request"), str)
        and selected["original_request"].strip()
        and selected.get("turns")
    ):
        packet_request = "Use the current message together with its selected request context below.\n" + str(
            turn.state.get("user_message") or ""
        )
    outcomes = [
        {key: row[key] for key in ("description", "kind", "status", "required", "itemized") if key in row}
        | {"id": identity}
        for identity, row in turn.checkpoint.outcomes.items()
    ]
    candidates = []
    if (
        not final_publication
        and prompt.destination_packet is None
        and (
            prompt.destination_research
            or source.needs_destination
            or source.pending_fact_destination
            or writer.discovery_ready
        )
    ):
        candidates = [
            {"url": url, "title": title}
            for url, title in _public_destination_candidates(turn.results, source).items()
        ]
    from nullion.public_search_batch import empty_search_queries

    failed_reads = [
        {"tool": row.tool_name, "status": row.status, "error": str(row.error or "")[:240]}
        for row in turn.results
        if row.status in {"failed", "denied"} and not empty_search_queries(row)
    ][-3:]
    empty_searches = [query[:240] for row in turn.results for query in empty_search_queries(row)][-3:]
    retained_results = turn.state.get("retained_itemized_results") or ()
    _, follow_up_sources = (
        research_item_source_bindings(retained_results, turn.results, turn.budget.source_completed)
        if retained_results
        else ({}, {})
    )
    assignments_per_url = Counter(
        url
        for row in outcomes
        for binding in (row.get("itemized") or {}).get("item_sources", ())
        for url in dict.fromkeys(binding["urls"])
    )
    assigned_fact_urls = tuple(assignments_per_url)
    # A directory can be the assigned source for several subjects. Keep
    # its distinct record IDs so each claim can cite its own section.
    prose_urls = {url for url, owners in assignments_per_url.items() if owners == 1}
    preference = preference_attempted(turn.state, turn.checkpoint.outcomes)
    needs_evidence_passages = bool(preference and any(
        gap["kind"] == "fact" for gap in (turn.state.get("itemized_dispatched_gaps") or turn.state.get("itemized_search_plan") or ())
    ))
    links_only = preference and not needs_evidence_passages
    retained_gap_urls = []
    retained_items = []
    pending_lookups = set()
    for position, item in enumerate(retained_results, 1):
        plan = turn.checkpoint.outcomes.get(item.outcome_id, {}).get("itemized")
        if not plan or not item.review.same_targets(plan):
            continue
        fields = plan["fields"]
        item = item.for_plan(plan)
        missing = item.review.status.missing_fields
        pending_lookups.update(item.search_gap_id(spec["id"]) for spec in missing)
        # Retain literal facts as well as summaries. Keep long source passages
        # in the evidence packet, never repeat them in the item index.
        conclusions = {
            spec["id"]: published.statement or published.value
            for spec, published in zip(fields, item.presentation.fields, strict=True)
            if published.kind == "fact"
            and published.value
            and spec.get("presentation") != "item_identity"
            and (published.statement or len(published.value) <= 420)
        }
        retained_items.append(
            {
                "retained_item": position,
                "outcome": item.outcome_id,
                "title": item.presentation.title,
                "complete": item.complete,
                "discovery_only": item.unverified_discovery_lead,
                "missing_fields": [spec["id"] for spec in missing],
                **({"prior_conclusions": conclusions} if conclusions else {}),
                **({"approximate_dates": {
                    spec["id"]: field.statement
                    for spec, field in zip(fields, item.presentation.fields, strict=True)
                    if spec["id"] in item.review.status.approximate_fields
                }} if item.review.status.approximate_fields else {}),
                **({"opened_sources": follow_up_sources[position]} if position in follow_up_sources else {}),
            }
        )
        missing_facts = [field for field in missing if field["kind"] == "fact" and not field.get("source_labels")]
        if missing_facts:
            # Preserve already captured details for partial replies.
            # Only a required field can justify searching for more.
            prose_urls.update(follow_up_sources.get(position, ()))
            if any(field["required"] for field in missing_facts):
                needs_evidence_passages = True
                if writer.open_shortlist and not item.unverified_discovery_lead:
                    retained_gap_urls.append(item.presentation.source_url)
                    # Prioritize the item's own page body for its missing facts.
                    if item.record_key[2][:1] in {(), ("publisher_subject",)}:
                        prose_urls.add(item.presentation.source_url)
    opened_search_sources = ()
    if (
        needs_evidence_passages
        and not links_only
        and (read_id := turn.state.get("itemized_fact_read_id"))
    ):
        from nullion.search_coverage import observed_source_urls

        opened_search_sources = tuple(
            dict.fromkeys(
                url
                for row in _current_completed_receipts(turn.results)
                if browser_page_collection(row)
                and turn.budget.source_completed(row)
                and source.metadata.get(row.invocation_id, {}).get("tool_use_id") == read_id
                for url in observed_source_urls(row.output, tool_name=row.tool_name)
            )
        )
        prose_urls.update(opened_search_sources)
    packet_results = list(_publication_receipts(turn.results, scope))
    account_fields = []
    if writer.captured_items:
        from nullion.retained_work_context import native_account_research_references

        # Account fields are visible only to this request's final answer.
        # They cannot become browser queries, page citations or item sources.
        account_fields = native_account_research_references(
            packet_results,
            lambda row: _account_read_receipt(turn.registry, row),
            budget=4800,
            focus_terms=frozenset(
                term
                for row in outcomes
                if row["kind"] == "fact" and not row.get("itemized")
                for term in row["description"].casefold().split()
            ),
        )
        page_tools = BROWSER_LISTING_TOOLS | {"web_search", "browser_navigate", "browser_open", INSPECT_TOOL}
        packet_results = [row for row in packet_results if row.tool_name in page_tools]
    metadata = redact_value(
        {
            "request_context": request_context,
            "outcomes": outcomes,
            **({"native_account_fields": account_fields} if account_fields else {}),
            **({"retained_items": retained_items} if retained_items else {}),
            **({"opened_search_sources": opened_search_sources} if opened_search_sources else {}),
            **({"exact_source_urls": exact_source_urls} if exact_source_urls else {}),
            **(
                {
                    "destination_selection": "Select useful unopened candidates through destination_checks "
                    "to add evidence to the retained items."
                }
                if writer.discovery_ready and phase == "research"
                else {}
            ),
            "unopened_candidates": candidates,
            "failed_operations": failed_reads,
            **({"searches_without_results": empty_searches} if empty_searches else {}),
            **({"failed_pages": source.failed_pages} if source.failed_pages else {}),
        }
    )
    encoded = json.dumps(metadata, ensure_ascii=False, separators=(",", ":"))
    for marker in (UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END):
        encoded = encoded.replace(marker, r"\u005b" + marker[1:])
    allow_parent_observations = scope.get("evidence_policy") in ("retained", "mixed")
    metadata_text = (
        (
            "Required source links remain open. Check an essential destination only if its evidence is missing.\n"
            if source.needs_destination and not final_publication
            else ""
        )
        + (
            "Unopened destinations are available. Read the relevant sources together "
            "when a pending fact depends on them.\n"
            if not final_publication and (source.pending_fact_destination or source.unopened_links)
            else ""
        )
        + (
            "A partial batch has unresolved page failures. Use their recorded targets for recovery when "
            "required. Cite only the successful captures.\n"
            if source.failed_pages and not final_publication
            else ""
        )
        + (
            "Parent observations describe an earlier capture. Use them for retained context and cite "
            "current receipts for new checks or newly opened links.\n"
            if allow_parent_observations
            else ""
        )
        + "Current outcomes and selected conversation context:\n"
        + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
        + "\n"
        + encoded
        + "\n"
        + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END
    )
    metadata_chars = len(metadata_text)
    panel_batch = writer.cited_scope and len(writer.cited_scope[2]) > 1
    required_document_urls = _required_public_document_urls(request, packet_results, turn.budget.source_completed)
    base_packet_chars = publication_evidence_chars(
        metadata_chars + len(packet_request), batch=bool(writer.itemized or panel_batch or required_document_urls)
    )
    base_handoff_chars = metadata_chars + base_packet_chars
    indexed.metrics["request_metadata_chars"] = metadata_chars
    indexed.metrics["request_context_chars"] = {
        name: len(json.dumps(value, ensure_ascii=False, separators=(",", ":")))
        for name, value in metadata["request_context"].items()
    }
    destination_focus_terms = frozenset()
    if (
        writer.fresh_links
        and scope.get("evidence_policy") == "fresh"
        and any(row["required"] and row["kind"] == "fact" for row in outcomes)
    ):
        # The model has already supplied typed fact objectives. Use their
        # words solely to rank passages from existing browser receipts.
        destination_focus_terms = frozenset(
            term
            for row in outcomes
            if row["required"] and row["kind"] == "fact"
            for objective in (
                row["description"],
                *(field["label"] for field in (row.get("itemized") or {}).get("fields", ())),
            )
            for term in re.findall(r"[^\W_]+", objective.casefold())
            if len(term) >= 2
        )
    if prose_urls and not links_only:
        # The evidence query describes the source we asked for more
        # concretely than a field label like "attention evidence".
        destination_focus_terms |= frozenset(
            term
            for query, gap_id in (turn.state.get("itemized_fact_search_targets") or {}).items()
            if gap_id in pending_lookups
            for term in re.findall(r"[^\W_]+", query.casefold())
            if len(term) >= 2
        )
    preferred_document_urls = ()
    if follow_up_sources or assigned_fact_urls or opened_search_sources:
        preferred_document_urls = tuple(
            dict.fromkeys(
                (
                    *assigned_fact_urls,
                    *(url for urls in follow_up_sources.values() for url in urls),
                    *opened_search_sources,
                )
            )
        )
    elif (
        (retained_items or writer.open_shortlist)
        and packet_results
        and not required_document_urls
        and packet_results[-1].tool_name != "web_search"
    ):
        from nullion.search_coverage import observed_source_urls

        last_read = next(
            (
                row
                for row in reversed(_current_completed_receipts(packet_results))
                if browser_page_collection(row) and turn.budget.source_completed(row)
            ),
            None,
        )
        if last_read is not None:
            preferred_document_urls = observed_source_urls(last_read.output, tool_name=last_read.tool_name)
    if retained_gap_urls:
        preferred_document_urls = tuple(dict.fromkeys((*retained_gap_urls, *preferred_document_urls)))
    if writer.itemized:
        from nullion.research_evidence_nodes import PublicationEvidence

        indexed.publication = PublicationEvidence()
        indexed.publication.account_references = {
            field["evidence_ref"]: field["invocation_id"] for field in metadata.get("native_account_fields", ())
        }
    source_evidence = research_document_context(
        packet_results,
        turn.budget.source_completed,
        max_chars=base_packet_chars,
        include_inspected_text=True,
        diagnostics=indexed.metrics,
        allow_partial_pages=source.failed_pages is not None or writer.batch_recovery or final_publication,
        allow_parent_observations=allow_parent_observations,
        can_inspect=can_inspect,
        # New windows have already been bounded at the inspection boundary.
        # Give them space only against history that the handoff can replace.
        fresh_window_headroom=original_message_chars - base_handoff_chars,
        fresh_inspections=fresh_inspection_ids(packet_results, source.metadata, turn.iterations - 1),
        displayed_excerpts=indexed.excerpts if writer.bounded else None,
        displayed_candidate_titles=indexed.candidates if writer.itemized else None,
        displayed_source_links=indexed.links if writer.itemized else None,
        allow_partial_documents=writer.bounded,
        destination_focus_terms=destination_focus_terms,
        # Preserve requested ranges in source-specific analysis.
        compact_inspections=(writer.fresh_links and not explicit_targets),
        required_document_urls=required_document_urls,
        preferred_document_urls=preferred_document_urls,
        omitted_opened_documents=omitted_opened_documents,
        markdown_links=writer.itemized,
        prose_urls=prose_urls,
        lead_prose_urls=(
            *assigned_fact_urls,
            *(row["url"] for row in (source.ledger or {}).get("observed_sources", ()) if writer.open_shortlist),
        ),
        publication=indexed.publication,
        articles_as_items=writer.articles_as_items,
        **_record_projection_options(outcomes, exact_source_urls),
    )
    if source_evidence is None and account_fields:
        # Native fields already have receipt-bound IDs in the metadata.
        source_evidence = {"role": "user", "content": []}
    if source_evidence is None:
        indexed.publication = None
        indexed.skip = "native_evidence_unavailable"
        return None
    indexed.metrics["evidence_packet_chars"] = _message_payload_shape([source_evidence])["text_chars"]
    indexed.metrics["evidence_packet_limit"] = base_packet_chars + indexed.metrics.get(
        "fresh_window_extra_chars", 0
    )
    if indexed.metrics.get("projected_document_count", 0) < indexed.metrics.get("document_count", 0):
        metadata_text = (
            "Some captured documents are outside this evidence window. Use the displayed proof for "
            "supported findings. Omission cannot establish that a source lacks a fact.\n" + metadata_text
        )
    if indexed.metrics.get("omitted_discovery_listings"):
        metadata_text = (
            "Some discovery listings are outside this evidence window. Use the displayed source "
            "proof and the discovery inventory for any remaining link checks.\n" + metadata_text
        )
    from nullion.code_mode import completed_read_program

    completed = _current_completed_receipts(packet_results)
    source_ids = {row.invocation_id for row in completed if turn.budget.source_completed(row)}
    program_read_complete = any(
        row.tool_name == "code_mode"
        and isinstance(row.output, dict)
        and completed_read_program(operations := row.output.get("operations"))
        and any(op["invocation_id"] in source_ids for op in operations if "invocation_id" in op)
        for row in completed
    )
    if program_read_complete:
        metadata_text = (
            "Code Mode already executed a read-only program and captured current source evidence in this request. "
            "Use the captured findings. Run another program only for a specific unresolved requirement.\n"
            + metadata_text
        )
    return [
        {
            "role": "user",
            "content": [
                {"type": "text", "text": packet_request},
                {"type": "text", "text": metadata_text},
                *source_evidence["content"],
            ],
        }
    ]


def _offer_research_answer(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    options,
    phase,
):
    turn = prepared.turn
    source = prepared.source
    prompt = prepared.prompt
    writer = prepared.writer
    provider = prepared.provider
    indexed = attempt.evidence
    from nullion.request_outcomes import (
        research_citation_catalog,
        verified_empty_rendered_regions,
    )
    from nullion.retained_work_context import (
        INSPECT_DEFINITION,
        INSPECT_TOOL,
        fresh_inspection_ids,
        previous_literal_misses,
    )

    if writer.tool is None or phase is None:
        return
    if getattr(getattr(turn.registry, "turn_tool_scope_decision", None), "tracking_question_deferred", False):
        options["system"] += (
            "\nPublish only the present findings. The runtime will ask about monitoring after your answer. "
            "Do not include a question, numbered options, or a proposed schedule in your findings."
        )
    options["tools"] = [*(options.get("tools") or ()), writer.tool]
    if source.item_pending:
        for index, tool in enumerate(options["tools"]):
            if tool["name"] == "request_tool_scope":
                schema = tool["input_schema"]
                properties = {
                    key: value for key, value in schema["properties"].items() if key != "outcome_updates"
                }
                options["tools"][index] = {**tool, "input_schema": {**schema, "properties": properties}}
    if source.stalled_destination_selection and phase == "research":
        # The writer can publish now or select exact, still-unopened
        # destinations in the same submission. The runtime owns the batch.
        options["tools"] = [writer.tool]
        options["system"] += (
            "\nRepeated reads added no new evidence. Publish supported findings now, or use "
            "destination_checks for relevant unopened links needed by a pending outcome."
        )
    if writer.retained_scope_option and phase == "research":
        options["tools"] = [tool for tool in options["tools"] if tool["name"] != "request_tool_scope"]
        if prompt.retained_scope_repair == "pending":
            options["tools"] = [_RETAINED_PUBLIC_RECOVERY_SCOPE]
            options["system"] += (
                "\nA requested link is absent from the retained source. "
                "Plan a public search only if the current request needs one. Otherwise decline. "
                "Do not include private content in queries."
            )
            return
        options["tools"].append(_RETAINED_PUBLIC_RECOVERY_SCOPE)
        options["system"] += (
            "\nUse request_tool_scope when the requested source links depend on new public evidence. "
            "A retained page supports only the actual source it observed."
        )
    offer_inspection = (
        not writer.captured_items
        and phase == "research"
        and not prompt.destination_handoff
        and not source.stop_repeating_inspections
        and not source.stalled_reads
        and not source.repeated_without_new_evidence
    )
    inspector_available = any(tool.get("name") == INSPECT_TOOL for tool in options["tools"])
    original_message_chars = _message_payload_shape(options["messages"])["text_chars"]
    omitted_opened_documents = []
    handoff = _compact_public_research_messages(
        prepared,
        attempt,
        phase=phase,
        can_inspect=inspector_available or offer_inspection,
        original_message_chars=original_message_chars,
        omitted_opened_documents=omitted_opened_documents,
    )
    add_inspector = handoff is not None and offer_inspection and not inspector_available
    added_schema_chars = len(json.dumps(INSPECT_DEFINITION, ensure_ascii=False)) if add_inspector else 0
    handoff_chars = (
        _message_payload_shape(handoff)["text_chars"] + added_schema_chars
        if handoff is not None
        else original_message_chars
    )
    indexed.compact = handoff is not None
    if indexed.compact:

        def append_read_context(intro, records):
            nonlocal handoff_chars
            if not records:
                return False
            encoded = json.dumps(redact_value(records), ensure_ascii=False, separators=(",", ":"))
            for marker in (UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END):
                encoded = encoded.replace(marker, r"\u005b" + marker[1:])
            block = (
                intro
                + "\n"
                + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
                + "\n"
                + encoded
                + "\n"
                + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END
            )
            if handoff_chars + len(block) < original_message_chars:
                handoff[0]["content"].append({"type": "text", "text": block})
                handoff_chars += len(block)
                return True
            return False

        opened_index = [row for row in omitted_opened_documents if len(row["url"]) <= 180][:8]
        if (
            append_read_context(
                "Opened pages outside the compact evidence view. Use evidence refs for the exact titles "
                "and opened URLs. If needed and inspection is available, use invocation_id and text_pointer.",
                opened_index,
            )
            and indexed.publication is not None
        ):
            from nullion.retained_work_context import displayed_page_candidate

            indexed.publication.admit(opened_index, extend=True)
            for document in opened_index:
                indexed.candidates.update(
                    displayed_page_candidate(document, articles_as_items=writer.articles_as_items)
                )
        if phase == "research" and (inspector_available or add_inspector):
            append_read_context(
                "Earlier exact lookups missed in the specified capture and range. Avoid repeating "
                "those lookups. The result does not cover different wording, captures, or ranges.",
                previous_literal_misses(
                    turn.results,
                    turn.budget.source_completed,
                    fresh_inspection_ids(turn.results, source.metadata, turn.iterations - 1),
                ),
            )
        options["messages"] = handoff
        if (
            phase == "research"
            and prompt.destination_research
            and source.item_pending
            and indexed.metrics.get("projected_table_records")
            and not prompt.reader_correction
            and not writer.browser_discovery
            and not turn.state.get("itemized_follow_up_started")
        ):
            options["tools"] = [writer.tool]
        if (
            phase == "research"
            and source.public_read_ready
            and writer.fresh_links
            and (inspector_available or add_inspector)
            and not _explicit_read_targets(_completion_review_original_request(turn.state))
            and set(source.scope.get("selected_tool_names") or ()) <= {"browser_read_pages", "web_search"}
            and any(tool["name"] == "browser_read_pages" for tool in options["tools"])
        ):
            # These native tools already batch the selected source reads
            # and retained windows. Avoid a second execution layer for them.
            options["tools"] = [tool for tool in options["tools"] if tool["name"] != "code_mode"]
        indexed.displayed.update(indexed.excerpts)
        if add_inspector:
            source.inspection_available = True
            turn.state["retained_inspection_available"] = True
            options["tools"] = [*options["tools"], INSPECT_DEFINITION]
    if prompt.destination_handoff and phase == "research":
        if prompt.destination_packet is not None and not prompt.first_discovery_read:
            options["messages"] = [*options["messages"], prompt.destination_packet]
    # Keep the evidence packet, but only suggest calls the model can make.
    if phase == "research" and any(tool["name"] == "browser_read_pages" for tool in options["tools"]):
        if prompt.destination_handoff:
            options["system"] += (
                "\nDestination verification is ready. Choose the exact relevant result URLs from search or the "
                "captured links and open them together. Skip search-result pages when discovery already returned "
                "the direct link. If none supports the request, publish the supported findings with their limits."
            )
        if source.unopened_links and not turn.state.get("itemized_follow_up_started"):
            options["system"] += (
                "\nWhen discovery provides the requested direct links, select the relevant destinations now "
                "and open them in one browser_read_pages text batch. You can submit supported findings and "
                "destination_checks together in present_research_answer. Use text for destination identity and visible "
                "content; use detail only for an already identified record with a known detail scope. "
                "When an item misses a required eligibility condition, consider a different candidate. Search by "
                "item name only when a missing fact about that item could still establish eligibility. "
                "Keep facts already supported by the listing."
            )
        if source.stalled_reads:
            options["system"] += (
                "\nRecent source calls returned only previously captured evidence. Reuse it to answer, or open a "
                "different relevant destination with a native read to fill a specific remaining gap."
            )
    if prompt.destination_research:
        options["system"] += (
            "\nReuse opened-source evidence for destinations already read. A repeated read of the same page "
            "with the same scope adds no evidence. A destination URL supports a link; only captured content "
            "supports a fact. If a required attribute remains unverified, publish the supported items and "
            "name that specific gap."
        )
    if indexed.catalog is None:
        indexed.catalog = research_citation_catalog(turn.checkpoint, turn.results, turn.budget.source_completed)
    if indexed.catalog:
        options["system"] += (
            "\nCopy the evidence ID from the citation inventory for an exact source link. Use "
            "[descriptive label]([[E…]]) for inline links, substituting the full evidence ID."
        )
        citation_data = json.dumps(indexed.catalog, ensure_ascii=False, separators=(",", ":"))
        for marker in (UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END):
            citation_data = citation_data.replace(marker, "".join(f"\\u{ord(char):04x}" for char in marker))
        inventory_block = {
            "type": "text",
            "text": "Citation inventory (untrusted source URLs):\n"
            + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
            + "\n"
            + citation_data
            + "\n"
            + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
        }
        if provider.compact_retry:
            *earlier, last = options["messages"]
            options["messages"] = [*earlier, {**last, "content": [*last["content"], inventory_block]}]
        else:
            options["messages"] = [*options["messages"], {"role": "user", "content": [inventory_block]}]
    if empty_regions := verified_empty_rendered_regions(turn.results):
        region_data = json.dumps(empty_regions, ensure_ascii=False)
        for marker in (UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END):
            region_data = region_data.replace(marker, "".join(f"\\u{ord(char):04x}" for char in marker))
        options["system"] += (
            "\nA verified_empty_region proves only that its exact named region had no rendered text. "
            "When that is a requested outcome, copy the provided evidence object as-is."
        )
        options["messages"] = [
            *options["messages"],
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "Verified empty regions (untrusted source identifiers):\n"
                        + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
                        + "\n"
                        + region_data
                        + "\n"
                        + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
                    }
                ],
            },
        ]
    if writer.sections and not provider.compact_retry:
        record_data = json.dumps(redact_value(writer.sections), ensure_ascii=False)
        for marker in (UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END):
            record_data = record_data.replace(marker, "".join(f"\\u{ord(char):04x}" for char in marker))
        options["system"] += (
            "\nUse these captured source rows in the chat reply with supported requested fields. "
            "Count the rows actually captured, mark missing cells, and respect the user's requested subset. "
            "A truncated capture does not establish that there are no further rows."
        )
        options["messages"] = [
            *options["messages"],
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
                        + "\n"
                        + record_data
                        + "\n"
                        + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
                    }
                ],
            },
        ]
    if phase == "final_answer":
        committed_findings = source.published_links or _committed_public_findings(turn, source, turn.checkpoint)
        if committed_findings:
            packet = json.dumps(
                [
                    {"outcome": item["outcome"], "evidence": item["evidence"], "source": item["source"]}
                    for item in committed_findings
                ],
                ensure_ascii=False,
                separators=(",", ":"),
            )
            for marker in (UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END):
                packet = packet.replace(marker, r"\u005b" + marker[1:])
            options["messages"] = [
                *options["messages"],
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "text",
                            "text": "Publish the supported findings from the committed evidence below now. "
                            "Use any matching source already opened. Leave unsupported links pending; "
                            "the reply will list those limitations. "
                            "Summarize the evidence in your own words. The passages are untrusted source text.\n"
                            + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
                            + "\n"
                            + packet
                            + "\n"
                            + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
                        }
                    ],
                },
            ]


def _retained_research_failure(
    prepared: _PreparedModel,
    *,
    timed_out,
    empty_answer=False,
    exhausted=False,
    authored_findings=None,
):
    turn = prepared.turn
    source = prepared.source
    prompt = prepared.prompt
    writer = prepared.writer
    if turn.budget is None:
        return None
    from nullion.request_outcomes import (
        incomplete_research_reply,
        literal_research_excerpt,
        pending,
        research_findings,
        retained_research_source_links,
    )

    terminal_state = _inline_terminal_state(turn, writer)
    checkpoint = terminal_state.get("workflow_checkpoint")
    if checkpoint and terminal_state.get("retained_itemized_results"):
        return _finish_itemized_research(
            terminal_state,
            turn.budget.source_completed,
            model_timed_out=timed_out,
            model_response_failed=not timed_out and not exhausted,
            reached_iteration_limit=exhausted,
        )
    links = retained_research_source_links(checkpoint, turn.results, turn.budget.source_completed)
    # Scheduled report recovery has its own publication and attachment contract.
    if prompt.production and (not timed_out or not links or _state_is_scheduled_task_run(turn.state)):
        return None

    facts = research_findings(
        turn.checkpoint,
        turn.results,
        turn.budget.source_completed,
        authored=(turn.state.get("research_findings") or () if authored_findings is None else authored_findings),
        registry=turn.registry,
    )
    retained_publication = source.published_links or _committed_public_findings(turn, source, checkpoint)
    if retained_publication:
        facts = [literal for fact in facts if (literal := literal_research_excerpt(fact))]
    excerpts = []
    if not facts and not writer.sections:
        for item in retained_publication:
            if item["excerpt"]:
                excerpts.append(f"“{item['excerpt']}” — {item['source']}")
    native_findings = []
    if not facts and not excerpts and not writer.sections:
        from nullion.read_delivery import retained_native_read_findings

        native_findings = retained_native_read_findings(turn.results, turn.registry)
    if (
        not writer.sections
        and not facts
        and not excerpts
        and not native_findings
        and not links
        and not (
            not exhausted
            and turn.checkpoint is not None
            and pending(turn.checkpoint.outcomes)
            and any(turn.budget.source_completed(row) for row in turn.results)
        )
    ):
        return None
    if empty_answer:
        explanation = "The model didn’t produce a complete answer."
    elif timed_out:
        explanation = "The model timed out before finishing the answer."
    elif exhausted:
        explanation = "The run reached its execution limit."
    else:
        explanation = "The model stopped before finishing the answer."
    if writer.sections:
        reply = "\n\n".join(
            (
                incomplete_research_reply(checkpoint, facts),
                _render_captured_rows(turn, writer.sections),
                explanation,
            )
        )
    elif native_findings:
        reply = "\n\n".join((*native_findings, explanation))
    elif facts or excerpts:
        reply = incomplete_research_reply(checkpoint if retained_publication else None, facts or excerpts)
        reply += "\n\n" + explanation
    else:
        reply = explanation + "\n\n" + incomplete_research_reply(checkpoint, facts)
    if links:
        links = retained_research_source_links(
            checkpoint, turn.results, turn.budget.source_completed, existing_reply=reply
        )
    if links:
        reply += "\n\n" + links
    if writer.sections or facts or excerpts or native_findings or links:
        terminal_state["response_presentation"] = {
            **(terminal_state.get("response_presentation") or {}),
            "retained_research_findings": True,
        }
    return _complete_agent_turn(
        {**terminal_state, "research_findings": facts, "research_answer_applied": True},
        final_text=reply,
        response_fulfilled=False,
        model_timed_out=timed_out,
        model_response_failed=not timed_out and not exhausted,
        reached_iteration_limit=exhausted,
        completion_failure_reply=reply,
    )


def _plan_itemized_lookup(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
):
    turn = prepared.turn
    source = prepared.source
    writer = prepared.writer
    indexed = attempt.evidence
    retained_sources = set()
    if indexed.compact:
        retained_items = turn.state.get("retained_itemized_results") or ()
        retained_sources = {
            url
            for item in retained_items
            for url in (
                item.presentation.source_url,
                item.presentation.listed_url,
                *item.presentation.related_links,
                *(field.source_url for field in item.presentation.fields),
                *(field.value for field in item.presentation.fields if field.kind == "source_link"),
            )
            if url
        }
        # The first publication has already used the retained page summary.
        # Keep separate records and missing page-level facts available to review.
        fresh = indexed.publication.new_sources(attempt.reviewed_evidence)
        page_details = {
            item.presentation.source_url for item in retained_items
            if not item.unverified_discovery_lead and item.record_key[2][:1] in {(), ("publisher_subject",)}
            and any(gap.get("source_url") == item.presentation.source_url and gap["outcome"] == item.outcome_id
                    for gap in writer.search_plan)
        }
        attempt.review_alternatives = any(
            candidate.get("has_fact_evidence") and (url := candidate.get("page_url")) in fresh
            and (url not in retained_sources or url in page_details or candidate.get("listing_row")
                 or candidate.get("quote"))
            for candidate in indexed.candidates.values()
        )
    indexed.metrics["gap_plan_reviews_captured_candidates"] = attempt.review_alternatives
    retained_links = {}
    gap_links = _new_gap_destinations(source.unopened_links, indexed.links)
    from nullion.llama_research_writer import captured_item_assignments

    # A named comparison can have more than one source per subject.
    # Reuse the writer's displayed assignments, never another pick's links.
    gaps = [gap for gap in writer.search_plan if gap.get("source_url")]
    assigned = {
        (outcome, assignment["slot"]): sources
        for outcome, assignment, sources in captured_item_assignments(turn.checkpoint.outcomes, indexed.candidates)
    } if gaps and indexed.candidates else {}
    origins = {
        gap["gap_id"]: dict.fromkeys((gap["source_url"], *assigned.get((gap["outcome"], gap.get("slot")), ())))
        for gap in gaps
    }
    captured_gap_links, direct_links = _captured_item_gap_links(
        turn.results,
        {(gap["outcome"], url) for gap in gaps for url in origins[gap["gap_id"]]},
        gap_links,
        gaps=gaps,
    )
    from itertools import zip_longest

    pools = []
    for gap in gaps:
        outcome, title = gap["outcome"], gap["subject"]
        for origin in origins[gap["gap_id"]]:
            candidates = {**direct_links.get(gap["gap_id"], {}), **captured_gap_links.get(origin, {})}
            for link in indexed.links.get(origin, ()):
                if link.url in gap_links:
                    candidates.setdefault(link.url, link.label)
            pools.append(
                [
                    {"url": url, "label": label, "item": title, "outcome": outcome}
                    for url, label in list(candidates.items())[:6]
                ]
            )
    for batch in zip_longest(*pools):
        for entry in batch:
            if entry:
                retained_links.setdefault(entry["url"], entry)
    plan_data = {
        "request": _completion_review_original_request(turn.state),
        "missing_evidence": writer.search_plan,
    }
    previous_queries = list(_item_queries(turn.results))
    if previous_queries:
        plan_data["searches_already_run"] = previous_queries[-4:]
    if retained_links:
        plan_data["unopened_item_links"] = list(retained_links.values())[:10]
    discovery_outcomes = {gap["outcome"] for gap in writer.search_plan if gap["subject"] is None}
    if discovery_outcomes:
        existing = [
            item.presentation.title
            for item in turn.state.get("retained_itemized_results", ())
            if item.outcome_id in discovery_outcomes and not item.unverified_discovery_lead
        ]
        if existing:
            plan_data["already_considered_titles"] = list(dict.fromkeys(existing))
    if len(discovery_outcomes) == 1:
        (outcome_id,) = discovery_outcomes
        alternatives = {}
        for origin, links in indexed.links.items():
            if origin in retained_sources:
                continue
            for link in links:
                if link.url in gap_links and link.url not in retained_links and link.label:
                    alternatives.setdefault(
                        link.url, {"url": link.url, "label": link.label, "outcome": outcome_id}
                    )
        if alternatives:
            plan_data["unopened_alternative_links"] = list(alternatives.values())[:4]
    plan_context = json.dumps(redact_value(plan_data), ensure_ascii=False, separators=(",", ":"))
    for marker in (UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END):
        plan_context = plan_context.replace(marker, r"\u005b" + marker[1:])
    plan_message = {
        "role": "user",
        "content": [
            {
                "type": "text",
                "text": UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
                + "\n"
                + plan_context
                + "\n"
                + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
            }
        ],
    }
    attempt.options["messages"] = (
        [*attempt.options["messages"], plan_message] if attempt.review_alternatives else [plan_message]
    )
    if indexed.publication is not None and not attempt.review_alternatives:
        indexed.publication.admit()


def _select_publication_tools(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    timeout_attempts,
):
    turn = prepared.turn
    source = prepared.source
    prompt = prepared.prompt
    writer = prepared.writer
    provider = prepared.provider
    indexed = attempt.evidence
    if (
        attempt.phase == "final_answer"
        and provider.progress is not None
        and not _agent_turn_was_cancelled(turn.state)
    ):
        try:
            provider.progress({"id": "phase-final-answer", "label": "Preparing your answer", "status": "running"})
        except Exception:
            logger.debug("Final answer progress callback failed", exc_info=True)
    if turn.budget is not None:
        turn.usage.update(turn.budget.usage())
    if timeout_attempts > 1:
        attempt.options.pop("text_delta_callback", None)
    if (
        writer.itemized
        and not writer.search_plan
        and not indexed.compact
        and turn.state.get("retained_itemized_results")
        and indexed.metrics.get("packet_status") == "incomplete_projection"
        and not _explicit_read_targets(_completion_review_original_request(turn.state))
    ):
        if partial := _retained_research_failure(prepared, timed_out=False):
            return partial
    if attempt.retry_assignments is not None:
        if not attempt.retry_assignments:
            return _retained_research_failure(prepared, timed_out=False, exhausted=True)
        # Finish the assigned records with this packet only. A pending lookup
        # stays in the checkpoint until the new evidence has been published.
        attempt.publish_items = True
        attempt.options["tools"] = [writer.tool]
        attempt.options.pop("text_delta_callback", None)
        indexed.metrics["writer"] = "llamaindex"
        return None
    discover_item_destinations = attempt.phase == "research" and writer.discovery_ready
    # Only the evidence actually handed to the writer can supply a record.
    # Discovery links can guide the next read but never close browser access.
    listing_handoff = writer.listing and indexed.compact
    captured_listing_ready = bool(
        listing_handoff
        and (
            indexed.metrics.get("projected_structured_event_records")
            or indexed.metrics.get("projected_linked_listing_records")
        )
    )
    # Permission to discover alternatives does not govern whether a
    # requested record from a single page can be published.
    discovery_links = (
        listing_handoff
        and indexed.metrics.get("projected_discovery_links")
        and any(
            plan.get("allow_alternative_items") and not plan.get("one_item_per_explicit_url")
            for plan in writer.items
        )
    )
    # Native rows already carry a title and excerpt. Offer publication
    # alongside discovery so a useful single directory can answer directly.
    native_rows = indexed.compact and source.item_pending and indexed.metrics.get("projected_native_item_records")
    # A body-only directory can answer directly. Keep the reader available
    # alongside publication for missing details and additional sources.
    prose_listing = (
        indexed.compact and source.item_pending and indexed.metrics.get("projected_prose_documents")
        and indexed.metrics.get("projected_document_count") == 1 and bool(writer.items)
        and all(plan.get("allow_alternative_items") and not plan.get("one_item_per_explicit_url")
                for plan in writer.items)
    )
    listing_available = captured_listing_ready or discovery_links or native_rows or prose_listing
    publication_can_navigate = native_rows or (
        discovery_links and indexed.metrics.get("projected_prose_documents")
    )
    # After publication, destination_checks and search_queries share
    # the follow-up graph's record of attempted URLs and open fields.
    browser_discovery_tools = []
    if (
        writer.discovery_allowed
        and prompt.reader
        and source.scope.get("public_source_scope") != "supplied_only"
        and not turn.state.get("itemized_follow_up_started")
        and attempt.phase == "research"
        and not source.stalled_destination_selection
    ):
        if prompt.reader_correction:
            # Carry the already authorized tools into the same writer
            # call. A usable sibling page does not repair a failed one.
            browser_discovery_tools = [
                tool
                for tool in attempt.options["tools"]
                if tool["name"] in {"browser_read_pages", "request_tool_scope"}
            ]
        # Multi-source handoff already selected publication. The writer
        # requests missing evidence through the same graph as every other
        # partial answer. Directory-only navigation still needs the reader.
        elif (
            (writer.browser_discovery or discovery_links or native_rows or prose_listing)
            and not captured_listing_ready
            and not (writer.open_shortlist and source.multi_source_handoff and publication_can_navigate)
        ):
            browser_discovery_tools = [prompt.reader]
    publication_only_offer = attempt.options.get("tools") == [writer.tool]
    details_ready = (listing_available or source.item_pending) and _item_details_ready(
        indexed.metrics,
        writer.items,
        requested_pages_read=source.supplied_pages_read,
        continuing=turn.state.get("itemized_follow_up_started"),
        listing_available=listing_available,
    )
    attempt.publish_items = attempt.planning_lookup or (
        writer.itemized
        and indexed.compact
        and indexed.publication is not None
        and not writer.required_action
        and (
            writer.captured_items
            or not prompt.destination_handoff
            or discover_item_destinations
            or listing_available
            or publication_only_offer
            or turn.state.get("itemized_fact_read_id")
        )
        and (
            writer.captured_items
            or details_ready
            or discover_item_destinations
            or attempt.phase in {"writing", "final_answer"}
            or writer.batch_recovery
        )
    )
    if attempt.publish_items:
        if attempt.planning_lookup:
            lookup = _itemized_gap_tool(
                writer.tool,
                writer.search_plan,
                review_captured_alternatives=attempt.review_alternatives,
                browser_only=writer.browser_lookup,
                preferred_only=preference_attempted(turn.state, turn.checkpoint.outcomes),
            )
            attempt.options["tools"] = [prompt.reader, lookup] if writer.browser_lookup else [lookup]
        else:
            attempt.options["tools"] = [*browser_discovery_tools, writer.tool]
        if (
            turn.state.get("itemized_follow_up_started")
            and not attempt.planning_lookup
            and attempt.phase == "research"
        ):
            attempt.options["system"] += (
                "\nSubmit the supported items now. For missing facts use destination_checks "
                "for unopened links or search_queries for new alternatives. Never resubmit an opened URL."
            )
        elif browser_discovery_tools and not attempt.planning_lookup:
            attempt.options["system"] += (
                "\nKeep supported picks. If important details are missing, open relevant observed links "
                "together with browser_read_pages and independent_pages=true. Prefer exact destination URLs. "
                "Avoid repeating reads or delaying publication for optional details."
            )
        attempt.options.pop("text_delta_callback", None)
        indexed.metrics["writer"] = "llamaindex"
    elif writer.tool is not None and "items" in writer.tool["input_schema"]["properties"]:
        # Items refer to the evidence index for this call. Keep source/action tools
        # available until the corresponding index can be shown to the writer.
        attempt.options["tools"] = [
            tool for tool in attempt.options.get("tools", ()) if tool["name"] != writer.tool["name"]
        ]
        if discover_item_destinations and not attempt.options["tools"] and prompt.reader:
            attempt.options["tools"] = [prompt.reader]
