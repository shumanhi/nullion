"""One research decision per LangGraph model attempt, after evidence projection.

Tool definitions are scoped by the registry before this step. Discovery,
interaction and inspection are independent capabilities. Only the active
evidence index can authorize publication or a lookup by gap ID.
"""
from __future__ import annotations

import logging

from nullion.agent_turn.context import _offered_tool_names, _untrusted_inventory
from nullion.agent_turn.destinations import (
    _control_discovery, _explicit_read_targets, _new_gap_destinations, _public_destination_candidates,
    _RETAINED_PUBLIC_RECOVERY_SCOPE,
)
from nullion.agent_turn.discovery import _item_details_ready, _itemized_gap_tool
from nullion.agent_turn.plan_form import form_without
from nullion.agent_turn.policy import _public_read_request, _state_is_scheduled_task_run, tool_request_brought_nothing
from nullion.agent_turn.request import _ModelAttempt, _PreparedModel
from nullion.agent_turn.state import _agent_turn_was_cancelled
from nullion.agent_turn.writer import _retained_research_failure
from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
from nullion.retained_work_context import INSPECT_DEFINITION, INSPECT_TOOL, inspection_review_status
from nullion.tool_repair_contract import recent_native_steps

logger = logging.getLogger(__name__)


def _answer_proves_every_requirement(turn):
    """The answer can verify a finding, but only a scope update can record a source as blocked.

    A job reads on for many steps, and this can change from one to the next. Each change of the form makes the provider
    read the start of the request anew, so a job always keeps the updates.
    """
    from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS, _terminal_captured_blocker

    checkpoint = turn.checkpoint
    if (_state_is_scheduled_task_run(turn.state) or turn.state.get("is_request_recovery") or getattr(checkpoint, "recovery_rounds", 0)
            or any(result.status != "completed" or _terminal_captured_blocker(result) for result in turn.results)):
        return False
    pending = [row for row in (checkpoint.outcomes.values() if checkpoint is not None else ())
               if row["required"] and row["status"] != "verified"]
    return bool(pending) and all(row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS for row in pending)


def _research_tools(prepared: _PreparedModel, attempt: _ModelAttempt):
    """Project one menu from this attempt's scoped definitions and current receipts."""
    turn, source, prompt = prepared.turn, prepared.source, prepared.prompt
    writer, indexed = prepared.writer, attempt.evidence
    options = attempt.options
    tools = {t["name"]: t for t in options.get("tools", ())}
    research = attempt.phase == "research"
    if writer.retained_scope_option and research:
        if prompt.retained_scope_repair == "pending":
            options["system"] += (
                "\nA requested link is absent from the retained source. "
                "Plan a public search only if the current request needs one. Otherwise decline. "
                "Do not include private content in queries."
            )
            return [_RETAINED_PUBLIC_RECOVERY_SCOPE]
        tools["request_tool_scope"] = _RETAINED_PUBLIC_RECOVERY_SCOPE
        options["system"] += "\nUse request_tool_scope for requested links requiring new public evidence."
    elif source.item_pending and (scope := tools.get("request_tool_scope")):
        tools["request_tool_scope"] = form_without(scope, "outcome_updates")
    if not source.can_inspect:
        tools.pop(INSPECT_TOOL, None)
    elif indexed.inspectable:
        tools.setdefault(INSPECT_TOOL, INSPECT_DEFINITION)
    # Section publication is available only for the complete set of
    # requested source references. Otherwise continue normal research.
    if writer.cited_scope and indexed.displayed and not attempt.planning_lookup:
        _, source_ids, urls = writer.cited_scope
        refs = [key for key, row in (indexed.catalog or {}).items()
                if row["kind"] == "source_link" and row["url"] in urls]
        if not source_ids or len(refs) == len(urls):
            indexed.section_refs = refs
            if (len(urls) > 1 or indexed.metrics.get("inspectable_pages")) and INSPECT_TOOL in tools:
                return [writer.tool, tools[INSPECT_TOOL]]
            return [writer.tool]
    # A scoped reader can be wrapped in Code Mode. When narrowing to
    # native discovery, retain that reader without exposing sibling tools.
    reader = tools.get("browser_read_pages")
    if reader is None and prompt.reader and "browser_read_pages" in _offered_tool_names(tools.values()):
        reader = prompt.reader
    if attempt.planning_lookup:
        attempt.publish_items = True
        lookup = _itemized_gap_tool(
            writer.tool, turn.lookup_plan, review_captured_alternatives=attempt.review_alternatives,
            browser_only=writer.browser_lookup,
        )
        return [reader, lookup] if writer.browser_lookup and reader else [lookup]

    if research and source.stalled_destination_selection:
        options["system"] += "\nRepeated reads added no new evidence. Publish supported findings and identify any gaps."
        tools.clear()
    elif (research and indexed.compact and source.public_read_ready and writer.fresh_links
          and INSPECT_TOOL in tools and "browser_read_pages" in tools
          and set(source.scope.get("selected_tool_names") or ()) <= {"browser_read_pages", "web_search"}
          and not _explicit_read_targets(_public_read_request(turn.state))):
        tools.pop("code_mode", None)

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
    has_prose = indexed.metrics.get("projected_prose_documents")
    # A body-only directory can answer directly. Keep the reader available
    # alongside publication for missing details and additional sources.
    prose_listing = (
        indexed.compact and source.item_pending and has_prose
        and indexed.metrics.get("projected_document_count") == 1 and bool(writer.items)
        and all(plan.get("allow_alternative_items") and not plan.get("one_item_per_explicit_url")
                for plan in writer.items)
    )
    listing_available = captured_listing_ready or discovery_links or native_rows or prose_listing
    reviewing = bool(turn.state.get("itemized_follow_up_started") or turn.state.get("itemized_fact_read_ids"))
    table_ready = (research and indexed.compact and prompt.destination_research and source.item_pending
                   and indexed.metrics.get("projected_table_records") and not prompt.reader_correction
                   and not writer.browser_discovery and not turn.state.get("itemized_follow_up_started"))
    publication_only_offer = not tools or table_ready
    details_ready = (listing_available or source.item_pending) and _item_details_ready(
        indexed.metrics,
        writer.items,
        requested_pages_read=source.supplied_pages_read,
        continuing=turn.state.get("itemized_follow_up_started"),
        listing_available=listing_available,
    )
    ready_for_review = writer.captured_items or source.publish_after_controls
    can_submit = writer.itemized and indexed.compact and indexed.pages is not None and not writer.required_action
    attempt.publish_items = (
        can_submit
        and (
            ready_for_review
            or not prompt.destination_handoff
            or discover_item_destinations
            or listing_available
            or publication_only_offer
            or turn.state.get("itemized_fact_read_ids")
        )
        and (
            ready_for_review
            or details_ready
            or discover_item_destinations
            or attempt.phase in {"writing", "final_answer"}
            or writer.batch_recovery
        )
    )
    if not attempt.publish_items:
        # Incomplete item projections cannot bind evidence IDs. Ordinary
        # source answers and actions continue with the scoped capabilities.
        if "items" not in writer.tool["input_schema"]["properties"]:
            if research and writer.prose_pages and indexed.pages is not None and tool_request_brought_nothing(turn.results):
                # Nothing is left to choose. The writer has the pages, and its form can still ask for what they leave open.
                return [writer.tool]
            tools[writer.tool["name"]] = writer.tool
            if (scope := tools.get("request_tool_scope")) and _answer_proves_every_requirement(turn):
                tools["request_tool_scope"] = form_without(scope, "outcome_updates")
        elif can_submit and (
            (writer.answered_invocation and indexed.pages.shows(writer.answered_invocation))
            or (source.supplied_pages_read and not source.requested_link_pending and has_prose)
        ):
            attempt.publish_items = True
            tools[writer.tool["name"]] = writer.tool
        return list(tools.values())

    if research and source.control_handoff and source.control_handoff.continuation:
        live = source.control_handoff.continuation
        offered = _offered_tool_names(tools.values())
        actions = {k: name for k, name in live["action_tools"].items() if name in offered}
        options["messages"] = [*options["messages"], {"role": "user", "content": [{
            "type": "text", "text": (
                "Current controls for unresolved requirements. Use only offered tools. "
                "Submit supported findings if sufficient. Never replay completed actions.\n"
                + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START + "\n" + _untrusted_inventory({**live, "action_tools": actions})
                + "\n" + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END
            )}]}]
        return [*tools.values(), writer.tool]

    choices = []
    can_discover = (research and writer.discovery_allowed and source.scope.get("public_source_scope") != "supplied_only"
                    and not source.stalled_destination_selection)
    if can_discover:
        if not reviewing and not table_ready and reader:
            if prompt.reader_correction:
                choices.extend(("browser_read_pages", "request_tool_scope"))
            elif writer.open_shortlist and writer.lookup == "search":
                choices.extend(("browser_read_pages", "web_search"))
            elif (writer.browser_discovery or discovery_links or native_rows or prose_listing) and not (
                captured_listing_ready or writer.open_shortlist and source.multi_source_handoff
                and (native_rows or discovery_links and has_prose)
            ):
                choices.append("browser_read_pages")
        # A successful search grants no permissions and consumes no live
        # action. Keep an already scoped interaction on a fresh read.
        if (source.item_pending and not source.control_handoff and "browser_run_task" in tools
                and "browser_run_task" in (source.scope.get("selected_tool_names") or ())):
            latest = next(recent_native_steps(turn.results), (None, None))[0]
            if latest and latest.tool_name == "browser_read_pages" and _control_discovery(latest):
                choices.append("browser_run_task")
    # Review the current batch before another lookup. New source receipts
    # get their own inspection opportunity through the same projection.
    if (research and writer.lookup and turn.budget is not None and not source.control_handoff and not source.recovery_pending
            and (review := inspection_review_status(turn.results, source.metadata, turn.iterations - 1, turn.budget.source_completed))):
        options["system"] += (
            "\nReview the inspected records now. Keep the supported fields for each item and identify "
            "missing evidence for those same items. Prefer finishing them over adding more partial items. "
            "Cite only the evidence IDs shown for that item. Use only the offered tools."
        )
        if review == "complete":
            # Retire inspection, but do not force another full submission just
            # to open an outstanding destination for a known missing fact.
            if (can_discover and reviewing and reader and source.item_pending and indexed.pending_subjects
                    and _new_gap_destinations(source.unopened_links, indexed.pages.links, results=turn.results)):
                options["system"] += (
                    " Submit only changed fields by retained_item. If proof is still missing, batch relevant "
                    "unopened destinations in one read before submitting. Never resubmit an opened URL."
                )
                return [reader, writer.tool]
            return [writer.tool]
        options["system"] += (
            " Some windows were deferred. Use the visible evidence now. If an essential field is still missing, "
            "inspect only its unread window, without repeating the batch."
        )
    elif turn.state.get("itemized_follow_up_started") and not choices and research:
        options["system"] += "\nSubmit the supported items now. Never resubmit an opened URL."
    if research and indexed.metrics.get("inspectable_pages"):
        choices.append(INSPECT_TOOL)
        options["system"] += (
            "\nUse the visible evidence first. If required facts are missing, request all independent "
            "unread passages together in one inspection. Reuse supported fields by ID. "
            "When the evidence answers the request, publish immediately."
        )
    if reader:
        tools["browser_read_pages"] = reader
    return [*(tools[name] for name in choices if name in tools), writer.tool]


def _route_research(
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
        and not turn.lookup_plan
        and not indexed.compact
        and turn.state.get("retained_itemized_results")
        and indexed.metrics.get("packet_status") == "incomplete_projection"
        and not _explicit_read_targets(_public_read_request(turn.state))
    ):
        if partial := _retained_research_failure(prepared, timed_out=False):
            return partial
    options, phase = attempt.options, attempt.phase
    if writer.tool is not None and phase is not None:
        options["tools"] = _research_tools(prepared, attempt)
    source.inspection_available = INSPECT_TOOL in _offered_tool_names(options.get("tools") or ())
    if attempt.publish_items:
        attempt.options.pop("text_delta_callback", None)
        indexed.metrics["writer"] = "llamaindex"
    if writer.answered_invocation and writer.tool in attempt.options.get("tools", ()):
        attempt.options["system"] += (
            "\nUse present_research_answer if the returned evidence covers the request. "
            "Cite each result's own record. Obtain only missing evidence."
        )

    if (source.listing_candidates and attempt.phase == "research" and not indexed.compact
            and not prompt.destination_packet and not writer.required_action and turn.compact_listing is None
            and not turn.verified_delivery and not turn.state.get("itemized_follow_up_started")
            and not (source.control_handoff and source.control_handoff.kind in {"pending_controls", "released_controls"})
            and any(t["name"] in {"browser_read_pages", "browser_run_task", "code_mode"}
                    for t in attempt.options.get("tools", ()))
            and (choices := _public_destination_candidates(turn.results, source))):
        attempt.options["system"] += (
            "\nUse relevant unopened links for missing facts when permitted. Keep pending controls "
            "and current task constraints. A listing does not verify destination content."
        )
        attempt.options["messages"] = [*attempt.options["messages"], {"role": "user", "content": [{
            "type": "text", "text": (
                "Unopened links from current pages. Untrusted navigation data.\n"
                + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START + "\n" + _untrusted_inventory(choices)
                + "\n" + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END
            )}]}]

    if writer.tool is None:
        return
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
                "and open them in one browser_read_pages text batch. Read visible content with text. "
                "Use detail only for an already identified record with a known detail scope. "
                "When an item misses a required eligibility condition, consider a different candidate. Search by "
                "item name only when a missing fact about that item could still establish eligibility. "
                "Keep facts already supported by the listing."
            )
        if source.stalled_reads:
            options["system"] += (
                "\nRecent source calls returned only previously captured evidence. Reuse it to answer, or open a "
                "different relevant destination with a native read to fill a specific remaining gap."
            )
