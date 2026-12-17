"""Plan remaining research from item-level gaps and previously observed destinations."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from functools import lru_cache
from typing import Any, Collection, Iterable, Literal, Mapping, NotRequired, TypedDict
from urllib.parse import urlparse
from uuid import uuid4

from langgraph.graph import END, START, StateGraph
from nullion.agent_turn.destinations import (
    _calendar_destinations,
    _current_completed_receipts,
    _current_read_targets,
    _eligible_item_counts,
    _shortlist_shortfalls,
    _empty_destination_batch,
    _itemized_search_result_read,
    _new_gap_destinations,
    _planned_empty_comparison_source_read,
    _public_destination_batch,
    _public_search_plan_queries,
    _publication_scope,
    _selected_public_destination_checks,
)
from nullion.agent_turn.policy import _tool_registry_names, _unavailable_public_page
from nullion.agent_turn.state import _AgentTurnGraphState, _ItemizedSearchGap, preference_attempted, preference_plan_id
from nullion.research_budget import ResearchBudget
from nullion.research_item_review import RankingCoverage
from nullion.research_ranking import search_query_key
from nullion.search_coverage import (
    BROWSER_LISTING_TOOLS,
    BROWSER_PAGE_READERS,
    browser_page_collection,
)
from nullion.tools import ToolSideEffectClass


def _itemized_research_advanced(before, after, outcomes, *, accept_new_leads=True):
    """Continue discovery when a pending requirement gained evidence."""
    if not before:
        return bool(after)
    previous = {item.identity: item for item in before
                if item.outcome_id in outcomes and item.review.same_targets(outcomes[item.outcome_id]["itemized"])}
    for item in after:
        outcome = outcomes[item.outcome_id]
        if not outcome["required"] or outcome["status"] != "pending":
            continue
        prior = previous.get(item.identity)
        if item.eligible and (prior is None or not prior.eligible):
            return True
        if (
            accept_new_leads
            and prior is None
            and not item.unverified_discovery_lead
            and not item.presentation.source_is_supporting
            and item.field_status(outcome["itemized"]).qualifying_fields
        ):
            return True
        if prior is not None:
            plan = outcome["itemized"]
            missing = prior.field_status(plan).unanswered_fields
            if any(field["id"] in item.field_status(plan).confirmed_fields for field in missing):
                return True
    return False


def _unresolved_itemized_fields(items, outcomes):
    """Yield missing required fields on retained, in-scope research items."""
    from nullion.research_item_review import _itemized_field_qualifies

    for item in items:
        outcome = outcomes[item.outcome_id]
        if outcome["required"] and outcome["status"] == "pending":
            # Only the outcome with assigned sources is constrained. Other
            # items can use a scoped search even when the request includes URLs.
            plan = outcome["itemized"]
            if plan.get("item_sources") or plan.get("one_item_per_explicit_url"):
                continue
            missing = item.field_status(plan).unanswered_fields
            for field in sorted(missing, key=lambda field: not _itemized_field_qualifies(field)):
                yield item, outcome, field


def _missing_itemized_evidence_queries(items, outcomes, considered, *, facts_only=False):
    candidates = {}
    for item, outcome, field in _unresolved_itemized_fields(items, outcomes):
        if facts_only and field["kind"] != "fact":
            continue
        # Open shortlists use a source-specific plan for an unknown field.
        if outcome["itemized"].get("allow_alternative_items"):
            continue
        if field.get("presentation") == "synthesis" and not facts_only:
            continue
        if (gap_id := item.search_gap_id(field["id"])) not in considered:
            candidates.setdefault(item.identity, []).append((item, field, gap_id))
    queries = {}
    for choices in candidates.values():
        item, field, gap_id = next((choice for choice in choices if choice[1]["kind"] == "fact"), choices[0])
        subject = json.dumps(item.presentation.title, ensure_ascii=False)
        query = f"{subject} {field['label']}"
        if len(query) <= 500:
            queries.setdefault(query, gap_id)
    return [{"query": query, "gap_id": gap_id} for query, gap_id in queries.items()]


def _item_details_ready(projection, plans, *, requested_pages_read, continuing, listing_available=False):
    """A listing can supply multiple items, but cannot stand in for another requested page."""
    if continuing:
        return True
    if not requested_pages_read and any(plan.get("one_item_per_explicit_url") for plan in plans):
        return False
    if (
        listing_available
        or projection.get("projected_table_records")
        or projection.get("projected_section_records")
    ):
        return True
    pages = projection.get("projected_document_count", 0)
    if pages != 1:
        return pages > 1

    # A single page can be the complete assignment. A discovery page
    # on its own must still offer the tools to read the linked items.
    return bool(
        requested_pages_read
        and plans
        and all(
            plan.get("one_item_per_explicit_url")
            or (
                not plan.get("allow_alternative_items")
                and plan.get("fields")
                and all(f.get("presentation") == "item_identity" for f in plan["fields"])
            )
            for plan in plans
        )
    )


def _itemized_lookup_route(
    scope, *, explicit_targets, browser_available, stalled, results=()
) -> Literal["browser", "search"] | None:
    """Choose one permitted lookup for the publication graph, independent of discovery helpers."""
    tools = scope.get("selected_tool_names") or ()
    source_scope = scope.get("public_source_scope")
    if (
        "browser_read_pages" not in tools
        or source_scope == "supplied_only"
        or (explicit_targets and source_scope != "listed_items")
    ):
        return None
    from nullion.public_search_batch import search_provider_requires_action

    if "web_search" in tools and not scope.get("browser_only") and not search_provider_requires_action(results):
        return "search"
    if browser_available and not stalled:
        return "browser"
    return None


def _captured_item_gap_links(results, lookup_sources, unopened_links, *, gaps=()):
    """Keep discovery links separate from evidence and scoped to the pending item."""
    from collections import defaultdict
    from pathlib import PurePosixPath

    from nullion.evidence_alignment import title_span
    from nullion.request_outcomes import (
        _captured_browser_listing_source,
        _listing_link_records,
    )
    from nullion.search_coverage import observed_source_urls

    origins = {source for _, source in lookup_sources}
    unopened_links = _new_gap_destinations(unopened_links, origins)
    sites = {urlparse(url)[:2] for url in origins}
    headings = defaultdict(dict)
    links_by_source = defaultdict(dict)
    for result in reversed(_current_completed_receipts(results)):
        if not browser_page_collection(result):
            continue
        observed = set(observed_source_urls(result.output, tool_name=result.tool_name))
        for pointer, row in _listing_link_records(result):
            url = row["url"]
            if not isinstance(url, str) or url not in unopened_links or not pointer.startswith("/documents/"):
                continue
            source = _captured_browser_listing_source(result, pointer, url, observed=observed)
            if not source or (site := urlparse(source)[:2]) not in sites:
                continue
            target = urlparse(url)
            label = " ".join(str(row.get("text") or "").split())[:120]
            if not label or target[:2] != site:
                continue
            if source in origins:
                links_by_source[source].setdefault(url, label)
            if row.get("listing_heading_link"):
                headings[site].setdefault(url, label)

    # A sibling directory may have the direct URL missing from an announcement.
    # Keep these suggestions keyed by item even when several share one listing.
    direct = {}
    for gap in gaps:
        source = gap.get("source_url")
        if source in origins and gap.get("subject"):
            key = gap["gap_id"]
            texts = (gap["subject"], *(row["value"] for row in gap.get("captured_details", ())))
            direct[key] = {
                url: label
                for url, label in headings[urlparse(source)[:2]].items()
                if any(title_span(label, text, identifier=True) for text in texts)
            }
    ranked = {}
    for source, links in links_by_source.items():
        base = PurePosixPath(urlparse(source).path)
        by_child = sorted(links, key=lambda url: not PurePosixPath(urlparse(url).path).is_relative_to(base))
        ranked[source] = {url: links[url] for url in by_child[:6]}
    return ranked, direct


def _missing_itemized_search_plan(
    items, outcomes, considered=(), *, listed_items=False
) -> tuple[_ItemizedSearchGap, ...]:
    """Offer a named lookup and a distinct search for other eligible items."""
    from nullion.research_item_review import _itemized_field_qualifies, open_lookup_id

    named, discovery_focus = {}, {}
    seen = set(considered)
    items = tuple(item.for_plan(plan) for item in items
                  if (plan := outcomes.get(item.outcome_id, {}).get("itemized"))
                  and (not item.review.plan or item.review.same_targets(plan)))
    shortfalls = _shortlist_shortfalls(outcomes, items)
    for item, outcome, field in _unresolved_itemized_fields(items, outcomes):
        plan = outcome["itemized"]
        if not listed_items and not (plan.get("allow_alternative_items") or plan.get("requested_subjects")):
            continue
        gap_id = item.search_gap_id(field["id"])
        requirement = {
            "outcome": item.outcome_id,
            "field": field["id"],
            "evidence_needed": field["label"],
            **({"qualifies_item": True} if _itemized_field_qualifies(field) else {}),
            **({"date_window": field["date_window"]} if field.get("date_window") else {}),
        }
        if gap_id not in seen and field["id"] not in item.review.status.outside_window_fields:
            issue = dict(item.evidence_issues).get(field["id"])
            named[gap_id] = {
                **requirement,
                **({"slot": item.slot} if item.slot is not None else {}),
                "kind": field["kind"],
                "gap_id": gap_id,
                "subject": item.presentation.title,
                **({"previous_evidence_issue": issue} if issue else {}),
                "source_url": item.presentation.source_url,
                "captured_details": [
                    {"label": known.label, "value": known.value[:140]}
                    for known in item.presentation.fields
                    if known.kind == "fact" and known.value
                ][:3],
            }
        if field["kind"] == "fact" and _itemized_field_qualifies(field):
            discovery_focus.setdefault(item.outcome_id, field)
    if listed_items:
        return tuple(named.values())
    discovery = []
    for outcome_id, outcome in outcomes.items():
        plan = outcome.get("itemized") or {}
        if not outcome["required"] or outcome["status"] != "pending" or not plan:
            continue
        if subjects := plan.get("requested_subjects"):
            from nullion.research_item_review import field_applies_to, lookup_id, plan_slot_identity

            present = {item.slot for item in items if item.outcome_id == outcome_id}
            for slot, subject in enumerate(subjects):
                name = subject["name"]
                if slot in present:
                    continue
                fields = [
                    field
                    for field in plan["fields"]
                    if field.get("required", True) and field_applies_to(field, name)
                ]
                if not fields:
                    continue
                field = next((field for field in fields if _itemized_field_qualifies(field)), fields[0])
                gap_id = lookup_id(plan_slot_identity(outcome_id, plan, slot), field["id"])
                if gap_id not in seen:
                    discovery.append(
                        {
                            "outcome": outcome_id,
                            "field": field["id"],
                            "kind": field["kind"],
                            "evidence_needed": field["label"],
                            "gap_id": gap_id,
                            "subject": name,
                            "slot": slot,
                            "captured_details": [],
                            **({"qualifies_item": True} if _itemized_field_qualifies(field) else {}),
                            **({"date_window": field["date_window"]} if field.get("date_window") else {}),
                        }
                    )
            continue
        if not (remaining_items := shortfalls[outcome_id]):
            continue
        gap_id = open_lookup_id((outcome_id, "shortlist-count"), plan, plan.get("minimum", 1) - remaining_items)
        if gap_id in seen:
            continue
        field = discovery_focus.get(outcome_id) or next(
            (field for field in plan["fields"] if _itemized_field_qualifies(field)), None
        )
        dates = [f["date_window"] for f in plan["fields"] if _itemized_field_qualifies(f) and f.get("date_window")]
        window = (field or {}).get("date_window") or (dates[0] if len(dates) == 1 else None)
        discovery.append(
            {
                "outcome": outcome_id,
                "field": field["id"] if field else "",
                "evidence_needed": field["label"] if field else outcome.get("description", ""),
                "gap_id": gap_id,
                "subject": None,
                "captured_details": [],
                "remaining_items": remaining_items,
                **({"qualifies_item": True} if field and _itemized_field_qualifies(field) else {}),
                **({"date_window": window} if window else {}),
            }
        )
    return (*named.values(), *discovery)


def _itemized_search_call(queries, subjects):
    arguments = {"query": queries[0]} if len(queries) == 1 else {"queries": queries, "independent_queries": True}
    return (
        {"type": "tool_use", "id": "itemized-follow-up-" + uuid4().hex, "name": "web_search", "input": arguments},
        subjects,
    )


def _itemized_gap_tool(
    publication_tool, gaps, *, review_captured_alternatives=False, browser_only=False, preferred_only=False
):
    from nullion.llama_research_writer import lookup_submission_schema

    if browser_only:
        description = (
            "Use browser_read_pages for missing details, or finish with the retained findings."
            if preferred_only
            else "Select unopened links or finish with retained findings."
        )
    else:
        description = (
            "Publish findings from captured candidates or propose searches for remaining gaps."
            if review_captured_alternatives
            else "Select captured destinations or propose source searches for the supplied evidence gaps."
        )
    return {
        "name": publication_tool["name"],
        "description": description,
        "input_schema": lookup_submission_schema(
            publication_tool["input_schema"]["properties"], gaps, review=review_captured_alternatives,
            browser_only=browser_only, preferred_only=preferred_only,
        ),
    }


def _itemized_search_capacity(budget):
    # Each query needs a native search and at least one destination read.
    reserved = budget.required_sources - budget.attempted_sources - {"web_search", "browser_read_pages"}
    return max(0, (budget.limits()["native_calls"] - budget.native_calls - len(reserved)) // 2)


def _item_queries(results):
    from nullion.request_outcomes import _reused_observation

    return dict.fromkeys(
        query
        for row in results
        if row.tool_name == "web_search" and isinstance(row.output, Mapping)
        and row.status in {"completed", "failed"} and not _reused_observation(row)
        for query in row.output.get("queries") or (row.output.get("query"),)
        if isinstance(query, str)
    )


def _attempted_item_queries(results):
    return {search_query_key(q) for q in _item_queries(results)}


def _planned_evidence_gap_search(
    searches, presented_gaps, live_gaps, attempted, spec, capacity, request, *, listed_items=False, initial=False
):
    """Select one batch and return exactly the targets that survive dispatch."""
    from nullion.research_ranking import dated_search_query, discovery_query

    if spec is None or capacity < 1:
        return None
    limits = (spec.input_schema or {}).get("properties", {}).get("queries", {})
    if isinstance(limits.get("maxItems"), int):
        capacity = min(capacity, limits["maxItems"])
    if spec.independent_batch != ("queries", "independent_queries"):
        capacity = min(capacity, 1)
    if capacity < 1:
        return None
    presented_ids = {row["gap_id"] for row in presented_gaps}
    live = {row["gap_id"]: row for row in live_gaps if row["gap_id"] in presented_ids}
    selected, dispatched = {}, []
    seen = set(attempted)
    for row in searches:
        gap_id = row.get("gap_id")
        gap = live.get(gap_id)
        if gap is None and not (initial and gap_id is None):
            continue
        subject = gap["subject"] if gap else row.get("subject") or None
        fact = (subject, gap["evidence_needed"]) if subject and gap and gap.get("kind") == "fact" else None
        raw = row["query"].strip()
        window = gap.get("date_window") if gap and not subject else None
        dated = dated_search_query(raw, window) if window else raw
        query = discovery_query(dated, request, listed_items=listed_items, named_fact=fact)
        query_key = search_query_key(query)
        if not raw or not query or len(query) > 500 or query_key in seen:
            continue
        # Adding the plan date cannot make an already attempted proposal new.
        if dated != raw and search_query_key(discovery_query(raw, request, listed_items=listed_items, named_fact=fact)) in seen:
            continue
        # Independent discovery queries can share one count shortfall.
        if gap and subject and gap in dispatched:
            continue
        selected[query] = gap_id if gap and subject else subject
        if gap:
            # Preserve query order. Several independent queries may be
            # working towards the same count shortfall.
            dispatched.append(gap)
        seen.add(query_key)
        if len(selected) == capacity:
            break
    if len(selected) == 2 and not any(selected.values()) and not listed_items:
        from nullion.research_ranking import independent_query_pair

        # Both proposals already have provider scope. Only widen the second
        # if that final query is distinct from prior attempts and this batch.
        first, second = independent_query_pair(list(selected), request)
        if search_query_key(second) not in seen:
            selected = dict.fromkeys((first, second))
    if queries := _public_search_plan_queries(list(selected), spec, max_queries=capacity):
        # An unassigned initial search has no authority to auto-open
        # arbitrary results. The writer must first choose its destinations.
        targets = {q: name for q, name in selected.items() if name or not initial}
        return {"selected": _itemized_search_call(queries, targets), "dispatched": tuple(dispatched)}
    return None


@dataclass(frozen=True)
class _ItemizedPublicationDecision:
    gaps: tuple[_ItemizedSearchGap, ...]
    presented_gaps: tuple[_ItemizedSearchGap, ...]
    progressed: bool
    reviewing_candidates: bool
    can_replan: bool
    turn: Mapping
    lookup_route: Literal["browser", "search"] | None = "search"


@dataclass(frozen=True)
class _ItemizedContinuation:
    turn: Mapping
    reviewing_candidates: bool
    lookup_route: Literal["browser", "search"] | None
    has_iteration: bool
    ranking_reviews: tuple[RankingCoverage, ...] = ()


class _ItemizedPublicationState(TypedDict):
    submission: Mapping
    unopened_links: set
    outcomes: Mapping
    registry: Any
    budget: ResearchBudget
    results: Iterable
    scope: Mapping
    verified_items: Iterable
    default_items: Iterable
    search_options: dict
    selected: tuple | None
    dispatched: tuple[_ItemizedSearchGap, ...]
    exhausted: NotRequired[bool]
    repeated_shortfall: NotRequired[bool]
    stalled_gaps: NotRequired[tuple[str, ...]]
    continuation: NotRequired[_ItemizedContinuation]
    preferred_attempted: NotRequired[bool]
    alternate_read_selected: NotRequired[bool]
    publication: NotRequired[_ItemizedPublicationDecision]
    replan: NotRequired[bool]
    search_only: NotRequired[bool]


def _prepare_itemized_publication(state: _ItemizedPublicationState):
    """Compute one snapshot of progress and missing evidence for all outgoing routes."""
    from nullion.completion_pipeline import remaining_execution_calls
    from nullion.public_search_batch import search_provider_requires_action
    from nullion.source_context_projection import empty_atomic_text_capture

    context = state["continuation"]
    turn = context.turn
    items, results = state["verified_items"], state["results"]
    presented = turn.get("itemized_search_plan") or ()
    considered = turn.get("itemized_considered_search_gaps") or ()
    gaps = _missing_itemized_search_plan(
        items,
        state["outcomes"],
        listed_items=state["scope"].get("public_source_scope") == "listed_items",
    )
    last = results[-1] if results else None
    documents = (
        last.output.get("documents")
        if last and last.tool_name in BROWSER_PAGE_READERS and isinstance(last.output, Mapping)
        else None
    )
    checked = not considered and (
        _empty_destination_batch(last)
        or bool(documents)
        and (turn.get("public_destination_recovery_attempted") or all(map(empty_atomic_text_capture, documents)))
    )
    targets = turn.get("itemized_fact_search_targets") or {}
    retained = turn.get("retained_itemized_results") or ()
    surplus = (
        bool(targets)
        and all(subject is None for subject in targets.values())
        and any(item.eligible for item in retained)
    )
    progressed = _itemized_research_advanced(retained, items, state["outcomes"], accept_new_leads=not surplus)
    first = not turn.get("itemized_follow_up_started")
    # Reviewing a captured list is not a lookup. Only a follow-up read
    # that failed to improve any pending outcome can exhaust the search.
    unattempted_subject = any(
        gap.get("subject")
        and gap["gap_id"] not in considered
        and not gap.get("source_url")
        and state["outcomes"][gap["outcome"]]["itemized"].get("requested_subjects")
        for gap in gaps
    )
    blocked = search_provider_requires_action(results)
    # Spending the remaining hits from the initial search did not dispatch
    # a new lookup. Its count gap can still use an independent source once.
    unused_lookup = (
        (turn.get("itemized_alternate_read_attempted")
         or context.lookup_route == "browser" and turn.get("itemized_fact_read_id"))
        and not presented
        and not considered
        and not targets
        and any(gap["subject"] is None for gap in gaps)
    )
    # A review can expose a new capture without resolving any field.
    # Offer lookup-only planning once for that unchanged set of requirements.
    # An undispatched query can still resolve a stalled count.
    stalled = ()
    exhausted = repeated_shortfall = False
    if retained and gaps and not progressed and not unattempted_subject:
        ids = tuple(gap["gap_id"] for gap in gaps)
        repeated = set(ids).issubset(turn.get("itemized_stalled_gaps", ()))
        looked_up = not unused_lookup and bool(targets or turn.get("itemized_fact_read_id"))
        if repeated or looked_up or turn.get("itemized_fact_read_id") or context.reviewing_candidates and presented:
            stalled = ids
            repeated_shortfall = bool(repeated and turn.get("itemized_fact_read_id")
                                      and any(gap.get("remaining_items") for gap in gaps))
            exhausted = repeated or (
                looked_up and {gap["outcome"] for gap in gaps} <= _eligible_item_counts(items).keys()
            )
    useful = bool(
        progressed or checked or unattempted_subject or not surplus and (first or presented or unused_lookup)
    )
    # A successful read retires its planning packet. The writer can still
    # propose an independent query against a live requirement by outcome ID.
    # Deduplication and binding belong to the selector, not the progress check.
    allow = not blocked and context.lookup_route == "search" and (
        useful or bool(gaps and state["submission"].get("search_queries"))
    )
    can_replan = (
        useful
        and context.has_iteration
        and remaining_execution_calls(turn) not in (0, 1)
        and not (blocked and context.lookup_route == "search")
    )
    return {
        "publication": _ItemizedPublicationDecision(
            gaps, presented, progressed, context.reviewing_candidates, can_replan, turn, context.lookup_route
        ),
        "exhausted": exhausted,
        "repeated_shortfall": repeated_shortfall,
        "stalled_gaps": stalled,
        "preferred_attempted": preference_attempted(turn, state["outcomes"]),
        "default_items": items if first else (),
        "search_options": {
            **state["search_options"],
            "allow_search": allow,
            "gaps": gaps,
            "presented_gaps": presented,
            "considered_gaps": considered,
            "targeted_only": bool(presented) or ("itemized_search_plan" in turn and not allow),
        },
    }


def _itemized_preference_node(state: _ItemizedPublicationState):
    if state["selected"] or state.get("preferred_attempted") or "continuation" not in state:
        return {}
    context = state["continuation"]
    if not context.lookup_route:
        return {}
    items, outcomes = state["verified_items"], state["outcomes"]
    request = state["search_options"]["request"]
    from itertools import islice

    decision = state["publication"]
    capacity = _itemized_search_capacity(state["budget"])
    from nullion.completion_pipeline import remaining_execution_calls

    # Completing the last required fact retires its gap. That is exactly
    # when a separately requested preference gets its own single attempt.
    if (
        not context.has_iteration
        or decision.gaps
        or not capacity
        or remaining_execution_calls(context.turn) in (0, 1)
    ):
        return {}
    targets = _preferred_item_details(items, outcomes, context.ranking_reviews)
    gaps = tuple(
        {
            "outcome": item.outcome_id,
            "field": field["id"],
            "kind": field["kind"],
            "evidence_needed": field["label"],
            "subject": item.presentation.title,
            "gap_id": item.search_gap_id(field["id"]),
            **({"slot": item.slot} if item.slot is not None else {}),
            "source_url": item.presentation.source_url,
            "captured_details": [],
        }
        for item, field in islice(targets, capacity)
    )
    if not gaps:
        return {}
    follow_up = {"publication": replace(decision, gaps=gaps), "preferred_attempted": True}
    if context.lookup_route == "browser":
        return {**follow_up, "replan": True}

    # Retain the same targets for an authorized browser if the API refuses
    # the request. A preferred lookup never changes item eligibility.
    registry = state["registry"]
    names = {"web_search", "browser_read_pages"}
    if not names <= set(state["scope"].get("selected_tool_names", ())) or not names <= _tool_registry_names(
        registry
    ):
        return {}
    reader = registry.get_spec("browser_read_pages")
    if (
        reader.side_effect_class is not ToolSideEffectClass.READ
        or reader.requires_approval
        or reader.independent_batch != ("pages", "independent_pages")
    ):
        return {}
    searches = ({"query": f"{g['subject']} {g['evidence_needed']}", "gap_id": g["gap_id"]} for g in gaps)
    search = _planned_evidence_gap_search(
        searches,
        gaps,
        gaps,
        _attempted_item_queries(state["results"]),
        registry.get_spec("web_search"),
        capacity,
        request,
    )
    return {**follow_up, **search} if search else {}


def _select_itemized_action(state: _ItemizedPublicationState):
    """Select once. Explicit proposals precede inferred links and recovery reads."""
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    decision = state.get("publication")
    submission = state["submission"]
    if state.get("repeated_shortfall"):
        stalled = {gap["outcome"] for gap in decision.gaps if gap.get("remaining_items")}
        submission = {**submission, "destination_checks": [
            check for check in submission.get("destination_checks") or () if check["outcome"] not in stalled
        ]}
    outcomes, registry, budget = state["outcomes"], state["registry"], state["budget"]
    items = tuple(state["verified_items"] or state.get("default_items", ()))
    unopened = state["unopened_links"]
    if unopened:
        unopened = _new_gap_destinations(unopened, _current_read_targets(state["results"]))
    calendars = (tuple(_calendar_destinations(items, outcomes, unopened, state["results"]))
                 if unopened and not state.get("exhausted") else ())
    selected = _selected_public_destination_checks(submission, unopened, outcomes, registry, budget,
                                                   calendars=calendars)
    if not selected:
        options = state.get("search_options", {"allow_search": False})
        if (decision and state.get("exhausted") and options.get("presented_gaps")
                and decision.turn.get("itemized_fact_read_id")):
            # Filter stalled targets only after a read. An empty search or review alone
            # consumes no lookup. The publication node can still read pending hits.
            attempted = set(decision.turn.get("itemized_considered_search_gaps", ()))
            attempted.update(g["gap_id"] for g in decision.turn.get("itemized_dispatched_gaps", ()))
            available = tuple(g for g in options.get("gaps", ()) if g["gap_id"] not in attempted)
            options = {**options, "gaps": available, "allow_search": bool(available and options["allow_search"])}
        search = _plan_itemized_gap_search(
            submission, outcomes, registry, state["results"], state.get("scope", {}),
            default_items=state.get("default_items", ()),
            verified_items=state["verified_items"],
            capacity=_itemized_search_capacity(budget),
            **options,
        )
        if search:
            # Consume hits for the same shortfall before paying for another
            # query. Empty results and new requirements still allow a search.
            if decision and search["dispatched"]:
                turn = decision.turn
                pending = {g["gap_id"] for g in turn.get("itemized_dispatched_gaps", ()) if g["subject"] is None}
                if pending == {g["gap_id"] for g in search["dispatched"]}:
                    if read := _remaining_shortlist_read(
                        turn, state["results"], turn.get("workflow_checkpoint"), items, outcomes, pending_only=True
                    ):
                        return {"selected": (read, {}), "dispatched": (), "alternate_read_selected": True}
            return search
    if not selected and unopened and not state.get("exhausted"):
        # The publication already resolved the writer's evidence IDs.
        # Plan only from the retained record and current unopened targets.
        destinations = dict.fromkeys(calendars)
        destinations.update(dict.fromkeys(
            url
            for item in items
            if (outcome := outcomes[item.outcome_id])["required"]
            and outcome["status"] == "pending"
            and not item.for_plan(outcome["itemized"]).complete
            for url in item.linked_destinations
            if url in unopened
        ))
        if destinations:
            slots = _shortlist_shortfalls(outcomes, items, open_only=False).total()
            selected = _public_destination_batch(
                destinations, registry, budget, max_pages=min(MAX_PAGE_READ_BATCH, max(2, slots))
            )
    return {"selected": (selected, {}) if selected else None}


def _remaining_shortlist_read(turn, results, workflow, items, outcomes, *, subjects=(), pending_only=False):
    """Only a count shortfall can justify opening additional unrelated hits."""
    if workflow is None or preference_attempted(turn, outcomes):
        return None
    # A consumed search suggestion cannot justify a second search, but
    # the results of the first one still need their one scheduled read.
    targets = turn.get("itemized_fact_search_targets") or {}
    pending = bool(
        turn.get("itemized_fact_search_id") and targets and all(subject is None for subject in targets.values())
    )
    shortfalls = _shortlist_shortfalls(outcomes, items)
    if pending_only:
        dispatched = turn.get("itemized_dispatched_gaps") or ()
        if not pending or len(dispatched) != len(targets):
            return None
        by_query = {query: gap["outcome"] for query, gap in zip(targets, dispatched, strict=True)
                    if gap["outcome"] in shortfalls}
        if not by_query:
            return None
        turn = {**turn, "itemized_fact_search_targets": {query: None for query in by_query}}
        shortfalls = {key: shortfalls[key] for key in by_query.values()}
    remaining = len(subjects) or sum(shortfalls.values())
    if remaining > 0:
        if pending and not subjects:
            return _planned_itemized_fact_read(turn, results, workflow, page_limit=remaining)
        if turn.get("itemized_alternate_read_attempted"):
            return None
        receipts = _current_completed_receipts(results)
        # After a failed destination, prefer the earlier broad search over
        # more hits from the same narrow query. The existing unopened-URL
        # selector and one alternate batch limit still apply.
        pages = next(
            (row.output.get("pages") or () for row in reversed(receipts) if browser_page_collection(row)), ()
        )
        failed = any(map(_unavailable_public_page, pages))
        searches = receipts if failed else reversed(receipts)
        # Fill a count gap from the independent search hits before generic
        # navigation links on the most recent page. Preserve order within each.
        for search in sorted(searches, key=lambda row: row.tool_name != "web_search"):
            if read := _itemized_search_result_read(
                turn, search, None, workflow, page_limit=remaining, subjects=subjects
            ):
                return read
    return None


def _itemized_publication_node(state: _ItemizedPublicationState):

    if (decision := state.get("publication")) is None or state["selected"]:
        return {}
    # An exhausted replan must still consume unread results of the current search.
    completed = tuple(_current_completed_receipts(state["results"]))
    completed_pages = tuple(filter(browser_page_collection, completed))
    workflow = decision.turn.get("workflow_checkpoint")
    read = (
        _planned_empty_comparison_source_read(
            decision.turn, completed_pages[-1:], workflow, publication_items=state["verified_items"]
        )
        if completed_pages and not state.get("exhausted")
        else None
    )
    if read is None and (state.get("exhausted") or any(row.tool_name in BROWSER_LISTING_TOOLS for row in completed)):
        read = _remaining_shortlist_read(
            decision.turn,
            state["results"],
            workflow,
            state["verified_items"],
            state["outcomes"],
            pending_only=state.get("exhausted", False),
        )
    if read is not None:
        return {"selected": (read, {}), "dispatched": (), "alternate_read_selected": True}
    return {}


def _publication_route(state: _ItemizedPublicationState) -> Literal["replan", "stop"]:
    decision = state.get("publication")
    if (
        state.get("exhausted")
        or not decision
        or state["selected"] is not None
        or not decision.gaps
        or not decision.can_replan
        or not decision.lookup_route
        or not _itemized_search_capacity(state["budget"])
    ):
        return "stop"
    # A destination read does not mean the browser saw a gap plan.
    if decision.lookup_route == "browser" and (
        decision.presented_gaps
        or decision.turn.get("itemized_fact_read_id") and not any(g.get("remaining_items") for g in decision.gaps)
    ):
        return "stop"
    presented = {gap["gap_id"] for gap in decision.presented_gaps}
    new_evidence_gap = decision.progressed and any(gap["gap_id"] not in presented for gap in decision.gaps)
    if not presented or new_evidence_gap:
        return "replan"
    if decision.reviewing_candidates and any(
        gap["subject"] is None and gap["gap_id"] in presented for gap in decision.gaps
    ):
        return "replan"
    return "stop"


def _itemized_replan_node(state: _ItemizedPublicationState):
    decision = state["publication"]
    if decision.lookup_route == "browser" and any(gap.get("remaining_items") for gap in decision.gaps):
        return {"replan": True, "search_only": True}
    # A targeted read was just reviewed by the writer. If it contributed
    # nothing and only named details remain, plan against those gaps alone.
    if (
        decision.turn.get("itemized_fact_read_id")
        and not decision.progressed
        and decision.gaps
        and all(gap["subject"] is not None for gap in decision.gaps)
    ):
        return {"replan": True, "search_only": True}
    if decision.reviewing_candidates and decision.presented_gaps:
        return {"replan": True, "search_only": True}
    # Bad IDs cannot be repaired by asking for the same answer again.
    # A different item or a fresh inclusion constraint can still use
    # other captured records. Don't suppress that work across outcomes.
    named = [gap for gap in decision.gaps if gap["subject"] is not None]
    prior = {
        item.search_gap_id(field): reason
        for item in decision.turn.get("retained_itemized_results", ())
        for field, reason in item.evidence_issues
    }
    covered = {gap.get("outcome") for gap in named}
    lookup = all(gap.get("outcome") in covered and gap.get("outcome") for gap in decision.gaps) and all(
        gap.get("previous_evidence_issue")
        and (
            not gap.get("qualifies_item")
            or not decision.progressed
            and prior.get(gap["gap_id"]) == gap["previous_evidence_issue"]
        )
        for gap in named
    )
    return {"replan": True, "search_only": lookup}


def _blocked_itemized_search(turn, receipts):
    from nullion.public_search_batch import blocked_search_indexes

    search_id = turn.get("itemized_fact_search_id")
    if not search_id:
        return frozenset()
    metadata = turn.get("invocation_metadata") or {}
    return blocked_search_indexes(
        [
            row
            for row in receipts
            if row.tool_name == "web_search"
            and metadata.get(row.invocation_id, {}).get("tool_use_id") == search_id
        ]
    )


def _pending_lookup_gaps(gaps, dispatched):
    """Retain every untouched field and keep open counts until reviewed."""
    return tuple(gap for gap in gaps if gap["subject"] is None or gap["gap_id"] not in dispatched)


def _blocked_lookup_plan(turn, denied):
    """Restore denied lookup targets only for a permitted browser decision."""
    if not denied:
        return ()
    scope = _publication_scope(turn["tool_results"])
    if (
        "browser_read_pages" not in scope.get("selected_tool_names", ())
        or scope.get("public_source_scope") == "supplied_only"
        or scope.get("evidence_policy") == "retained"
    ):
        return ()
    attempted = turn.get("itemized_dispatched_gaps") or ()
    refused = (gap for index, gap in enumerate(attempted) if None in denied or index in denied)
    pending = turn.get("itemized_search_plan") or ()
    return tuple({g["gap_id"]: g for g in (*refused, *pending)}.values())


def _itemized_lookup_transition(
    turn: Mapping, *, decision: _ItemizedPublicationState | None = None,
    read_id: str | None = None, denied: Collection[int | None] = (),
    recovery_workflow=None,
) -> _AgentTurnGraphState:
    """Apply a publication decision or its receipt to the open lookup plan."""
    updates: _AgentTurnGraphState = {}
    if decision is None:
        # A selected read suspends one known lookup until review. Mixed
        # receipts cannot say which other queries had no useful hits.
        attempted = turn.get("itemized_dispatched_gaps") or ()
        if read_id:
            updates["itemized_fact_read_id"] = read_id
            ids = {gap["gap_id"] for gap in attempted}
            if len(ids) == 1:
                updates["itemized_search_plan"] = tuple(
                    gap for gap in turn.get("itemized_search_plan") or () if gap["gap_id"] not in ids
                )
        if denied and (restored := _blocked_lookup_plan({**turn, **updates}, denied)):
            # Keep any partial success. Only an authorized denial with no
            # scheduled read may select one alternate from prior captures.
            if not read_id and recovery_workflow is not None:
                subjects = tuple(dict.fromkeys(
                    gap["subject"] for index, gap in enumerate(attempted)
                    if (None in denied or index in denied) and gap.get("subject")
                ))
                if alternate := _remaining_shortlist_read(
                    turn, turn["tool_results"], recovery_workflow, turn.get("retained_itemized_results") or (),
                    recovery_workflow.outcomes, subjects=subjects,
                ):
                    updates["pending_tool_batch"] = [alternate]
                    updates["itemized_alternate_read_attempted"] = True
                    read_id = alternate["id"]
            updates.update(
                itemized_search_plan=restored,
                itemized_dispatched_gaps=tuple(
                    gap for i, gap in enumerate(attempted) if read_id and None not in denied and i not in denied
                ),
                itemized_fact_search_id=None,
                itemized_fact_search_targets={},
                itemized_fact_read_id=read_id,
                completion_recovery_pending=True,
            )
        return updates

    review = decision["publication"]
    gaps = review.gaps
    outcomes = decision["outcomes"]
    preferred = decision.get("preferred_attempted", False)
    updates["itemized_preference_plan"] = preference_plan_id(outcomes) if preferred else None
    if decision.get("replan"):
        # A lookup-only plan consumes this review, not a tool attempt.
        stalled = () if review.progressed else turn.get("itemized_stalled_gaps", ())
        updates.update(
            itemized_stalled_gaps=decision.get("stalled_gaps") or stalled,
            itemized_fact_search_targets={},
            itemized_fact_search_id=None,
            itemized_dispatched_gaps=(),
            itemized_search_plan=gaps,
            completion_recovery_pending=True,
        )
        return updates

    follow_up, targets = decision["selected"]
    reading = follow_up["name"] == "browser_read_pages"
    dispatched = decision["dispatched"]
    remaining = _pending_lookup_gaps(gaps, {gap["gap_id"] for gap in dispatched})
    if review.presented_gaps or dispatched:
        updates["itemized_search_plan"] = gaps if reading else remaining
    considered = decision["search_options"]["considered_gaps"]
    attempted = (gap["gap_id"] for gap in dispatched)
    if decision.get("alternate_read_selected"):
        updates["itemized_alternate_read_attempted"] = True
    updates.update(
        itemized_follow_up_started=True,
        itemized_dispatched_gaps=dispatched,
        itemized_stalled_gaps=decision["stalled_gaps"],
        itemized_considered_search_gaps=tuple(dict.fromkeys((*considered, *attempted))),
        itemized_fact_search_targets=targets,
        itemized_fact_search_id=follow_up["id"] if targets else None,
        itemized_fact_read_id=follow_up["id"] if reading else None,
        itemized_fact_search_terminal_if_empty=preferred or (
            bool(dispatched) and not remaining
            and any(outcomes[gap["outcome"]]["itemized"].get("allow_alternative_items") for gap in dispatched)
            and all(not row["required"] or row["status"] == "verified" or row.get("itemized")
                    for row in outcomes.values())
        ),
    )
    return updates


@lru_cache(maxsize=1)
def _itemized_follow_up_graph():
    graph = StateGraph(_ItemizedPublicationState)
    graph.add_node("prepare", _prepare_itemized_publication)
    graph.add_node("select", _select_itemized_action)
    graph.add_node("preferences", _itemized_preference_node)
    graph.add_node("publication", _itemized_publication_node)
    graph.add_conditional_edges(START, lambda state: "prepare" if state.get("continuation") else "select",
                                ["prepare", "select"])
    graph.add_edge("prepare", "select")
    graph.add_edge("select", "publication")
    graph.add_edge("preferences", END)
    graph.add_node("plan_lookup", _itemized_replan_node)
    graph.add_conditional_edges(
        "publication", _publication_route, {"replan": "plan_lookup", "stop": "preferences"}
    )
    graph.add_edge("plan_lookup", END)
    return graph.compile()


def _decide_itemized_follow_up(
    submission,
    unopened_links,
    outcomes,
    registry,
    budget,
    results,
    scope,
    *,
    default_items=(),
    verified_items=(),
    publication=None,
    continuation=None,
    **search_options,
):
    state: _ItemizedPublicationState = {
        "submission": submission,
        "unopened_links": unopened_links,
        "outcomes": outcomes,
        "registry": registry,
        "budget": budget,
        "results": results,
        "scope": scope,
        "default_items": default_items,
        "verified_items": verified_items,
        "search_options": search_options,
        "dispatched": (),
        "selected": None,
    }
    if publication is not None:
        state["publication"] = publication
    if continuation is not None:
        state["continuation"] = continuation
    return _itemized_follow_up_graph().invoke(state)


def _bind_itemized_searches(searches, gaps, outcomes):
    """Bind the first writer's structured fields to the same IDs used for later lookups."""
    from nullion.evidence_alignment import title_key

    for row in searches:
        if "gap_id" in row:
            # A client may choose a gap ID only after it has been shown.
            continue
        field = row.get("field")
        subject = title_key(row.get("subject") or "")
        if not subject and not (field or row.get("outcome")):
            # A free-form query does not itself select a typed outcome.
            continue
        candidates = []
        for gap in gaps:
            if row.get("outcome", gap["outcome"]) != gap["outcome"]:
                continue
            if gap["subject"] is None:
                if subject:
                    continue
                # A count shortfall is one gap for the entire outcome, not
                # one search per column or only for the first qualifying field.
                fields = outcomes[gap["outcome"]]["itemized"]["fields"]
                if field and not any(f["id"] == field and f.get("required", True) for f in fields):
                    continue
            elif (field and gap["field"] != field) or title_key(gap["subject"]) != subject:
                continue
            candidates.append(gap)
        if not field and subject and len(candidates) > 1 and len({g["outcome"] for g in candidates}) == 1:
            # A subject-level lookup can supply the sole synthesis in a
            # record. Leave independently structured facts outstanding.
            plan = outcomes.get(candidates[0]["outcome"], {}).get("itemized", {})
            synthesis = {f["id"] for f in plan.get("fields", ()) if f.get("presentation") == "synthesis"}
            candidates = [gap for gap in candidates if gap["field"] in synthesis]
        if len(candidates) == 1:
            yield {"query": row["query"], "gap_id": candidates[0]["gap_id"]}


def _plan_itemized_gap_search(
    submission,
    outcomes,
    registry,
    results,
    scope,
    *,
    allow_search,
    capacity,
    default_items=(),
    verified_items=(),
    targeted_only=False,
    presented_gaps=(),
    considered_gaps=(),
    request="",
    gaps=None,
):
    if (
        not allow_search
        or not capacity
        or "web_search" not in scope.get("selected_tool_names", ())
        or "web_search" not in _tool_registry_names(registry)
        or not any(row["required"] and row["status"] == "pending" for row in outcomes.values())
    ):
        return None
    searches = submission.get("search_queries", ())
    listed_items = scope.get("public_source_scope") == "listed_items"
    if listed_items and not presented_gaps:
        searches = [row for row in searches if row.get("subject") and row.get("field") and row.get("outcome")]
    attempted = _attempted_item_queries(results)
    spec = registry.get_spec("web_search")
    if gaps is None:
        gaps = _missing_itemized_search_plan(verified_items, outcomes, considered_gaps, listed_items=listed_items)
    if presented_gaps:
        return _planned_evidence_gap_search(
            searches, presented_gaps, gaps, attempted, spec, capacity, request, listed_items=listed_items
        )
    can_read = "browser_read_pages" in scope.get(
        "selected_tool_names", ()
    ) and "browser_read_pages" in _tool_registry_names(registry)
    candidates = tuple(gap for gap in gaps if gap["subject"] is not None or can_read and not targeted_only)
    if not listed_items:
        fixed = [
            item
            for item in verified_items
            if not (plan := outcomes[item.outcome_id]["itemized"]).get("allow_alternative_items")
            and not plan.get("requested_subjects")
        ]
        if fixed:
            # A fixed list can fill named details, never discover replacements.
            candidates += _missing_itemized_search_plan(fixed, outcomes, considered_gaps, listed_items=True)

    has_link_preferences = any(
        not row["required"]
        and row["status"] == "pending"
        and row.get("itemized")
        and all(field["kind"] == "source_link" for field in row["itemized"]["fields"])
        for row in outcomes.values()
    )
    # Without a field, a proposal may be for the optional link instead of
    # the missing fact. Prefer a fact lookup from the plan in that case.
    explicit = (row for row in searches if not has_link_preferences or row.get("field") or row.get("outcome"))
    bound = list(_bind_itemized_searches(explicit, candidates, outcomes))
    groups = [bound]
    if not targeted_only and not listed_items and (default_items or has_link_preferences):
        considered = set(considered_gaps)
        if has_link_preferences:
            groups.append(
                _missing_itemized_evidence_queries(
                    verified_items if searches else default_items, outcomes, considered, facts_only=True
                )
            )
        groups.append(_missing_itemized_evidence_queries(default_items, outcomes, considered))
    for group in groups:
        if selected := _planned_evidence_gap_search(
            group, candidates, candidates, attempted, spec, capacity, request, listed_items=listed_items
        ):
            return selected

    # Before a fixed record exists, a subject proposal can start the first
    # lookup. It cannot claim a gap, override assigned sources or add items.
    if (
        not targeted_only
        and not listed_items
        and (not verified_items or default_items)
        and not any(gap["subject"] is not None for gap in candidates)
        and not any(
            row.get("itemized", {}).get("allow_alternative_items")
            for row in outcomes.values()
            if row["required"] and row["status"] == "pending"
        )
    ):
        # A fixed follow-up can have no rows yet. Retain the writer's
        # declared target without inventing a gap ID. Only named targets
        # can initiate the ordinary follow-up read.
        pending = {
            key: {field["id"] for field in plan["fields"] if field.get("required", True)}
            for key, outcome in outcomes.items()
            if outcome["required"] and outcome["status"] == "pending"
            and (plan := outcome.get("itemized"))
            and not (plan.get("item_sources") or plan.get("one_item_per_explicit_url")
                     or plan.get("requested_subjects"))
        }
        proposed = []
        for row in searches:
            if "gap_id" in row:
                continue
            if "outcome" in row or "field" in row:
                if verified_items:
                    continue
                targets = [key for key, fields in pending.items()
                           if row.get("outcome", key) == key and fields
                           and ("field" not in row or row["field"] in fields)]
                if len(targets) != 1:
                    continue
            proposed.append(row)
        named = [row for row in proposed if row.get("subject")]
        return _planned_evidence_gap_search(
            named or proposed, (), (), attempted, spec, capacity, request, initial=True
        )
    return None


def _preferred_item_details(items, outcomes, rankings):
    # The review owns list-level coverage and chooses distinct date targets.
    for review in rankings:
        if outcomes[review.outcome]["required"]:
            for item in review.targets:
                yield item, review.field

    for item in items:
        outcome = outcomes[item.outcome_id]
        if not item.eligible or not outcome["required"]:
            continue
        if outcome["itemized"].get("allow_alternative_items") and outcome["status"] != "verified":
            # Optional link lookup must not extend an incomplete shortlist.
            continue
        for field in item.field_status(outcome["itemized"]).missing_fields:
            if (
                field["kind"] == "source_link"
                and not field["required"]
                and field.get("link_authority") == "publisher"
                and field.get("lookup_preference")
            ):
                yield item, field


def _planned_itemized_fact_read(state, new_results, workflow, *, page_limit=None):
    """Open fresh shortlist candidates or named evidence in the same native batch path."""
    search_id = state.get("itemized_fact_search_id")
    if not search_id:
        return None
    metadata = state.get("invocation_metadata") or {}
    result = next(
        (
            row
            for row in new_results
            if row.tool_name == "web_search"
            and row.status == "completed"
            and metadata.get(row.invocation_id, {}).get("tool_use_id") == search_id
            and isinstance(row.output, Mapping)
            and row.output.get("result_kind") == "public_search_results"
        ),
        None,
    )
    if result is None:
        return None
    targets = state.get("itemized_fact_search_targets") or {}
    return _itemized_search_result_read(state, result, targets, workflow, page_limit=page_limit)
