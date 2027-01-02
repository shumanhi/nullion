"""Plan remaining research from item-level gaps and previously observed destinations."""

from __future__ import annotations

import json
import logging
from collections import Counter
from dataclasses import dataclass, replace
from functools import lru_cache
from typing import Any, Collection, Iterable, Literal, Mapping, NotRequired, TypedDict
from urllib.parse import urljoin, urlparse
from uuid import uuid4

from more_itertools import roundrobin
from langgraph.graph import END, START, StateGraph
from nullion.agent_turn.destinations import (
    _backup_pages,
    _named_site_pages,
    _calendar_destinations,
    _opens_found_pages,
    _remaining_planned_read,
    _current_completed_receipts,
    _current_read_targets,
    _eligible_item_counts,
    _shortlist_shortfalls,
    _empty_destination_batch,
    _uncaptured_destination_batch,
    _itemized_search_call,
    _itemized_search_result_read,
    _new_gap_destinations,
    _planned_empty_comparison_source_read,
    _planned_initial_public_search,
    _remaining_page_reads,
    _plans_new_public_reads,
    _planned_explicit_read_batches,
    _public_destination_batch,
    _public_destination_batches,
    _public_search_plan_queries,
    _publication_scope,
    _selected_public_destination_checks,
    _unattempted_public_listing_links,
)
from nullion.agent_turn.policy import _public_read_request, _tool_registry_names, _unavailable_public_page
from nullion.agent_turn.state import _AgentTurnGraphState, _ItemizedSearchGap, preference_attempted, preference_plan_id
from nullion.research_budget import ROUND_LOOKED_UP, ROUND_PLANNED, ResearchBudget
from nullion.research_item_review import RankingCoverage, _itemized_field_qualifies, _open_itemized_shortlist, fits_only_in_part, names_link_target, partly_answered
from nullion.research_ranking import search_query_key
from nullion.search_coverage import (
    BROWSER_LISTING_TOOLS,
    BROWSER_PAGE_READERS,
    browser_page_collection,
)
from nullion.skill_library import SKILL_TOOL, is_skill_read, private_skill_text
from nullion.tools import ToolResult, ToolSideEffectClass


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

    # Prioritize eligibility across the whole batch. Earlier items can
    # otherwise consume every lookup slot with secondary details.
    groups = {}
    for item in items:
        outcome = outcomes[item.outcome_id]
        if outcome["required"] and outcome["status"] == "pending":
            # Only the outcome with assigned sources is constrained. Other
            # items can use a scoped search even when the request includes URLs.
            plan = outcome["itemized"]
            if plan.get("item_sources") or plan.get("one_item_per_explicit_url"):
                continue
            missing = item.field_status(plan).unanswered_fields
            for field in missing:
                priority = (not _itemized_field_qualifies(field), field["kind"] != "fact")
                groups.setdefault(priority, {}).setdefault(item.identity, []).append((item, outcome, field))
    for priority in sorted(groups):
        yield from roundrobin(*groups[priority].values())


def _field_query(subject, label):
    return f"{json.dumps(subject, ensure_ascii=False)} {label}"


def _pending_field_queries(gaps, history):
    """Offer focused searches keyed by live requirements, never by page title or URL."""
    previous = {search_query_key(query) for query in history}
    proposals = {}
    for gap in gaps:
        if gap.get("subject") and gap.get("evidence_needed"):
            query = _field_query(gap["subject"], gap["evidence_needed"])
            if len(query) <= 500 and search_query_key(query) not in previous:
                proposals[gap["gap_id"]] = query
    return proposals


def _missing_itemized_evidence_queries(items, outcomes, considered, *, facts_only=False):
    # The dispatch owner applies capacity and deduplicates final provider arguments.
    gaps = []
    for item, outcome, field in _unresolved_itemized_fields(items, outcomes):
        if outcome["itemized"].get("allow_alternative_items"):
            continue
        if facts_only and field["kind"] != "fact" or not facts_only and field.get("presentation") == "synthesis":
            continue
        gap_id = item.search_gap_id(field["id"])
        if gap_id not in considered:
            gaps.append({"gap_id": gap_id, "subject": item.presentation.title, "evidence_needed": field["label"]})
    return [{"query": query, "gap_id": key} for key, query in _pending_field_queries(gaps, ()).items()]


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
    unopened_links = _new_gap_destinations(unopened_links, origins, results=results)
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


def _alternative_destinations(indexed, retained_sources, unopened, named, outcome):
    """Balance the existing navigation window across pages. Links do not establish item ownership."""
    pools = [[link for link in links if link.label and link.url in unopened and link.url not in named]
             for origin, links in indexed.items() if origin not in retained_sources]
    # Show distinct navigation targets first. References sharing a
    # destination remain independent leads, never merged evidence.
    first, repeated = [], []
    destinations, references = set(), set()
    for link in roundrobin(*pools):
        if link.evidence_ref in references:
            continue
        references.add(link.evidence_ref)
        (repeated if link.url in destinations else first).append(link)
        destinations.add(link.url)
        if len(first) == 4:
            break
    return [{"url": link.url, "label": link.label, "outcome": outcome, "evidence_ref": link.evidence_ref}
            for link in (first + repeated)[:4]]


def _lookup_link_candidates(gaps, origins, captured, direct, indexed, unopened):
    """Round-robin across gaps. Shared destinations are leads, not proof of ownership."""
    pools = []
    for gap in gaps:
        key = gap["gap_id"]
        for origin in origins[key]:
            candidates = {**direct.get(key, {}), **captured.get(origin, {})}
            for link in indexed.get(origin, ()):
                if link.url in unopened:
                    candidates.setdefault(link.url, link.label)
            pools.append([(url, label, key) for url, label in list(candidates.items())[:6]])

    links = {}
    for url, label, key in roundrobin(*pools):
        ids = links.setdefault(url, {"url": url, "label": label, "gap_ids": []})["gap_ids"]
        if key not in ids:
            ids.append(key)
            if url in direct.get(key, {}):
                links[url].setdefault("subject_hint_ids", []).append(key)
    return links


def _missing_itemized_search_plan(
    items, outcomes, considered=(), *, listed_items=False
) -> tuple[_ItemizedSearchGap, ...]:
    """Offer a named lookup and a distinct search for other eligible items."""
    from nullion.research_item_review import open_lookup_id

    named, discovery_focus = {}, {}
    seen = set(considered)
    items = tuple(item.for_plan(plan) for item in items
                  if (plan := outcomes.get(item.outcome_id, {}).get("itemized"))
                  and (not item.review.plan or item.review.same_targets(plan)))
    shortfalls = _shortlist_shortfalls(outcomes, items)
    for item, outcome, field in _unresolved_itemized_fields(items, outcomes):
        reference = item.gap_reference(field["id"])
        gap_id = reference["gap_id"]
        requirement = {
            "outcome": item.outcome_id,
            "field": field["id"],
            "evidence_needed": field["label"],
            **({"qualifies_item": True} if _itemized_field_qualifies(field) else {}),
            **({"date_window": field["date_window"]} if field.get("date_window") else {}),
        }
        status = item.review.status
        if gap_id not in seen and field["id"] not in status.outside_window_fields:
            named[gap_id] = {
                **requirement,
                **({"slot": item.slot} if item.slot is not None else {}),
                "kind": field["kind"],
                **reference,
                "subject": item.presentation.title,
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


def _itemized_gap_tool(
    publication_tool, gaps, *, review_captured_alternatives=False, browser_only=False
):
    from nullion.llama_research_writer import lookup_submission_schema

    if browser_only:
        description = "Select unopened links or finish with retained findings."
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
            browser_only=browser_only,
        ),
    }


def _itemized_lookup_capacity(budget, route):
    # A direct browser read uses one call. Search also needs its destination read.
    tools = {"browser_read_pages"} if route == "browser" else {"web_search", "browser_read_pages"}
    reserved = budget.required_sources - budget.attempted_sources - tools
    available = budget.limits()["native_calls"] - budget.native_calls - len(reserved)
    return max(0, available // len(tools))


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


def _lookup_query_history(results):
    """Share browser and API search history with discovery without blocking retries."""
    from nullion.search_coverage import observed_source_urls
    from nullion.source_context_projection import discovery_heading

    queries = _item_queries(results)
    for row in _current_completed_receipts(results):
        if not browser_page_collection(row):
            continue
        observed = observed_source_urls(row.output, tool_name=row.tool_name)
        for doc in row.output.get("documents") or ():
            if (isinstance(doc, Mapping) and isinstance(doc.get("url"), str) and doc["url"] in observed
                    and not doc.get("reused_from") and not doc.get("error")
                    and (query := discovery_heading(doc, doc.get("document_title")))):
                queries.setdefault(query, None)
    return list(queries)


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


def _partly_answered(items):
    """Details that keep their wording but have no confirmed value. The same pages say no more about them."""
    return {item.search_gap_id(spec["id"]) for item in items for spec in partly_answered(item)}


# Each search also opens its results.
SECOND_LOOK_SEARCHES = 3


def _only_doubts_after_visit(items, outcomes, results, gaps):
    """Whether a visit to a website left only details that the writer read on an opened page and marked as partly shown.

    Such an item counts as found here, because reading on does not settle a doubt about what the page says. A condition that is
    partly shown for every item of its list still gets one opened page after the visit. An item of another day does not count, and a
    detail that no page gave, that is for other days or people, or that only a list of search results showed, stays open like any other.
    """
    from nullion.search_coverage import is_results_page, observed_source_urls

    done = [row for row in _current_completed_receipts(results) if isinstance(row.output, Mapping)]
    visit = max((at for at, row in enumerate(done) if row.tool_name == "browser_run_task" and row.output.get("goal_status") != "blocked"),
                default=None)
    if visit is None:
        return False
    shown = [item for item in items if (item.eligible or item.publishable and fits_only_in_part(item)) and not any(
        _itemized_field_qualifies(spec) and not field.confirmed and (field.outside_date_window or field.other_day)
        for spec, field in zip(item.review.plan["fields"], item.presentation.fields, strict=True))]
    found = Counter(item.outcome_id for item in shown)
    if any(plan.get("minimum", 1) > found[key] for key, row in outcomes.items()
           if row.get("required") and row.get("status") == "pending" and (plan := row.get("itemized"))):
        return False
    opened = [{url for url in observed_source_urls(row.output, tool_name=row.tool_name) if not is_results_page(url)} for row in done]
    pages = set().union(*opened)
    doubts = {}
    for item in shown:
        read = {spec["id"] for spec, field in zip(item.review.plan["fields"], item.presentation.fields, strict=True)
                if field.source_url in pages and not field.other_scope}
        doubts.update({(item.outcome_id, spec["id"], item.search_gap_id(spec["id"])): spec
                       for spec in partly_answered(item) if spec["id"] in read})
    marked = {gap_id for _, _, gap_id in doubts}
    # The count of a short list has no subject. The items above already make it up.
    if not all(gap["gap_id"] in marked for gap in gaps if gap["subject"] is not None or gap.get("source_url")):
        return False
    everywhere = Counter((outcome, field) for (outcome, field, _), spec in doubts.items() if _itemized_field_qualifies(spec))
    return (any(urls and browser_page_collection(row) for row, urls in zip(done[visit + 1:], opened[visit + 1:]))
            or not any(count == found[outcome] for (outcome, _), count in everywhere.items()))


def _second_round(items, outcomes, budget, gaps=None, results=()):
    """Whether every requested item is found, and whether that answer is final.

    One round may improve a full list: a second look at the captured text, one
    planned lookup and the rewrite. Details the writer already read and marked
    partial do not start it, because the same pages say no more.
    """
    if gaps is None:
        gaps = _missing_itemized_search_plan(items, outcomes)
    lists_only = all(row.get("itemized") for row in outcomes.values() if row["required"] and row["status"] == "pending")
    complete = bool(
        any(item.eligible for item in items)
        and lists_only
        and not _shortlist_shortfalls(outcomes, items, open_only=False)
        # A gap without a source is a requested item that nothing answers yet.
        and all(gap.get("source_url") for gap in gaps)
    )
    if not complete:
        return False, bool(gaps and lists_only) and _only_doubts_after_visit(items, outcomes, results, gaps)
    partial = _partly_answered(items)
    return True, budget.second_round_step >= ROUND_LOOKED_UP or bool(gaps) and all(gap["gap_id"] in partial for gap in gaps)


# A timetable and its price list are often linked from two pages.
LINKED_ROUNDS = 3
# The calls that let the worker use the one website, and the actions it may take there.
SITE_WORKER = "operate-site-"
SITE_WORKER_STEPS = 20
SITE_WORKER_SECONDS = 240  # The person waits for the answer. Whatever the visit has found by then goes to the writer.


def may_ask_first(turn, scope, *, itemized=False):
    """What the writer can still ask for before it writes: linked pages, a few times, one round of searches, and its one website.

    This is the only place where a gap brings more reading for a written answer, so it is written once. A list asks for
    linked pages once, before its second round has begun, and for one website at any time. The rest of that round is `_one_more_look`.
    """
    from nullion.completion_pipeline import remaining_execution_calls

    budget, looks = turn.budget, tuple(turn.state.get("extra_looks") or ())
    remaining = remaining_execution_calls({**turn.state, "work_usage": turn.usage})
    if (budget is None or budget.reason not in (None, "planned_reads_complete") or budget.past_question_limit()
            or scope.get("evidence_policy") == "retained" or scope.get("public_source_scope") == "supplied_only"
            or turn.max_iterations is not None and turn.iterations + 1 >= turn.max_iterations
            or remaining is not None and remaining <= 1):
        return ()
    # The number of linked pages is limited, not their time: a writer that knows where the answer stands is not finished.
    asks = {"link": looks.count("link") < LINKED_ROUNDS and not (itemized and (looks or budget.second_round_step)),
            # The words of a search can be private, and a search engine would see them.
            "search": not itemized and "search" not in looks and not budget.second_round_over() and _only_public_results(turn.results),
            "site": "site" not in looks and any(_operate_named_site(
                {**turn.state, "tool_results": turn.results, "tool_registry": turn.registry}, turn.checkpoint.outcomes, wanted=True, page=page)
                for page in ("", *_opened_sites(turn.results)))}
    return tuple(ask for ask, open_ in asks.items() if open_)


def ask_first(turn, urls, queries, budget, *, site="", page="", wanted=True, saved=False, outcomes=None):
    """Read what the writer asked for, all in one step. If nothing can be read, it doesn't get to ask for that again.

    ``site`` is the part that only the website can show, and ``page`` an opened page of the website that the writer means. If the pages already read have places for it (``saved``),
    the writer sees those first, and the website is used only if it still misses the part then.
    If the person did not ask for what is missing (not ``wanted``), nothing more is read and the answer is written from the pages.
    """
    looks = tuple(turn.get("extra_looks") or ())
    if not wanted:
        return {"extra_looks": (*looks, *("link",) * LINKED_ROUNDS, "search", "site"), **({"missing_part": ""} if turn.get("missing_part") else {})}
    # The places of an earlier part are shown once.
    seen = {"missing_part": ""} if turn.get("missing_part") else {}
    asked = (*(("link",) if urls else ()), *(("search",) if queries else ()))
    if asked and (step := _read_open_parts(turn, urls, queries, budget)):
        return {**step, **seen, "extra_looks": (*looks, *asked)}
    if site and saved and "saved" not in looks:
        return {"extra_looks": (*looks, "saved"), "missing_part": site}
    if site and (step := _operate_named_site(turn, outcomes, wanted=True, part=site, page=page)):
        logging.getLogger(__name__).warning("browser worker takes over reason=%s", step["pending_tool_batch"][0]["id"].split("-")[2])
        return {**step, **seen, "extra_looks": (*looks, "site")}
    return {"extra_looks": (*looks, *("link",) * (LINKED_ROUNDS if urls else 0), *(("search",) if queries else ()),
                            *(("site",) if site else ())), **seen}


def _one_more_look(turn, outcomes, budget, *, items, unopened):
    """The one next step for a detail of a list that is still open when the planned reads are over."""
    if budget.reason not in (None, "planned_reads_complete"):
        return None
    again = bool(budget.second_round_step)
    if again and not turn.get("extra_looks"):
        return None
    # Items that already fit go out without the worker, which can take minutes. If each one fits only in part, such as a
    # price for other days, or nothing fits, the pages said all they show without a choice made there.
    unmet = _unmet_pages(turn, items, outcomes)
    if (unmet or not items) and (step := _operate_named_site(turn, outcomes, unmet=unmet)):
        return step
    return None if again else _second_look(turn, items, outcomes, unopened, budget)


def _unmet_pages(turn, items, outcomes):
    """The pages that show no more than a part of what an open list is asked for: what fits only in part, or nothing at all.

    A list without a condition of the user can't be empty because of a choice made on a website.
    """
    if items:
        return [item.presentation.source_url for item in items] if all(map(fits_only_in_part, items)) else []
    if not any(_open_itemized_shortlist(plan) and any(map(_itemized_field_qualifies, plan["fields"]))
               for row in outcomes.values() if row["status"] != "verified" and (plan := row.get("itemized"))):
        return []
    return [page["page_url"] for row in turn["tool_results"] if browser_page_collection(row)
            for page in row.output.get("pages") or () if page.get("status") == "completed" and page.get("page_url")]


def _opened_sites(results):
    """One opened page of every website that was read. A page of search results is none."""
    from nullion.evidence_alignment import publisher_key
    from nullion.search_coverage import is_results_page

    opened = [page["page_url"] for row in results if browser_page_collection(row) for page in row.output.get("pages") or ()
              if page.get("status") == "completed" and page.get("page_url") and not is_results_page(page["page_url"])]
    return tuple({publisher_key(url): url for url in reversed(opened)}.values())


def _site_of_pages(pages, named=()):
    """The website that most of these pages belong to. If the user named websites, only one of those counts."""
    from nullion.evidence_alignment import publisher_key
    from nullion.search_coverage import is_results_page

    allowed = set(map(publisher_key, named))
    pages = [url for url in pages if url and not is_results_page(url) and (not named or publisher_key(url) in allowed)]
    most = Counter(map(publisher_key, pages)).most_common(1)
    return next((urljoin(url, "/") for url in pages if publisher_key(url) == most[0][0]), None) if most else None


def _only_public_results(results):
    """Whether nothing in this turn came from an account, a file, memory or an earlier chat."""
    from nullion.retained_work_context import INSPECT_TOOL, inspection_uses_only
    from nullion.turn_context_policy import _DIRECT_PUBLIC_READ_CAPABILITY_TAGS, _exact_scope_tools_for_capability

    names = {row.tool_name for row in results}
    # A skill is no source either. What an own one says is kept out of the search words by `_saved_details`.
    public = {"request_tool_scope", "browser_read_pages", "web_search", "web_fetch", "code_mode", SKILL_TOOL}
    public = public.union(*(_exact_scope_tools_for_capability(tag, names) for tag in _DIRECT_PUBLIC_READ_CAPABILITY_TAGS))
    read = {row.invocation_id for row in results if row.tool_name in public}
    # Looking into a page again is as public as the page. An earlier chat's evidence is not from this turn.
    return all(row.tool_name in public or row.tool_name == INSPECT_TOOL and isinstance(row.output, dict)
               and inspection_uses_only(row.output, read) for row in results)


def _read_open_parts(turn, urls, queries, budget):
    """One read of these linked pages and searches. The results of a search are opened like those of a planned one."""
    from nullion.plugins.browser_plugin.browser_config import browser_search_page

    results = turn["tool_results"]
    fresh = _new_gap_destinations(linked := dict.fromkeys(urls), _current_read_targets(results), results=results)
    pages, searches = [url for url in linked if url in fresh], []
    if queries and _only_public_results(results):  # The words can be private, and a search engine would see them.
        request, saved = _public_read_request(turn), _saved_details(turn)
        searches = [page for query in dict.fromkeys(queries) if not _repeats_saved_details(query, request, **saved)
            and (page := browser_search_page(query))]
    # The form of the writer limits how many it can name, and the budget how many are read.
    reads = _public_destination_batches([*pages, *searches], turn["tool_registry"], budget, results=results)
    if not reads:
        return None
    updates = {}
    _bind_source_reads(updates, reads)
    if not updates["public_search_pages"]:
        updates["public_read_batch"] = ("linked", updates["public_read_batch"][1])
    return updates


def _second_look(turn, items, outcomes, unopened, budget):
    """One more read for a detail that the planned pages left open, as the state of a planned read.

    It counts when no item has the detail, or when the user named the items. One gap in a longer list is only
    named, so that answer stays fast. An item's own unread page comes first, then a search for what is open.
    No page can confirm a limit that the plan could not read.
    """
    from nullion.plan_repair import LOST_LIMITS
    from nullion.plugins.browser_plugin.browser_config import browser_search_page
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    if (budget.reason != "planned_reads_complete"
            or any(row.get(key) for row in outcomes.values() for key in LOST_LIMITS)):
        return None
    named = {key for key, row in outcomes.items() if (row.get("itemized") or {}).get("requested_subjects")}
    missing = [(item, field) for item, _, field in _unresolved_itemized_fields(items, outcomes)
               if field.get("presentation") != "synthesis"
               and field["id"] not in item.review.status.outside_window_fields]
    partial = _partly_answered(items)
    missing = [(item, field) for item, field in missing if item.search_gap_id(field["id"]) not in partial]
    count = Counter((item.outcome_id, field["id"]) for item, field in missing)
    shown = Counter(item.outcome_id for item in items)
    missing = [(item, field) for item, field in missing
               if item.outcome_id in named or count[item.outcome_id, field["id"]] == shown[item.outcome_id]]
    labels = {}
    for item, field in missing:
        labels.setdefault(item.identity, (item, []))[1].extend([field["label"]] if field["kind"] == "fact" else [])
    request, saved = _public_read_request(turn), _saved_details(turn)

    def query(outcome, subject, wanted):
        # A name alone can mean something else. The kind of thing that was asked for says what it is, and often where.
        # Without it the search is still worth something, if only the kind makes it repeat a saved detail.
        kind = [field["label"] for field in outcomes[outcome]["itemized"]["fields"] if field.get("requested_kind")]
        wanted = tuple(wanted)
        return next((text for words in (kind, ()) if not _repeats_saved_details(
            text := " ".join((subject, *words, *wanted)), request, **saved)), None)

    own, queries = [], []
    for item, wanted in labels.values():
        if page := next((url for url in item.linked_destinations if url in unopened), None):
            own.append(page)
        else:
            queries.append(query(item.outcome_id, item.presentation.title, wanted))
    # A named subject without any record lacks every detail.
    queries += [query(gap["outcome"], gap["subject"], (
        field["label"] for field in outcomes[gap["outcome"]]["itemized"]["fields"]
        if field["kind"] == "fact" and field.get("required", True)
        and field.get("presentation") not in {"item_identity", "synthesis"}))
        for gap in _missing_itemized_search_plan(items, outcomes) if gap["subject"] and "source_url" not in gap]
    queries = list(dict.fromkeys(filter(None, queries)))
    searches = [page for text in queries[:SECOND_LOOK_SEARCHES] if (page := browser_search_page(text))]
    read = _public_destination_batch(dict.fromkeys((*own, *searches)), turn["tool_registry"], budget,
                                     max_pages=MAX_PAGE_READ_BATCH, results=turn["tool_results"])
    if not read:
        return None
    updates = {}
    if searches:
        _bind_source_reads(updates, [read])
    else:
        updates.update(public_read_batch=("linked", (read["id"],)), public_search_pages=())
    _focus_read(read, [row for row in outcomes.values() if row.get("itemized")])
    return {**updates, "pending_tool_batch": [read]}


# A visit that ends at one stuck control brings nothing, although the page shows results.
_SETTING_LEFT = ("If one setting of a search can't be changed, such as the number of people, read the results it shows anyway "
                 "and say exactly which setting differs from what is asked. "
                 "Dates are not such a setting: if they can't be set, report no price or availability.\n\n")
# Opening one page is a few model calls for the worker and a part of one read for the code, which opens all of them at once.
_LIST_ONLY = ("If the website answers with a list of several results, finish at that list: report each fitting result with its name and the "
              "details that the list shows. Don't open the results one by one, because their pages are read after your visit. "
              "Only if the results have no links of their own, or the list shows none of the details asked for, open the best one or two.\n\n")
ENTRIES_OF_VISIT = 6


def _entries_of_visit(turn, completed, budget):
    """Open the results that a website visit listed, all at once, if the list left something open.

    Setting up a search takes a worker. Its results need none: their addresses already carry the dates and other choices.
    """
    metadata = turn.get("invocation_metadata") or {}
    visit = next((row.output for row in completed if row.tool_name == "browser_run_task" and isinstance(row.output, Mapping)
                  and str(metadata.get(row.invocation_id, {}).get("tool_use_id") or "").startswith(SITE_WORKER)), None)
    if budget is None or visit is None or visit.get("goal_status") == "answered":
        return None
    rows = [row for row in visit.get("observations") or () if isinstance(row, Mapping)]
    own = list(dict.fromkeys(row["own_url"] for row in rows if isinstance(row.get("own_url"), str)))
    place = lambda url: urlparse(url)[1:3]
    # The worker may have opened one of them. Entries that differ only behind the "?" are told apart by their whole address.
    seen, alike = {row.get("source_url") for row in rows}, Counter(map(place, own))
    opened = {place(url) for url in seen if isinstance(url, str)}
    fresh = [url for url in own if url not in seen and not (alike[place(url)] == 1 and place(url) in opened)]
    return _public_destination_batch(fresh, turn["tool_registry"], budget, max_pages=ENTRIES_OF_VISIT, results=turn["tool_results"])


def _operate_named_site(turn, outcomes, *, wanted=False, part="", page="", unmet=()):
    """Let the browser worker use the one website, once, when reading its pages left the request open.

    The address of a site's own search can be out of date, or the answer stands behind a form that a read cannot fill in.
    Only the writer knows whether an opened site can still hold what is missing, so it has to have ``wanted`` it. With several
    sites it also names a ``page`` of the one it means. If the request names websites, only one of those can be meant.
    The worker then looks only for the ``part`` that the writer named, not for the whole request again. A part or a goal with a
    saved detail of the person that the request lacks, such as a house number, never reaches the website. ``unmet`` pages
    show no more than a part of what is asked, so the website that most of them belong to is asked if there is no other reason for a visit.
    The scope and the worker's task go out together, like any planned read: what the worker brings,
    also after a failure, goes to the writer beside the pages, and no model plans it a second time.
    """
    from nullion.evidence_alignment import one_publisher, publisher_key
    from nullion.request_outcomes import _reused_observation

    results = turn["tool_results"]
    named = set(_named_site_pages(_publication_scope(results) or {}))
    read = {page.get("requested_url"): page.get("status") for row in results if browser_page_collection(row)
            for page in row.output.get("pages") or () if page.get("requested_url") in named}
    names = getattr(turn["tool_registry"], "_delegate_tool_names", set)()
    metadata = turn.get("invocation_metadata") or {}
    # A receipt can have an id of its own. The id of its call stands in the metadata.
    # A visit for an earlier answer, brought along from there, is not the one of this request.
    own = [row for row in results if not _reused_observation(row)]
    calls = {str(metadata.get(row.invocation_id, {}).get("tool_use_id") or row.invocation_id) for row in own}
    if ("browser_run_task" not in names or any(row.tool_name == "browser_run_task" for row in own)
            or any(call.startswith(SITE_WORKER) for call in calls)):
        return None
    plan = next((arguments for row in reversed(results) if row.tool_name == "request_tool_scope" and row.status == "completed"
                 and (arguments := metadata.get(row.invocation_id, {}).get("arguments"))), None)
    # A plan that asked for the worker had its pages read first.
    asked = "browser_run_task" in ((plan or {}).get("required_tool_names") or ()) and not (
        _publication_scope(results) or {}).get("tracking_question_deferred")
    left, site = _why_one_site_is_left(turn)
    if wanted and page:
        asked_for = set(map(publisher_key, _named_sites(turn)))
        if publisher_key(page) in (asked_for or set(map(publisher_key, _opened_sites(results)))) and _worker_start(turn, page):
            left, site = "chosen", page
    failed = read and "completed" not in read.values()
    if failed and not site and one_publisher(read):
        site = urljoin(next(iter(read)), "/")
    why = "planned" if asked else "failed" if failed else (wanted or unmet and site) and left
    if unmet and not why:
        why, site = "unmet", _site_of_pages(unmet, [*_named_sites(turn), *_named_site_pages(_publication_scope(results) or {})])
        if not site or not _worker_start(turn, site):
            return None  # The worker would have to choose a website, or it could not start on this one.
    # Only the user or the plan sends the worker to a website after private reads.
    if not why or not asked and not _named_sites(turn) and not _only_public_results(results):
        return None
    saved = _saved_details(turn)
    private = lambda text: _repeats_saved_details(text, _public_read_request(turn), **saved)
    values = [text for row in outcomes.values() if row["required"] and row["status"] != "verified"
              and not private(text := str(row.get("description") or "")[:200])]
    if (not plan or not any(values) or plan.get("browser_action_confirmation")
            or any(row.get("kind") == "action" for row in outcomes.values())):
        return None  # An action on the site is never planned a second time.
    if part and private(part):
        part = ""
    values = [part] if part else list(filter(None, values))[:8]
    calls = [("request_tool_scope", {**plan, "site_values": values})]
    if start := site and _worker_start(turn, site):  # Otherwise the model chooses where the worker starts.
        calls.append(("browser_run_task", {
            "task": _SETTING_LEFT + _LIST_ONLY + "Find on this website:\n- " + "\n- ".join(values), "url": start,
            "execution_kind": "adaptive_interaction", "max_steps": SITE_WORKER_STEPS,
            "interaction_reason": "The pages that were read on this website leave this open."}))
    batch = [{"type": "tool_use", "id": f"{SITE_WORKER}{why}-{uuid4().hex}", "name": name, "input": given} for name, given in calls]
    return {"public_search_pages": (), "pending_tool_batch": batch,
            "public_read_batch": ("linked", tuple(call["id"] for call in batch)) if start else None}


def _named_sites(turn):
    """The addresses that the request itself names."""
    from nullion.task_frames import extract_url_target

    return [target.value for token in _public_read_request(turn).split() if (target := extract_url_target(token))]


def _why_one_site_is_left(turn):
    """Why what is missing may still be on the one website that the request names or its plan holds ready, and its address.

    A page of it opened, or the plan holds it ready and no page of it was tried. A site that refused or sent the read
    elsewhere stays out. Several planned sites are places to look, unless only one of them is left: every page that was
    tried is on it, or the others were all tried and failed, or every search hit that was opened led there. A hit that
    nobody opened doesn't count. An address with a path is a page to read, so it names no site. If the request names
    several sites, the reason comes without an address, because the choice between them isn't made here.
    """
    from nullion.evidence_alignment import one_publisher, publisher_key
    from nullion.search_coverage import is_results_page

    results = turn["tool_results"]
    named = _named_sites(turn)
    scope = _publication_scope(results) or {}
    planned = [url for key in ("backup_public_pages", "named_site_search_pages") for url in scope.get(key) or () if isinstance(url, str)]
    places = [url for url in named if not ((address := urlparse(url)).path.strip("/") or address.query)] if named else planned
    sites, one = {publisher_key(url) for url in places} - {None, ""}, one_publisher(places)
    pages, engines = [], set()
    for page in (page for row in results if browser_page_collection(row) for page in row.output.get("pages") or ()):
        if address := page.get("page_url") or page.get("requested_url"):
            if is_results_page(address):
                engines.add(publisher_key(address))
            else:
                pages.append(page)
    opened = {publisher_key(page["page_url"]) for page in pages if page.get("status") == "completed" and page.get("page_url")}
    shown = {publisher_key(page.get("page_url") or page["requested_url"]) for page in pages}
    tried = shown | {publisher_key(page["requested_url"]) for page in pages if page.get("requested_url")}
    if one and sites and not sites & tried and sites <= {publisher_key(url) for url in planned}:
        return "untried", urljoin(places[0], "/")
    site = next((urljoin(url, "/") for url in places if publisher_key(url) in opened and (one or not named)), None)
    if sites & opened and (named or one or len(shown) == 1):
        return "opened", site
    if named or not sites <= tried:
        return None, None
    # A hit can stay on an address of the search engine, which says nothing about where it led.
    found = {publisher_key(page["page_url"]) for page in pages
             if page.get("page_url") and page.get("requested_url") not in planned} - engines
    # A hit on another site can hold the rest just as well.
    if len(sites & opened) == 1 and found <= sites:
        return "others_failed", site
    if engines and len(found) == 1 and found <= sites & opened:
        return "search_led", next(urljoin(url, "/") for url in places if publisher_key(url) in found)
    return None, None


def _worker_start(turn, site):
    """An observed page of this website, never a document: one that was read, the site's own address, or the shortest link to it.

    The browser tool accepts only an observed address. One that does something when it opens, such as signing out, is
    never a start. If none is left, nothing is started.
    """
    from mimetypes import guess_type

    from nullion.evidence_alignment import same_publisher
    from nullion.plugins.browser_plugin.browser_reads import observed_interaction_url
    from nullion.plugins.browser_plugin.press_guard import acting_address
    from nullion.search_coverage import discovered_source_rows

    results = turn["tool_results"]
    completed = [row for row in results if row.status == "completed" and isinstance(row.output, Mapping)]
    documents = [doc for row in completed for doc in row.output.get("documents") or () if isinstance(doc, Mapping)]
    links = [link.get("url") for doc in documents for link in doc.get("links") or () if isinstance(link, Mapping)]
    links += [hit.get("url") for row in completed for hit in discovered_source_rows(row.output) or () if isinstance(hit, Mapping)]
    ends = {doc.get("url") for doc in documents if doc.get("pdf_pages")}
    shortest = sorted((url for url in links if isinstance(url, str)), key=lambda url: (urlparse(url).path.count("/"), len(url)))
    request = (turn.get("tool_flow_context") or {}).get("current_user_request") or turn.get("user_message")
    chosen = [site] if urlparse(site).path.strip("/") else []  # A page that the writer named comes first.
    return next((url for url in dict.fromkeys([*chosen, *(doc.get("url") for doc in documents), site, *shortest])
                 if url and url not in ends and same_publisher(site, url) and not acting_address(url)
                 and (guess_type(urlparse(url).path)[0] or "text/").startswith("text/")
                 and observed_interaction_url(url, request=request, results=results)), None)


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
    # Item identity, title and field of each link lookup that finished.
    links_looked_up: frozenset = frozenset()


class _ItemizedPublicationState(TypedDict):
    submission: Mapping
    unopened_links: set
    listing_candidates: NotRequired[Iterable[Mapping]]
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
    stalled_gaps: NotRequired[tuple[str, ...]]
    continuation: NotRequired[_ItemizedContinuation]
    preferred_attempted: NotRequired[bool]
    alternate_read_selected: NotRequired[bool]
    publication: NotRequired[_ItemizedPublicationDecision]
    replan: NotRequired[bool]
    search_only: NotRequired[bool]
    list_complete: NotRequired[bool]
    settled: NotRequired[bool]
    planned: NotRequired[bool]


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
         or context.lookup_route == "browser" and turn.get("itemized_fact_read_ids"))
        and not presented
        and not considered
        and not targets
        and any(gap["subject"] is None for gap in gaps)
    )
    # A review can expose a new capture without resolving any field.
    # Offer lookup-only planning once for that unchanged set of requirements.
    # An undispatched query can still resolve a stalled count.
    stalled = ()
    exhausted = False
    if retained and gaps and not progressed and not unattempted_subject:
        ids = tuple(gap["gap_id"] for gap in gaps)
        repeated = set(ids).issubset(turn.get("itemized_stalled_gaps", ()))
        looked_up = not unused_lookup and bool(targets or turn.get("itemized_fact_read_ids"))
        if repeated or looked_up or turn.get("itemized_fact_read_ids") or context.reviewing_candidates and presented:
            stalled = ids
            # A browser batch may expose new fields for the same outcome.
            # Do not retire a sibling that was never in its lookup plan.
            attempted = set(considered)
            attempted.update(g["gap_id"] for g in turn.get("itemized_dispatched_gaps", ()))
            # Count shortfalls still follow the existing no-progress rule.
            # A remaining count does not justify retrying a failed field.
            eligible = _eligible_item_counts(items)
            exhausted = repeated or (looked_up and all(
                gap["gap_id"] in attempted if gap["subject"] is not None else gap["outcome"] in eligible
                for gap in gaps
            ))
    useful = bool(
        progressed or checked or unattempted_subject or not surplus and (first or presented or unused_lookup)
    )
    # A successful read retires its planning packet. The writer can still
    # propose an independent query against a live requirement by outcome ID.
    # Deduplication and binding belong to the selector, not the progress check.
    allow = not blocked and context.lookup_route == "search" and (
        useful or bool(gaps and state["submission"].get("search_queries"))
    )
    # Retain missing fields for direct proposals and review. A fixed set of
    # documents alone does not ask the browser to discover other sources.
    from nullion.tool_repair_contract import recent_native_steps

    receipt, _ = next(recent_native_steps(results), (None, None))
    fixed_read = (context.lookup_route == "browser" and receipt and browser_page_collection(receipt)
                  and state["scope"].get("public_source_scope") != "listed_items"
                  and not any(plan.get("allow_alternative_items") or plan.get("requested_subjects")
                              for gap in gaps if (plan := state["outcomes"][gap["outcome"]].get("itemized"))))
    complete, settled = _second_round(items, state["outcomes"], state.get("budget"), gaps, results)
    planned = complete and state["budget"].second_round_step >= ROUND_PLANNED
    can_replan = (
        useful
        and not (settled or planned)
        and not fixed_read
        and context.has_iteration
        and remaining_execution_calls(turn) not in (0, 1)
        and not (blocked and context.lookup_route == "search")
    )
    return {
        "publication": _ItemizedPublicationDecision(
            gaps, presented, progressed, context.reviewing_candidates, can_replan, turn, context.lookup_route
        ),
        "exhausted": exhausted,
        "list_complete": complete,
        "settled": settled,
        "planned": planned,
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


def _named_unopened_pages(targets, results, unopened):
    """Each item with the unread page behind a captured link whose whole text is its title.

    No model checks these links, so a label that only mentions the item is never opened.
    A page belongs to one item. The title only chooses what to read, never whose fact it is.
    """
    from nullion.evidence_alignment import title_key
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.request_outcomes import _listing_link_records

    pages, owners = {}, {}
    for result in results:
        for _, row in _listing_link_records(result) if browser_page_collection(result) else ():
            if (url := row["url"]) in unopened and BrowserPolicy().is_allowed(url):
                pages.setdefault(title_key(str(row.get("text") or "")), url)
    for item, field in targets:
        title = title_key(item.presentation.title)
        url = pages.get(title) if title and field["kind"] == "fact" else None
        if url and owners.setdefault(url, item) is item:
            yield item, field, url


def _itemized_preference_node(state: _ItemizedPublicationState):
    if (state["selected"] or state.get("settled") or state.get("planned") or state.get("preferred_attempted")
            or "continuation" not in state):
        return {}
    context = state["continuation"]
    if not context.lookup_route:
        return {}
    items, outcomes = state["verified_items"], state["outcomes"]
    request = state["search_options"]["request"]
    from itertools import islice
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    decision = state["publication"]
    capacity = _itemized_lookup_capacity(state["budget"], context.lookup_route)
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
    targets = _preferred_item_details(items, outcomes, context.ranking_reviews,
                                      looked_up=context.links_looked_up, own_pages=context.lookup_route == "browser")
    if context.lookup_route == "browser":
        # The writer already chose among the captured links, and link_lookup finds those on a
        # named site. Only a fact can still be on an item's own unread page.
        completed = _current_completed_receipts(state["results"])
        unopened = _new_gap_destinations(state["unopened_links"], _current_read_targets(completed), results=completed)
        found = tuple(_named_unopened_pages(targets, completed, unopened))
        # The pages are known, so no model call has to choose them.
        read = _public_destination_batch(dict.fromkeys(row[2] for row in found), state["registry"], state["budget"],
                                         max_pages=MAX_PAGE_READ_BATCH, results=state["results"])
        requested = {page["url"] for page in read["input"]["pages"]} if read else ()
        targets = [(item, field) for item, field, url in found if url in requested]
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
        for item, field in targets
    )
    if not gaps:
        return {}
    follow_up = {"publication": replace(decision, gaps=gaps), "preferred_attempted": True}
    if context.lookup_route == "browser":
        return {**follow_up, "selected": (read, {}), "dispatched": gaps}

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

    if state.get("settled"):
        return {"selected": None}
    decision = state.get("publication")
    submission = state["submission"]
    # An unchanged count cannot distinguish a new destination from a repeat.
    # Only dispatch explicitly proposed links still in the unopened set.
    outcomes, registry, budget = state["outcomes"], state["registry"], state["budget"]
    items = tuple(state["verified_items"] or state.get("default_items", ()))
    unopened = state["unopened_links"]
    if unopened:
        unopened = _new_gap_destinations(unopened, _current_read_targets(state["results"]), results=state["results"])
    stalled_read = decision and state.get("exhausted") and decision.turn.get("itemized_fact_read_ids")
    if unopened and stalled_read:
        # After stalled review only a captured, still unattempted lead can
        # justify another read. A proposed URL alone is insufficient.
        unopened = set(unopened).intersection(_unattempted_public_listing_links(state["results"], {}))
    calendars = (tuple(_calendar_destinations(items, outcomes, unopened, state["results"]))
                 if unopened and not state.get("exhausted") else ())
    selected = _selected_public_destination_checks(submission, unopened, outcomes, registry, budget,
                                                   calendars=calendars, results=state["results"])
    if not selected:
        options = state.get("search_options", {"allow_search": False})
        if stalled_read and options.get("presented_gaps"):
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
            capacity=_itemized_lookup_capacity(budget, "search"),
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
        # The capture inventory already carries native identity, rank and link role.
        # Only an open count shortfall can consume unattributed listing leads.
        if (not items and decision and not decision.turn.get("itemized_follow_up_started")
                and "browser_read_pages" in (state["scope"].get("selected_tool_names") or ())
                and state["scope"].get("public_source_scope") != "supplied_only"
                and (open_slots := _shortlist_shortfalls(outcomes, items).total())):
            destinations.update(_listing_destinations(
                (row for row in state.get("listing_candidates", ()) if row["url"] in unopened),
                (dict(outcomes[key], id=key) for key in _shortlist_shortfalls(outcomes, items)),
                slots=_shortlist_shortfalls(outcomes, items),
            ))
            slots = open_slots
        else:
            slots = _shortlist_shortfalls(outcomes, items, open_only=False).total() if destinations else 0
        if destinations:
            selected = _public_destination_batch(
                destinations, registry, budget, max_pages=min(MAX_PAGE_READ_BATCH, max(2, slots)), results=state["results"]
            )
    return {"selected": (selected, {}) if selected else None, "unopened_links": unopened}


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
            return _planned_itemized_fact_read(turn, _itemized_search_batch(turn, results), workflow, page_limit=remaining)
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

    if (decision := state.get("publication")) is None or state["selected"] or state.get("settled"):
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
    # A browser-only route cannot execute a text search. Give the planner one
    # opportunity to select a destination for the reviewed IDs before spending
    # the remaining reads on unrelated links from the previous page.
    replan = _publication_route(state) == "replan"
    if read is None and replan and decision.lookup_route == "browser":
        return {"replan": True}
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
    return {"replan": True} if replan else {}


def _publication_route(state: _ItemizedPublicationState) -> Literal["replan", "stop"]:
    decision = state.get("publication")
    if (
        state.get("exhausted")
        or not decision
        or state["selected"] is not None
        or not decision.gaps
        or not decision.can_replan
        or not decision.lookup_route
        or not _itemized_lookup_capacity(state["budget"], decision.lookup_route)
    ):
        return "stop"
    # Reconsider only changed requirements or an unused source. A previous
    # read ID is evidence of an attempt, never an independent lead.
    presented = {gap["gap_id"] for gap in decision.presented_gaps}
    new_evidence_gap = (decision.progressed or decision.lookup_route == "browser") and any(
        gap["gap_id"] not in presented for gap in decision.gaps
    )
    # The selector has already tried the actionable links. Unrelated
    # inventory cannot justify another plan for the same requirement IDs.
    if not presented or new_evidence_gap:
        return "replan"
    if decision.lookup_route == "search" and decision.reviewing_candidates and any(
        gap["subject"] is None and gap["gap_id"] in presented for gap in decision.gaps
    ):
        return "replan"
    return "stop"


def _itemized_replan_node(state: _ItemizedPublicationState):
    decision = state["publication"]
    if decision.lookup_route == "browser":
        return {"replan": True, "search_only": True}
    # A targeted read was just reviewed by the writer. If it contributed
    # nothing and only named details remain, plan against those gaps alone.
    if (
        decision.turn.get("itemized_fact_read_ids")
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


@dataclass(frozen=True, slots=True)
class _ItemizedSearchBatch:
    matched: bool = False
    completed: ToolResult | None = None
    denied: frozenset[int | None] = frozenset()
    empty: bool = False

    @property
    def settled(self):
        return self.completed is not None or self.empty


def _itemized_search_batch(turn, receipts):
    """Assign a search response to its dispatch once for all continuations."""
    from nullion.public_search_batch import blocked_search_indexes, empty_search_queries
    from nullion.request_outcomes import _reused_observation

    search_id = turn.get("itemized_fact_search_id")
    if not search_id:
        return _ItemizedSearchBatch()
    metadata = turn.get("invocation_metadata") or {}
    matches = [row for row in receipts if row.tool_name == "web_search"
               and metadata.get(row.invocation_id, {}).get("tool_use_id") == search_id]
    completed = next((row for row in _current_completed_receipts(matches)
                      if isinstance(row.output, Mapping) and row.output.get("result_kind") == "public_search_results"), None)
    empty = any(empty_search_queries(row) for row in matches if not _reused_observation(row))
    return _ItemizedSearchBatch(bool(matches), completed, blocked_search_indexes(matches), empty)


def _pending_lookup_gaps(gaps, dispatched):
    """Retain every untouched field and keep open counts until reviewed."""
    return tuple(gap for gap in gaps if gap["subject"] is None or gap["gap_id"] not in dispatched)


def _blocked_lookup_plan(turn, denied):
    """Restore denied lookup targets only for a permitted browser decision."""
    if not denied:
        return ()
    scope = _publication_scope(turn["tool_results"], registry=turn.get("tool_registry"))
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


def _itemized_page_transition(turn, receipts, workflow):
    """Pass remaining targets through one authorized replacement or back to review."""
    from nullion.request_outcomes import _reused_observation

    waiting = turn.get("itemized_review_after_read") and turn.get("itemized_search_plan")
    ids = turn.get("itemized_fact_read_ids") or ()
    metadata = turn.get("invocation_metadata") or {}
    pages = [
        row for row in receipts if browser_page_collection(row)
        and (not waiting or metadata.get(row.invocation_id, {}).get("tool_use_id") in ids)
        and not _reused_observation(row)
    ]
    if pages and (alternate := _planned_empty_comparison_source_read(turn, pages, workflow)):
        return {"pending_tool_batch": [alternate], "itemized_alternate_read_attempted": True,
                "itemized_fact_read_ids": (alternate["id"],), "itemized_review_after_read": bool(waiting)}
    if waiting and (_current_completed_receipts(pages) or any(map(_uncaptured_destination_batch, pages))):
        return {"itemized_lookup_requested": True}
    return {}


def _settle_lookup(turn, *, read_id, denied: Collection[int | None] = (), settled_search=False,
                   recovery_workflow=None) -> _AgentTurnGraphState:
    """Apply the observed search outcome to pending requirement IDs."""
    updates: _AgentTurnGraphState = {}
    # A selected read suspends one known lookup until review. Mixed
    # receipts cannot say which other queries had no useful hits.
    attempted = turn.get("itemized_dispatched_gaps") or ()
    if read_id:
        ids = {gap["gap_id"] for gap in attempted}
        if len(ids) == 1:
            updates["itemized_search_plan"] = tuple(
                gap for gap in turn.get("itemized_search_plan") or () if gap["gap_id"] not in ids
            )
    # An empty or already-read search still leaves undispatched targets.
    # Passing pages to review consumes the offer for this step instead.
    if settled_search and not read_id and not denied and turn.get("itemized_search_plan"):
        updates["itemized_lookup_requested"] = True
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
            itemized_lookup_requested=not read_id,
            itemized_dispatched_gaps=tuple(
                gap for i, gap in enumerate(attempted) if read_id and None not in denied and i not in denied
            ),
            itemized_fact_search_id=None,
            itemized_fact_search_targets={},
            itemized_fact_read_ids=(),
            completion_recovery_pending=True,
        )
    if read_id:
        updates.update(itemized_fact_read_ids=(read_id,), itemized_review_after_read=True)
    return updates


def _bind_planned_reads(updates, receipts, batch, *, supplied=False):
    """Own acquisition by granted scope and call ID. Only publication evaluates coverage."""
    scope = _publication_scope(receipts)
    if (_plans_new_public_reads(scope)
            and set(scope.get("selected_tool_names") or ()) <= {"browser_read_pages", "web_search"}
            and not supplied):
        updates["public_read_batch"] = ("sources", tuple(call["id"] for call in batch))
        updates["public_item_pages"] = ()
        updates["public_reads_stay_open"] = False
        # Only runtime-generated searches can be moved between engines.
        if not (scope.get("initial_public_pages") or scope.get("public_source_scope")):
            from nullion.plugins.browser_plugin.browser_config import configured_search_term

            updates["public_search_pages"] = tuple(
                page["url"] for call in batch for page in call.get("input", {}).get("pages", ())
                if configured_search_term(page["url"])
            )
    return {**updates, "pending_tool_batch": batch}


def _search_leads(row):
    """A search's results. A failed one can still carry links it could not describe."""
    output = row.output if isinstance(row.output, Mapping) else {}
    return any(part.get(key) for part in (output, *(output.get("query_outcomes") or ())) if isinstance(part, Mapping)
               for key in ("results", "candidates"))


def _nothing_found(turn, receipts, workflow, searches):
    """Whether no search answered, no other evidence exists, and every part of the request needed the search."""
    from nullion.search_coverage import searches_unanswered

    results = turn.get("tool_results") or receipts
    required = [row for row in workflow.outcomes.values() if row["required"]] if workflow else []
    return bool(
        (searches or (_publication_scope(results) or {}).get("initial_public_search"))
        and (len(required) < 2 or len({bool(row.get("itemized")) for row in required}) == 1)
        and all(row.tool_name in {"request_tool_scope", SKILL_TOOL} or browser_page_collection(row)
                or row.status == "failed" and not _search_leads(row)
                for row in results)
        and searches_unanswered([row.output for row in results if browser_page_collection(row)]))


def _search_left_open(turn, results, workflow):
    """Whether a planned search stayed without results that could be read, at every engine that was asked."""
    from nullion.plugins.browser_plugin.browser_config import configured_search_term
    from nullion.search_coverage import browser_search_hits, requested_addresses

    rows = [row for row in results if browser_page_collection(row)]
    asked = {url: query for url in _read_addresses_of(rows) if url and (query := configured_search_term(url))}
    shown = {requested_addresses(row.output).get(hit["source_page_url"], hit["source_page_url"])
             for row in _current_completed_receipts(rows)
             for hit in browser_search_hits(row.output, include_directories=False)}
    lost = _searches_with_unread_results({**turn, "public_search_pages": tuple(asked), "tool_results": results}, (), workflow)[1]
    return not shown or bool(lost) and not set(asked.values()) <= {asked.get(url) for url in shown - lost}


def _only_a_site_answered(turn, receipts, budget, workflow=None):
    """Whether one of the plan's searches brought nothing readable, but a page the plan named links on to its own site.

    A home page rarely holds the answer itself. The planned reads are over then, not the research: the model
    chooses which of the links to open, within the same limits. Links that were already followed had their turn.
    """
    from nullion.agent_turn.destinations import _destination_key
    from nullion.evidence_alignment import same_publisher

    results = turn.get("tool_results") or receipts
    scope = _publication_scope(results) or {}
    if not scope.get("initial_public_search") or _remaining_page_reads(budget, "browser_read_pages") < 1:
        return False
    rows = [row for row in _current_completed_receipts(results) if browser_page_collection(row)]
    if any(row.tool_name == "web_search" and _search_leads(row) for row in results) or not _search_left_open(
            turn, results, workflow):
        return False
    named = {*_backup_pages(scope, ()), *_named_site_pages(scope)}
    documents = [doc for row in _listed_rows(named, rows) for doc in row.output["documents"] if doc]
    opened = {_destination_key(url) for url in (*_read_addresses_of(results), *(doc["url"] for doc in documents)) if url}
    onward = {_destination_key(url) for doc in documents for link in doc.get("links") or () if isinstance(link, Mapping)
              and isinstance(url := link.get("url"), str) and same_publisher(url, doc["url"])
              and _destination_key(url) != _destination_key(doc["url"])}
    return bool(onward) and onward.isdisjoint(opened)


def _browser_takeover(turn, receipts):
    """Open result pages for the first searches when the search tool could not run them at all."""
    from nullion.plugins.browser_plugin.browser_config import browser_search_page, search_engines_refusing
    from nullion.public_search_batch import empty_search_queries
    from nullion.research_budget import current_budget

    phase, ids = turn.get("public_read_batch") or (None, ())
    metadata = turn.get("invocation_metadata") or {}
    if (phase != "sources" or not (budget := current_budget()) or len(receipts) != 1 or len(ids) != 1
            or (row := receipts[0]).tool_name != "web_search" or row.status != "failed" or empty_search_queries(row)
            or metadata.get(row.invocation_id, {}).get("tool_use_id") != ids[0]
            or "browser_read_pages" not in ((scope := _publication_scope(turn["tool_results"]) or {}).get(
                "selected_tool_names") or ())):
        return None
    pages = tuple(page for query in _item_queries([row]) if (page := browser_search_page(query)))
    if not pages or search_engines_refusing():
        pages = _backup_pages(scope, turn["tool_results"]) or pages
    return _public_destination_batch(pages, turn["tool_registry"], budget, max_pages=len(pages)) if pages else None


def _left_redirect(page):
    """An engine's redirect that led to a readable result."""
    return page.get("status") == "completed" and page.get("page_url") != page.get("requested_url")


def _searches_with_unread_results(turn, receipts, workflow):
    """This round's searches with a captured redirect that could not be read, and those of them that need another engine.

    A list draws its items from several results, so a search needs more readable results than unreadable
    ones. For a question without a list one is enough while a backup page of the plan opens beside it.
    Without one a second is needed, because the only page can be a consent or sign-in wall.
    An engine that sends its results through its own redirects is judged by those. Its other links can be
    maps or sign-in pages. A redirect that never left its own address showed a check, not the result.
    A result that was opened again counts once, together with the other results of its search.
    """
    from nullion.search_coverage import browser_search_hits, requested_addresses

    found = {(asked.get(hit["source_page_url"]), hit["url"])
             for row in _current_completed_receipts(turn.get("tool_results", ())) if browser_page_collection(row)
             for asked in (requested_addresses(row.output),)
             for hit in browser_search_hits(row.output) if hit.get("search_redirect")}
    found = {(search, url) for search, url in found if search in (turn.get("public_search_pages") or ())}
    current = {url for _, url in found}
    pages = [page for row in {row.invocation_id: row for row in (*turn.get("tool_results", ()), *receipts)}.values()
             if browser_page_collection(row) for page in row.output.get("pages") or ()
             if isinstance(page, Mapping) and page.get("requested_url") in current]
    read = {page.get("requested_url") for page in pages if _left_redirect(page)}
    # The check can also show text of its own, so its read is complete without the result.
    failed = {page.get("requested_url") for page in pages if page.get("status") == "completed"
              or page.get("status") == "failed"
              and page.get("failure_reason") in {"source_scope_missing", "source_empty", "search_check"}} - read
    if not failed:
        return set(), set()
    opened, lost = Counter(), Counter()
    for search, url in found:
        opened[search] += url in read
        lost[search] += url in failed
    unread = {search for search in lost if lost[search]}
    listed = workflow is not None and any(row["required"] and row.get("itemized") for row in workflow.outcomes.values())
    results = turn.get("tool_results", ())
    alone = not _backup_pages(_publication_scope(results) or {}, results)
    return unread, {search for search in unread if opened[search] <= (lost[search] if listed else int(alone))}


def _blank_results_read(turn, receipts):
    """Open the results again whose redirect was still blank when it was read, once and with the same question."""
    from nullion.research_budget import current_budget
    from nullion.search_coverage import browser_search_hits

    results = turn.get("tool_results", ())
    # An engine whose redirects all stay blank is not worth another round.
    batches = [row.output.get("pages") or () for row in receipts if browser_page_collection(row)]
    blank = {page.get("requested_url") for pages in batches if any(map(_left_redirect, pages))
             for page in pages if page.get("failure_reason") == "source_empty"
             and page.get("page_url") == page.get("requested_url")}
    if not blank or not (budget := current_budget()):
        return None
    redirects = {hit["url"] for row in _current_completed_receipts(results) if browser_page_collection(row)
                 for hit in browser_search_hits(row.output) if hit.get("search_redirect")}
    tries = Counter(page.get("requested_url") for row in results if browser_page_collection(row)
                    for page in row.output.get("pages") or ())
    asked = {page["url"]: page for row in receipts
             for page in ((turn.get("invocation_metadata") or {}).get(row.invocation_id, {}).get("arguments") or {}).get("pages") or ()
             if isinstance(page, Mapping) and page.get("url")}
    urls = [url for url in asked if url in blank & redirects and tries[url] == 1]
    read = _public_destination_batch(urls, turn["tool_registry"], budget, max_pages=len(urls), results=results) if urls else None
    if read:
        read["input"]["pages"] = [dict(asked[page["url"]]) for page in read["input"]["pages"]]
    return read


def _captured_candidates(receipts):
    """Opened pages have their own native identity, independent of referring cards."""
    from nullion.request_outcomes import _excerpt_id, _receipt
    from nullion.source_context_projection import native_document_title_field, native_unique_primary_heading

    for result in receipts:
        if not isinstance(result.output, Mapping):
            continue
        receipt = None
        docs = result.output.get("documents")
        if not isinstance(docs, (list, tuple)):
            continue
        for i, doc in enumerate(docs):
            if not isinstance(doc, Mapping) or doc.get("publisher_collection"):
                continue
            if key := native_document_title_field(doc, for_items=True):
                receipt = receipt or _receipt(result)
                yield _excerpt_id(receipt, f"/documents/{i}/{key}", None, doc[key]), (doc[key], ())
            if (heading := native_unique_primary_heading(doc)) and heading != doc.get(key):
                receipt = receipt or _receipt(result)
                yield _excerpt_id(receipt, f"/documents/{i}/primary_heading", None, heading), (heading, ())


def _note_engine_answers(receipts):
    """Remember which engines answered or refused, whoever opened their pages."""
    from nullion.plugins.browser_plugin.browser_config import (
        note_empty_results, note_search_answer, note_search_refusal, search_link_engine)
    from nullion.search_coverage import browser_search_hits

    for row in _current_completed_receipts(receipts):
        for url in {hit["source_page_url"] for hit in browser_search_hits(row.output, include_directories=False)}:
            note_search_answer(url)
    # An engine that answered one page and refused another is refusing.
    for row in receipts:
        for page in (row.output.get("pages") or ()) if browser_page_collection(row) else ():
            url, checked = page.get("requested_url") or "", page.get("failure_reason") == "search_check"
            if checked and search_link_engine(url) or page.get("status_code") in {202, 403, 429} and not search_link_engine(url):
                note_search_refusal(url)
            elif checked:
                note_empty_results(url)


def _refused_search_read(turn, receipts):
    """Move a search the model opened by itself to another engine. The model still reviews the answer."""
    from urllib.parse import urlsplit

    from nullion.agent_turn.destinations import _requested_pages, _supplied_pages
    from nullion.plugins.browser_plugin.browser_config import untried_search_page
    from nullion.search_coverage import web_search_term
    from nullion.request_outcomes import _reused_observation
    from nullion.research_budget import current_budget

    rows = [row for row in receipts if browser_page_collection(row) and not _reused_observation(row)]
    _note_engine_answers(rows)
    results = turn.get("tool_results", ())
    scope = _publication_scope(results) or {}
    if (not (budget := current_budget()) or "web" not in (scope.get("capabilities") or ())
            or scope.get("public_source_scope") or not _plans_new_public_reads(scope)):
        return None
    searches = {url: page.get("status") for row in rows for page in row.output.get("pages") or ()
                if isinstance(url := page.get("requested_url"), str) and web_search_term(url)}
    # A search page the user supplied is itself the source, however it is spelled.
    def asked(url):
        return urlsplit(url).netloc.removeprefix("www."), urlsplit(url).path, web_search_term(url)

    supplied = set(map(asked, _supplied_pages(turn)))
    if not searches or set(searches.values()) != {"failed"} or any(asked(url) in supplied for url in searches):
        return None
    tried = _requested_pages(results).union(searches)
    pages = tuple(dict.fromkeys(page for url in searches
                                if (page := untried_search_page(web_search_term(url), tried)))) or _backup_pages(scope, results)
    return _public_destination_batch(pages, turn["tool_registry"], budget, max_pages=len(pages)) if pages else None


def _unanswered_beside_an_answer(searches, receipts):
    """Searches that found nothing in a batch where the engine failed one of them and answered another."""
    from nullion.search_coverage import browser_search_hits, requested_addresses

    outputs = [row.output for row in receipts if browser_page_collection(row)]
    failed = {page.get("requested_url") for output in outputs for page in output.get("pages") or ()
              if isinstance(page, Mapping) and page.get("status") == "failed"}
    answered = {requested_addresses(output).get(hit["source_page_url"]) for output in outputs
                for hit in browser_search_hits(output, include_directories=False)}
    return tuple(url for url in searches if url not in answered) if (
        failed.intersection(searches) and answered.intersection(searches)) else ()


def _never_asked_pages(searches, results):
    """Result pages of the same questions whose browser never started, so their engine was never asked.

    Each gets one more try. A page that was opened, refused or already tried again stays as it is.
    """
    from nullion.plugins.browser_plugin.browser_config import configured_search_term

    queries, tries, unopened = set(map(configured_search_term, searches)) - {None}, Counter(), {}
    for row in {row.invocation_id: row for row in results if browser_page_collection(row)}.values():
        for page in row.output.get("pages") or ():
            if isinstance(url := page.get("requested_url"), str) and configured_search_term(url) in queries:
                tries[url] += 1
                if page.get("status") == "failed" and page.get("browser_read_phase") == "worker_start":
                    unopened[url] = None
    return tuple(url for url in unopened if tries[url] == 1)


def _next_search_read(turn, searches, receipts, needed=0, *, first=None):
    """A result page is a lead. A failed destination batch still belongs to the
    query that produced it. Never offer it to the planner for retries.

    The plan's backup pages and the next engine open together. ``first="engine"`` opens backup pages only when
    no engine is left. ``first="backup"`` opens them alone, for results that could not be read of answered searches."""
    from nullion.plugins.browser_plugin.browser_config import (
        browser_search_page, configured_search_term, search_engines_refusing, untried_search_page,
    )
    from nullion.research_budget import current_budget

    if (not (searches or first == "backup") or not (budget := current_budget())
            or not all(browser_page_collection(row) and row.status in {"completed", "failed"} for row in receipts)):
        return None
    # After a second try at one engine, those behind it already had this question.
    asked = Counter(page.get("requested_url") for row in {
        row.invocation_id: row for row in (*turn.get("tool_results", ()), *receipts)}.values()
        if browser_page_collection(row) for page in row.output.get("pages") or ())
    # An engine that rested was passed over, so one before this one can still be left. One that refused comes last.
    pages = tuple(dict.fromkeys(page for url in searches if (query := configured_search_term(url))
                                and ((page := untried_search_page(query, asked.keys() | set(searches)))
                                     or (page := browser_search_page(query, after=url)) and not asked[page])))
    if not pages and first != "backup":
        pages = _never_asked_pages(searches, (*turn.get("tool_results", ()), *receipts))
    # The plan's own pages need no engine, so they never wait for the next one to fail too.
    results = turn.get("tool_results", ())
    backup = _backup_pages(_publication_scope(results) or {}, results)
    if backup and not (pages and first == "engine"):
        if pages and first is None and not search_engines_refusing():
            # The items these searches find still have to be opened, so backups take only spare reads.
            backup = backup[:max(0, _remaining_page_reads(budget, "browser_read_pages") - len(pages) - needed)]
            pages = (*backup, *pages)
        else:
            pages = backup
    return _public_destination_batch(pages, turn["tool_registry"], budget, max_pages=len(pages)) if pages else None


def _listed_rows(named, receipts):
    """Lists the plan named itself, without the other pages of their batch.

    The documents keep their places, because evidence is addressed by them.
    """
    named, rows = set(named), []
    for row in _current_completed_receipts(receipts) if named else ():
        pages = [page for page in row.output.get("pages") or () if page.get("requested_url") in named]
        shown = named.union(page.get("page_url") for page in pages)
        documents = [doc if isinstance(doc, dict) and doc.get("url") in shown else {}
                     for doc in row.output.get("documents") or ()]
        if any(documents):
            rows.append(replace(row, output={**row.output, "pages": pages, "documents": documents}))
    return rows


def _joined_reads(receipts, *reads):
    """The same pages in as few calls as possible, each opened once.

    Each read was planned against the whole read limit. Past it, a call opens nothing at all.
    """
    from itertools import islice
    from more_itertools import chunked
    from nullion.agent_turn.destinations import _destination_key, _remaining_page_reads, _search_redirects
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH
    from nullion.research_budget import current_budget

    pages, opened = {}, [page for read in reads for page in read["input"]["pages"]]
    redirects = _search_redirects([page["url"] for page in opened], receipts)
    for page in opened:
        pages.setdefault(_destination_key(page["url"], redirects), page)
    allowed = islice(pages.values(), max(0, _remaining_page_reads(current_budget(), "browser_read_pages")))
    return [{**read, "input": {**read["input"], "pages": group}}
            for read, group in zip(reads, chunked(allowed, MAX_PAGE_READ_BATCH))]


def _read_addresses_of(receipts):
    return {page.get("requested_url") for row in receipts if browser_page_collection(row)
            for page in row.output.get("pages") or ()}


def _read_addresses(*reads):
    return {page["url"] for read in reads for page in read["input"]["pages"]}


def _bind_source_reads(updates, reads):
    from nullion.plugins.browser_plugin.browser_config import configured_search_term

    updates.update(pending_tool_batch=reads, public_read_batch=("sources", tuple(read["id"] for read in reads)),
                   public_search_pages=tuple(page["url"] for read in reads for page in read["input"]["pages"]
                                             if configured_search_term(page["url"])))


def _saved_details(turn):
    """What this request knows about the person, for `_repeats_saved_details`.

    Their own skills count like memory: a price limit or a distance belongs in a search, a phone or an account number doesn't."""
    flow = turn.get("tool_flow_context") or {}
    return {"profile": flow.get("user_profile_context"),
            "memory": "\n".join(filter(None, (flow.get("known_user_context"), private_skill_text(turn.get("tool_results"))))) or None}


def _repeats_saved_details(text, request, *, profile, memory):
    """Whether a text has a private number of the user that the request does not have. The log gets the reason, never the text.

    Every number of the profile counts, such as a house number. One of up to two digits can also be any day or count, so
    it counts only if the text shares a word with the part of the line it stands in, or a word with that line that the
    request lacks. Memory also holds dates and counts that belong in a search, so only its long numbers count, such as a
    phone or an account."""
    import re
    from unicodedata import normalize

    def plain(value):
        return normalize("NFKC", value) if isinstance(value, str) else ""

    def numbers(value):
        # Spaces, dashes and signs inside a long number are only its layout.
        joined = re.sub(r"(?<=\d)[\s().\-/\u2010-\u2015\u2212]+(?=\d)", "", value := plain(value))
        return {*re.findall(r"\d+", value), *re.findall(r"\d+", joined)}

    def words(value):
        return set(re.findall(r"[^\W\d_]+", plain(value).casefold()))

    def long(value):
        # A written day and time are not one long number.
        undated = re.sub(r"\d{4}-\d\d-\d\d|\d{1,2}[:/.]\d\d(?:[:/.]\d{2,4})?(?!\d)", " ", value or "")
        return {number for number in numbers(undated) if len(number) > 6}

    mentioned = numbers(text) - numbers(request)
    def shared(left, right):
        # A street has short and joined spellings, so words of four letters or more also match by their beginning.
        return {one for one in left for other in right
                if one == other or min(len(one), len(other)) > 3 and (one.startswith(other) or other.startswith(one))}

    said = words(text)
    added = said - shared(said, words(request))
    counted = {number.lstrip("0") for number in mentioned}
    short = any(len(number) < 3 and number.lstrip("0") in counted and (shared(said, words(part)) or shared(added, words(line)))
                for line in plain(profile).splitlines() for part in re.split(r"[,;、]", line) for number in re.findall(r"\d+", part))
    private = {number for number in numbers(profile) if len(number) > 2} | long(memory)
    # A long number also counts when only one of the two carries a country code, and any piece of it that is written in groups.
    grouped = mentioned - set(re.findall(r"\d+", plain(text)))
    saved = any(number in private or any(len(other) > 6 and (
        len(number) > (3 if number in grouped else 6) and number in other or len(number) > 6 and other in number)
        for other in private) for number in mentioned)
    if reason := "short_number_with_its_words" if short else "saved_number" if saved else "":
        logging.getLogger(__name__).warning("text with a saved detail held back reason=%s", reason)
    return bool(reason)


def _unknown_part(url, known):
    """Host, path and the rest of an address, without the beginning that a known text already has.

    A page below an address that the person saved, or that a page linked to, tells nobody anything new.
    """
    import re
    from urllib.parse import urlsplit

    parts = urlsplit(url)
    host, steps = (parts.hostname or "").removeprefix("www."), [step for step in parts.path.split("/") if step]
    for count in range(len(steps), -1, -1):
        if re.search(rf"(?<![\w-]){re.escape('/'.join((host, *steps[:count])).casefold())}(?![\w-])", known):
            return "", steps[count:], parts
    return host, steps, parts


def _address_has_saved_details(url, request, *, profile, memory, known=""):
    """Whether a page address carries something saved about the person that neither the request nor a known address has.

    Beside the numbers these are their name, their street and any email address. A city or a date is none. Part of a name
    counts only where it stands alone, because it can also be a street or a park, and not as a host, because it can also be
    a company. The same goes for a name of one word. If the request names the site itself, a name in the path is fine: that is the person's own page there.
    The log gets the reason, never the address.
    """
    import re
    from datetime import date
    from itertools import permutations
    from unicodedata import normalize
    from urllib.parse import parse_qsl, unquote_plus

    from nullion.evidence_alignment import site_label

    def plain(value):
        return normalize("NFKC", value).casefold() if isinstance(value, str) else ""

    def words(value):
        return set(re.findall(r"[^\W\d_]+", value))

    def decoded(value):
        # A value can be encoded once more inside another address.
        return plain(unquote_plus(unquote_plus(value)))

    url, said = url if "://" in url else f"https://{url}", plain(request)
    known = f"{said}\n{known.casefold()}"
    try:
        host, steps, parts = _unknown_part(url, known)
    except ValueError:
        return False  # Not an address. The reader says so.
    if url.casefold() in known:
        return False
    path, rest = decoded(" ".join(steps)), decoded(" ".join((parts.query, parts.fragment)))
    asked = "".join(re.findall(r"[^\W\d_]+", said))
    site = "".join(words(site_label(url)))
    own_page = bool(site) and (site in words(said) or len(site) > 4 and site in asked)
    sign_in = decoded(" ".join(filter(None, (parts.username, parts.password))))  # A site gets this too.
    named = " ".join((host, sign_in, rest) if own_page else (host, sign_in, path, rest))  # Where a name counts.
    text = " ".join((sign_in, path, rest))
    values = [words(decoded(value)) for value in (
        *(value for _, value in parse_qsl(parts.query)), parts.fragment, parts.username or "", parts.password or "",
        *(() if own_page else (re.sub(r"\.\w{2,5}$", "", step) for step in steps)))]
    lines = dict(line.split(":", 1) for line in plain(profile).splitlines() if ":" in line)
    name, street = words(lines.get("name", "")), lines.get("address", "").split(",")
    # The first part is the street only if more follows and it has a house number. Otherwise it can be a city.
    street = words(street[0]) if len(street) > 1 and re.search(r"\d", street[0]) else set()
    mails = r"[\w.+-]+@[\w-]+\.[\w.-]+"
    added = words(named) - words(said)
    joined = {"".join(order) for order in permutations(name)} if 1 < len(name) < 5 else set()
    reason = ("email" if set(re.findall(mails, text)) - set(re.findall(mails, said))
              else "name_or_street" if len(name) > 1 and name <= words(named) and name & added
              or street and street <= words(text) and street & (words(text) - words(said))
              or any(value and value <= name and value & added for value in values)
              or joined & added else "")
    if reason:
        logging.getLogger(__name__).warning("address with a saved detail held back reason=%s", reason)
    # The days of a stay are no house number. An earlier day can be a birthday.
    undated = re.sub(r"(?<!\d)(?:(\d{4})-\d\d?-\d\d?|\d\d?[/.-]\d\d?[/.-](\d{4}))(?!\d)",
                     lambda day: " " if int(day[1] or day[2]) >= date.today().year else day[0], text)
    return bool(reason) or any(_repeats_saved_details(part, request, profile=profile, memory=memory) for part in (undated, host))


def _known_addresses_text(turn):
    """Where an address may come from: the person, what is saved about them, this chat, and the pages and records read so far.

    What the model wrote in this request is not among them, such as its plan or a call that was held back.
    """
    from itertools import takewhile

    def calls_a_tool(message):
        content = message.get("content") if isinstance(message, dict) else None
        return isinstance(content, list) and any(isinstance(block, dict) and block.get("type") == "tool_use" for block in content)

    earlier = takewhile(lambda message: not calls_a_tool(message), turn.get("messages") or ())
    read = (row.output for row in turn.get("tool_results") or () if row.tool_name not in {"request_tool_scope", "code_mode"}
            and not (isinstance(row.output, dict) and row.output.get("executed") is False))
    return "\n".join(json.dumps(part, ensure_ascii=False, default=str) for part in (
        *_saved_details(turn).values(), *earlier, *read) if part)


def _held_addresses(turn, urls):
    """Those of these addresses that the model made up with a saved detail of the person in it."""
    flow = turn.get("tool_flow_context")
    # What the person wrote earlier in this chat is theirs to use again, such as with "and what about that one?".
    request = "\n".join((_public_read_request(turn), *((flow.get("earlier_person_words") if isinstance(flow, Mapping) else None) or ())))
    saved = _saved_details(turn)
    held = [url for url in urls if isinstance(url, str) and _address_has_saved_details(url, request, **saved)]
    if held:
        # Few addresses come this far, so only they are looked up in all that was read.
        known = _known_addresses_text(turn)
        held = [url for url in held if _address_has_saved_details(url, request, known=known, **saved)]
    return held


def held_address_result(turn, invocation):
    """Refuse to open an address that the model made up with saved details of the person in it. None for every other call."""
    from nullion.turn_context_policy import _URL_BOUNDARY_TOOLS

    if invocation.tool_name not in _URL_BOUNDARY_TOOLS:
        return None

    def addresses(value, key=""):
        if isinstance(value, dict):
            return [found for name, part in value.items() for found in addresses(part, name)]
        if isinstance(value, (list, tuple)):
            return [found for part in value for found in addresses(part, key)]
        return [value] if key in {"url", "page_url", "pdf_url", "read_urls", "image_urls"} else []

    if not (held := _held_addresses(turn, addresses(invocation.arguments))):
        return None
    return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
        "reason": "address_with_saved_details", "executed": False, "suppress_activity": True, "held_addresses": held,
        "recovery": {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name, "approval_bypass": False, "instruction": (
            "These addresses carry a saved detail of the person, such as the name, street, phone or email, that the person didn't "
            "give for this request and no page linked to. Nothing was opened. Leave that detail out of the address, use a link from a "
            "page or a search, or open the site's own start page and go on from there. If only the person knows the address of "
            "their page, ask for it.")}},
        "The address carries a saved detail of the person that this request does not have.")


PLANNED_PAGES = ("initial_public_pages", "backup_public_pages", "named_site_search_pages")


def without_saved_details(turn, plan):
    """The plan without page addresses that carry saved details of the person. What is left of it goes its normal way."""
    planned = {key: plan[key] for key in PLANNED_PAGES if isinstance(plan.get(key), list)}
    held = _held_addresses(turn, [url for urls in planned.values() for url in urls])
    kept = {key: [url for url in urls if url not in held] for key, urls in planned.items()}
    dropped = {key for key, urls in kept.items() if len(urls) < len(plan[key])}
    return {**{key: value for key, value in plan.items() if key not in dropped}, **{key: kept[key] for key in dropped if kept[key]}} if dropped else plan


def _goal_queries(turn, outcomes, goals):
    """What the plan calls these open questions, as searches. Contact and saved details never leave with them."""
    from nullion.agent_turn.destinations import _initial_public_discovery_queries
    from nullion.redaction import redact_text

    request, saved = _public_read_request(turn), _saved_details(turn)
    texts = [row["description"][:300] for row in goals]
    return _initial_public_discovery_queries(
        [text for text in texts if text and redact_text(text) == text and "@" not in text
         and not _repeats_saved_details(text, request, **saved)][:3],
        outcomes, request=request) or ()


def _name_missing_search(turn, receipts, workflow):
    """Give a plan that needs public pages, and names neither a search nor a page, its open questions as searches.

    Without them the model picks its own way through the pages, and the answer depends on that way.
    """
    from nullion.agent_turn.destinations import _explicit_read_targets
    from nullion.agent_turn.artifacts import _turn_has_artifact_delivery_contract
    from nullion.agent_turn.policy import _state_is_scheduled_task_run
    from nullion.turn_context_policy import supplies_page

    plan = next((row for row in reversed(receipts) if row.tool_name == "request_tool_scope"
                 and row.status == "completed" and isinstance(row.output, dict)), None)
    results, request = turn.get("tool_results") or (), _public_read_request(turn)
    if (plan is None or workflow is None or (plan.response_requirements or {}).get("_planned_reads")
            or _state_is_scheduled_task_run(turn) or turn.get("is_request_recovery")
            or _turn_has_artifact_delivery_contract(turn)
            or getattr(getattr(turn["tool_registry"], "_evidence", None), "has_attachments", False)
            or not request or supplies_page(request) or _explicit_read_targets(request)
            or not _only_public_results(results) or any(browser_page_collection(row) for row in results)):
        return
    scope, outcomes = plan.output, workflow.outcomes
    needed = set(scope.get("required_tool_names") or ())
    if (scope.get("evidence_policy") != "fresh" or "browser_read_pages" not in (scope.get("selected_tool_names") or ())
            or "browser_run_task" in needed or not set(scope.get("capabilities") or ()) <= {"web", "weather"}
            or any(scope.get(key) for key in ("public_source_scope", "listing_snapshot", "browser_only"))
            or not {row["kind"] for row in outcomes.values() if row["required"]} <= {
                "fact", "source_link", "listed_link", "read_coverage"}):
        return
    goals = [row for row in outcomes.values() if row["required"] and row["status"] == "pending"
             and row["kind"] == "fact" and not row.get("itemized")]
    # One goal whose plan only needs the forecast has nothing to search for.
    if not goals or "browser_read_pages" not in needed and len(goals) < 2:
        return
    if queries := _goal_queries(turn, outcomes, goals):
        plan.output["initial_public_search"] = list(queries)
        plan.response_requirements = {**(plan.response_requirements or {}), "_planned_reads": {
            "search": list(queries), "pages": [], "named_source": False}}


def _search_after_dead_pages(turn, scope, workflow, budget):
    """The first search of a plan that named only pages, when none of them could be read. An address in a plan can be a guess.

    A page the user named is not replaced, and a plan that already searched keeps its own next steps.
    """
    from urllib.parse import urlsplit

    from nullion.agent_turn.destinations import (
        _explicit_read_targets, _public_discovery_outcomes, _requested_pages,
    )
    from nullion.plugins.browser_plugin.browser_config import browser_search_page, configured_search_term
    from nullion.search_coverage import observed_source_urls

    results, request = turn.get("tool_results", ()), _public_read_request(turn)
    if (workflow is None or scope.get("initial_public_search") or not scope.get("initial_public_pages")
            or scope.get("public_source_scope") == "supplied_only"
            or scope.get("listing_snapshot") or _explicit_read_targets(request)
            or not _public_discovery_outcomes(scope, workflow.outcomes)
            or any(observed_source_urls(row.output) for row in _current_completed_receipts(results))):
        return None
    queries = _goal_queries(turn, workflow.outcomes, [row for row in workflow.outcomes.values()
                                                      if row["required"] and row["status"] == "pending"])
    # The plan can have named a result page itself. Its engine did not answer, so the next one is asked.
    tried = [url for url in _requested_pages(results) if url and configured_search_term(url)]
    if {configured_search_term(url) for url in tried}.intersection(queries):
        return None
    failed, pages = {urlsplit(url).netloc for url in tried}, []
    for query in queries:
        page = browser_search_page(query)
        while page and urlsplit(page).netloc in failed:
            page = browser_search_page(query, after=page)
        pages.extend(filter(None, [page]))
    return _public_destination_batch(pages, turn["tool_registry"], budget, max_pages=len(pages)) if pages else None


def _settle_planned_reads(turn, receipts, workflow, updates, denied):
    """One owner from dispatch to publication, including failed or partial reads."""
    from nullion.research_budget import current_budget
    from nullion.plugins.browser_plugin.browser_config import configured_search_term
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH
    from nullion.search_coverage import lists_home_pages, observed_source_urls

    phase, ids = turn["public_read_batch"]
    metadata = turn.get("invocation_metadata") or {}
    # A failed read can bring one more receipt, for the scope that its recovery opened.
    if not ids or not set(ids) <= {metadata.get(row.invocation_id, {}).get("tool_use_id") for row in receipts}:
        return
    budget = current_budget()
    completed = _current_completed_receipts(receipts)
    _note_engine_answers(receipts)
    searches = turn.get("public_search_pages") or ()
    found = dict(turn.get("public_candidates", {}))
    if completed:
        found.update(_captured_candidates(completed))
        updates["public_candidates"] = found
    needed = _shortlist_shortfalls(workflow.outcomes, turn.get("retained_itemized_results", ())).total() if workflow else 0
    if phase == "linked" and not denied and not updates.get("pending_tool_batch") and (read := _entries_of_visit(turn, completed, budget)):
        updates.update(pending_tool_batch=[read], public_read_batch=("linked", (read["id"],)), public_search_pages=())
        return
    if not denied and not updates.get("pending_tool_batch"):
        observed = any(observed_source_urls(row.output) for row in completed)
        scope = _publication_scope(turn.get("tool_results", ())) or {}
        opened = _read_addresses_of(completed)
        unread = ()
        again = _blank_results_read(turn, receipts) if searches and phase == "details" else None

        def replace_unread(search, *reads):
            """Results that were still blank open again before any other source replaces them."""
            if again is None:
                _bind_source_reads(updates, _joined_reads(completed, search, *reads))
                return
            batch = _joined_reads(turn.get("tool_results", ()), again, *reads)
            updates.update(pending_tool_batch=batch, public_search_pages=turn["public_search_pages"],
                           public_read_batch=("details", tuple(read["id"] for read in batch)))

        # The plan's backup pages were opened without a search beside them.
        asked = _read_addresses_of(receipts)
        backups_only = (phase == "sources" and not asked.isdisjoint(_backup_pages(scope, ()))
                        and not any(map(configured_search_term, asked)))
        # A second read that failed completely still belongs to the results its first batch could read.
        retried = not asked.isdisjoint(_read_addresses_of(
            row for row in turn.get("tool_results", ()) if row.invocation_id not in {read.invocation_id for read in receipts}))
        if searches and phase == "details" and (observed or retried):
            unread, missed = _searches_with_unread_results(turn, receipts, workflow)
            # Unreadable results call for no other source when a listing
            # in the same batch already covers the request.
            if unread and workflow is not None and _dated_listing_coverage(completed, workflow, _shortlist_shortfalls(
                    workflow.outcomes, turn.get("retained_itemized_results", ())))[0]:
                unread = missed = ()
            searches = tuple(url for url in searches if url in missed)
        if phase in {"sources", "details"} and completed:
            named, backup = _named_site_pages(scope), _backup_pages(scope, ())
            listed, others = ([] if phase != "sources" or not (rows := _listed_rows(pages, completed))
                              else _planned_details(turn, rows, workflow, scope, selected=found) or []
                              for pages in (named, backup))
            # A page opened from an item link is not a list to follow again.
            items = frozenset(turn.get("public_item_pages") or ())
            linked = _planned_details(turn, rows, workflow, scope, listing_only=True, selected=found) or [] if (
                # Pages that an earlier answer found were opened beside these searches. Their own links still count.
                phase == "sources" and searches
                and (rows := _listed_rows(opened.difference(searches, named, backup, items), completed))) else []
            rows = _listed_rows(opened - items, completed) if items & opened else completed
            reads = _planned_details(turn, rows, workflow, scope, listing_only=phase == "details", selected=found) or []
            # What a named or backup page lists are results, so their links still count once.
            if linked:
                updates["public_item_pages"] = tuple(sorted(items | _read_addresses(*linked) - _read_addresses(*reads)))
            if backups_only and reads and not any(
                    field.get("kind") == "source_link" and field.get("link_authority") == "publisher"
                    for outcome in workflow.outcomes.values() for field in (outcome.get("itemized") or {}).get("fields", ())):
                # Their items are the last step, unless an item's own official link is wanted too.
                updates["public_item_pages"] = tuple(sorted(items | _read_addresses(*reads)))
            # What a named website lists never ends a search that no engine answered yet.
            # Useless results are kept, and the next sources are read beside them.
            unanswered = (listed or linked or others) and not reads or reads and phase == "sources" and lists_home_pages(
                [row.output for row in completed])
            if unanswered and (search := _next_search_read(turn, searches, receipts, needed)):
                updates["public_candidates"] = found
                _bind_source_reads(updates, _joined_reads(completed, *listed, *linked, *reads, *others, search))
                return
            # Nor does one search's answer stand in for another that its engine refused.
            # That one goes before the found pages, so a full read limit cannot drop it. One found page keeps its place.
            missed = _unanswered_beside_an_answer(searches, receipts) if phase == "sources" and budget and not unanswered else ()
            missed = missed[:max(0, _remaining_page_reads(budget, "browser_read_pages") - bool(reads or linked))]
            if missed and (search := _next_search_read(turn, missed, receipts, needed, first="engine")):
                updates["public_candidates"] = found
                _bind_source_reads(updates, _joined_reads(completed, *listed, search, *linked, *reads, *others))
                return
            # The plan's backup pages stand in for results that could not be read, and the next engine is asked
            # for a search that lost at least half of them. Neither needs the links just found, so
            # both run together when every link still fits, and one page that they find.
            if (unread and (search := _next_search_read(turn, searches, receipts, needed, first=None if searches else "backup"))
                    and _remaining_page_reads(budget, "browser_read_pages") > len(_read_addresses(again or search, *reads))):
                updates["public_item_pages"] = tuple(sorted(items | _read_addresses(*reads)))
                updates["public_candidates"] = found
                replace_unread(search, *reads)
                return
            # The plan's own pages take the places that the results leave free in this one call, unless the user named the sites.
            # What they list isn't followed again, so they never add a step, and the call doesn't wait for them (`pages_beside_results`).
            if phase == "sources" and reads and not named and scope.get("initial_public_search") and (
                    places := MAX_PAGE_READ_BATCH - len(_read_addresses(*listed, *linked, *reads, *others))) > 0:
                spare = _remaining_page_reads(budget, "browser_read_pages") - MAX_PAGE_READ_BATCH + places - needed
                beside = _public_destination_batch(_backup_pages(scope, turn.get("tool_results", ())), turn["tool_registry"], budget,
                                                   max_pages=min(places, spare))
                if beside:
                    others = [*others, beside]
                    updates["public_item_pages"] = tuple(sorted({*items, *(updates.get("public_item_pages") or ()), *_read_addresses(beside)}))
            if reads := _joined_reads(completed, *listed, *linked, *reads, *others) if listed or linked or others else reads:
                updates["public_candidates"] = found
                updates.update(pending_tool_batch=reads, public_search_pages=searches,
                               public_read_batch=("linked" if phase == "details" else "details",
                                                  tuple(read["id"] for read in reads)))
                return
        search = _next_search_read(turn, searches, receipts, needed,
                                   first="backup" if unread and not (searches or completed) else None)
        if phase in {"sources", "details"} and again is None and (spared := _items_of_other_lists(turn, receipts, workflow, scope, found)):
            # They join the next search, or they are the last step.
            updates["public_candidates"] = found
            updates["public_item_pages"] = tuple(sorted({*(turn.get("public_item_pages") or ()),
                                                         *(updates.get("public_item_pages") or ()), *_read_addresses(*spared)}))
            batch = _joined_reads(turn.get("tool_results", ()), *((search,) if search else ()), *spared)
            if search:
                _bind_source_reads(updates, batch)
            else:
                updates.update(pending_tool_batch=batch, public_search_pages=(),
                               public_read_batch=("linked", tuple(read["id"] for read in batch)))
            return
        if search:
            replace_unread(search)
            return
        if budget and not completed and (search := _search_after_dead_pages(turn, scope, workflow, budget)):
            _bind_source_reads(updates, [search])
            return
    if batch := updates.get("pending_tool_batch"):
        updates["public_read_batch"] = ("details", tuple(call["id"] for call in batch))
    elif budget:
        # Finish gathering, never mark missing facts verified.
        updates["public_search_pages"] = ()
        if turn.get("public_reads_stay_open") or _only_a_site_answered(turn, receipts, budget, workflow):
            return
        budget.finish_research("public_search_unavailable" if _nothing_found(turn, receipts, workflow, searches)
                               else "planned_reads_complete")


def forecast_settled(results):
    """Whether the forecast is in, or failed again after a corrected try. The answer then names it as missing."""
    states = [row.status for row in results if row.tool_name == "weather_forecast"]
    return "completed" in states or sum(state in {"failed", "denied"} for state in states) > 1


def _companion_lookups_done(turn, workflow):
    """Whether the planned pages and every public lookup planned beside them, such as the weather, are in.

    The answer is then written from all of it, as after a plan of pages alone. Account, file and other reads can
    need several steps, so they never end the gathering.
    """
    from nullion.agent_turn.policy import _completed_tool_names, _state_is_scheduled_task_run
    from nullion.agent_turn.prepare import _only_answers_open
    from nullion.public_reading import only_reads_public_pages, reads_public_pages
    from nullion.turn_context_policy import _DIRECT_PUBLIC_READ_CAPABILITY_TAGS, _exact_scope_tools_for_capability

    if (not turn.get("public_reads_stay_open") or turn.get("public_read_batch") or workflow is None
            or _state_is_scheduled_task_run(turn)):
        return False
    results = turn.get("tool_results") or ()
    scope = _publication_scope(results) or {}
    companions = set(scope.get("capabilities") or ()) - {"web"}
    if (not reads_public_pages(scope) or only_reads_public_pages(scope)
            or not companions <= _DIRECT_PUBLIC_READ_CAPABILITY_TAGS):
        return False
    # A plan can select a lookup without calling it required.
    done = _completed_tool_names(results) | ({"weather_forecast"} if forecast_settled(results) else set())
    return (set(scope.get("required_tool_names") or ()) <= done
            and all(_exact_scope_tools_for_capability(companion, done) for companion in companions)
            and _only_answers_open(workflow, scope, turn["tool_registry"], results))


def _items_of_other_lists(turn, receipts, workflow, scope, selected):
    """When a site opened none of its item pages, the items of the other lists already read, without that site.

    An item page is one that a list read before linked to, never a page of the plan or of a search engine. An engine
    that refused on the same host says nothing about the pages of its lists.
    """
    from nullion.search_coverage import is_results_page

    results = [row for row in turn.get("tool_results", ()) if browser_page_collection(row)]
    current = {row.invocation_id for row in receipts}
    planned = {*_named_site_pages(scope), *_backup_pages(scope, ())}
    linked = {link.get("url") for row in results for doc in row.output.get("documents") or () if isinstance(doc, dict)
              for link in doc.get("links") or () if isinstance(link, dict)}
    items = [(row.invocation_id in current, page.get("status") == "completed", urlparse(url).netloc)
             for row in results for page in row.output.get("pages") or ()
             if (url := page.get("requested_url")) in linked and url not in planned and not is_results_page(url)]
    latest = [opened for now, opened, _ in items if now]
    if not latest or any(latest):
        return []
    closed = frozenset(host for _, _, host in items) - {host for _, opened, host in items if opened}
    earlier = [row for row in results if row.invocation_id not in current]
    lists = {url for url in _read_addresses_of(earlier) if url and not is_results_page(url)}
    rows = _listed_rows(lists.difference(turn.get("public_item_pages") or ()), earlier)
    return _planned_details(turn, rows, workflow, scope, selected=selected, closed=closed) or [] if rows else []


def _menu_links_of_items(results, receipts, rows):
    """Links that an item's page has on its own site: a sign-in, a venue or a category.

    An item's page, or a narrower list, was linked by a heading of an earlier list of the same site.
    Its headings, the pages below its own address and its links to other sites still count."""
    from nullion.search_coverage import is_results_page, page_address

    current = {row.invocation_id for row in receipts}
    # An engine links its results through its own address. They belong to other sites.
    listed = {page_address(link["url"]) for row in results if browser_page_collection(row) and row.invocation_id not in current
              for doc in row.output.get("documents") or () if isinstance(doc, Mapping) and doc.get("url")
              and not is_results_page(doc["url"])
              for link in doc.get("links") or () if isinstance(link, Mapping) and isinstance(link.get("url"), str)
              and link.get("listing_heading_link") and urlparse(link["url"]).netloc == urlparse(doc["url"]).netloc}
    items = {address for row in receipts for page in row.output.get("pages") or () if isinstance(page, Mapping)
             and page.get("requested_url") and page_address(page["requested_url"]) in listed
             for address in (page["requested_url"], page.get("page_url"))}

    def menu(url, page):
        (host, path, _), (own_host, own_path, _) = page_address(url), page_address(page)
        return host == own_host and not path.startswith(own_path + "/")

    return [row for row in rows if not row.get("heading") and row.get("source_page_url") in items
            and menu(row["url"], row["source_page_url"])]


def _planned_details(turn, receipts, workflow, scope, *, listing_only=False, selected=None, closed=frozenset()):
    """Follow search results and, at most once, their captured item links. Links to ``closed`` hosts stay out."""
    from nullion.research_budget import current_budget

    if (workflow is None or scope.get("public_source_scope") == "supplied_only"
            or not (turn.get("public_reads_stay_open") or "browser_read_pages" in (scope.get("selected_tool_names") or ()))
            or not (budget := current_budget())):
        return None
    slots = _shortlist_shortfalls(workflow.outcomes, turn.get("retained_itemized_results", ()))
    # One pick can require multiple independently verified publisher links.
    # The native batch and remaining research capacity still bound this read.
    targets = sum(count * max(1, sum(
        field.get("kind") == "source_link" and field.get("link_authority") == "publisher"
        and field.get("required", True) for field in workflow.outcomes[key]["itemized"]["fields"]
    )) for key, count in slots.items())
    plans = [dict(workflow.outcomes[key], id=key) for key in slots]
    fields = [field for plan in plans for field in plan["itemized"]["fields"] if field.get("required", True)]
    if not listing_only:
        for receipt in receipts:
            if read := _itemized_search_result_read(turn, receipt, None, workflow, page_goal=targets or None):
                return [_focus_read(read, plans) if plans else _focus_on_search(read, receipt)]
    elif not fields:
        return None
    # Search navigation and suggested questions are not publisher leads.
    from nullion.search_coverage import is_results_page

    if not slots or any(is_results_page(page.get("requested_url"))
                        for receipt in receipts for page in receipt.output.get("pages", ())):
        return None
    candidates = []
    _unattempted_public_listing_links(turn["tool_results"], turn.get("invocation_metadata") or {},
                                      listing_candidates=candidates)
    # Never mix links found in previous searches into a different listing.
    owners = {receipt.invocation_id: {f"/documents/{i}/" for i, doc in enumerate(receipt.output.get("documents") or ())
                                      if not doc} for receipt in receipts}
    candidates = [row for row in candidates if row["invocation_id"] in owners and urlparse(row["url"]).netloc not in closed
                  and not any(row["json_pointer"].startswith(other) for other in owners[row["invocation_id"]])]
    if closed:
        from nullion.evidence_alignment import title_key

        # This is the last step, so a label that several links of the list share, such as a button, takes no place.
        shared = {}
        for row in candidates:
            shared.setdefault((row["source_page_url"], title_key(row.get("title") or "")), set()).add(row["url"])
        candidates = [row for row in candidates if row.get("heading")
                      or len(shared[row["source_page_url"], title_key(row.get("title") or "")]) == 1]
    if len(slots) == 1:
        from nullion.evidence_alignment import title_key

        # When one listing already names enough records in the window, only
        # those records' own links can add missing facts. Other links cannot,
        # however well their wording matches a field label. A request with a
        # second outcome keeps every link. Another filter can rule out some of
        # the dated records, so it needs twice as many before links are dropped.
        covered, own_links, names = _dated_listing_coverage(receipts, workflow, slots)
        if covered:
            # Another page of the batch can link to one of the same records.
            candidates = [row for row in candidates if (row["invocation_id"], row["json_pointer"]) in own_links
                          or any(f" {name} " in f" {title_key(label)} " for label in (
                              row["title"], row["record_title"], row["subject"]) if isinstance(label, str) for name in names)]
            if not candidates:
                return None
    # A list of names can link each item without marking it as content.
    lists = tuple(_name_lists(receipts, plans))
    listed = {(row.invocation_id, f"/documents/{number}/links/{index}/url") for row, number, _, records in lists
              for _, _, index in records}
    candidates = [{**row, "content_link": True, "heading": True}
                  if (row["invocation_id"], row["json_pointer"]) in listed else row for row in candidates]
    if listing_only:
        menus = _menu_links_of_items(turn["tool_results"], receipts, candidates)
        candidates = [row for row in candidates if row not in menus]
    from nullion.source_context_projection import native_document_title_field

    titles = [doc[key] for receipt in receipts for doc in receipt.output.get("documents", ())
              if isinstance(doc, dict) and (key := native_document_title_field(doc, for_items=True))]
    assignments, leads = {}, {}
    links = _listing_destinations(candidates, plans, observed_titles=titles, assignments=assignments,
                                  slots=slots, leads=leads)
    links = _best_listed_first(links, plans, lists)
    if listing_only and not any(window.get("match") != "opening_hours"
                                for field in fields if (window := field.get("date_window"))):
        links = _names_of_other_sites_first(links, candidates, turn["tool_results"])
    if listing_only:
        links = _few_undated_per_site(links, candidates, fields, receipts, listed)
    links = _named_sources_in_turn(links, plans, turn["tool_results"])
    if listing_only and not assignments and not any(
            field.get("date_window") or field.get("kind") == "source_link" for field in fields):
        return None
    # Reserve a primary destination for each slot lacking a specific field
    # match. A generic lead must not consume another record's matched slot.
    unassigned = slots.total() - len({ref for ref, _ in assignments})
    reads = _public_destination_batches(links, turn["tool_registry"], budget,
                                        max_pages=max(targets, unassigned + len(set(assignments.values()))),
                                        results=turn["tool_results"])
    # One fetch may serve multiple native records. Carry their separate field
    # assignments as retrieval hints, never as proof from the destination.
    labels = {(plan["id"], field["id"]): field.get("label") for plan in plans
              for field in plan["itemized"]["fields"] if field.get("id")}
    titles_by_id = {row["record_ref"]: row["subject"] for row in candidates
                    if row.get("record_ref") and row.get("subject")}
    for read in reads:
        for page in read["input"]["pages"]:
            url = page["url"]
            hints = {}
            for ref in dict.fromkeys(leads.get(url, ())):
                keys = tuple(key for (owner, key), dest in assignments.items() if owner == ref and dest == url)
                title = titles_by_id.get(ref, "")
                if selected is not None:
                    prior = selected.get(ref, (title, ()))[1]
                    selected[ref] = (title, tuple(dict.fromkeys((*prior, *keys))))
                if title and keys:
                    hints[title] = None
                    hints.update(dict.fromkeys(labels[key] for key in keys if labels.get(key)))
            if hints:
                links[url] = " ".join(hints)
        _focus_read(read, plans, links)
    return reads


def _name_lists(receipts, plans=()):
    """Each page of these reads that lists its items by little more than a name, its best records first."""
    from datetime import date

    from nullion.research_evidence_nodes import dated_name_records, listed_name_records
    from nullion.research_ranking import in_date_order, rank_list_records
    from nullion.search_coverage import is_results_page

    order = next((field["order_by_date"] for plan in plans for field in plan["itemized"]["fields"]
                  if field.get("order_by_date") and not field.get("date_window")), None)
    focus, _ = _read_focus(plans)
    today = date.today()
    for row in receipts:
        for number, document in enumerate(row.output.get("documents") or ()) if browser_page_collection(row) else ():
            if not isinstance(document, dict) or is_results_page(document.get("url") or ""):
                continue
            if order and (dated := dated_name_records(document, today=today)):
                records = in_date_order(dated, order, today=today, when=lambda record: record[3])
                yield row, number, document, tuple(record[:3] for record in records)
            elif records := listed_name_records(document):
                yield row, number, document, rank_list_records(document, records, focus)


def _best_listed_first(links, plans, lists):
    """On a page that lists items by name, open its items before its other links, the best match first.

    Links of other pages keep their places, and so does a link that is labelled like a wanted field.
    ``lists`` is what ``_name_lists`` found.
    """
    from nullion.evidence_alignment import title_key

    wanted = {title_key(field.get("label") or "") for plan in plans for field in plan["itemized"]["fields"]} - {""}
    best, rest = [], set()
    for _, _, document, records in lists:
        rows = document["links"]
        best += [rows[index].get("url") for _, _, index in records]
        rest.update(link.get("url") for link in rows if isinstance(link, dict)
                    and title_key(str(link.get("text") or "")) not in wanted)
    best = [url for url in dict.fromkeys(best) if url in links]
    rest.difference_update(best)
    ranked = iter(best)
    chosen = set(best)
    ordered = [next(ranked) if url in chosen else url for url in links if url not in rest]
    return {url: links[url] for url in (*ordered, *(url for url in links if url in rest))}


def _names_of_other_sites_first(links, candidates, results):
    """Open the items that a page of another site names too before a list's other names, such as its reviewers.

    This only orders the next pages. Without such an item, every link keeps its place.
    """
    from nullion.evidence_alignment import title_key
    from nullion.search_coverage import is_results_page

    texts = {}
    for row in _current_completed_receipts(results):
        for document in (row.output.get("documents") or ()) if browser_page_collection(row) else ():
            if isinstance(document, dict) and not is_results_page(url := document.get("url") or ""):
                texts.setdefault(urlparse(url).netloc, []).append(" ".join(title_key(str(document.get("text") or "")).split()))
    known = set()
    for row in candidates:
        name = " ".join(title_key(row.get("record_title") or row.get("title") or "").split())
        if name and (row.get("heading") or row.get("record_title")) and row["url"] in links and any(
                f" {name} " in f" {text} " for site, pages in texts.items()
                if site != urlparse(row.get("source_page_url") or "").netloc for text in pages):
            known.add(row["url"])
    return {url: links[url] for url in sorted(links, key=lambda url: url not in known)}


def _named_sources_in_turn(links, plans, results):
    """Let the services or sites the user named take turns, the one with the fewest pages read first.

    This only orders the next pages. Each source keeps the order its own links already had,
    and links of no named source come last.
    """
    from nullion.evidence_alignment import named_sources_of
    from nullion.search_coverage import is_results_page

    sources = [source for plan in plans for source in plan["itemized"].get("named_sources") or ()]
    if not links or not sources:
        return links
    queues, others, read = {source["name"]: {} for source in sources}, {}, Counter()
    for url, title in links.items():
        owners = named_sources_of(sources, url, title or "")
        for queue in [queues[name] for name in owners] or [others]:
            queue[url] = title
    for row in _current_completed_receipts(results):
        for document in (row.output.get("documents") or ()) if browser_page_collection(row) else ():
            if isinstance(document, dict) and not is_results_page(url := document.get("url") or ""):
                read.update(named_sources_of(sources, url, document.get("document_title") or ""))
    order = sorted(queues, key=lambda name: read[name])
    return {url: links[url] for url in (*roundrobin(*(queues[name] for name in order)), *others)}


def _listing_coverage_need(workflow, slots):
    """How many records one listing must date inside which windows to cover the open outcome."""
    if len(slots) != 1:
        return None
    fields = [field for key in slots for field in workflow.outcomes[key]["itemized"]["fields"]
              if field.get("required", True)]
    windows = [field["date_window"] for field in fields if field.get("date_window")]
    filtered = any(field.get("qualifies_item") and not field.get("date_window") for field in fields)
    return {"windows": windows, "records": slots.total() * (2 if filtered else 1)} if windows else None


def pages_beside_results(state, call_id, pages):
    """The plan's own pages that only fill free places in a call for search results. It gives them a moment, not its whole time."""
    phase, ids = state.get("public_read_batch") or (None, ())
    if phase != "details" or call_id not in ids:
        return []
    planned = {*_backup_pages(_publication_scope(state.get("tool_results") or ()) or {}, ())}.intersection(state.get("public_item_pages") or ())
    urls = [page.get("url") for page in pages if isinstance(page, dict)]
    beside = [url for url in urls if url in planned]
    return beside if len(beside) < len(urls) else []


def _search_batch_coverage_need(state, results, call_id, pages):
    """Only pages found by a search can stand in for each other.

    A page opened for one record's missing fact is always waited for.
    """
    from nullion.agent_turn.destinations import _completed_web_search_records
    from nullion.search_coverage import browser_page_collection, is_results_page

    phase, ids = state.get("public_read_batch") or (None, ())
    outcomes = getattr(state.get("workflow_checkpoint"), "outcomes", None)
    if phase != "details" or call_id not in ids or not outcomes:
        return None
    need = _listing_coverage_need(state["workflow_checkpoint"], _shortlist_shortfalls(
        outcomes, state.get("retained_itemized_results", ())))
    if not need:
        return None
    # An earlier request's search says nothing about how this batch was chosen.
    results = [result for result in results if not any((result.response_requirements or {}).get(marker)
               for marker in ("_retained_observation", "_native_reused_observation"))]
    found = {row.get(key) for row in _completed_web_search_records(results) for key in ("url", "canonical_url")}
    for result in results:
        for document in (result.output.get("documents") or ()) if browser_page_collection(result) else ():
            if isinstance(document, dict) and is_results_page(document.get("url")):
                found.update(link.get("url") for link in document.get("links") or () if isinstance(link, dict))
    return need if all(isinstance(page, dict) and page.get("url") in found for page in pages) else None


def _dated_listing_coverage(receipts, workflow, slots):
    """Whether one listing dates enough records for one outcome, with those records' links and names."""
    from nullion.evidence_alignment import title_key
    from nullion.research_evidence_nodes import dated_record_links

    own_links, names, covered = set(), set(), False
    need = _listing_coverage_need(workflow, slots)
    for receipt in receipts if need else ():
        for index, doc in enumerate(receipt.output.get("documents", ())):
            if isinstance(doc, dict):
                records, links = dated_record_links(doc, need["windows"])
                covered = covered or len(records) >= need["records"]
                names.update(key for name in records if (key := title_key(name)))
                own_links.update((receipt.invocation_id, f"/documents/{index}/links/{link}/url") for link in links)
    return covered, own_links, names


def _read_focus(plans):
    fields = [field for plan in plans for field in plan["itemized"]["fields"] if field.get("required", True)]
    windows = [field["date_window"] for field in fields if field.get("date_window")]
    terms = [*(window.get(key) for window in windows for key in ("start", "end")),
             *(field.get("label") for field in fields), *(plan.get("description") for plan in plans)]
    return " ".join(dict.fromkeys(term for term in terms if term)), windows


def _focus_read(read, plans, titles=None):
    """Supply the existing local passage selector, never change a destination or public query."""
    if read and plans:
        focus, _ = _read_focus(plans)
        for page in read["input"]["pages"]:
            title = (titles or {}).get(page["url"]) or ""
            if query := f"{title[:120]} {focus}".strip()[:300]:
                page["research_query"] = query
    return read


def _focus_on_search(read, receipt):
    """A plain question has no item fields. The search that found a page says which passages to keep."""
    from nullion.search_coverage import search_result_groups

    queries, records = search_result_groups(receipt)
    found = {}
    for row in records:
        found.setdefault(row.get("canonical_url") or row.get("url"), queries[row["query_index"]]
                         if isinstance(row.get("query_index"), int) else None)
    for page in read["input"]["pages"]:
        if query := (found.get(page["url"]) or "").strip()[:300]:
            page["research_query"] = query
    return read


def _shows_wanted_day(row, windows):
    """Whether a link's start, words or whole address, with its query, name a day that the plan asks about."""
    import re
    from datetime import date
    from urllib.parse import unquote_plus

    texts = [stamp.get("value") or "" for stamp in row.get("timestamps") or () if stamp.get("property") == "startDate"]
    texts += [row.get("title") or "", row.get("snippet") or "", unquote_plus(row["url"])]
    for year, _, month, day in re.findall(r"(?<!\d)(\d{4})([-/._]?)(\d\d?)\2(\d\d?)(?!\d)", " ".join(texts)):
        try:
            shown = date(int(year), int(month), int(day)).isoformat()
        except ValueError:
            continue
        if any((window.get("start") or shown) <= shown <= (window.get("end") or shown) for window in windows):
            return True
    return False


def _few_undated_per_site(links, candidates, fields, receipts, listed=frozenset()):
    """For a schedule question, keep two links per site that show neither the asked day nor an item of their own.

    A site's other pages are read two at a time, and a page about another day cannot settle this one.
    """
    windows = [window for field in fields if (window := field.get("date_window")) and window.get("match") == "schedule"]
    if not windows:
        return links
    from nullion.research_evidence_nodes import dated_record_links

    dated = {(receipt.invocation_id, f"/documents/{index}/links/{link}/url") for receipt in receipts
             for index, doc in enumerate(receipt.output.get("documents") or ()) if isinstance(doc, dict)
             for link in dated_record_links(doc, windows)[1]}
    # What a page lists by name is an item too, even without a date beside it.
    known = {row["url"] for row in candidates
             if (row["invocation_id"], row["json_pointer"]) in dated | listed
             or row.get("record_title") or row.get("record_ref") or _shows_wanted_day(row, windows)}
    seen, kept = Counter(), {}
    for url, title in links.items():
        site = urlparse(url).netloc
        if url not in known:
            seen[site] += 1
        if url in known or seen[site] <= 2:
            kept[url] = title
    return kept


def _views_beside_items(rows, windows=()):
    """Links of a list that lead to the same list with other filters, or once more to an item it already names.

    Their words can match an open detail better than an item's name does, but only the item's page can settle it.
    A link with a record or heading of its own is never one of them, and neither is any link of a page without a list.
    A view of the asked day is what a question about a schedule needs, so such a question sets nothing aside.
    """
    if any(window.get("match") != "opening_hours" for window in windows):
        return []
    from nullion.search_coverage import page_address

    def address(url):
        return page_address(url)[:2]

    items = {}
    for row in rows:
        origin = row.get("source_page_url")
        if origin and row.get("heading") and address(row["url"]) != address(origin):
            items.setdefault(origin, set()).add(address(row["url"]))
    return [row for row in rows if len(own := items.get(row.get("source_page_url"), ())) > 1
            and not (row.get("heading") or row.get("record_title") or row.get("record_ref"))
            and address(row["url"]) in own | {address(row["source_page_url"])} and not _shows_wanted_day(row, windows)]


def _listing_destinations(candidates, outstanding=(), *, observed_titles=(), assignments=None, slots=None, leads=None):
    """Only publisher links lack provider rank. Use the outstanding plan as context."""
    from nullion.research_ranking import rank_listing_links, required_publishers

    rows = sorted((row for row in candidates if row.get("content_link") and not row.get("provider_query")),
                  key=lambda row: not row.get("heading"))
    plans = tuple(outstanding)
    focus, windows = _read_focus(plans)
    publishers = required_publishers(plan["itemized"] for plan in plans)
    requirements = {(plan.get("id", n), field["id"]): field for n, plan in enumerate(plans)
                    for field in plan["itemized"]["fields"] if field.get("required", True) and field.get("id")}
    # They stay in reach, behind everything else.
    views = _views_beside_items(rows, windows)
    aside = {id(row) for row in views}
    ranked = rank_listing_links([row for row in rows if id(row) not in aside], focus, windows, publishers=publishers,
                                observed_titles=observed_titles, requirements=requirements)
    links = {}
    for row in _record_field_leads(ranked, requirements, slots, assignments):
        if leads is not None and isinstance(ref := row.get("record_ref"), str):
            leads.setdefault(row["url"], []).append(ref)
        links.setdefault(row["url"], row.get("record_title") or row.get("title"))
    for row in (*ranked, *views):
        if row["url"] not in links:
            if leads is not None and isinstance(ref := row.get("record_ref"), str):
                leads[row["url"]] = [ref]
            links[row["url"]] = row.get("record_title") or row.get("title")
    return links


def _record_field_leads(ranked, requirements, slots, assignments):
    """Allocate navigation leads only. Publication still requires separate evidence per field."""
    if not requirements:
        return
    from urllib.parse import urlsplit
    from nullion.evidence_alignment import title_key

    records = {}
    for i, row in enumerate(ranked):
        ref = row.get("record_ref") or (row.get("invocation_id"), row.get("json_pointer", i))
        records.setdefault(ref, []).append(row)
    # Two lists can name one item through links that differ only at their end.
    # Every item gets a place before any gets a second one. A label that one
    # list gives to several places, such as "Read more", names no item.
    items, places = {}, {}
    for ref, group in records.items():
        title = title_key(next((row["record_title"] for row in group if row.get("record_title")),
                               group[0].get("title")) or "")
        shown_in = group[0].get("invocation_id"), *str(group[0].get("json_pointer")).split("/")[:3]
        url = urlsplit(group[0]["url"])
        parts = tuple(url.path.strip("/").split("/"))
        items[ref] = title, shown_in, (url.netloc, parts[:-1] if len(parts) > 2 else (*parts, url.query))
        places.setdefault((title, shown_in), set()).add(ref)
    first_lists = {}
    for ref, (title, shown_in, place) in items.items():
        if title and len(places[title, shown_in]) == 1 and first_lists.setdefault((title, place), shown_in) != shown_in:
            records[ref] = records.pop(ref)
    by_outcome = {}
    for key, field in requirements.items():
        by_outcome.setdefault(key[0], []).append(key)
    available = dict.fromkeys(records)
    queues = []
    from itertools import islice, repeat

    turns = (repeat(key, slots[key] if slots is not None else len(records))
             for key in by_outcome)
    for outcome in roundrobin(*turns):
        if not available:
            break
        keys = by_outcome[outcome]
        # Keep rank for a single request. For distinct outcomes prefer a matching
        # record over an unrelated one before reserving its slot.
        ref = next(iter(available))
        if len(by_outcome) > 1:
            ref = max(available, key=lambda r: max(
                row.get("field_hints", {}).get(key, (False, 0)) for row in records[r] for key in keys))
        group = records[ref]
        title = next((row["record_title"] for row in group if row.get("record_title")), None)
        queue = {}
        for key in sorted(keys, key=lambda k: (
                requirements[k].get("kind") != "source_link", not requirements[k].get("qualifies_item"))):
            if requirements[key].get("presentation") in {"item_identity", "synthesis"}:
                continue
            def score(row):
                return row.get("field_hints", {}).get(key, (False, 0))
            lead = max(group, key=score)
            if any(score(lead)):
                queue.setdefault(lead["url"], dict(lead, record_title=title))
                if assignments is not None:
                    assignments[ref, key] = lead["url"]
        if not queue and len(by_outcome) > 1:
            # Leave the record for another outcome. Unassigned leads retain
            # their original relative rank in the remainder of the inventory.
            continue
        del available[ref]
        queues.append(queue.values() if queue else group[:1])
    # Fill unmatched slots from distinct records before any surplus link.
    remaining = (sum(slots.values()) if slots is not None else len(records)) - len(queues)
    queues.extend(records[ref][:1] for ref in islice(available, remaining))
    yield from roundrobin(*queues)


def _research_transition(
    turn: Mapping, recovery_workflow=None, receipts=None, *, planned_read=None,
    decision: _ItemizedPublicationState | None = None,
    browser_calls: Iterable[Mapping] = (),
) -> _AgentTurnGraphState:
    """One transition owns planned reads, their receipts and reviewed follow-ups."""
    updates: _AgentTurnGraphState = {}
    if browser_calls:
        # The direct browser batch has call IDs but no assignment to
        # individual gaps. Only subsequent review can retire those gaps.
        calls = tuple(dict.fromkeys(
            block["id"] for block in browser_calls
            if isinstance(block, Mapping) and block.get("type") == "tool_use"
            and block.get("name") == "browser_read_pages" and not block.get("input_error")
            and isinstance(block.get("id"), str) and block["id"]
            and isinstance(block.get("input"), Mapping) and block["input"].get("pages")
        ))
        if calls:
            updates.update(itemized_dispatched_gaps=(), itemized_follow_up_started=True, itemized_fact_read_ids=calls)
        return updates
    if decision is None:
        if not receipts:
            return updates
        read_id = None
        if turn.get("public_read_batch"):
            updates["public_read_batch"] = None
        from nullion.agent_turn.listings import _planned_native_listing

        if turn.get("retained_public_scope_repair") == "requested":
            updates["retained_public_scope_repair"] = "attempted"
        if planned_read:
            from nullion.agent_turn.destinations import _note_first_batch

            _note_first_batch(turn, receipts, [planned_read])
            return {**updates, "pending_tool_batch": [planned_read]}
        from nullion.request_outcomes import _reused_observation

        # Prior evidence belongs to the answer, not the current dispatch batch.
        current = [row for row in receipts if not _reused_observation(row) and not is_skill_read(row)]
        if len(current) == 1 and current[0].tool_name == "request_tool_scope":
            explicit = _planned_explicit_read_batches(turn, current, recovery_workflow)
            if explicit is None:
                from nullion.research_budget import current_budget

                from nullion.agent_turn.destinations import _note_first_batch

                _note_first_batch(turn, current, ())
                if budget := current_budget():
                    budget.finish_research("public_query_missing")
                return updates
            if explicit:
                from nullion.agent_turn.destinations import _note_first_batch, _supplied_pages

                _note_first_batch(turn, current, explicit)
                return _bind_planned_reads(updates, current, explicit,
                                           supplied=bool(_supplied_pages(turn)))
            if listing := _planned_native_listing(turn, current, recovery_workflow):
                from nullion.agent_turn.destinations import _note_first_batch

                _note_first_batch(turn, current, [listing])
                return {**updates, "pending_tool_batch": [listing]}
        if initial := _planned_initial_public_search(turn, current, recovery_workflow):
            from nullion.agent_turn.destinations import _note_first_batch

            read, targets = initial
            _note_first_batch(turn, current, [read])
            if targets:
                updates.update(itemized_fact_search_id=read["id"], itemized_fact_search_targets=targets)
                return _bind_planned_reads(updates, current, [read])
            return {**updates, "pending_tool_batch": [read]}
        _name_missing_search(turn, current, recovery_workflow)
        if read := _remaining_planned_read(turn, current, recovery_workflow):
            # A page that came with the plan still counts.
            arrived = dict(_captured_candidates(_current_completed_receipts(current)))
            if arrived:
                updates["public_candidates"] = {**turn.get("public_candidates", {}), **arrived}
            if read["name"] == "browser_read_pages" and recovery_workflow is not None:
                # What the searches find is opened like that of any other plan. Only then does the model go on.
                _bind_source_reads(updates, [read])
                return {**updates, "public_item_pages": (), "public_reads_stay_open": True}
            if read["name"] == "web_search" and _opens_found_pages(turn, recovery_workflow):
                return {**updates, "pending_tool_batch": [read], "public_read_batch": ("sources", (read["id"],)),
                        "public_search_pages": (), "public_item_pages": (), "public_reads_stay_open": True}
            return {**updates, "pending_tool_batch": [read]}
        if read := _browser_takeover(turn, receipts):
            updates.update(itemized_fact_search_id=None, itemized_fact_search_targets={})
            if turn.get("public_reads_stay_open"):
                _bind_source_reads(updates, [read])
                return updates
            return _bind_planned_reads(updates, turn["tool_results"], [read])
        if not turn.get("public_read_batch") and (read := _refused_search_read(turn, current)):
            if ids := turn.get("itemized_fact_read_ids"):
                updates["itemized_fact_read_ids"] = (*ids, read["id"])
            # A page beside the refused search still counts.
            arrived = dict(_captured_candidates(_current_completed_receipts(current)))
            return {**updates, "pending_tool_batch": [read],
                    **({"public_candidates": {**turn.get("public_candidates", {}), **arrived}} if arrived else {})}
        search = _itemized_search_batch(turn, receipts)
        denied = search.denied if recovery_workflow is not None else ()
        settled_search = search.settled
        if read := _planned_itemized_fact_read(turn, search, recovery_workflow):
            read_id = read["id"]
            updates["pending_tool_batch"] = [read]
        updates.update(_settle_lookup(turn, read_id=read_id, denied=denied, settled_search=settled_search,
                                      recovery_workflow=recovery_workflow))
        if receipts and not updates.get("pending_tool_batch") and not denied and not settled_search:
            updates.update(_itemized_page_transition(turn, receipts, recovery_workflow))
        if turn.get("public_read_batch"):
            _settle_planned_reads(turn, receipts, recovery_workflow, updates, denied)
        elif recovery_workflow is not None:
            # Provider and native calls can return the same structured receipts.
            arrived = dict(_captured_candidates(_current_completed_receipts(current)))
            if arrived:
                updates["public_candidates"] = {**turn.get("public_candidates", {}), **arrived}
        if (search and search.matched and not denied and not updates.get("pending_tool_batch")
                and recovery_workflow is not None and turn.get("itemized_fact_search_terminal_if_empty")
                and turn.get("retained_itemized_results")):
            from nullion.agent_turn.completion import _finish_itemized_research
            from nullion.research_budget import current_budget

            if budget := current_budget():
                updates.update(_finish_itemized_research(
                    {**turn, "workflow_checkpoint": recovery_workflow}, budget.source_completed))
        if not updates.get("pending_tool_batch") and _companion_lookups_done(turn, recovery_workflow):
            from nullion.research_budget import current_budget

            if (budget := current_budget()) and budget.reason is None:
                budget.finish_research("planned_reads_complete")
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
            # Review consumed the preceding dispatch. A lookup offer has no
            # new read ID. Its captured receipts remain in tool_results.
            itemized_fact_read_ids=(),
            itemized_review_after_read=False,
            itemized_fact_search_targets={},
            itemized_fact_search_id=None,
            itemized_dispatched_gaps=(),
            itemized_search_plan=gaps,
            itemized_lookup_requested=True,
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
        itemized_fact_read_ids=(follow_up["id"],) if reading else (),
        # Review a selected browser destination before authorizing more raw
        # reads. Search suggestions can accompany review in the same response.
        itemized_review_after_read=reading and review.lookup_route == "search" and bool(review.presented_gaps or dispatched),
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
        "publication", lambda state: "plan_lookup" if state.get("replan") else "preferences",
        ["plan_lookup", "preferences"],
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
    listing_candidates=(),
    verified_items=(),
    publication=None,
    continuation=None,
    **search_options,
):
    state: _ItemizedPublicationState = {
        "submission": submission,
        "unopened_links": unopened_links,
        "listing_candidates": listing_candidates,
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


def _preferred_link(field, *, looked_up=False):
    # A link on a named site was already looked up beside the writer, see link_lookup.
    return (not (looked_up and names_link_target(field)) and field.get("kind") == "source_link" and not field.get("required", True)
            and field.get("link_authority") == "publisher" and field.get("lookup_preference"))


def _preferred_item_details(items, outcomes, rankings, *, looked_up=(), own_pages=False):
    # The review owns list-level coverage and chooses distinct date targets.
    for review in rankings:
        if outcomes[review.outcome]["required"]:
            for item in review.undated if own_pages else review.targets:
                yield item, review.field

    for item in items:
        outcome = outcomes[item.outcome_id]
        if not item.eligible or not outcome["required"]:
            continue
        if outcome["itemized"].get("allow_alternative_items") and outcome["status"] != "verified":
            # Optional link lookup must not extend an incomplete shortlist.
            continue
        for field in item.field_status(outcome["itemized"]).missing_fields:
            # A site can also be known from the link's own label, so what was looked up counts, not the plan's address.
            settled = (item.identity, item.presentation.title, field["id"]) in looked_up
            if not settled and _preferred_link(field) or own_pages and field.get("requested_kind"):
                yield item, field


def _planned_itemized_fact_read(state, search, workflow, *, page_limit=None):
    """Open fresh shortlist candidates or named evidence in the same native batch path."""
    result = search.completed
    if result is None:
        return None
    targets = state.get("itemized_fact_search_targets") or {}
    return _itemized_search_result_read(state, result, targets, workflow, page_limit=page_limit)
