"""Choose admissible sources and batch independent reads from structured scope."""

from __future__ import annotations

from nullion.tool_repair_contract import recent_native_steps

import json
import logging
import re
from collections import Counter
from typing import Any, Iterable, Mapping
from urllib.parse import parse_qsl, unquote, urldefrag
from uuid import uuid4

from nullion.agent_turn.artifacts import _turn_has_artifact_delivery_contract
from nullion.agent_turn.policy import (
    _unavailable_public_page,
    _page_read_identity,
    _attempted_tool_names,
    _public_read_request,
    _state_is_scheduled_task_run,
    _tool_registry_names,
    _words_of_the_person,
)
from nullion.agent_turn.state import preference_attempted, _agent_turn_was_cancelled, _ControlHandoff
from nullion.public_reading import only_reads_public_pages, reads_public_pages
from nullion.search_coverage import (
    BROWSER_LISTING_TOOLS,
    browser_page_collection,
    is_results_page,
    public_source_url,
)
from nullion.skill_library import SKILL_TOOL
from nullion.tools import (
    MAX_PUBLIC_SEARCH_BATCH,
    ToolResult,
    ToolSideEffectClass,
    normalize_tool_status,
)

logger = logging.getLogger(__name__)


def _same_read_approval_denial(denial, result, approval_id):
    return (
        denial.status == "denied"
        and denial.invocation_id == result.invocation_id
        and denial.tool_name == result.tool_name
        and isinstance(denial.output, Mapping)
        and denial.output.get("requires_approval") is True
        and denial.output.get("approval_id") == approval_id
    )


def _normalized_read_target(url):
    from nullion.task_frames import extract_url_target

    target = extract_url_target(url) if isinstance(url, str) else None
    return target.normalized_value if target is not None else None


def _explicit_read_targets(request):
    return {url for token in str(request or "").split() if (url := _normalized_read_target(token))}


def _supplied_pages(state):
    """The pages that the request itself names as its source, so searches do not take their place.

    If the plan asks for searches, only the person's own words name a source, not a link of an earlier answer.
    A page from an earlier message that was opened then has served its purpose (`opened_links`).
    """
    pages = _explicit_read_targets(_public_read_request(state))
    if not pages or not _plan_asks_for_searches(state.get("tool_results") or ()):
        return pages
    context = state.get("tool_flow_context")
    opened = context.get("opened_links") if isinstance(context, Mapping) else None
    return _explicit_read_targets(_words_of_the_person(state)) - set(opened or ())


def _plan_asks_for_searches(results):
    """Also when its output leaves them out, as it does for a message that brings a link along."""
    if (_publication_scope(results) or {}).get("initial_public_search"):
        return True
    plan = next((row for row in reversed(tuple(results)) if row.tool_name == "request_tool_scope" and row.status == "completed"), None)
    return bool(plan and ((plan.response_requirements or {}).get("_planned_reads") or {}).get("search"))


def _current_completed_receipts(results):
    from nullion.request_outcomes import _reused_observation

    return [row for row in results if row.status == "completed" and not row.error and not _reused_observation(row)]


def _has_unopened_captured_destination(ledger, results, source_ids, explicit_targets):
    from nullion.request_outcomes import (
        _captured_browser_listing_source,
        _listing_url_fields,
    )

    observed_by_receipt = {identity: set() for identity in source_ids}
    for row in ledger["observed_sources"]:
        for identity in source_ids.intersection(row["observation_invocation_ids"]):
            observed_by_receipt[identity].add(row["url"])
    source_results = [
        row for row in results if row.invocation_id in source_ids and isinstance(row.output, Mapping)
    ]
    covered = explicit_targets | {
        _normalized_read_target(url)
        for result in source_results
        for url in _observed_read_targets(result.output, observed_by_receipt[result.invocation_id])
    }
    if any(
        source_ids.intersection(row["discovery_invocation_ids"])
        and (url := _normalized_read_target(row["url"])) is not None
        and url not in covered
        for row in ledger.get("candidates", ())
    ):
        return True
    return any(
        (url := _normalized_read_target(value)) is not None
        and url not in covered
        and _captured_browser_listing_source(
            result, pointer, value, observed=observed_by_receipt[result.invocation_id]
        )
        for result in source_results
        for pointer, value in _listing_url_fields(result)
    )


def _unattempted_public_listing_links(results, invocation_metadata, *, listing_candidates=None, subjects=()):
    """Retire attempted destinations and keep the IDs of the native links behind suggestions."""
    from nullion.request_outcomes import (
        _captured_browser_listing_source,
        _listing_link_records,
        eligible_public_source_receipt,
    )
    from nullion.search_coverage import observed_source_urls

    from nullion.tool_repair_contract import tool_repair_kind

    attempted = set()
    listed = set()
    links = []
    searches = []
    for result in results:
        if any(
            (result.response_requirements or {}).get(marker)
            for marker in ("_retained_observation", "_native_reused_observation")
        ):
            continue
        args = invocation_metadata.get(result.invocation_id, {}).get("arguments")
        pages = (
            args.get("pages") if result.tool_name == "browser_read_pages" and isinstance(args, Mapping) else None
        )
        if isinstance(pages, (list, tuple)):
            # A correctable batch never visited its URLs. Leave denied and
            # terminal attempts retired, even if navigation did not execute.
            if not _source_attempted(result.output) and tool_repair_kind(result) == "correct_arguments":
                continue
            # A known page may fail record extraction without ever yielding
            # visible text. A later text read checks a different prerequisite.
            output_pages = result.output.get("pages") if isinstance(result.output, Mapping) else ()
            text_retry = {
                page["requested_url"]
                for page in (output_pages or ())
                if isinstance(page, Mapping)
                and public_source_url(page.get("requested_url"))
                and page.get("requested_url") == page.get("page_url")
                and page.get("status") == "failed"
                and page.get("read_kind") == "detail"
                and page.get("failure_reason") in {"ambiguous_detail_scope", "expected_detail_heading_missing"}
            }
            # Another listing covered the question before this page loaded.
            # It was never read, so its link stays available.
            unread = {page.get("requested_url") for page in (output_pages or ())
                      if isinstance(page, Mapping) and page.get("failure_reason") == "listing_covered"}
            attempted.update(
                page["url"]
                for page in pages
                if isinstance(page, Mapping)
                and public_source_url(page.get("url"))
                and page["url"] not in unread
                and not (page.get("read_kind") == "detail" and page["url"] in text_retry)
            )
        if (
            result.tool_name == "web_search"
            and isinstance(result.output, Mapping)
            and result.output.get("result_kind") == "public_search_results"
        ):
            searches.append(result)
        if not eligible_public_source_receipt(result):
            continue
        observed = observed_source_urls(result.output, tool_name=result.tool_name)
        attempted.update(url for url in _attempted_read_targets(result.output, observed) if public_source_url(url))
        for pointer, row in _listing_link_records(result, discovery=listing_candidates is not None):
            value = row["url"]
            origin = _captured_browser_listing_source(result, pointer, value, observed=observed)
            if not origin:
                continue
            listed.add(value)
            if listing_candidates is not None:
                links.append((result.invocation_id, pointer, row, origin))
    listed.update(
        url
        for row in _completed_web_search_records(searches)
        if public_source_url(url := row.get("canonical_url") or row.get("url")) is not None
    )
    remaining = _new_gap_destinations(listed, attempted, results=results)
    if listing_candidates is not None:
        from nullion.source_context_projection import listing_content_link

        for invocation, pointer, row, origin in links:
            if row["url"] in remaining:
                title = row.get("text") or row.get("title")
                section = row.get("listing_section") or {}
                listing_candidates.append({"invocation_id": invocation, "json_pointer": pointer,
                                           "snippet": section.get("detail") or row.get("snippet") or "",
                                           "timestamps": section.get("timestamps") or row.get("timestamps") or (),
                                           "record_title": section.get("title"), "record_ref": row.get("listing_record_ref"),
                                           "subject": row.get("listing_subject"),
                                           "source_page_url": origin, "provider_query": row.get("provider_query"),
                                           "content_link": listing_content_link(row),
                                           "heading": bool(row.get("listing_heading_link") or row.get("heading_link")),
                                           "url": row["url"], "title": title if isinstance(title, str) else ""})
        # Use the current item names only to order possible next reads.
        # Never transfer evidence or bind a field on the strength of a match.
        if subjects and len(listing_candidates) > 1 and not any(row.get("provider_query") for row in listing_candidates):
            from nullion.research_ranking import research_text_scores

            scores = research_text_scores([row["title"] for row in listing_candidates], " ".join(subjects))
            if scores is not None:
                listing_candidates[:] = [row for _, row in sorted(
                    zip(scores, listing_candidates, strict=True), key=lambda pair: -pair[0])]
    return remaining


def _plan_public_destination_recovery(
    submission, unopened_links, outcomes, registry, budget, *, citations, errors, results
):
    """Batch only destinations explicitly selected in the draft and captured by a current listing."""
    from nullion.request_outcomes import (
        _CITATION_MARKER,
        _answer_research_urls,
        _unopened_source_link_repair_targets,
    )

    if not any(
        row["required"] and row["status"] == "pending" and row["kind"] in {"fact", "source_link"}
        for row in outcomes.values()
    ):
        return None
    answer = submission["answer"]
    selected = _answer_research_urls(answer)
    selected.update((citations or {}).get(match[1], {}).get("url") for match in _CITATION_MARKER.finditer(answer))
    selected &= unopened_links
    required = set()
    if errors:
        # A factual citation can remain pending while independent, exact
        # source-link prerequisites are checked using current discoveries.
        link_errors = (
            [error for error in errors if outcomes[error["id"]]["kind"] == "source_link"]
            if _fresh_public_link_research(results, outcomes)
            else errors
        )
        if not link_errors:
            return None
        required = _unopened_source_link_repair_targets(
            submission, link_errors, outcomes, results, registry, citation_catalog=citations
        )
        if not required or not required <= unopened_links:
            return None
        selected |= required
    selected = sorted(selected, key=lambda url: (url not in required, answer.find(url) < 0, answer.find(url), url))
    return _public_destination_batch(selected, registry, budget, max_pages=3, results=results)


def _calendar_destinations(items, outcomes, unopened, results):
    """Rank captured day links before inferred item overviews, within the same listing."""
    from urllib.parse import urlsplit
    from nullion.research_dates import selected_calendar_day

    dates = {}
    for item in items:
        outcome = outcomes[item.outcome_id]
        if not outcome["required"] or outcome["status"] != "pending":
            continue
        plan = outcome["itemized"]
        for field in item.field_status(plan).unanswered_fields:
            window = field.get("date_window") or {}
            if window.get("match") == "schedule" and window.get("start") == window.get("end"):
                dates.setdefault(item.presentation.source_url, set()).add(window.get("start"))
    if not dates:
        return
    for receipt in _current_completed_receipts(results):
        if not browser_page_collection(receipt):
            continue
        documents = [doc for doc in receipt.output.get("documents") or ()
                     if isinstance(doc, dict) and isinstance(doc.get("url"), str)]
        # A single shortlist can have several publishers in one discovery batch.
        # Share the requested day, never the evidence or the item's identity.
        shared = set()
        if len(outcomes) == 1 and next(iter(outcomes.values())).get("itemized", {}).get("allow_alternative_items"):
            shared.update(day for doc in documents for day in dates.get(doc["url"], ()))
        for doc in documents:
            source = doc["url"]
            requested = dates.get(source) or shared
            if not requested:
                continue
            for link in doc.get("links") or ():
                url = link.get("url") if isinstance(link, dict) else None
                if (isinstance(url, str) and url in unopened and public_source_url(url)
                        and urlsplit(url)[:3] == urlsplit(source)[:3]
                        and selected_calendar_day(url, [link], requested=requested)):
                    yield url


def _selected_public_destination_checks(submission, unopened_links, outcomes, registry, budget, *, calendars=(), results=()):
    """Read exact current discoveries assigned to a required link or itemized outcome."""
    checks = submission.get("destination_checks") or ()
    if not checks:
        return None
    from nullion.request_outcomes import pending_destination_ids

    eligible = pending_destination_ids(outcomes)
    targets = dict.fromkeys(check["url"] for check in checks
                            if check["outcome"] in eligible and check["url"] in unopened_links)
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    if targets:
        targets.update(dict.fromkeys(calendars))
    return _public_destination_batch(targets, registry, budget, max_pages=MAX_PAGE_READ_BATCH, results=results)


def _search_redirects(urls, results):
    """The captured result of every engine redirect. Only such fragment links have distinct identities."""
    if not any("#" in url for url in urls):
        return {}
    from nullion.search_coverage import browser_search_hits

    return {hit["url"]: hit for row in _current_completed_receipts(results) if browser_page_collection(row)
            for hit in browser_search_hits(row.output) if hit.get("search_redirect")}


def _destination_key(url, redirects=()):
    """Page anchors share a document. Hash routes may select a different document."""
    part = urldefrag(url)
    return url if url in redirects or part.fragment.startswith(("/", "!")) else part.url


def _unique_destinations(urls, *, redirects=()):
    by_resource = {}
    for url in urls:
        by_resource.setdefault(_destination_key(url, redirects), url)
    return tuple(by_resource.values())


def _likely_repeats_last(urls, redirects):
    """Several searches can show one page, each behind a redirect of its own or with other tracking in its address.

    Neither is an identity, so a likely repeat keeps its own read. It only waits for the other pages. Addresses that differ
    only behind the "?" likely repeat a page if one holds all parameters of the other. With another value it is another page.
    An overview such as `?page=event` before `?page=event&id=1` makes that one wait too, although it is another page.
    """
    from nullion.search_coverage import page_address, shown_address

    first, later, shown, direct, whole, queries = [], [], set(), set(), set(), {}
    for url in urls:
        if hit := redirects.get(url):
            text = " ".join(hit["title"].split())
            address = shown_address(hit)
            repeated = text in shown or address in direct
            shown.add(text)
            whole.update({address} - {None})
        else:
            address = page_address(url)
            route = urldefrag(_destination_key(url)).fragment
            query, others = set(parse_qsl(address[2], keep_blank_values=True)), queries.setdefault((*address[:2], route), [])
            repeated = address in whole or any(
                query == other or query & other in (query, other) and query & other for other in others)
            direct.add(address)
            others.append(query)
        (later if repeated else first).append(url)
    return (*first, *later)


def _new_gap_destinations(unopened, observed, *, results=()):
    redirects = _search_redirects(unopened, results)
    seen = {_destination_key(url, redirects) for url in observed}
    return {url for url in unopened if _destination_key(url, redirects) not in seen}


def _attempted_read_targets(output, observed):
    """Exclude exact navigation aliases from discovery without granting citation authority."""
    yield from _observed_read_targets(output, observed)
    if output.get("result_kind") != "browser_page_collection":
        return
    for page in output.get("pages") or ():
        # A replay may lack invocation arguments. A failed text fetch is
        # still an attempt, unlike a failed selector requiring a text read.
        if _unavailable_public_page(page) and page.get("read_kind") == "text":
            if public_source_url(url := page.get("requested_url")):
                yield url
        if not _observed_read_page(page, observed):
            continue
        link = page.get("followed_link")
        if (isinstance(link, Mapping) and public_source_url(link.get("source_url"))
                and public_source_url(url := link.get("destination_url"))):
            yield url


def _current_read_targets(results):
    from nullion.search_coverage import BROWSER_PAGE_READERS, observed_source_urls

    return {
        url
        for row in _current_completed_receipts(results)
        if row.tool_name in BROWSER_PAGE_READERS and isinstance(row.output, Mapping)
        for url in _attempted_read_targets(row.output, observed_source_urls(row.output, tool_name=row.tool_name))
    }


def _eligible_item_counts(items):
    """Count supported picks for discovery. Missing details still need named lookups."""
    return Counter(item.outcome_id for item in items if item.eligible)


def _shortlist_shortfalls(outcomes, items, *, open_only=True):
    """Remaining eligible picks are independent of which lookups have already run."""
    from nullion.research_item_review import _open_itemized_shortlist

    targets = Counter(
        {
            identity: plan.get("minimum", 1)
            for identity, row in outcomes.items()
            if row.get("required")
            and row.get("status") == "pending"
            and (plan := row.get("itemized"))
            and (not open_only or _open_itemized_shortlist(plan))
        }
    )
    return targets - _eligible_item_counts(items)


def _source_attempted(output):
    """A schema error precedes navigation and cannot make the source unavailable."""
    return not isinstance(output, Mapping) or (
        output.get("executed") is not False
        and output.get("reason") != "invalid_tool_arguments"
        and output.get("goal_status") != "blocked"
    )


def _reader_needs_scope_correction(scope, results):
    """Only a current, unsuccessful page read can reopen browser selection."""
    from nullion.request_outcomes import _reused_observation
    from nullion.source_observation_contract import source_execution_blocked

    if scope.get("public_source_scope") == "supplied_only" or scope.get("evidence_policy") == "retained":
        return False
    # A reader amendment consumes the opportunity offered by the failed
    # capture. Its receipt (including a bad amendment) is not another failure
    # of that capture. A fresh unavailable page can offer a new choice.
    latest = next(
        (
            r
            for r in reversed(results)
            if r.tool_name in {"browser_read_pages", "request_tool_scope"} and not _reused_observation(r)
        ),
        None,
    )
    if (
        not latest
        or latest.tool_name != "browser_read_pages"
        or not isinstance(latest.output, Mapping)
        or not _source_attempted(latest.output)
        or source_execution_blocked(latest.output)
    ):
        return False
    return (
        latest.status == "failed"
        or latest.status == "completed"
        and any(map(_unavailable_public_page, latest.output.get("pages") or ()))
    )


def _uncaptured_destination_batch(result):
    """A failed page read can leave other gaps available for review."""
    return bool(result and browser_page_collection(result)
                and result.status == "failed" and not result.output.get("documents"))


def _empty_destination_batch(result):
    """Only source misses are eligible for an automatic replacement."""
    if not _uncaptured_destination_batch(result):
        return False
    pages = result.output.get("pages")
    return bool(pages) and all(map(_unavailable_public_page, pages))


def _planned_empty_comparison_source_read(state, new_results, workflow, *, publication_items=None):
    """Reuse the existing search results for a comparison source that captured no content."""
    if workflow is None or state.get("itemized_alternate_read_attempted"):
        return None
    pages = [page for row in new_results if browser_page_collection(row) for page in row.output.get("pages") or ()]
    empty_urls = {page.get("requested_url") for page in pages if _unavailable_public_page(page)}
    if publication_items is not None:
        backed_sources = {
            item.presentation.source_url
            for item in publication_items
            if any(
                field.kind == "fact" and (field.value is not None or field.statement)
                for field in item.presentation.fields
            )
        }
        empty_urls.update(
            page.get("requested_url") or page.get("page_url")
            for page in pages
            if page.get("status") == "completed" and page.get("page_url") not in backed_sources
        )
    if (
        not empty_urls
        or not any(
            outcome["required"]
            and outcome["status"] == "pending"
            and (plan := outcome.get("itemized"))
            and plan.get("minimum", 1) > 1
            and not plan.get("allow_alternative_items")
            for outcome in workflow.outcomes.values()
        )
        or _state_is_scheduled_task_run(state)
        or _turn_has_artifact_delivery_contract(state)
        or _supplied_pages(state)
    ):
        return None
    read_urls = {
        page.get("requested_url") or page.get("page_url") for page in pages if page.get("status") == "completed"
    } - empty_urls
    from nullion.search_coverage import search_result_groups

    for search in reversed(_current_completed_receipts(state["tool_results"])):
        queries, candidates = search_result_groups(search)
        if len(queries) < 2:
            continue
        empty_groups = {
            row.get("query_index")
            for row in candidates
            if (row.get("canonical_url") or row.get("url")) in empty_urls
        }
        covered_groups = {
            row.get("query_index")
            for row in candidates
            if (row.get("canonical_url") or row.get("url")) in read_urls
        }
        targets = {query: None for index, query in enumerate(queries) if index in empty_groups - covered_groups}
        if targets and (read := _itemized_search_result_read(state, search, targets, workflow)):
            return read
    return None


def _links_below_results(records):
    """Links to the site of the result above them that show no address of their own, as a result does."""
    from nullion.evidence_alignment import publisher_key

    below, shown, results = set(), {}, set()
    for hit in records:
        url, index = hit.get("canonical_url") or hit.get("url"), hit.get("query_index")
        if not isinstance(url, str) or not isinstance(hit.get("title"), str):
            continue
        if address := next(filter(public_source_url, hit["title"].split()), None):
            shown[index] = publisher_key(address)
            results.add(url)
        elif not hit.get("search_redirect") and shown.get(index) == publisher_key(url):
            below.add(url)
    # What one search lists below a result can be a result of another search.
    return below - results


def _videos_after_the_first(records, destinations):
    """Results that show a running time on their first line, except the one an engine puts first.

    Engines show a row of videos above the pages, and there is little to read on them. One is still opened, for a request that wants it.
    """
    videos = {hit.get("canonical_url") or hit.get("url") for hit in records if isinstance(hit.get("title"), str)
              and re.match(r"\s*\d{1,2}:\d{2}(?::\d{2})?[^\S\n]*\n", hit["title"])}
    return set([url for url in destinations if url in videos][1:])


def _itemized_search_result_read(state, result, targets, workflow, *, page_limit=None, page_goal=None, subjects=()):
    from more_itertools import roundrobin
    from nullion.evidence_alignment import publisher_key, requested_names
    from nullion.page_answer import holds_words
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH
    from nullion.research_budget import current_budget
    from nullion.research_ranking import requested_publisher_leads, search_site
    from nullion.search_coverage import search_result_sites

    if workflow is None or not (budget := current_budget()):
        return None
    from nullion.search_coverage import search_result_groups

    queries, records = search_result_groups(result)
    discovery = targets is None
    if discovery:
        targets = {query: None for query in queries if isinstance(query, str)}
    if not targets or not records:
        return None
    metadata = state.get("invocation_metadata") or {}
    gaps = {gap["gap_id"]: gap for gap in state.get("itemized_dispatched_gaps") or ()}
    listing = [] if any(gap.get("kind") == "source_link" for gap in gaps.values()) else None
    unopened = _unattempted_public_listing_links(state["tool_results"], metadata, listing_candidates=listing)
    observed = _current_read_targets(state["tool_results"]) if discovery else set()
    policy = BrowserPolicy()
    outcomes = getattr(workflow, "outcomes", {})
    preferred_links = preference_attempted(state, outcomes)
    target = page_limit if page_limit is not None else page_goal
    per_query = min(target, MAX_PAGE_READ_BATCH) if target is not None else 1 if preferred_links else 2
    broad_queries = sum(subject is None for subject in targets.values())
    plans = [row["itemized"] for row in outcomes.values()
             if row["required"] and row["status"] == "pending" and row.get("itemized")]
    remaining = _shortlist_shortfalls(outcomes, state.get("retained_itemized_results", ())).total()
    max_pages = per_query if target is not None else per_query * len(targets)
    if page_limit is None and broad_queries and not preferred_links:
        max_pages = max(max_pages, remaining, broad_queries)
    eligible = {}
    covered = set()
    # A refused, named query may still have a destination in an earlier
    # search. Use the same identifier matcher as publication, never an
    # unrelated result simply because the reader has spare capacity.
    identifiers = tuple({"name": name, "evidence_name": name} for name in subjects)
    for candidate in records:
        if identifiers and not requested_names(identifiers, candidate.get("title")):
            continue
        index = candidate.get("query_index", 0 if len(queries) == 1 else None)
        if type(index) is not int or not 0 <= index < len(queries):
            continue
        query = queries[index]
        if not isinstance(query, str) or query not in targets:
            continue
        url = candidate.get("canonical_url") or candidate.get("url")
        if isinstance(url, str) and url in observed:
            covered.add(index)
        if isinstance(url, str) and url in unopened and policy.is_allowed(url):
            eligible.setdefault(index, {}).setdefault(url, candidate)
    # Interleave queries, never re-score a provider's list. Keep results from
    # the same host together in their original positions.
    groups = []
    wanted = set()
    # The links an engine shows below a result lead elsewhere on that site.
    below = _links_below_results(records)
    for index in sorted(eligible, key=lambda i: (i in covered, i)):
        group = eligible[index]
        query = queries[index]
        if gap := gaps.get(targets[query]):
            if gap.get("kind") == "source_link" and gap.get("evidence_needed"):
                from nullion.evidence_alignment import title_key

                # A repeated link label can suggest an extra read, never
                # establish identity or displace a higher-ranked result.
                label = title_key(gap["evidence_needed"])
                wanted.update(row["url"] for row in listing if row["url"] in group and not row["provider_query"]
                              and row["source_page_url"] == gap.get("source_url") and title_key(row["title"]) == label)
            plan = outcomes.get(gap.get("outcome"), {}).get("itemized") or {}
            siblings = plan.get("requested_subjects") or ()
            if siblings and gap.get("subject"):
                group = {url: hit for url, hit in group.items()
                         if not (owners := requested_names(siblings, hit.get("title")))
                         or gap["subject"] in owners}
                if not group:
                    continue
            if gap.get("subject") and gap.get("kind") != "source_link":
                # An engine without a fitting page still fills its list. Its first result stays, because a page can name the item in another way.
                top = next(iter(group))
                group = {url: hit for url, hit in group.items() if url == top or holds_words(
                    " ".join(str(hit.get(key) or "") for key in ("title", "snippet")) + " " + unquote(url), gap["subject"])}
        if targets[query] and per_query > 1:
            first = publisher_key(next(iter(group)))
            if other := next((url for url in group if publisher_key(url) != first and url not in below), None):
                wanted.add(other)
        groups.append(group)
        wanted.update(requested_publisher_leads([url for url in group if url not in below], plans, query))
    destinations = dict.fromkeys(roundrobin(*groups))
    # Every result goes before the links below results. A link the request itself asks for keeps its place.
    destinations = dict.fromkeys(sorted(destinations, key=((below | _videos_after_the_first(records, destinations)) - wanted).__contains__))
    if page_limit is None:
        # Extend the prefix for requested publishers without promoting a
        # later hit. A domain is a lead, never verification.
        if remaining > 1 and broad_queries == len(queries) and not subjects and not preferred_links:
            # Dates in search snippets can describe another record. Keep
            # alternatives available for verification in the same batch.
            if any(field.get("date_window") for plan in plans for field in plan["fields"]):
                max_pages = MAX_PAGE_READ_BATCH
            scoped = {url for index, group in eligible.items()
                      if any(search_site(term) for term in queries[index].split()) for url in group}
            if len(scoped) < len(destinations):
                # An engine's redirect hides the site that its result shows.
                sites = search_result_sites((result,), destinations)
                max_pages = max(max_pages, len(scoped) + len({
                    publisher_key(f"https://{sites[url]}" if sites.get(url) else url) for url in destinations if url not in scoped}))
        for i, url in enumerate(destinations, 1):
            if url in wanted:
                max_pages = max(max_pages, i)
    selected = _public_destination_batch(destinations, state["tool_registry"], budget, max_pages=max_pages,
                                         results=(result,))
    logger.info(
        "Itemized research continuation: eligible=%d selected=%d native_used=%d native_limit=%d reserved=%d",
        sum(map(len, eligible.values())),
        len(selected["input"]["pages"]) if selected else 0,
        budget.native_calls,
        budget.limits()["native_calls"],
        len(budget.source_reservation("browser_read_pages")),
    )
    return selected


def _public_destination_read_handoff(results, unopened_links) -> int:
    """Count consecutive discovery calls if their destinations are ready to inspect."""
    discoveries = []
    for row in reversed(_current_completed_receipts(results)):
        if browser_page_collection(row):
            break
        if (
            row.tool_name == "web_search"
            and isinstance(row.output, Mapping)
            and row.output.get("result_kind") == "public_search_results"
        ):
            discoveries.append(row)
    if not discoveries:
        return 0
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    policy = BrowserPolicy()
    destinations = {
        url
        for row in _completed_web_search_records(discoveries)
        if isinstance(url := row.get("canonical_url") or row.get("url"), str)
        and url in unopened_links
        and policy.is_allowed(url)
    }
    # A single search that found distinct destinations already warrants a
    # batch suggestion. Keep discovery available while relevance is assessed.
    return len(discoveries) if destinations and (len(discoveries) >= 2 or len(destinations) >= 2) else 0


def _fresh_public_link_research(results, outcomes, *, include_listed_links=False, allow_fact_only=False):
    scope = next(
        (
            row.output
            for row in reversed(results)
            if row.tool_name == "request_tool_scope"
            and row.status == "completed"
            and isinstance(row.output, Mapping)
            and row.output.get("capabilities")
        ),
        {},
    )
    return scope.get("evidence_policy") == "fresh" and _public_research_scope(
        scope, outcomes, include_listed_links=include_listed_links, allow_fact_only=allow_fact_only
    )


def _control_discovery(row):
    """Use only a fresh observed destination, without claiming the interaction ran."""
    from nullion.request_outcomes import _reused_observation
    from nullion.search_coverage import discovered_source_rows
    from nullion.source_observation_contract import browser_preflight_interrupted

    output = row.output
    if (row.status != "completed" or row.error or _reused_observation(row)
            or not isinstance(output, Mapping) or browser_preflight_interrupted(output)):
        return False
    if row.tool_name == "web_search" and output.get("result_kind") == "public_search_results":
        return any(isinstance(hit, Mapping) and public_source_url(hit.get("canonical_url") or hit.get("url"))
                   for hit in discovered_source_rows(output) or ())
    return row.tool_name == "browser_read_pages" and browser_page_collection(row) and any(
        isinstance(page, Mapping) and page.get("status") == "completed" and not page.get("error")
        and not page.get("reused_from") and public_source_url(page.get("page_url"))
        for page in output.get("pages") or ())


def _pending_controls(capture, scope, registry):
    """Only the current, scoped native tab can supply a fresh read before publication."""
    from nullion.tools import native_tool_metadata

    session = capture.output.get("session_id")
    spec = native_tool_metadata(registry, "browser_snapshot")
    allowed = (scope.get("evidence_policy") != "retained" and isinstance(session, str) and session and spec is not None
               and getattr(spec, "side_effect_class", None) == ToolSideEffectClass.READ and not spec.requires_approval
               and "browser_snapshot" in _tool_registry_names(registry))
    return _ControlHandoff("pending_controls", capture.invocation_id, session if allowed else None)


def _control_handoff(results, scope, registry=None) -> _ControlHandoff | None:
    """Keep an authorized control step visible without counting it as a new read."""
    from nullion.request_outcomes import _live_browser_continuations, _reused_observation
    from nullion.retained_work_context import INSPECT_TOOL, inspection_uses_only
    from nullion.source_context_projection import native_browser_step
    from nullion.source_observation_contract import browser_preflight_interrupted, failed_browser_preflight

    available = scope.get("available_tools") or ()
    worker = "browser_run_task" in (scope.get("required_tool_names") or ())
    selected = set(scope.get("selected_tool_names") or ()).intersection(available)
    if scope.get("public_source_scope") == "supplied_only":
        return None
    steps = recent_native_steps(results)
    # Scope selection and local inspections change access or the visible
    # window, never the live tab. Resolve them together against one capture.
    inspections = {}
    preview_session = None
    scope_seen = False
    for row, program in steps:
        if row.status != "completed" or row.error:
            return None
        if row.tool_name == INSPECT_TOOL:
            if (row.invocation_id in inspections or not isinstance(row.output, Mapping)
                    or _reused_observation(row) or not row.output.get("new_window_chars")):
                return None
            inspections[row.invocation_id] = row.output
        elif row.tool_name == "browser_find":
            # A label preview has no actionable IDs. Resolve the contiguous
            # read-only trail back to the capture that still owns the tab.
            preview = row.output if isinstance(row.output, Mapping) else {}
            session = preview.get("session_id")
            if (not session or _reused_observation(row) or browser_preflight_interrupted(preview)
                    or (preview.get("observation_coverage") or {}).get("kind") != "element_label_preview"
                    or preview_session and preview_session != session):
                return None
            preview_session = session
        elif row.tool_name == "request_tool_scope":
            from nullion.turn_context_policy import _BROWSER_INTERACTION_SCOPE_TOOLS

            if (scope_seen or row.output is not scope or _reused_observation(row) or scope.get("outcome_validation_error")
                    or not set(scope.get("selected_tool_names") or ()).intersection(available, _BROWSER_INTERACTION_SCOPE_TOOLS)):
                return None
            # Only the current grant can extend the live capture.
            scope_seen = True
        else:
            break
    else:
        return None
    if not isinstance(row.output, Mapping) or browser_preflight_interrupted(row.output):
        return None
    if preview_session and row.output.get("session_id") != preview_session:
        return None
    # A native snapshot can be the planner's chosen route without a worker.
    # Keep worker preflights and discovery exclusive to worker plans.
    if not worker and (row.tool_name == "browser_run_task" or scope.get("evidence_policy") == "retained"
                       or not selected):
        return None
    if inspections:
        # Controls belong to the live capture, never to inspected content.
        session = row.output.get("session_id")
        # A read-only preflight can follow a control capture. Keep its own
        # next step, never transfer element IDs from the inspected snapshot.
        preflight = row.tool_name == "browser_run_task" and native_browser_step(row.output) is not None
        if not session or not (row.output.get("snapshot") or preflight) or _reused_observation(row):
            return None
        from nullion.browser_capture_contract import closed_browser_session

        ids = set()
        # A delegated read may have requested this native snapshot from
        # a temporary tab. Inspecting that read does not replace our tab.
        if row.tool_name == "browser_snapshot":
            prior, _ = next(steps, (None, None))
            if (prior and prior.tool_name == "browser_run_task" and prior.status == "completed"
                    and not prior.error and not _reused_observation(prior)
                    and isinstance(prior.output, Mapping) and native_browser_step(prior.output)
                    and not browser_preflight_interrupted(prior.output)):
                ids.add(prior.invocation_id)
        for receipt in reversed(results):
            if closed_browser_session(receipt) == session:
                break
            if (isinstance(receipt.output, Mapping) and receipt.output.get("session_id") == session
                    and receipt.tool_name.startswith("browser_") and not _reused_observation(receipt)):
                ids.add(receipt.invocation_id)
        if not all(inspection_uses_only(output, ids) for output in inspections.values()):
            return None
    if row.tool_name == "browser_run_task" and not _reused_observation(row):
        from nullion.search_coverage import public_source_url
        from nullion.source_observation_contract import pending_worker_controls

        if ("browser_run_task" in available and pending_worker_controls(row.output)
                and public_source_url(row.output["continuation"].get("source_url"))):
            return _ControlHandoff("released_controls", row.invocation_id)
    if "browser_snapshot" not in available:
        return None
    if _reused_observation(row):
        # A single adjacent cache hit can return the *original* pending step.
        # It is neither fresh evidence nor permission to repeat an action.
        reused = (row.response_requirements or {}).get("_native_reused_observation")
        if (row.tool_name == "browser_run_task" and isinstance(reused, Mapping)
                and reused.get("same_request") and reused.get("external_read_executed") is False
                and (previous := next(steps, (None, None))[0]) and previous.tool_name == "browser_run_task"
                and previous.invocation_id == reused.get("source_invocation_id")
                and previous.status == "completed" and not previous.error and not _reused_observation(previous)
                and native_browser_step(previous.output) is not None):
            return _ControlHandoff("cached_preflight", row.invocation_id)
        return None
    if row.tool_name == "browser_run_task" and native_browser_step(row.output) is not None:
        return _ControlHandoff("preflight", row.invocation_id)
    capture = row
    observations = [row]
    if not isinstance(row.output.get("snapshot"), Mapping) and row.output.get("session_id") and registry:
        from nullion.source_observation_contract import browser_capture_proves_ready_read
        from nullion.tools import native_tool_metadata

        kind = row.output.get("result_kind")
        if (row.tool_name in BROWSER_LISTING_TOOLS and kind in {"browser_rendered_text", "browser_item_collection"}
                and native_tool_metadata(registry, row.tool_name) and row.output.get("goal_status") != "blocked"
                and browser_capture_proves_ready_read(row.output, kind)):
            # A current-tab read can describe a control without carrying its ID.
            # Keep only the adjacent live capture from this session. The same
            # continuation owner as recovery checks for navigation and access.
            capture = next(steps, (None, None))[0]
            if (not capture or capture.status != "completed" or capture.error or _reused_observation(capture)
                    or not isinstance(capture.output, Mapping)
                    or capture.output.get("session_id") != row.output["session_id"]
                    or browser_preflight_interrupted(capture.output)):
                return None
            observations.insert(0, capture)
        if not isinstance(capture.output.get("snapshot"), Mapping):
            # The action ran without observe_after. Only a fresh snapshot can
            # locate the new controls. Never reuse the pre-action snapshot.
            spec = native_tool_metadata(registry, capture.tool_name)
            verification = capture.output.get("state_verification")
            navigation = (capture.output.get("result_kind") == "browser_navigation"
                          and isinstance(verification, Mapping) and verification.get("navigation_completed") is True
                          and "browser_snapshot" in selected)
            if (spec and (navigation or getattr(spec, "code_mode_ui_interaction", False))
                    and capture.tool_name in (available if worker else selected)
                    and capture.output.get("executed") is not False and not capture.output.get("observation_status")
                    and capture.output.get("goal_status") != "blocked"):
                return _pending_controls(capture, scope, registry)
    if isinstance(capture.output.get("snapshot"), Mapping):
        live = _live_browser_continuations(observations, registry) if registry else ()
        continuation = next((item for item in live if item["invocation_id"] == capture.invocation_id), None)
        if not continuation:
            return None
        if not worker and not selected.intersection(continuation["action_tools"].values()):
            return None
        readiness = capture.output.get("observation_readiness")
        if isinstance(readiness, Mapping) and readiness.get("reason") == "source_not_ready":
            return _pending_controls(capture, scope, registry)
        # Only this capture has a snapshot. Retain its native IDs for compact review.
        return _ControlHandoff("controls", capture.invocation_id, continuation=continuation)
    # One program can search and read in the same turn. Consume its
    # contiguous discovery steps, never another program or a prior action.
    if not worker or not _control_discovery(row):
        return None
    prior, owner = next(steps, (None, None))
    while prior and program and owner is program and _control_discovery(prior):
        prior, owner = next(steps, (None, None))
    if not prior or _reused_observation(prior) or not isinstance(prior.output, Mapping):
        return None
    if prior.tool_name == "request_tool_scope":
        if (prior.status == "completed" and not prior.error and prior.output is scope
                and not scope.get("outcome_validation_error")
                and row.tool_name in (scope.get("selected_tool_names") or ())):
            return _ControlHandoff("discovery", row.invocation_id)
    elif prior.tool_name == "browser_run_task" and not browser_preflight_interrupted(prior.output):
        if prior.status == "completed" and not prior.error and native_browser_step(prior.output):
            return _ControlHandoff("discovery", row.invocation_id)
        if prior.status == "failed" and (prior.output.get("reason") == "browser_interaction_source_not_observed"
                or (failed_browser_preflight(prior) or {}).get("execution_kind") == "adaptive_interaction"):
            return _ControlHandoff("discovery", row.invocation_id)
    return None


def _publication_scope(results, *, registry=None):
    """Prefer an explicit selection. A fresh follow-up can own its new receipts
    without broadening discovery or admitting reads from the prior turn.
    """
    decision = getattr(registry, "turn_tool_scope_decision", None)
    current = getattr(decision, "valid", False) and getattr(decision, "evidence_policy", None) == "fresh"
    results = tuple(results)
    return next(
        (
            _without_an_unused_helper(results, index) or row.output
            for index, row in reversed(tuple(enumerate(results)))
            if row.tool_name == "request_tool_scope"
            and row.status == "completed"
            and not row.error
            and isinstance(row.output, Mapping)
            and (
                row.output.get("capabilities")
                or row.output.get("evidence_policy") in {"retained", "mixed"}
                and row.output.get("selected_retained_receipt_ids")
            )
        ),
        {"evidence_policy": "fresh"} if current else {},
    )


# What a plan may ask for only to read a page that failed. A file or an account is a source of its own and never counts,
# and neither does anything that changes something.
_LOCAL_HELPERS = frozenset({"local_shell"})
_LOCAL_READERS = frozenset({"terminal_exec"})


def _without_an_unused_helper(results, index):
    """The plan at this place as one for public pages only, if the local helper it added turned out not to be needed.

    A page that can't be read makes the plan ask for a helper, such as a program for a PDF. The goals stay the same. Once that same
    page was read after all and the helper was never used, the answer comes from public pages like any other. The turn keeps its
    tools, only the way the answer is written changes.
    """
    from nullion.request_outcomes import _reused_observation
    from nullion.retained_work_context import INSPECT_TOOL
    from nullion.source_observation_contract import source_execution_blocked

    def public(name):
        return name == "web_search" or name.startswith("browser_")

    def goals(scope):
        rows = (scope.get("request_outcomes") or {}).get("outcomes") or ()
        return {(row.get("id"), row.get("kind"), row.get("description"), bool(row.get("required"))) for row in rows}

    plan, required = results[index].output, results[index].output.get("required_tool_names") or ()
    helpers = {str(name).lower() for name in plan.get("capabilities") or ()} - {"web"}
    if (not reads_public_pages(plan) or not helpers or not helpers <= _LOCAL_HELPERS
            or not all(public(name) or name in _LOCAL_READERS for name in required)):
        return None
    before = next((row.output for row in reversed(results[:index]) if row.tool_name == "request_tool_scope"
                   and row.status == "completed" and isinstance(row.output, Mapping) and row.output.get("capabilities")), {})
    if not only_reads_public_pages(before) or not goals(plan) or goals(plan) != goals(before):
        return None
    # A program's own calls stand here as receipts too. The program itself and a look into saved results open no source.
    later = results[index + 1:]
    if any(not public(row.tool_name) and row.tool_name not in {"request_tool_scope", "code_mode", INSPECT_TOOL, SKILL_TOOL} for row in later):
        return None
    failed = {_normalized_read_target(page.get("requested_url")) for row in results[:index] if browser_page_collection(row)
              for page in row.output.get("pages") or () if isinstance(page, Mapping) and page.get("status") == "failed"} | {
        _normalized_read_target(row.output.get("page_url")) for row in results[:index]
        if row.tool_name == "browser_run_task" and source_execution_blocked(row.output)}
    read = {_normalized_read_target(document.get("url")) for row in later
            if row.status == "completed" and not row.error and not _reused_observation(row) and browser_page_collection(row)
            for document in row.output.get("documents") or ()
            if isinstance(document, Mapping) and str(document.get("text") or "").strip()}
    if not (failed & read) - {None}:
        return None
    return {**plan, "capabilities": before["capabilities"], "required_tool_names": [name for name in required if public(name)]}


def scope_selected(scope, registry=None) -> bool:
    """Whether this turn chose its sources. The default policy alone is not a choice.

    The turn's own decision can already hold a limit, such as supplied pages only.
    """
    if not scope or scope.keys() - {"evidence_policy"}:
        return bool(scope)
    decision = getattr(registry, "turn_tool_scope_decision", None)
    return any(getattr(decision, limit, None) not in (None, False, (), "none", "unspecified") for limit in (
        "public_source_scope", "browser_only", "connector_app_ids", "requested_artifact_extensions",
        "required_embedded_media_extensions", "source_artifact_delivery_requested", "scheduler_action",
        "skill_pack_action", "tracking_mode"))


def _publication_receipts(results, scope):
    """Use the current scope's selection, even when several selections share a turn."""
    from nullion.source_context_projection import partial_mail_read

    selected = set(scope.get("selected_retained_receipt_ids") or ())
    parents = scope.get("evidence_policy") in {"retained", "mixed"}
    for row in results:
        origin = (row.response_requirements or {}).get("_retained_observation")
        if (
            (row.response_requirements or {}).get("_native_reused_observation")
            or row.error
            and (origin or not partial_mail_read(row))
        ):
            continue
        if not origin or (
            parents
            and isinstance(origin, Mapping)
            and origin.get("parent_turn_id")
            and (not selected or row.invocation_id in selected)
        ):
            yield row


def _companion_account_sources(checkpoint, results, registry):
    """Keep a mixed answer private, even when the last tool selection was public."""
    from nullion.request_outcomes import _account_read_receipt, _reused_observation

    if not checkpoint or not any(
        row["required"] and row["kind"] == "fact" and not row.get("itemized")
        for row in checkpoint.outcomes.values()
    ):
        return ()
    return tuple(row for row in results if not _reused_observation(row) and _account_read_receipt(registry, row))


def _captured_item_scope(scope, outcomes, results, source_completed, required_tools, *, companion_read=False):
    """An admitted page can support publication without granting a new tool scope."""
    from nullion.request_outcomes import (
        _reused_observation,
        eligible_public_source_receipt,
    )
    from nullion.search_coverage import observed_source_urls

    # Each new scope reports tools missing from that selection. A completed
    # account read may belong to an earlier selection in this same turn.
    required = set(required_tools).union(scope.get("unavailable_required_tool_names") or ())
    attempted = _attempted_tool_names(
        row
        for row in results
        if row.status in {"completed", "failed"}
        and not _reused_observation(row)
        and _source_attempted(row.output)
    )
    captured = {**scope, "unavailable_required_tool_names": required - attempted}
    if (
        not _public_research_scope(captured, outcomes, include_listed_links=True, captured_only=True)
        or not any(row["required"] and row.get("itemized") for row in outcomes.values())
        or any(row.status == "approval_required" for row in results)
    ):
        return False
    if companion_read and attempted.intersection(BROWSER_LISTING_TOOLS):
        # A failed browser read cannot erase a successful companion read.
        return True
    return any(
        row.tool_name in BROWSER_LISTING_TOOLS
        and source_completed(row)
        and eligible_public_source_receipt(row)
        and observed_source_urls(row.output, tool_name=row.tool_name)
        for row in _publication_receipts(results, scope)
    )


def _companion_discovery_allowed(scope, results):
    """A public data read does not revoke a selected web reader. Recording stays web-only."""
    from nullion.request_outcomes import eligible_public_source_receipt
    from nullion.retained_work_context import INSPECT_TOOL, inspection_uses_only
    from nullion.search_coverage import PUBLIC_RESEARCH_TOOLS
    from nullion.turn_context_policy import _DIRECT_PUBLIC_READ_CAPABILITY_TAGS, _exact_scope_tools_for_capability

    capabilities = set(scope.get("capabilities") or ())
    if not (
        scope.get("evidence_policy") == "fresh"
        and scope.get("public_source_scope") != "supplied_only"
        and "browser_read_pages" in (scope.get("selected_tool_names") or ())
        and {"web"} < capabilities <= {"web"} | _DIRECT_PUBLIC_READ_CAPABILITY_TAGS
        and _public_source_scope_ready(scope, captured_only=True)
    ):
        return False
    # Check all receipts, including earlier scopes and nested reads, independently
    # of whether the planner made a private finding required or optional.
    names = set()
    readers = PUBLIC_RESEARCH_TOOLS - {"browser_run_task"}
    reads = {row.invocation_id for row in results
             if row.tool_name in readers and eligible_public_source_receipt(row)}
    for result in results:
        if result.tool_name == INSPECT_TOOL:
            if not isinstance(result.output, dict) or not inspection_uses_only(result.output, reads):
                return False
        elif result.tool_name == "code_mode":
            output = result.output or {}
            if not isinstance(output, Mapping) or output.get("host_calls"):
                return False
            for key in ("operations", "native_observations"):
                rows = output.get(key) or ()
                if not isinstance(rows, (list, tuple)):
                    return False
                for row in rows:
                    if not isinstance(row, Mapping) or not isinstance(row.get("tool_name"), str):
                        return False
                    if row.get("operation_kind", "read") != "read":
                        return False
                    names.add(row["tool_name"])
        elif result.tool_name not in {"request_tool_scope", SKILL_TOOL}:
            names.add(result.tool_name)
    return names - readers <= {
        name for cap in capabilities - {"web"} for name in _exact_scope_tools_for_capability(cap, names)
    }


def _plans_new_public_reads(scope):
    """A saved source can accompany a new search explicitly assigned by the planner.

    Saved pages can come with the turn or be selected by the plan. Neither replaces the search.
    """
    policy = scope.get("evidence_policy")
    return policy == "fresh" or (policy == "mixed" and bool(scope.get("initial_public_search")))


def _public_source_scope_ready(scope, *, captured_only=False):
    if any(scope.get(key) for key in ("source_selection_required", "source_resolution_required",
                                      "missing_connector_app_scope")):
        return False
    missing = set(scope.get("unavailable_required_tool_names") or ())
    if captured_only:
        return not missing
    if not only_reads_public_pages(scope):
        return False
    if not missing:
        return True
    # A missing companion cannot authorize or cancel an already granted public
    # read. Keep the missing tool on the receipt for completion and disclosure.
    required = set(scope.get("required_tool_names") or ())
    selected = set(scope.get("selected_tool_names") or ())
    return (_plans_new_public_reads(scope)
            and bool(required) and required <= selected <= {"browser_read_pages", "web_search"}
            and missing.isdisjoint(selected)
            and missing | required == set(scope.get("requested_required_tool_names") or ()))


def _public_research_scope(
    scope, outcomes, *, include_listed_links=False, allow_fact_only=False, captured_only=False
):
    """Publication uses the same evidence contract regardless of which turn supplied the captures."""
    kinds = {row["kind"] for row in outcomes.values() if row["required"]}
    has_answer = (
        "source_link" in kinds
        or (include_listed_links and "listed_link" in kinds)
        or (allow_fact_only and kinds & {"fact", "computation"})
        or any(row["required"] and row.get("itemized") for row in outcomes.values())
    )
    return (
        _public_source_scope_ready(scope, captured_only=captured_only)
        and scope.get("evidence_policy") in {"fresh", "mixed", "retained"}
        and has_answer
        and kinds <= {"fact", "source_link", "listed_link", "read_coverage", *(("computation",) if allow_fact_only else ())}
    )


def _checked_public_research_sources(results, source_completed):
    """Support a partial reply with public sources actually opened this turn."""
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.redaction import redact_text
    from nullion.request_outcomes import literal_research_excerpt
    from nullion.search_coverage import observed_source_urls

    current = _current_completed_receipts(results)
    observed = {
        url
        for row in current
        if browser_page_collection(row) and source_completed(row)
        for url in observed_source_urls(row.output, tool_name=row.tool_name)
    }
    policy = BrowserPolicy()
    sources = {}
    for row in _completed_web_search_records(reversed(current)):
        url = row.get("canonical_url") or row.get("url")
        if (
            not isinstance(url, str)
            or url in sources
            or url not in observed
            or public_source_url(url) is None
            or not policy.is_allowed(url)
        ):
            continue
        title = literal_research_excerpt(redact_text(" ".join(str(row.get("title") or "").split())))[:150]
        sources[url] = f"{title} — {url}" if title else url
        if len(sources) == 3:
            break
    return list(sources.values())


def _public_destination_batch(selected, registry, budget, *, max_pages, layout_goal=None, results=()):
    """A single independent action uses the same capacity and policy as a larger plan."""
    batches = _public_destination_batches(selected, registry, budget, max_pages=max_pages, layout_goal=layout_goal,
                                          results=results)
    return batches[0] if batches else None


def _public_batch_reader(registry):
    if "browser_read_pages" in _tool_registry_names(registry):
        spec = registry.get_spec("browser_read_pages")
        if (spec.side_effect_class == ToolSideEffectClass.READ and not spec.requires_approval
                and spec.independent_batch == ("pages", "independent_pages")):
            return spec
    return None


def _remaining_page_reads(budget, name):
    return budget.limits()["native_calls"] - budget.native_calls - len(budget.source_reservation(name))


def _public_destination_batches(urls, registry, budget, *, max_pages=None, layout_goal=None, read_kind="text",
                                results=()):
    from more_itertools import chunked
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    if not urls or not (spec := _public_batch_reader(registry)):
        return ()
    available = _remaining_page_reads(budget, spec.name)
    if max_pages is not None:
        available = min(available, max_pages)
    if available <= 0:
        return ()
    allowed = tuple(filter(BrowserPolicy().is_allowed, urls))
    # Search redirect fragments can identify distinct publisher destinations.
    redirects = _search_redirects(allowed, results)
    selected = _likely_repeats_last(_unique_destinations(allowed, redirects=redirects), redirects)[:available]
    capture = {"read_kind": "items", "layout_goal": layout_goal} if layout_goal else {"read_kind": read_kind}
    return [
        {"type": "tool_use", "id": "verify-destinations-" + uuid4().hex, "name": spec.name,
         "input": {"pages": [{"url": url, **capture} for url in group], "independent_pages": True}}
        for group in chunked(selected, MAX_PAGE_READ_BATCH)
    ]


def _split_known_read_batch(response, request, discovered_urls, registry, budget, *, results=()):
    """Dispatch oversized independent reads in the same turn as valid native batches."""
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    completion = response.get("completion") or {}
    if isinstance(completion, Mapping) and completion.get("status") == "incomplete":
        return None
    calls = [
        block
        for block in response.get("content") or ()
        if isinstance(block, dict) and block.get("type") == "tool_use"
    ]
    if len(calls) != 1 or calls[0].get("name") != "browser_read_pages" or calls[0].get("input_error"):
        return None
    arguments = calls[0].get("input")
    if (
        not isinstance(arguments, dict)
        or arguments.keys() != {"pages", "independent_pages"}
        or arguments["independent_pages"] is not True
        or not isinstance(pages := arguments["pages"], list)
        or len(pages) < MAX_PAGE_READ_BATCH
    ):
        return None
    explicit_urls = dict.fromkeys(
        url for token in str(request or "").split() if (url := _normalized_read_target(token))
    )
    redirects = _search_redirects(discovered_urls, results)

    def identity(url):
        return url if url in redirects else _normalized_read_target(url)

    known_urls = set(explicit_urls)
    known_urls.update(filter(None, map(identity, discovered_urls)))
    if any(
        not isinstance(page, dict)
        or page.keys() != {"url", "read_kind"}
        or page["read_kind"] != "text"
        or not isinstance(page["url"], str)
        or identity(page["url"]) not in known_urls
        for page in pages
    ):
        return None
    urls = {identity(page["url"]): page["url"] for page in pages}
    if len(urls) <= MAX_PAGE_READ_BATCH:
        return None
    batches = _public_destination_batches(urls.values(), registry, budget, results=results)
    if not batches:
        return None
    batches[0]["id"] = calls[0]["id"]
    blocks = [
        replacement for block in response["content"] for replacement in (batches if block is calls[0] else [block])
    ]
    return {**response, "content": blocks}, {
        "requested": len(pages),
        "planned": len(urls),
        "selected": sum(len(batch["input"]["pages"]) for batch in batches),
        "batches": len(batches),
    }


def _public_research_source_recovery(results, source_names):
    """Track unresolved reads and project simple partial-batch failures."""
    from nullion.plugins.browser_plugin.browser_reads import PageReadFailure
    from nullion.public_search_batch import empty_search_queries
    from pydantic import ValidationError

    failed_tools = set()
    failed_pages, opened_by = {}, {}
    for result in results:
        if result.status == "approval_required":
            return True, None
        if result.tool_name not in source_names or any(
            (result.response_requirements or {}).get(marker)
            for marker in ("_retained_observation", "_native_reused_observation")
        ):
            continue
        if empty_search_queries(result):
            # An empty query contributes no evidence and needs no provider
            # recovery. Other failures and earlier captures remain intact.
            continue
        failed = result.status in {"failed", "denied"} or bool(result.error)
        if not failed and result.status != "completed":
            continue
        output = result.output
        if not failed and not (isinstance(output, Mapping) and (
                output.get("goal_status") == "blocked" or output.get("requires_user_choice") is True)):
            failed_tools.discard(result.tool_name)
            # A later success of the same tool also settles a page that only this tool could not open. Its next start can be
            # another address. A page read names each page, so there only that page itself settles it.
            if result.tool_name != "browser_read_pages":
                failed_pages = {key: page for key, page in failed_pages.items() if opened_by.get(key) != result.tool_name}
        pages = (
            output.get("pages") or ()
            if isinstance(output, Mapping) and output.get("result_kind") == "browser_page_collection"
            else ()
        )
        targeted_failure = False
        for index, page in enumerate(pages):
            # A page left out because another listing covered the question did not fail.
            if (not isinstance(page, Mapping) or page.get("reused_from")
                    or page.get("failure_reason") == "listing_covered"):
                continue
            requested = page.get("requested_url")
            identity, constraints = _page_read_identity(result, index, page)
            target = identity[0]
            if not failed and page.get("status") == "completed" and not page.get("error"):
                failed_pages.pop(identity, None)
            elif target:
                targeted_failure = True
                failed_pages[identity], opened_by[identity] = None, result.tool_name
                coverage = page.get("coverage")
                if (
                    result.status not in {"completed", "failed"}
                    or result.tool_name != "browser_read_pages"
                    or target != requested
                    or page.get("followed_link")
                    or isinstance(coverage, Mapping)
                    and coverage.get("scope_found") is False
                    or any(
                        page.get(key) or output.get(key)
                        for key in ("recovery", "requires_user_choice", "terminal_user_action_required")
                    )
                ):
                    continue
                try:
                    failure = PageReadFailure.model_validate({**page, "read_constraints": constraints})
                except ValidationError:
                    continue
                if failure.error or failure.failure_reason:
                    failed_pages[identity] = failure.model_dump(exclude_defaults=True, exclude_none=True)
            else:
                failed_tools.add(result.tool_name)
        # Replayed pages already have an originating receipt. They introduce
        # no new operation failure that would hide the captured evidence.
        if (
            failed
            and not targeted_failure
            and not (pages and all(isinstance(page, Mapping) and page.get("reused_from") for page in pages))
        ):
            failed_tools.add(result.tool_name)
    if failed_tools or any(page is None for page in failed_pages.values()):
        return True, None
    return bool(failed_pages), list(failed_pages.values())[:4]


def _bounded_inspection_targets_read(request, results, *, allow_multiple=False, observed_urls_by_receipt=None):
    """Keep wider explicit target sets and incomplete cursor chains open."""
    from nullion.search_coverage import observed_source_urls
    from nullion.workflow_reasoning import source_pagination_summary

    targets = _explicit_read_targets(request)
    current = _current_completed_receipts(results)
    if (len(targets) > 1 and not allow_multiple) or any(
        not chain["complete"] for chain in source_pagination_summary(current)
    ):
        return False
    if not targets:
        return True
    urls = set()
    for result in current:
        output = result.output
        if not isinstance(output, dict):
            continue
        observed = (
            observed_source_urls(output, tool_name=result.tool_name)
            if observed_urls_by_receipt is None
            else observed_urls_by_receipt.get(result.invocation_id, ())
        )
        urls.update(_observed_read_targets(output, observed))
    return targets <= {_normalized_read_target(url) for url in urls}


def _observed_read_targets(output, observed):
    yield from observed
    yield from (requested for requested, _ in _observed_read_aliases(output, observed))


def _observed_read_page(page, observed):
    return (
        isinstance(page, Mapping)
        and page.get("status") == "completed"
        and not (page.get("error") or page.get("reused_from"))
        and page.get("page_url") in observed
    )


def _observed_read_aliases(output, observed):
    if output.get("result_kind") == "browser_page_collection":
        yield from (
            (page["requested_url"], page["page_url"])
            for page in output.get("pages") or ()
            if _observed_read_page(page, observed)
            and isinstance(page.get("requested_url"), str) and page["requested_url"]
        )


def _required_public_document_urls(request, results, source_completed):
    targets = _explicit_read_targets(request)
    if not targets:
        return ()
    from nullion.search_coverage import observed_source_urls

    required = set()
    for result in _current_completed_receipts(results):
        if not source_completed(result) or not isinstance(result.output, Mapping):
            continue
        observed = observed_source_urls(result.output, tool_name=result.tool_name)
        required.update(url for url in observed if _normalized_read_target(url) in targets)
        required.update(
            url
            for requested, url in _observed_read_aliases(result.output, observed)
            if _normalized_read_target(requested) in targets
        )
    return required


def _public_destination_candidates(results, source):
    """One ordered inventory for the tool prompt and the compact writer."""
    from itertools import chain
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    if not source.unopened_links:
        return {}
    policy = BrowserPolicy()
    from collections import defaultdict

    listings = defaultdict(list)
    for link in source.listing_candidates:
        listings[link["invocation_id"]].append(link)

    def recent():
        for result in reversed(_current_completed_receipts(results)):
            if result.tool_name == "web_search":
                yield False, _completed_web_search_records([result])
            elif result.invocation_id in listings:
                yield True, listings[result.invocation_id]
    ledger = (
        candidate
        for candidate in (source.ledger or {}).get("candidates", ())
        if not candidate.get("observation_invocation_ids")
    )
    candidates = {}
    remaining_chars = 2400
    # Batch a navigation target once. Each displayed label retains its own
    # native owner, even when several pages point to the same destination.
    for captured, rows in chain(recent(), [(False, ledger)]):
        for row in rows:
            url = row.get("canonical_url") or row.get("url")
            if not isinstance(url, str) or url not in source.unopened_links or not policy.is_allowed(url):
                continue
            title = str(row.get("title") or "")[:120]
            if url in candidates and not (captured and isinstance(candidates[url], list)):
                continue
            cost = 0 if url in candidates else len(url) + 7
            if captured:
                record = {"title": title, "invocation_id": row["invocation_id"], "json_pointer": row["json_pointer"]}
                cost += len(json.dumps(record, ensure_ascii=False)) + 2
            else:
                cost += len(title)
            if cost <= remaining_chars:
                if captured:
                    candidates.setdefault(url, []).append(record)
                else:
                    candidates[url] = title
                remaining_chars -= cost
            if len(candidates) == 10:
                return candidates
    return candidates


def _completed_web_search_records(tool_results: Iterable[ToolResult] | None) -> list[Mapping[str, Any]]:
    records: list[Mapping[str, Any]] = []
    for result in tool_results or ():
        if result.tool_name != "web_search" or normalize_tool_status(result.status) != "completed":
            continue
        output = result.output if isinstance(result.output, Mapping) else {}
        raw_results = output.get("results")
        if not isinstance(raw_results, list):
            continue
        records.extend(item for item in raw_results if isinstance(item, Mapping))
    return records


_RETAINED_PUBLIC_RECOVERY_SCOPE = {
    "name": "request_tool_scope",
    "description": "Request a new public search and source reads only if the current user request needs new evidence. "
    "Use retained evidence alone when it already answers the request.",
    "input_schema": {
        "type": "object",
        "additionalProperties": False,
        "required": ["initial_public_search"],
        "properties": {
            "initial_public_search": {
                "type": "array",
                "minItems": 1,
                "maxItems": 2,
                "uniqueItems": True,
                "items": {"type": "string", "minLength": 1, "maxLength": 500},
            }
        },
    },
}


def _public_search_plan_queries(queries, spec, *, max_queries=2):
    if (
        not isinstance(queries, list)
        or not 1 <= len(queries) <= max_queries
        or not all(isinstance(query, str) and 0 < len(query.strip()) <= 500 for query in queries)
        or spec is None
        or spec.side_effect_class != ToolSideEffectClass.READ
        or spec.requires_approval
        or len(queries) > 1
        and spec.independent_batch != ("queries", "independent_queries")
    ):
        return None
    return list(dict.fromkeys(query.strip() for query in queries))


def _query_text(row):
    text = row.get("query") if isinstance(row, Mapping) else row
    return text.strip() if isinstance(text, str) else ""


def _initial_public_discovery_queries(plan, outcomes, *, request=""):
    """Order discovery by the required fields of the current shortlist.

    A detail the planner left out never costs a planned search. Queries that
    match no pending field run after those that do.
    """
    from nullion.research_item_review import (
        _itemized_field_qualifies,
        _open_itemized_shortlist,
    )
    from nullion.research_ranking import dated_search_query

    if not isinstance(plan, list) or not 1 <= len(plan) <= MAX_PUBLIC_SEARCH_BATCH:
        return None
    required_fields = {
        identity: {
            field["id"]
            for field in itemized["fields"]
            if (_itemized_field_qualifies(field) if _open_itemized_shortlist(itemized) else field.get("required", True))
        }
        for identity, row in outcomes.items()
        if row["required"]
        and row["status"] == "pending"
        and (itemized := row.get("itemized"))
        and not (itemized.get("item_sources") or itemized.get("one_item_per_explicit_url"))
    }
    if all(isinstance(query, str) for query in plan):
        # Discovery retrieves leads. Only the evidence review can credit fields.
        if not required_fields:
            return plan
        from nullion.research_ranking import independent_discovery_queries

        return independent_discovery_queries(plan, request)
    # Reuse the shortlist field validation for a named comparison too.
    comparisons = {
        identity: row["itemized"]
        for identity, row in outcomes.items()
        if row["required"]
        and row["status"] == "pending"
        and row.get("itemized", {}).get("requested_subjects")
        and not row["itemized"].get("item_sources")
    }
    required_fields.update({identity: set() for identity in comparisons})
    covered = set()
    admitted = {}
    others = []
    for row in plan:
        others.append(_query_text(row))
        if (
            not isinstance(row, Mapping)
            or set(row) != {"query", "outcome", "fields"}
            or not isinstance(row["query"], str)
            or not isinstance(row["outcome"], str)
            or not isinstance(row["fields"], list)
            or not all(isinstance(field, str) for field in row["fields"])
        ):
            continue
        required = required_fields.get(row["outcome"])
        if required is None:
            continue
        item_fields = outcomes[row["outcome"]]["itemized"]["fields"]
        fields = required.intersection(row["fields"])
        if (
            required
            and not fields
            and not any(field["id"] in row["fields"] and _researchable_field(field) for field in item_fields)
            or not required
            and set(row["fields"]).difference(field["id"] for field in item_fields)
        ):
            continue
        query = row["query"].strip()
        windows = [
            field["date_window"] for field in item_fields if field["id"] in fields and field.get("date_window")
        ]
        if windows and all(window == windows[0] for window in windows):
            query = dated_search_query(query, windows[0])
        covered.update((row["outcome"], field) for field in row["fields"])
        admitted[query] = max(admitted.get(query, 0), len(fields))
        others.pop()
    # A combined query can hide a subject. LangGraph already fans out
    # independent queries, so use the grounded names for a short batch.
    if len(comparisons) == 1 and len(admitted) == len(plan) and all(row["outcome"] in comparisons for row in plan):
        identity, comparison = next(iter(comparisons.items()))
        names = [subject["name"] for subject in comparison["requested_subjects"]]
        if len(plan) < len(names) <= MAX_PUBLIC_SEARCH_BATCH:
            return names
        if any(
            field.get("required")
            and field.get("link_authority") == "item_page"
            and (identity, field["id"]) not in covered
            for field in comparison["fields"]
        ):
            # Keep specialist searches, but include the requested products in
            # the same batch when no query covers their own pages.
            combined = list(dict.fromkeys([*names, *admitted]))
            if len(combined) <= MAX_PUBLIC_SEARCH_BATCH:
                return combined
    queries = list(dict.fromkeys(filter(None, (*sorted(admitted, key=admitted.__getitem__, reverse=True), *others))))
    if not comparisons and required_fields:
        from nullion.research_ranking import independent_discovery_queries

        return independent_discovery_queries(queries, request)
    return queries


def _unrestricted_comparison(plans):
    return bool(
        plans
        and all(
            plan.get("requested_subjects")
            and not plan.get("item_sources")
            and not plan.get("one_item_per_explicit_url")
            for plan in plans
        )
    )


def _itemized_search_call(queries, subjects):
    arguments = {"query": queries[0]} if len(queries) == 1 else {"queries": queries, "independent_queries": True}
    return (
        {"type": "tool_use", "id": "itemized-follow-up-" + uuid4().hex, "name": "web_search", "input": arguments},
        subjects,
    )


def _planned_initial_public_search(state, new_results, checkpoint):
    """Run the first model-specified discovery after its web scope is granted."""
    from nullion.request_outcomes import _reused_observation

    current_results = [row for row in state.get("tool_results") or () if not _reused_observation(row)]
    if (
        len(new_results) != 1
        or (len(current_results) != 1 and state.get("retained_public_scope_repair") != "requested")
        or new_results[0].tool_name != "request_tool_scope"
        or new_results[0].status != "completed"
        or not isinstance(scope := new_results[0].output, Mapping)
        or not only_reads_public_pages(scope)
        or scope.get("evidence_policy") == "retained"
        or scope.get("browser_only")
        or "web_search" not in (scope.get("selected_tool_names") or ())
        or not _public_source_scope_ready(scope)
        or scope.get("listing_snapshot")
        or state.get("is_request_recovery")
        or _state_is_scheduled_task_run(state)
        or _turn_has_artifact_delivery_contract(state)
    ):
        return None
    registry = state["tool_registry"]
    try:
        spec = registry.get_spec("web_search")
    except KeyError:
        return None
    plan = _initial_public_discovery_queries(
        scope.get("initial_public_search"),
        checkpoint.outcomes if checkpoint else {},
        request=_public_read_request(state),
    )
    if plan and checkpoint:
        from nullion.research_ranking import discovery_arguments

        plans = [
            row["itemized"] for row in checkpoint.outcomes.values() if row.get("itemized") and row["required"]
        ]
        if _unrestricted_comparison(plans):
            plan = discovery_arguments(
                {"queries": plan}, _public_read_request(state), named_comparison=True
            )["queries"]
    queries = _public_search_plan_queries(plan, spec, max_queries=MAX_PUBLIC_SEARCH_BATCH)
    if queries is None:
        return None
    open_results = (checkpoint is not None and "browser_read_pages" in scope["selected_tool_names"]
                    and scope.get("public_source_scope") != "supplied_only"
                    # A page the request names is read first. Search results must not close the research without it.
                    and not _supplied_pages(state)
                    and _public_batch_reader(registry)
                    and _public_discovery_outcomes(scope, checkpoint.outcomes))
    return _itemized_search_call(queries, dict.fromkeys(queries) if open_results else {})


def _researchable_field(field):
    """Item eligibility affects priority. Every required observed fact still needs evidence."""
    return field.get("required", True) and field.get("presentation") != "synthesis"


def _public_discovery_outcomes(scope, outcomes):
    """Discovery can select candidates for every list, whether or not the plan marked it as open.
    A fixed source set or an independent coverage audit owns its own reads.
    """
    return (_public_research_scope(scope, outcomes, allow_fact_only=True, include_listed_links=True)
            and _chooses_own_sources(outcomes))


def _chooses_own_sources(outcomes):
    """Whether no open goal has a fixed set of pages or an audit of its own."""
    return all(
        row["kind"] != "read_coverage" and (
            not (plan := row.get("itemized"))
            or not (plan.get("item_sources") or plan.get("one_item_per_explicit_url"))
        ) for row in outcomes.values() if row["required"] and row.get("status") == "pending"
    )


def _browser_discovery_plan(scope, outcomes):
    """An authorized public browser search, independent of whether a query was supplied."""
    return (set(scope.get("selected_tool_names") or ()) == {"browser_read_pages"}
            and _plans_new_public_reads(scope)
            and not any(scope.get(key) for key in (
                "public_source_scope", "listing_snapshot", "initial_public_pages",
                "source_artifact_delivery_requested", "connector_source_user_requested", "include_local_path_details"))
            and _public_discovery_outcomes(scope, outcomes))


def _token_initial(token):
    from unicodedata import category, normalize

    return next((ch for ch in normalize("NFKD", token) if category(ch) != "Mn"), token[:1])


def _approve_name_acronyms(run, current, existing, approved):
    """Approve contiguous capitalized spans whose initials match a request acronym.

    Never treat a standalone word already present in the plan as an acronym.
    """
    for start in range(len(run)):
        for end in range(start + 2, len(run) + 1):
            initials = "".join(_token_initial(part) for part in run[start:end])
            if initials in current and initials not in existing:
                approved.update(run[start:end])


def _extract_plan_acronym_terms(texts, analyzer, current, existing, approved):
    opening = "([{\"'“‘"
    closing = ",.;:!?)]}\"'”’"
    for text in texts:
        run = []
        for raw in (*str(text or "").split(), ""):
            cleaned = raw.lstrip(opening)
            if cleaned[:1].isupper():
                tokens = analyzer.analyze(cleaned)
                if tokens:
                    run.append(tokens[0])
                if raw.endswith(tuple(closing)):
                    _approve_name_acronyms(run, current, existing, approved)
                    run.clear()
            elif run:
                _approve_name_acronyms(run, current, existing, approved)
                run.clear()


def _public_plan_pages(scope, outcomes, request, *, unlinked_turn=None, capacity=None):
    """Seed a missing browser query from the current public plan and confirmed terms."""
    from nullion.plugins.browser_plugin.browser_config import browser_search_page
    from nullion.redaction import redact_text
    from nullion.turn_context_policy import _has_email_address_target, supplies_page
    from nullion.research_item_review import _open_itemized_shortlist

    if (not _browser_discovery_plan(scope, outcomes) or scope.get("initial_public_search")
            or not request or supplies_page(request) or _has_email_address_target(request)
            or redact_text(request) != request):
        return ()
    from difflib import get_close_matches
    from nullion.research_ranking import passage_analyzer

    try:
        analyzer = passage_analyzer()
    except ImportError:
        return ()
    # Preserve only current-turn public subject words. Contact details,
    # account numbers and opaque identifiers cannot seed a browser query.
    current = {word for part in request.split() if "@" not in part and not any(c.isdigit() for c in part)
               for word in analyzer.analyze(part) if word.isalpha()}
    urls = {}
    hints = {}
    for row in outcomes.values():
        if not row["required"] or row["status"] != "pending":
            continue
        if not _open_itemized_shortlist(row.get("itemized") or {}):
            return ()
        description = row.get("description") or ""
        if redact_text(description) != description:
            return ()
        fields = row["itemized"].get("fields", ())
        labels = [field.get("label", "") for field in fields if field.get("presentation") == "item_identity"]
        terms = analyzer.analyze(" ".join([*labels, description]))
        dates = dict.fromkeys(value for field in fields for key in ("start", "end")
                              if (value := (field.get("date_window") or {}).get(key)))
        # A date-only follow-up may have no linked parent. A prior public
        # query can corroborate terms in this plan, never supply a topic.
        allowed = current
        if dates and unlinked_turn:
            from nullion.request_lineage import recent_public_terms

            allowed = current.union(recent_public_terms(unlinked_turn))
        # Only emit plan terms. A public place or organization can be spelled
        # out in the plan and abbreviated in the request. Match contiguous
        # capitalized name spans, never a standalone word already in the plan
        # or a private request-only token.
        approved = set(allowed)
        if current.intersection(terms):
            _extract_plan_acronym_terms((*labels, description), analyzer, current, set(terms), approved)
        # A plan spells or inflects the user's own word its own way, such as
        # "documentary" for "documentaries" or for a typing mistake. Search for
        # the word as typed. The plan's version may be a different name that
        # the user never wrote.
        typed = [word for word in allowed if len(word) >= 6]
        chosen = (term if term in approved else next(iter(
            get_close_matches(term, typed, n=1, cutoff=.75) if len(term) >= 6 and term.isalpha() else ()), None)
            for term in terms)
        query = " ".join(dict.fromkeys(term for term in chosen if term))
        if not query:
            return ()
        from nullion.research_ranking import public_search_queries

        # Date-bound and linked follow-ups retain their complete approved subject.
        queries = iter([" ".join([query, *dates])]) if dates else public_search_queries(query, request, fields)
        if not (url := browser_search_page(next(queries))) or not public_source_url(url):
            return ()
        urls[url] = None
        for hint in queries:
            if (page := browser_search_page(hint)) and public_source_url(page):
                hints[page] = None
    pages = tuple(urls | hints)
    return pages if capacity is None else pages[:max(len(urls), capacity)]


def _requested_pages(results):
    return {page.get("requested_url") for row in results if browser_page_collection(row)
            for page in row.output.get("pages") or ()}


def _is_address_pattern(url):
    """Whether an address still has its search words to be filled in, so it leads to no page."""
    return bool(re.search(r"\{\w+(?:-\w+)?\}", unquote(url)))


def _backup_pages(scope, results):
    """The plan's own starting pages, once each. They open beside the results, or for them when search engines fail."""
    tried = {_destination_key(url) for url in _requested_pages(results) if url}
    return tuple(url for url in scope.get("backup_public_pages") or ()
                 if public_source_url(url) and not _is_address_pattern(url) and not is_results_page(url)
                 and _destination_key(url) not in tried)


def _named_site_pages(scope):
    """The named websites' own search pages, which need no search engine."""
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    urls = scope.get("named_site_search_pages")
    return tuple(dict.fromkeys(url for url in urls if (
        isinstance(url, str) and not _is_address_pattern(url) and public_source_url(url) and not is_results_page(url)
        and BrowserPolicy().is_allowed(url)))) if isinstance(urls, list) else ()


def _engine_pages(scope, queries, results):
    """The first engine's pages for a plan's queries, or its backup pages while every engine refuses."""
    from nullion.plugins.browser_plugin.browser_config import browser_search_page, search_engines_refusing

    if queries and search_engines_refusing() and (backup := _backup_pages(scope, results)):
        return backup
    return tuple(dict.fromkeys(filter(None, map(browser_search_page, queries or ()))))


def _planned_steps(receipt):
    """A plan's usable searches and pages by what makes them the same step again, however they are spelled."""
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.research_ranking import search_query_key

    planned = (receipt.response_requirements or {}).get("_planned_reads") or {}
    # Goals can add their field to the plan's queries. The receipt has those.
    queries = receipt.output.get("initial_public_search") or planned.get("search")
    return {search_query_key(text): row for row in (queries if isinstance(queries, list) else ())
            if 0 < len(text := _query_text(row)) <= 500}, {
        _destination_key(url): url for url in planned.get("pages") or ()
        if public_source_url(url) and not _is_address_pattern(url) and BrowserPolicy().is_allowed(url)}


def _open_planned_reads(state, receipt, batch=()):
    """The steps of a plan that nothing in this turn has tried yet and that `batch` leaves out."""
    from nullion.search_coverage import web_search_term
    from nullion.request_outcomes import _reused_observation
    from nullion.research_ranking import search_query_key

    queries, pages = _planned_steps(receipt)
    current = [row for row in state.get("tool_results") or () if not _reused_observation(row)]
    opened = [url for url in _requested_pages(current) if isinstance(url, str)]
    opened += [page["url"] for call in batch for page in (call.get("input") or {}).get("pages") or ()]
    metadata = state.get("invocation_metadata") or {}
    asked = {web_search_term(url) for url in opened}
    for arguments in (*((metadata.get(row.invocation_id) or {}).get("arguments") or {} for row in current
                        if row.tool_name == "web_search"), *(call.get("input") or {} for call in batch)):
        asked.update(map(_query_text, [arguments.get("query"), *(arguments.get("queries") or ())]))
    tried = {search_query_key(text) for text in asked if text}
    for row in current:
        # A search can go out in other words, such as with a date. The plan that sent it still names it.
        if row is not receipt:
            tried.update((row.response_requirements or {}).get("_planned_searches_sent") or ())
    addresses = set(map(_destination_key, opened))
    return ([row for key, row in queries.items() if key not in tried],
            [url for key, url in pages.items() if key not in addresses])


def _planned_receipt(new_results):
    """The newest plan with reads among a step's results, which can also hold another tool's."""
    from nullion.request_outcomes import _reused_observation

    plans = [row for row in new_results if row.tool_name == "request_tool_scope" and row.status == "completed"
             and not _reused_observation(row) and isinstance(row.output, Mapping)
             and (row.response_requirements or {}).get("_planned_reads")]
    for replaced in plans[:-1]:
        _note_unread(replaced, "replaced by a newer plan")
    return plans[-1] if plans else None


def _note_unread(receipt, reason):
    if (receipt.response_requirements or {}).get("_planned_reads_skipped") == reason:
        return
    receipt.response_requirements = {**(receipt.response_requirements or {}), "_planned_reads_skipped": reason}
    logger.warning("Planned searches or pages did not run: %s", reason)


def _note_first_batch(state, new_results, batch):
    """Mark which of a plan's searches the first batch sends, and note what it leaves out."""
    from nullion.research_ranking import search_query_key

    if receipt := _planned_receipt(new_results):
        # A linked history lookup also has a query, but it is no public search.
        batch = [call for call in batch if call.get("name") in {"web_search", "browser_read_pages"}]
        queries, pages = _open_planned_reads(state, receipt, batch)
        inputs = [call.get("input") or {} for call in batch]
        searches = sum(len(row.get("queries") or ()) + bool(row.get("query"))
                       + sum(is_results_page(page["url"]) for page in row.get("pages") or ()) for row in inputs)
        # A reworded query is the same step, so only a missing count shows a dropped one.
        planned = _planned_steps(receipt)[0]
        missing = min(len(queries), max(0, len(planned) - searches))
        left = {search_query_key(_query_text(row)) for row in queries} if missing else set()
        receipt.response_requirements = {**receipt.response_requirements, "_planned_searches_sent": [
            key for key in planned if key not in left]}
        if missing or pages:
            _note_unread(receipt, f"beyond the first batch: {missing} searches, {len(pages)} pages")


def _remaining_planned_read(state, new_results, checkpoint):
    """Run what a new plan wants to read and no other step took on, or note why not. No planned read is dropped in silence.

    A plan can also ask for another tool, an action or a file. This only brings pages: the model keeps every tool
    with its approvals and decides what comes next, so nothing here ends the research.
    """
    from nullion.research_budget import current_budget

    if not (receipt := _planned_receipt(new_results)):
        return None
    if not any(_planned_steps(receipt)):
        return _note_unread(receipt, "no usable search or address")
    queries, pages = _open_planned_reads(state, receipt)
    if not queries and not pages:
        return None
    scope, planned = receipt.output, receipt.response_requirements["_planned_reads"]
    request, budget, registry = _public_read_request(state), current_budget(), state["tool_registry"]
    reason = (
        "cancelled" if _agent_turn_was_cancelled(state)
        else "another workflow owns the reads" if state.get("is_request_recovery") or _state_is_scheduled_task_run(state)
        else "another read is waiting for its review" if state.get("itemized_fact_search_id") or state.get("itemized_fact_read_ids")
        else "a source has to be chosen first" if any(scope.get(key) for key in (
            "source_selection_required", "source_resolution_required", "missing_connector_app_scope"))
        else "the request names its source" if (planned.get("named_source") or scope.get("listing_snapshot")
            or _supplied_pages(state))
        else "saved pages only" if scope.get("evidence_policy") == "retained"
        else "research is closed" if budget is None or budget.reason
        else None)
    if reason:
        return _note_unread(receipt, reason)
    if queries:
        # The compiler can narrow a shortlist's queries. What it cannot read runs as written.
        queries = [text for row in _initial_public_discovery_queries(
            queries[:MAX_PUBLIC_SEARCH_BATCH], checkpoint.outcomes if checkpoint else {}, request=request) or queries
            if (text := _query_text(row))]
    read = None
    if queries and "web_search" in (scope.get("selected_tool_names") or ()) and "web_search" in _tool_registry_names(registry):
        if texts := _public_search_plan_queries(queries, registry.get_spec("web_search"), max_queries=MAX_PUBLIC_SEARCH_BATCH):
            read = _itemized_search_call(texts, {})[0]
    if read is None:
        if not _public_batch_reader(registry):
            return _note_unread(receipt, "no page reader was granted")
        wanted = tuple(dict.fromkeys((*_engine_pages(scope, queries, state.get("tool_results") or ()), *pages)))
        read = _public_destination_batch(wanted, registry, budget, max_pages=len(wanted)) if wanted else None
    if read is None:
        return _note_unread(receipt, "no page can be read any more")
    _note_first_batch(state, new_results, [read])
    return read


def _opens_found_pages(state, checkpoint):
    """Whether the results of a planned search are opened when public reading is one part of the plan."""
    scope = _publication_scope(state.get("tool_results") or ()) or {}
    return bool(
        checkpoint is not None
        and reads_public_pages(scope) and not only_reads_public_pages(scope)
        and "browser_read_pages" in (scope.get("selected_tool_names") or ())
        and scope.get("public_source_scope") != "supplied_only"
        and not _turn_has_artifact_delivery_contract(state)
        and _public_batch_reader(state["tool_registry"])
        and _chooses_own_sources(checkpoint.outcomes))


def _planned_explicit_read_batches(state, new_results, checkpoint):
    """Return the first batch, () for other workflows, or None for a missing public subject."""
    from nullion.request_outcomes import _reused_observation, required_itemized_source_urls
    from nullion.research_budget import current_budget

    if (
        checkpoint is None
        or len(new_results) != 1
        or _reused_observation(new_results[0])
        or sum(not _reused_observation(row) for row in state.get("tool_results") or ()) != 1
        or new_results[0].tool_name != "request_tool_scope"
        or new_results[0].status != "completed"
        or not isinstance(scope := new_results[0].output, Mapping)
        or not only_reads_public_pages(scope)
        or not _plans_new_public_reads(scope)
        or "browser_read_pages" not in (scope.get("required_tool_names") or ())
        or state.get("is_request_recovery")
        or _state_is_scheduled_task_run(state)
        or _turn_has_artifact_delivery_contract(state)
        or _agent_turn_was_cancelled(state)
    ):
        return ()
    request = _public_read_request(state)
    urls = required_itemized_source_urls(checkpoint, request)
    planned = False
    from nullion.plugins.browser_plugin.browser_reads import PAGE_READ_TOOLS

    extra = set(scope["required_tool_names"]) - {"browser_read_pages"}
    read_kind = "text"
    if extra:
        # A native read can fulfill one delegated extraction in the same capture.
        read_kind = next((kind for kind, tool in PAGE_READ_TOOLS.items() if extra == {tool}), None)
        if not read_kind or urls or not extra.issubset(scope.get("selected_tool_names") or ()):
            return ()
        registry = state["tool_registry"]
        if not (extra | {"browser_read_pages"}).issubset(_tool_registry_names(registry)):
            return ()
        if not extra.issubset(registry.get_spec("browser_read_pages").delegated_tools):
            return ()
        spec = registry.get_spec(PAGE_READ_TOOLS[read_kind])
        if spec.side_effect_class != ToolSideEffectClass.READ or spec.requires_approval:
            return ()
    if (not urls and scope.get("initial_public_pages") and not scope.get("initial_public_search")
            and scope.get("public_source_scope") != "supplied_only" and not _explicit_read_targets(request)
            and "browser_read_pages" in scope.get("selected_tool_names", ())
            and _public_source_scope_ready(scope)
            and not scope.get("listing_snapshot")):
        urls = scope["initial_public_pages"]
        # An address that cannot be opened does not take the others with it.
        from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

        urls = [url for url in urls if public_source_url(url) and BrowserPolicy().is_allowed(url)
                ] if isinstance(urls, list) else []
        if not urls:
            return ()
        planned = True
    elif extra:
        return ()
    # Capture shape is independent of permission to search other sources.
    # Multiple unnamed items with individual destinations identify a listing
    # even if the planner omitted the optional source restriction.
    plans = [row["itemized"] for row in checkpoint.outcomes.values() if row["required"] and row.get("itemized")]
    linked_listing = any(
        plan.get("minimum", 1) > 1
        and not plan.get("requested_subjects")
        and any(field.get("link_authority") == "item_page" for field in plan.get("fields", ()))
        for plan in plans
    )
    if (
        not urls
        and plans
        and (scope.get("public_source_scope") == "listed_items" or linked_listing)
        and (budget := current_budget()) is not None
        and not any(row.get("itemized", {}).get("item_sources") for row in checkpoint.outcomes.values())
    ):
        # The plan already selected item comparison. A titles-only snapshot
        # would discard row attributes and require a second read.
        sources = tuple(dict.fromkeys(token for token in request.split() if public_source_url(token)))
        if len(sources) == 1:
            goal = " ".join(
                row["description"]
                for row in checkpoint.outcomes.values()
                if row["required"] and row.get("itemized")
            )
            batch = _public_destination_batch(
                sources, state["tool_registry"], budget, max_pages=1, layout_goal=goal[:600]
            )
            return (batch,) if batch else ()
    selected = (state.get("tool_flow_context") or {}).get("selected_request_context") or {}
    searching = False
    if (not urls and scope.get("initial_public_search") and not _supplied_pages(state)
            and _browser_discovery_plan(scope, checkpoint.outcomes)):
        queries = _initial_public_discovery_queries(scope["initial_public_search"], checkpoint.outcomes, request=request)
        if queries:
            if not (urls := _engine_pages(scope, queries, ())):
                return ()
            # A named website is one source. It is read beside the searches,
            # which cover what it does not list.
            urls = _unique_destinations((*_named_site_pages(scope), *urls))
            searching = True
    if (budget := current_budget()) is None:
        return ()
    if not urls and not _explicit_read_targets(request):
        subject = selected.get("public_search_subject") or ()
        seed = " ".join([*subject, state.get("user_message") or ""])
        urls = _public_plan_pages(scope, checkpoint.outcomes, seed,
                                  capacity=_remaining_page_reads(budget, "browser_read_pages"),
                                  unlinked_turn=None if selected.get("parent_turn_id") else state)
        if not urls and selected.get("parent_turn_id") and _browser_discovery_plan(scope, checkpoint.outcomes):
            from nullion.research_item_review import _open_itemized_shortlist

            if plans and len(plans) == sum(row["required"] for row in checkpoint.outcomes.values()) and all(
                    _open_itemized_shortlist(plan) for plan in plans):
                return None
    if not urls:
        # A named comparison can assign more than one page to a subject.
        # Only dispatch a complete, explicitly assigned set from this request.
        assigned = Counter(
            url
            for row in checkpoint.outcomes.values()
            if row["required"]
            for binding in row.get("itemized", {}).get("item_sources", ())
            for url in binding["urls"]
        )
        # Shared directories may require item or table capture instead of
        # document text. Leave that read type to the structured tool call.
        if not assigned or any(count != 1 for count in assigned.values()):
            return ()
        if {_normalized_read_target(url) for url in assigned} != _explicit_read_targets(request):
            return ()
        urls = tuple(dict.fromkeys(token for token in request.split() if token in assigned))
        if set(urls) != assigned.keys():
            return ()
    batches = _public_destination_batches(urls, state["tool_registry"], budget, read_kind=read_kind)
    # An assigned set is read whole or not at all. Searches and the plan's own pages run as far as they fit.
    return batches if searching or planned or sum(len(batch["input"]["pages"]) for batch in batches) == len(urls) else ()


def _has_retained_read_evidence(state, results, registry):
    from nullion.read_delivery import retained_native_read_findings
    from nullion.request_outcomes import research_findings
    from nullion.research_budget import current_budget
    from nullion.source_observation_contract import source_capture_review_records

    from nullion.source_context_projection import current_partial_mail

    if retained_native_read_findings(results, registry) or any(map(current_partial_mail, results)):
        return True
    budget = current_budget()
    if budget is None:
        return False
    if research_findings(
        state.get("workflow_checkpoint"),
        results,
        budget.source_completed,
        noted=True,
        registry=registry,
    ):
        return True
    reads = [
        row
        for row in results
        if budget.source_completed(row)
        and not row.error
        and not (row.response_requirements or {}).get("_retained_observation")
    ]
    records, _ = source_capture_review_records(reads, max_records=12)
    return any(
        row.output.get("report_status") != "blocked"
        and any(item.get("evidence_kind") != "source_blocker" for item in row.output.get("observations") or ())
        for row in records
    )
