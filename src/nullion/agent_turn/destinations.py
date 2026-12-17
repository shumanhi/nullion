"""Choose admissible sources and batch independent reads from structured scope."""

from __future__ import annotations

import json
import logging
from collections import Counter
from typing import Any, Iterable, Mapping
from urllib.parse import urldefrag
from uuid import uuid4

from nullion.agent_turn.artifacts import _turn_has_artifact_delivery_contract
from nullion.agent_turn.policy import (
    _unavailable_public_page,
    _attempted_tool_names,
    _completion_review_original_request,
    _state_is_scheduled_task_run,
    _tool_registry_names,
)
from nullion.agent_turn.state import preference_attempted, _agent_turn_was_cancelled
from nullion.search_coverage import (
    BROWSER_LISTING_TOOLS,
    browser_page_collection,
    public_source_url,
)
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


def _unattempted_public_listing_links(results, invocation_metadata):
    """Find exact destinations from current public discovery without repeating an attempted page."""
    from nullion.request_outcomes import (
        _captured_browser_listing_source,
        _listing_url_fields,
        eligible_public_source_receipt,
    )
    from nullion.search_coverage import observed_source_urls

    from nullion.tool_repair_contract import tool_repair_kind

    attempted = set()
    listed = set()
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
            attempted.update(
                page["url"]
                for page in pages
                if isinstance(page, Mapping)
                and public_source_url(page.get("url"))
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
        listed.update(
            value
            for pointer, value in _listing_url_fields(result)
            if isinstance(value, str)
            and _captured_browser_listing_source(result, pointer, value, observed=observed)
        )
    listed.update(
        url
        for row in _completed_web_search_records(searches)
        if public_source_url(url := row.get("canonical_url") or row.get("url")) is not None
    )
    return _new_gap_destinations(listed, attempted)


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
    return _public_destination_batch(selected, registry, budget, max_pages=3)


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


def _selected_public_destination_checks(submission, unopened_links, outcomes, registry, budget, *, calendars=()):
    """Read exact current discoveries assigned to a required link or itemized outcome."""
    checks = submission.get("destination_checks") or ()
    if not checks:
        return None
    targets = {}
    for check in checks:
        outcome = outcomes.get(check["outcome"]) or {}
        if (
            outcome.get("required")
            and outcome.get("status") == "pending"
            and (outcome.get("kind") == "source_link" or outcome.get("itemized"))
            and check["url"] in unopened_links
        ):
            targets[check["url"]] = None
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    if targets:
        targets.update(dict.fromkeys(calendars))
    return _public_destination_batch(targets, registry, budget, max_pages=MAX_PAGE_READ_BATCH)


def _destination_key(url):
    """Page anchors share a document. Hash routes may select a different document."""
    part = urldefrag(url)
    return url if part.fragment.startswith(("/", "!")) else part.url


def _unique_destinations(urls):
    by_resource = {}
    for url in urls:
        by_resource.setdefault(_destination_key(url), url)
    return tuple(by_resource.values())


def _new_gap_destinations(unopened, observed):
    seen = {_destination_key(url) for url in observed}
    return {url for url in unopened if _destination_key(url) not in seen}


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


def _empty_destination_batch(result):
    """An empty public capture is a search miss, not a broken browser."""
    if not (
        result
        and browser_page_collection(result)
        and result.status == "failed"
        and not result.output.get("documents")
    ):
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
        or _explicit_read_targets(_completion_review_original_request(state))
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


def _itemized_search_result_read(state, result, targets, workflow, *, page_limit=None, subjects=()):
    from nullion.evidence_alignment import requested_names
    from itertools import zip_longest
    from urllib.parse import urlsplit

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH
    from nullion.research_budget import current_budget
    from nullion.research_ranking import (
        rank_dated_candidates,
        research_text_scores,
        search_site,
    )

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
    unopened = _unattempted_public_listing_links(state["tool_results"], metadata)
    observed = _current_read_targets(state["tool_results"]) if discovery else set()
    policy = BrowserPolicy()
    preferred_links = preference_attempted(state, getattr(workflow, "outcomes", {}))
    per_query = min(page_limit, MAX_PAGE_READ_BATCH) if page_limit is not None else 1 if preferred_links else 2
    broad_queries = sum(subject is None for subject in targets.values())
    pending = {
        identity: outcome["itemized"]
        for identity, outcome in getattr(workflow, "outcomes", {}).items()
        if outcome["required"] and outcome["status"] == "pending" and outcome.get("itemized")
    }
    broad_per_query = per_query
    if page_limit is None and broad_queries and not preferred_links:
        remaining = _shortlist_shortfalls(workflow.outcomes, state.get("retained_itemized_results", ())).total()
        # Cover the known shortlist shortfall in this batch when the current
        # search has enough distinct destinations to do so.
        broad_per_query = min(
            MAX_PAGE_READ_BATCH, max(per_query, (remaining + broad_queries - 1) // broad_queries)
        )
    max_pages = (
        per_query
        if page_limit is not None
        else per_query * (len(targets) - broad_queries) + broad_per_query * broad_queries
    )
    required_facts = tuple(
        field
        for plan in pending.values()
        if plan.get("allow_alternative_items")
        for field in plan["fields"]
        if field.get("required") and field["kind"] == "fact"
    )
    date_windows = tuple(field["date_window"] for field in required_facts if field.get("date_window"))
    fact_labels = tuple(dict.fromkeys(field["label"] for field in required_facts))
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
    item_pages = any(
        field.get("link_authority") == "item_page"
        for plan in pending.values()
        if plan.get("allow_alternative_items")
        for field in plan["fields"]
    )
    # Rank dated discovery across queries. A singleton in the first query
    # otherwise wins a scarce read slot without ever being compared.
    date_priority = {}
    ranked = []
    for index in sorted(eligible, key=covered.__contains__):
        group = eligible[index]
        subject = targets[queries[index]]
        candidates = list(group)
        # A site-scoped item lookup wants individual pages from one site.
        # Preserve provider order rather than diversifying across subdomains.
        if (
            item_pages
            and subject is None
            and not date_windows
            and any(search_site(term) for term in queries[index].split())
        ):
            ranked.append(tuple(candidates[:broad_per_query]))
            continue
        spare = candidates
        if subject is None and date_windows:
            candidates = [
                row.get("canonical_url") or row["url"]
                for row in rank_dated_candidates(list(group.values()), queries[index], date_windows,
                                                  date_priority=date_priority)
            ]
        elif len(candidates) > 1 and (subject is not None or fact_labels):
            texts = [
                " ".join(
                    value for field in ("title", "snippet") if isinstance(value := group[url].get(field), str)
                )
                for url in candidates
            ]
            focus = " ".join((queries[index], *fact_labels)) if subject is None else queries[index]
            scores = research_text_scores(texts, focus)
            if scores is not None:
                relevance = dict(zip(candidates, scores, strict=True))
                candidates.sort(key=relevance.__getitem__, reverse=True)
                # A spare page from the same publisher should contribute to
                # the named lookup. Independent sources remain eligible.
                if subject is not None and relevance[candidates[0]] > 0:
                    spare = [url for url in group if relevance[url] > 0]
        # Use the same identifier matching as publication. Keep BM25 order
        # within each group and retain generic pages as eligible candidates.
        preserve_first = subject is not None and item_pages
        for plan in pending.values():
            if subjects := plan.get("requested_subjects"):
                names = requested_names(subjects, queries[index])
                if len(names) == 1:
                    candidates.sort(key=lambda url: requested_names(subjects, group[url].get("title")) != names)
                    # A publisher may use a generic page title. Keep its leading
                    # hit alongside a title match unless it names a different item.
                    first = requested_names(subjects, next(iter(group.values())).get("title"))
                    preserve_first = (not first or first == names) and any(
                        field.get("required", True) and field.get("link_authority") in {"publisher", "item_page"}
                        for field in plan.get("fields", ())
                    )
                    break
        limit = broad_per_query if subject is None else per_query
        # A named lookup for an item page can have several hits on the same
        # host. Preserve the provider's first unopened hit alongside BM25.
        if preserve_first and limit > 1:
            candidates.insert(0, next(iter(group)))
        sources = {}
        for url in candidates:
            source_key = (urlsplit(url).hostname or "").removeprefix("www.")
            sources.setdefault(source_key, url)
        # Prefer independent sources. If a lookup is confined to one site,
        # fill spare slots in provider order to retain different page types.
        # One remaining pick can have two different top hits. Keep the
        # provider's first unopened result alongside BM25's in the same batch.
        # No extra read when they agree, or for dated or named lookups.
        if page_limit == 1 and not identifiers and subject is None and not date_windows and len(eligible) == 1:
            ranked.append(tuple(dict.fromkeys((candidates[0], next(iter(group))))))
            max_pages = len(ranked[0])
        else:
            choices = list(dict.fromkeys((*sources.values(), *spare)))
            if subject is None and date_priority:
                choices.sort(key=date_priority.__getitem__, reverse=True)
            ranked.append(tuple(choices[:limit]))
    destinations = dict.fromkeys(url for group in zip_longest(*ranked) for url in group if url is not None)
    if date_priority and broad_queries == len(targets):
        # Stable within a date tier, including uncovered-query priority.
        destinations = sorted(destinations, key=date_priority.__getitem__, reverse=True)
    selected = _public_destination_batch(destinations, state["tool_registry"], budget, max_pages=max_pages)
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


def _publication_scope(results):
    return next(
        (
            row.output
            for row in reversed(results)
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
        {},
    )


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


def _captured_item_scope(scope, outcomes, results, source_completed, required_tools, *, account_read=False):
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
    if account_read and attempted.intersection(BROWSER_LISTING_TOOLS):
        # A failed browser read cannot erase a successful companion read.
        return True
    return any(
        row.tool_name in BROWSER_LISTING_TOOLS
        and source_completed(row)
        and eligible_public_source_receipt(row)
        and observed_source_urls(row.output, tool_name=row.tool_name)
        for row in _publication_receipts(results, scope)
    )


def _public_source_scope_ready(scope, *, captured_only=False):
    return (captured_only or set(scope.get("capabilities") or ()) == {"web"}) and not any(
        scope.get(key)
        for key in (
            "source_selection_required",
            "source_resolution_required",
            "unavailable_required_tool_names",
            "missing_connector_app_scope",
        )
    )


def _public_research_scope(
    scope, outcomes, *, include_listed_links=False, allow_fact_only=False, captured_only=False
):
    """Publication uses the same evidence contract regardless of which turn supplied the captures."""
    kinds = {row["kind"] for row in outcomes.values() if row["required"]}
    has_answer = (
        "source_link" in kinds
        or (include_listed_links and "listed_link" in kinds)
        or (allow_fact_only and "fact" in kinds)
        or any(row["required"] and row.get("itemized") for row in outcomes.values())
    )
    return (
        _public_source_scope_ready(scope, captured_only=captured_only)
        and scope.get("evidence_policy") in {"fresh", "mixed", "retained"}
        and has_answer
        and kinds <= {"fact", "source_link", "listed_link", "read_coverage"}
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


def _public_destination_batch(selected, registry, budget, *, max_pages, layout_goal=None):
    if not selected or "browser_read_pages" not in _tool_registry_names(registry):
        return None
    spec = registry.get_spec("browser_read_pages")
    if (
        spec.side_effect_class != ToolSideEffectClass.READ
        or spec.requires_approval
        or spec.independent_batch != ("pages", "independent_pages")
    ):
        return None
    available = (
        budget.limits()["native_calls"]
        - budget.native_calls
        - len(budget.source_reservation("browser_read_pages"))
    )
    if available < 1:
        return None
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    policy = BrowserPolicy()
    allowed = _unique_destinations(filter(policy.is_allowed, selected))
    if not allowed:
        return None
    capture = {"read_kind": "items", "layout_goal": layout_goal} if layout_goal else {"read_kind": "text"}
    return {
        "type": "tool_use",
        "id": "verify-destinations-" + uuid4().hex,
        "name": "browser_read_pages",
        "input": {
            "pages": [
                {"url": url, **capture} for url in allowed[: min(max_pages, available, MAX_PAGE_READ_BATCH)]
            ],
            "independent_pages": True,
        },
    }


def _public_destination_batches(urls, registry, budget):
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    available = (
        budget.limits()["native_calls"]
        - budget.native_calls
        - len(budget.source_reservation("browser_read_pages"))
    )
    selected = _unique_destinations(urls)[: max(0, available)]
    batches = []
    for start in range(0, len(selected), MAX_PAGE_READ_BATCH):
        chunk = selected[start : start + MAX_PAGE_READ_BATCH]
        batch = _public_destination_batch(chunk, registry, budget, max_pages=MAX_PAGE_READ_BATCH)
        if batch is None:
            return ()
        batches.append(batch)
    return batches


def _split_known_read_batch(response, request, discovered_urls, registry, budget):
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
    known_urls = set(explicit_urls)
    known_urls.update(filter(None, map(_normalized_read_target, discovered_urls)))
    if any(
        not isinstance(page, dict)
        or page.keys() != {"url", "read_kind"}
        or page["read_kind"] != "text"
        or not isinstance(page["url"], str)
        or _normalized_read_target(page["url"]) not in known_urls
        for page in pages
    ):
        return None
    urls = {_normalized_read_target(page["url"]): page["url"] for page in pages}
    if len(urls) <= MAX_PAGE_READ_BATCH:
        return None
    batches = _public_destination_batches(urls.values(), registry, budget)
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
    failed_pages = {}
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
        if not failed:
            failed_tools.discard(result.tool_name)
        output = result.output
        pages = (
            output.get("pages") or ()
            if isinstance(output, Mapping) and output.get("result_kind") == "browser_page_collection"
            else ()
        )
        targeted_failure = False
        owned_constraints = (result.response_requirements or {}).get("_native_page_read_constraints") or {}
        for index, page in enumerate(pages):
            if not isinstance(page, Mapping) or page.get("reused_from"):
                continue
            requested = page.get("requested_url")
            observed = page.get("page_url")
            # Keep hash-routed and query-specific pages distinct. The
            # observed redirect is diagnostic data when a request is known.
            target = (
                requested if public_source_url(requested) else observed if public_source_url(observed) else None
            )
            constraints = owned_constraints.get(str(index), page.get("read_constraints", {}))
            identity = (
                target,
                page.get("read_kind"),
                json.dumps(constraints, ensure_ascii=False, sort_keys=True, default=str),
            )
            if not failed and page.get("status") == "completed" and not page.get("error"):
                failed_pages.pop(identity, None)
            elif target:
                targeted_failure = True
                failed_pages[identity] = None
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
    current = _completed_web_search_records(reversed(_current_completed_receipts(results)))
    ledger = (
        candidate
        for candidate in (source.ledger or {}).get("candidates", ())
        if not candidate.get("observation_invocation_ids")
    )
    candidates = {}
    remaining_chars = 2400
    for row in chain(current, ledger):
        url = row.get("canonical_url") or row.get("url")
        if (
            not isinstance(url, str)
            or url in candidates
            or url not in source.unopened_links
            or not policy.is_allowed(url)
        ):
            continue
        title = str(row.get("title") or "")[:120]
        cost = len(url) + len(title) + 7
        if cost <= remaining_chars:
            candidates[url] = title
            remaining_chars -= cost
        if len(candidates) == 10:
            break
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
    normalized = [query.strip() for query in queries]
    return normalized if len(set(normalized)) == len(normalized) else None


def _initial_public_discovery_queries(plan, outcomes, *, request=""):
    """Admit discovery against the required fields of the current shortlist."""
    from nullion.research_item_review import (
        _itemized_field_qualifies,
        _open_itemized_shortlist,
    )
    from nullion.research_ranking import dated_search_query

    named_counts = [
        itemized.get("minimum", 1)
        for row in outcomes.values()
        if row["required"]
        and row["status"] == "pending"
        and (itemized := row.get("itemized"))
        and not (itemized.get("allow_alternative_items") or itemized.get("one_item_per_explicit_url"))
    ]
    query_limit = min(MAX_PUBLIC_SEARCH_BATCH, max([2, *named_counts]))
    if not isinstance(plan, list) or not 1 <= len(plan) <= query_limit:
        return None
    required_fields = {
        identity: {
            field["id"]
            for field in itemized["fields"]
            if (_itemized_field_qualifies(field) if _open_itemized_shortlist(itemized) else field["required"])
        }
        for identity, row in outcomes.items()
        if row["required"]
        and row["status"] == "pending"
        and (itemized := row.get("itemized"))
        and itemized.get("allow_alternative_items")
        and not itemized.get("one_item_per_explicit_url")
    }
    if all(isinstance(query, str) for query in plan):
        # One unbound query can still start a simple lookup. Compound
        # shortlists need a plan tied to their eligibility criteria.
        compound_shortlist = any(len(fields) > 1 for fields in required_fields.values())
        if not required_fields:
            return plan
        from nullion.research_ranking import independent_discovery_queries

        return independent_discovery_queries(plan, request) if len(plan) == 1 and not compound_shortlist else None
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
    for row in plan:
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
    # A combined query can hide a subject. LangGraph already fans out
    # independent queries, so use the grounded names for a short batch.
    if len(comparisons) == 1 and len(admitted) == len(plan):
        identity, comparison = next(iter(comparisons.items()))
        names = [subject["name"] for subject in comparison["requested_subjects"]]
        if len(plan) < len(names) <= query_limit:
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
    queries = sorted(admitted, key=admitted.__getitem__, reverse=True)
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


def _planned_initial_public_search(state, new_results, checkpoint):
    """Run the first model-specified discovery after its web scope is granted."""
    current_results = [
        row
        for row in state.get("tool_results") or ()
        if not any(
            (row.response_requirements or {}).get(key)
            for key in ("_retained_observation", "_native_reused_observation")
        )
    ]
    new_results = [
        row for row in new_results if not (row.response_requirements or {}).get("_retained_observation")
    ]
    if (
        len(new_results) != 1
        or (len(current_results) != 1 and state.get("retained_public_scope_repair") != "requested")
        or new_results[0].tool_name != "request_tool_scope"
        or new_results[0].status != "completed"
        or not isinstance(scope := new_results[0].output, Mapping)
        or set(scope.get("capabilities") or ()) != {"web"}
        or scope.get("evidence_policy") == "retained"
        or scope.get("learned_browser_skill")
        or scope.get("browser_only")
        or "web_search" not in (scope.get("selected_tool_names") or ())
        or any(
            scope.get(key)
            for key in (
                "source_resolution_required",
                "source_selection_required",
                "unavailable_required_tool_names",
                "missing_connector_app_scope",
                "listing_snapshot",
            )
        )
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
        request=_completion_review_original_request(state),
    )
    if plan and checkpoint:
        from nullion.research_ranking import discovery_arguments

        plans = [
            row["itemized"] for row in checkpoint.outcomes.values() if row.get("itemized") and row["required"]
        ]
        if _unrestricted_comparison(plans):
            plan = discovery_arguments(
                {"queries": plan}, _completion_review_original_request(state), named_comparison=True
            )["queries"]
    queries = _public_search_plan_queries(plan, spec, max_queries=MAX_PUBLIC_SEARCH_BATCH)
    if queries is None:
        return None
    arguments = {"query": queries[0]} if len(queries) == 1 else {"queries": queries, "independent_queries": True}
    return {
        "type": "tool_use",
        "id": "initial-public-search-" + uuid4().hex,
        "name": "web_search",
        "input": arguments,
    }


def _planned_explicit_read_batches(state, new_results, checkpoint):
    """Execute an exact URL set only when the read-only plan requires every URL."""
    from nullion.request_outcomes import required_itemized_source_urls
    from nullion.research_budget import current_budget

    if (
        checkpoint is None
        or len(new_results) != 1
        or len(state.get("tool_results") or ()) != 1
        or new_results[0].tool_name != "request_tool_scope"
        or new_results[0].status != "completed"
        or not isinstance(scope := new_results[0].output, Mapping)
        or set(scope.get("capabilities") or ()) != {"web"}
        or scope.get("evidence_policy") != "fresh"
        or set(scope.get("required_tool_names") or ()) != {"browser_read_pages"}
        or state.get("is_request_recovery")
        or _state_is_scheduled_task_run(state)
        or _turn_has_artifact_delivery_contract(state)
        or _agent_turn_was_cancelled(state)
    ):
        return ()
    request = _completion_review_original_request(state)
    urls = required_itemized_source_urls(checkpoint, request)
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
    if (budget := current_budget()) is None:
        return ()
    batches = _public_destination_batches(urls, state["tool_registry"], budget)
    return batches if sum(len(batch["input"]["pages"]) for batch in batches) == len(urls) else ()


def _has_retained_read_evidence(state, results, registry):
    from nullion.read_delivery import retained_native_read_findings
    from nullion.request_outcomes import research_findings
    from nullion.research_budget import current_budget
    from nullion.source_observation_contract import source_capture_review_records

    if retained_native_read_findings(results, registry):
        return True
    budget = current_budget()
    if budget is None:
        return False
    if research_findings(
        state.get("workflow_checkpoint"),
        results,
        budget.source_completed,
        authored=state.get("research_findings") or (),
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
