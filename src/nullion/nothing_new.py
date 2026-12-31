"""How an alert job closes a goal when its pages hold nothing that it hasn't sent before, or can't be read.

A goal such as "new events" can only be proven by a new event. Without a second way to close it, a check that found
nothing stays open, reads the same pages again until its limit, and then asks the person how to go on. The same
happens with a page that refuses every day. Its goal is closed as blocked, which never counts as "nothing new".
"""

from __future__ import annotations

from collections.abc import Mapping

from nullion import not_there

FIELD = "nothing_new"
# What the marks may hold. Each check of an update accepts them, and only an alert job is offered them.
# Set by the code, never by the model: the run called this goal "nothing new" and could not know it. It is open and not checked.
UNCHECKED = "not_checked"
MARK = {FIELD: {"const": True}, not_there.FIELD: {"const": True}}
_SIGN_IN = "source_authentication_required"
# The page itself did not open, or showed nothing at all. Other reasons say that the way of reading it did not fit, or that
# our browser was down.
_PAGE_FAILURES = frozenset({"source_error", "source_timeout", "source_empty", _SIGN_IN})
# Reading the page again in the same run changes nothing about these.
_LASTING_REFUSALS = frozenset({401, 402, 403, 404, 410, 429, 451})


class StaysOpen(ValueError):
    """This run can't show that a goal has nothing new. That is no fault in the answer, so the rest of it still counts."""


_DESCRIPTION = (
    "With status verified, when the pages opened in this run show that this goal has no new item: there is none, or "
    "each one is already in the prior delivered messages. Cite the passages that list the current items. "
    "Leave the goal pending when a needed page could not be read, or when an item may be new and is not proven yet."
)
GUIDANCE = (
    " When the opened pages show nothing new for a goal, close it with status verified, nothing_new true and the "
    "passages that list the current items. Leave such a goal out of an answer that reports news. If every goal is closed this way, answer with one short sentence and stop. "
    "The scheduler does not send that sentence. If any goal has news, the answer you hand in is the complete message." + not_there.GUIDANCE + " When a needed page still fails after a second try, close the goals that "
    "depend on it with status blocked and cite /pages/<index>/requested_url of its failed read, with that address as "
    "value. Don't open it again."
)


def is_offered(registry):
    """Only an alert job knows its own sent messages, and only it may end without a message."""
    from nullion.cron_execution_tools import ScheduledDeliveryHistory

    return isinstance(getattr(registry, "scheduled_delivery_history", None), ScheduledDeliveryHistory)


def add_field(updates, *, account_reads=False):
    """Offer the marks in a goal update form. After a read of a personal account nothing counts as "nothing new"."""
    fields = updates["items"]["properties"]
    if not account_reads:
        fields[FIELD] = {**MARK[FIELD], "description": _DESCRIPTION}
    fields[not_there.FIELD] = {**MARK[not_there.FIELD], "description": not_there.DESCRIPTION}
    return updates


def _open_goals(outcomes):
    return [key for key, row in outcomes.items() if row["required"] and row["kind"] == "fact" and row["status"] == "pending"]


def require_goals(definition, outcomes):
    """The answer form of an alert job over public pages asks about every open goal.

    Only a closed goal can be sent or stay silent. Without this the form took an answer that listed new items and closed
    nothing, and the items were lost.
    """
    if definition is None or not (open_goals := _open_goals(outcomes)):
        return definition
    schema = definition["input_schema"]
    if "answer" not in schema["properties"]:
        return definition  # A list form binds its goals to its items.
    schema["required"] = ["answer", "outcome_updates"]
    schema.pop("anyOf")
    schema["properties"].pop("proofs")  # One place for the proof.
    schema["properties"]["outcome_updates"].update(minItems=len(open_goals), description=(
        "One entry for each of these open goals: " + ", ".join(open_goals) + ". Use verified with the passages that prove a new "
        "item, verified with nothing_new and the passages that list the current items, or pending without evidence if the pages "
        "settle neither. An item in answer without its passage here is not sent."))
    return definition


def refuse_without_goals(arguments, outcomes):
    """An answer that says nothing about any goal is refused. One that closes some of them still counts."""
    if _open_goals(outcomes) and "answer" in arguments and not arguments.get("outcome_updates"):
        raise ValueError("The answer names no goal")


def marked(outcomes):
    """The goals this run closed as nothing new."""
    return {key: row for key, row in (outcomes or {}).items() if row.get(FIELD) and row["status"] == "verified"}


def only_nothing_new(outcomes):
    """Whether every finding that this run closed says there is nothing new, so none of them can be sent."""
    closed = {key for key, row in (outcomes or {}).items()
              if row["kind"] == "fact" and row["required"] and row["status"] == "verified"}
    return bool(closed) and closed == set(marked(outcomes))


def read_public_pages(mode, results, public_only):
    """Whether an alert job opened pages and read nothing personal, so that its silence can mean there is nothing new.

    `public_only` is the answer of `_public_sources_only` in `cron_delivery.py`, which knows the tools of the run.
    """
    from nullion.cron_delivery import (
        CRON_ALERT_DELIVERY_MODE_VERIFIED_MATCHES_ONLY, _normalized_tool_result_status, _tool_result_name)
    from nullion.search_coverage import BROWSER_PAGE_READERS

    return mode == CRON_ALERT_DELIVERY_MODE_VERIFIED_MATCHES_ONLY and public_only is True and any(
        _tool_result_name(row) in BROWSER_PAGE_READERS and _normalized_tool_result_status(row) == "completed" for row in results)


def unread_pages(results):
    """The public pages this run planned or tried to open and never read. A search engine's own page is no source."""
    from nullion.search_coverage import is_results_page, observed_source_urls, page_address

    wanted, read = {}, set()
    for result in results:
        output = result.output if isinstance(result.output, Mapping) else {}
        if output.get("read_during"):
            continue  # What a blocked visit read on the way. The visit's own receipt names its page.
        planned = (result.response_requirements or {}).get("_planned_reads") or {}
        pages = [page for page in output.get("pages") or () if isinstance(page, Mapping)]
        tried = [page.get("requested_url") or page.get("page_url") for page in pages if page.get("status") == "failed"]
        blocked = result.tool_name == "browser_run_task" and output.get("goal_status") == "blocked"
        if blocked:
            # The site gave no result, whatever it showed on the way.
            tried.append(output.get("page_url") or "")
        for url in (*(planned.get("pages") or ()), *tried):
            if url and isinstance(url, str) and not is_results_page(url):
                wanted.setdefault(page_address(url), url)
        observed = {page_address(url) for url in observed_source_urls(output, tool_name=result.tool_name)}
        read |= set() if blocked else observed
        # A page can answer under another address than the one that was asked for.
        read |= {page_address(page["requested_url"]) for page in pages if page.get("status") == "completed"
                 and isinstance(page.get("requested_url"), str) and isinstance(page.get("page_url"), str)
                 and page_address(page["page_url"]) in observed}
    return tuple(url for address, url in wanted.items() if address not in read)


def _refused_tries(results):
    """Every failed try to open a public page this run never read, by its address."""
    from nullion.search_coverage import page_address

    unread, tries = set(map(page_address, unread_pages(results))), {}
    for result in results:
        if result.tool_name != "browser_read_pages" or not isinstance(result.output, Mapping):
            continue
        constraints = (result.response_requirements or {}).get("_native_page_read_constraints") or {}
        for index, page in enumerate(result.output.get("pages") or ()):
            if (isinstance(page, Mapping) and page.get("status") == "failed" and page.get("failure_reason") in _PAGE_FAILURES
                    # Only the chosen part was empty, not the page.
                    and not (page["failure_reason"] == "source_empty" and (constraints.get(str(index)) or {}).get("selector"))
                    and isinstance(page.get("requested_url"), str)
                    and (address := page_address(page["requested_url"])) in unread):
                tries.setdefault(address, []).append(page)
    return tries


def _cited_pages(result, pointer):
    """The failed pages a citation of a group read stands for: the one it names, or all of a call that failed as a whole."""
    if result.tool_name != "browser_read_pages" or not isinstance(result.output, Mapping):
        return []
    pages, parts = result.output.get("pages") or (), str(pointer).split("/")
    if len(parts) == 4 and parts[1] == "pages" and parts[2].isdigit():
        pages = pages[int(parts[2]):int(parts[2]) + 1]
    elif result.status not in {"failed", "denied"}:
        return []
    return [page for page in pages if isinstance(page, Mapping) and page.get("status") == "failed"
            and isinstance(page.get("requested_url"), str)]


def failed_page(result, pointer, results):
    """Whether a citation names a page that this run could not open, although it tried enough.

    The same rule holds whether the other pages of that call opened or not. A page that may still open, or did later, is refused.
    """
    from nullion.search_coverage import is_results_page, page_address

    unread, tries, closed = set(map(page_address, unread_pages(results))), _refused_tries(results), False
    for page in _cited_pages(result, pointer):
        address = page_address(page["requested_url"])
        rows = tries.get(address, ())
        if page.get("failure_reason") in _PAGE_FAILURES and address not in unread and not is_results_page(page["requested_url"]):
            raise ValueError("This page opened in the same run. Use its content: " + page["requested_url"])
        if len(rows) == 1 and rows[0].get("status_code") not in _LASTING_REFUSALS and rows[0]["failure_reason"] != _SIGN_IN:
            # It may only have been slow.
            raise ValueError("Try this page once more before you close the goal as blocked: " + page["requested_url"])
        closed = closed or bool(rows)
    return closed


def unread_sites(results, goals, *, stopped=False):
    """The websites whose closed pages these goals name as the reason that they are blocked.

    A run that was stopped after the same failed read twice had no step left to name one, so all its closed pages count.
    A goal that was wrongly called "nothing new" names none either, so there every page counts that stayed closed.
    """
    from nullion.search_coverage import page_address

    tries, calls = _refused_tries(results), {result.invocation_id: result for result in results}
    pages = [page for goal in goals if goal["status"] == "blocked" for ref in goal.get("evidence") or ()
             if ref["invocation_id"] in calls for page in _cited_pages(calls[ref["invocation_id"]], ref["json_pointer"])]
    if stopped:
        pages += [page for rows in tries.values() if len(rows) > 1 for page in rows]
    if any(goal.get(UNCHECKED) for goal in goals):
        pages += [page for rows in tries.values() for page in rows]
    return tuple(dict.fromkeys(address[0] for page in pages if (address := page_address(page["requested_url"])) in tries))


def _no_search_answered(results):
    """Whether this run planned or tried searches and none of them listed anything.

    A refusal, a check page or a page with only the engine's own menu says nothing about new items. One search that
    answered is enough, because engines often refuse some of them.
    """
    from nullion.public_search_batch import empty_search_queries
    from nullion.search_coverage import browser_search_hits, is_results_page

    searched = False
    for result in results:
        output = result.output if isinstance(result.output, Mapping) else {}
        if result.tool_name == "web_search":
            searched = True
            if result.status == "completed" or empty_search_queries(result):
                return False
        elif any(True for _ in browser_search_hits(output, include_directories=False)):
            return False
        planned = (result.response_requirements or {}).get("_planned_reads") or {}
        searched |= bool(planned.get("search")) or any(
            isinstance(page, Mapping) and isinstance(url := page.get("requested_url"), str) and is_results_page(url)
            for page in output.get("pages") or ())
    return searched


def check(outcome, refs, results, registry):
    """Refuse the mark unless this run read public pages that can show there is nothing new."""
    from nullion.request_outcomes import _account_read_receipt, _reused_observation

    if not is_offered(registry):
        raise ValueError("Only an alert job can close a goal as nothing new")
    if outcome["kind"] != "fact":
        raise ValueError("Only a finding can be closed as nothing new")
    if any(_account_read_receipt(registry, row) for row in results):
        # What stays open in mail or a calendar can be an obligation that nobody confirmed.
        raise ValueError("A check of a personal account cannot be closed as nothing new. Leave the goal pending")
    if unread := unread_pages(results):
        raise StaysOpen("These pages were not read, so the goal stays open: " + ", ".join(unread[:5]))
    if _no_search_answered(results):
        raise StaysOpen("None of the searches of this run gave results, so the goal stays open")
    from nullion.cron_delivery import _captured_page_address
    from nullion.search_coverage import is_results_page

    by_id = {row.invocation_id: row for row in results}
    for ref in refs:
        source = by_id.get(ref["invocation_id"])
        if source is None or _reused_observation(source) or not isinstance(ref.get("value"), str) or not ref["value"].strip():
            continue
        page = _captured_page_address(source, ref["json_pointer"])
        if page and not is_results_page(page):
            return
    raise ValueError("Cite a passage from a page opened in this run that shows the current items")
