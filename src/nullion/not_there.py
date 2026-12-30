"""How an alert job closes a goal when the thing it waits for is missing, and its message is due because of that.

"Tell me if the invoice has not come by Friday" asks for a message about something that isn't there. A goal is otherwise
only proven by something that exists, so a complete search without a hit stayed open and counted as a failed check.
What was not read is never "not there": our own code checks here that the cited reads are complete.
"""

from __future__ import annotations

from collections.abc import Mapping

FIELD = "not_there"
_IDS_ONLY = frozenset({"id", "threadId"})

DESCRIPTION = (
    "With status verified, only when the task asks for a message if something is missing or did not happen, and the complete "
    "current reads show that it is not there. For mail or a calendar cite /result_count of each search that covers it. For a "
    "file cite the check that found nothing at its path. A website cannot show this. Read every further page of a search first. Leave the goal "
    "pending when a needed read failed or is incomplete."
)
GUIDANCE = (
    " When the task asks for a message if something is missing or did not happen by some time, search for it in the whole period "
    "and in every source that the task names. If the complete reads show that it is not there, close its goal with status "
    "verified, not_there true and those reads as evidence, and write the message: what is missing, and where and for which "
    "period you looked. Say that spam and trash were not searched if the mail search leaves them out. "
    "If a search failed or has more pages that you can't read, never write that it is missing."
)


def marked(outcomes):
    """The goals this run closed because the thing is not there."""
    return {key: row for key, row in (outcomes or {}).items() if row.get(FIELD) and row["status"] == "verified"}


def _output(result):
    return result.output if isinstance(result.output, Mapping) else {}


def _message_ids(result):
    from nullion.source_context_projection import native_mail_messages

    if result.tool_name != "email_read":
        return set()
    return {native["message"].get("id") for _, native in native_mail_messages(_output(result), require_body=False)}


# What a read records about itself. A failed read is made good only by the same one, not by another mailbox or week.
_READ_SCOPE = ("provider_id", "query", "start", "end")


def _failed_reads(results, names):
    """The reads with these tools that failed and were not repeated with success for the same search or message."""
    from nullion.workflow_reasoning import current_read_receipt

    failed = {}
    for result in results:
        if result.tool_name not in names:
            continue
        output = _output(result)
        scope = {key: str(output[key]).strip() for key in _READ_SCOPE if output.get(key)}
        if not current_read_receipt(result):
            if result.status != "completed" or result.error:
                failed[result.invocation_id] = (result.tool_name, output.get("id"), scope)
            continue
        ids = _message_ids(result)
        for key, (name, message, wanted) in list(failed.items()):
            if name == result.tool_name and (message in ids if message else
                                             all(scope.get(field) == value for field, value in wanted.items())):
                del failed[key]
    return [f"{name} ({', '.join(filter(None, (message, *scope.values())))})" if message or scope else name
            for name, message, scope in failed.values()]


def _search_pages(result, results):
    """The reads that make up this search, if it was read to its end. Otherwise nothing."""
    from nullion.workflow_reasoning import current_read_receipt, source_pagination_summary

    output = _output(result)
    if not current_read_receipt(result):
        return ()
    if "source_pagination" in output:
        ids = next((chain["page_invocation_ids"] for chain in source_pagination_summary(results)
                    if chain["complete"] and result.invocation_id in chain["page_invocation_ids"]), ())
        return tuple(row for row in results if row.invocation_id in ids)
    # A list that says nothing about more hits can be cut at its limit. Only an empty one can't.
    complete = (output.get("result_count") == 0 or output.get("has_more") is False or output.get("window_complete") is True)
    cut = output.get("window_complete") is False or any(
        output.get(key) for key in ("truncated", "has_more", "next_page_token", "next_page_request"))
    return (result,) if complete and not cut else ()


def _unseen_rows(pages, results):
    """How many hits of a search came without any content and were never opened. One of them can be what is missing."""
    opened = set().union(*map(_message_ids, results))
    rows = [row for page in pages for row in _output(page).get("results") or () if isinstance(row, Mapping)]
    listed = sum(_output(page).get("result_count") or 0 for page in pages)
    return max(0, listed - len(rows)) + sum(
        row.get("id") not in opened and not any(value for key, value in row.items() if key not in _IDS_ONLY) for row in rows)


def _is_search(result):
    return type(_output(result).get("result_count")) is int and result.tool_name != "web_search"


def _gap(refs, results, names):
    """Why the cited searches of a personal account can't show that something is not there, or None."""
    from nullion.source_context_projection import unresolved_mail_batch

    by_id = {row.invocation_id: row for row in results}
    if failed := _failed_reads(results, names):
        return "These reads failed, so it may be there: " + "; ".join(dict.fromkeys(failed)) + ". Repeat the same read first"
    if unresolved_mail_batch(results):
        return "Some messages could not be read, so it may be there"
    for ref in refs:
        source = by_id.get(ref["invocation_id"])
        if source is None or not _is_search(source):
            continue
        pages = _search_pages(source, results)
        if not pages:
            return "This search was not read to its end. Read every further page first"
        if unseen := _unseen_rows(pages, results):
            return f"{unseen} hits of this search show no content. Open them first"
    return None


def check(outcome, refs, results, registry):
    """Refuse the mark unless the complete, current reads of this run can show that something is not there."""
    from nullion.absent_files import proves_absence
    from nullion.nothing_new import is_offered
    from nullion.request_outcomes import _account_read_receipt, _reused_observation

    if not is_offered(registry):
        raise ValueError("Only an alert job can close a goal as not there")
    if outcome["kind"] != "fact":
        raise ValueError("Only a finding can be closed as not there")
    accounts = {row.tool_name for row in results if _account_read_receipt(registry, row)}
    if gap := _gap(refs, results, accounts):
        raise ValueError(gap + ". The goal stays open")
    by_id = {row.invocation_id: row for row in results}
    sources = [(by_id[ref["invocation_id"]], ref["json_pointer"]) for ref in refs if ref["invocation_id"] in by_id]
    # A website is no proof: a read doesn't record whether its list goes on with another page.
    if not any(not _reused_observation(source) and (source.tool_name in accounts and _is_search(source)
                                                    or proves_absence(source, pointer)) for source, pointer in sources):
        raise ValueError("Cite the complete search of the mailbox or calendar, or the check that a file is not there")


def no_longer_shown(outcomes, results):
    """Whether a later read of this run left a search open that a goal was closed with. Nothing is sent then."""
    by_id = {row.invocation_id: row for row in results}
    for row in marked(outcomes).values():
        refs = row.get("evidence") or ()
        if any(ref["invocation_id"] not in by_id for ref in refs):
            return True
        names = {by_id[ref["invocation_id"]].tool_name for ref in refs if _is_search(by_id[ref["invocation_id"]])}
        if names and _gap(refs, results, names):
            return True
    return False


def counts_zero_too_early(shown, results):
    """Whether all proof is a count of zero hits, and one of these searches was not read to its end."""
    by_id = {row.invocation_id: row for row in results}
    counts = [by_id.get(row["invocation_id"]) for row in shown if row["json_pointer"] == "/result_count" and row["value"] == 0]
    return bool(counts) and len(counts) == len(shown) and any(row is None or not _search_pages(row, results) for row in counts)
