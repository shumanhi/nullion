"""Verified browser records used by the same request's recovery and renderer."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Literal
from urllib.parse import quote, urlsplit

from pydantic import BaseModel, Field, ValidationError

_RECORD_KIND = "verified_browser_page.v1"
MAX_VERIFIED_PAGES = 4
MAX_PAGE_RECORDS = 30


class _VerifiedBrowserSnapshot(BaseModel):
    format: Literal["verified_browser_page.v1"]
    page_url: str
    captured_at: int | float
    context: Annotated[list[str], Field(min_length=1)]
    records: Annotated[list[object], Field(min_length=1)]

    model_config = {"strict": True}


def _page_address(value):
    if not isinstance(value, str) or len(value) > 1400:
        return None
    try:
        parsed = urlsplit(value)
    except ValueError:
        return None
    if parsed.scheme in {"http", "https"} and parsed.hostname and parsed.username is None:
        return parsed
    return None


def _literal(value, *, limit):
    if not isinstance(value, str):
        return ""
    clean = " ".join(value.split())
    return clean if 0 < len(clean) <= limit else ""


def verified_browser_record_rows(rows, fields):
    """Normalize the valid display fields from a scoped native capture."""
    selected = []
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        limits = {"title": 180, "price_text": 48, "compact_text": 250}
        record = {key: _literal(row.get(key), limit=limits[key]) for key in fields}
        if not record.get("title") or not all(record.values()):
            continue
        if "price_text" in record and not any(char.isdecimal() for char in record["price_text"]):
            continue
        if record not in selected:
            selected.append(record)
        if len(selected) == MAX_PAGE_RECORDS:
            break
    return selected


def verified_page_capture(*, page_url, capture_time, context, rows, fields):
    """Accept only records bound to the native scoped DOM capture."""
    if not _page_address(page_url) or not context:
        return None
    selected = verified_browser_record_rows(rows, fields)
    if not selected:
        return None
    return {"format": _RECORD_KIND, "page_url": page_url, "captured_at": capture_time,
            "context": list(context), "records": selected}


def verified_browser_pages(results, *, previous=(), checkpoint=True):
    """Recover bounded verified snapshots from admitted native browser receipts."""
    pages = {}
    for capture in [*previous, *(
        capture for result in results
        if isinstance(result.output, Mapping)
        and (result.tool_name == "browser_read_pages" and result.status in {"completed", "failed"}
             or result.tool_name in {"browser_click", "browser_click_element", "browser_click_id",
                                     "browser_select_combobox"}
             and result.status == "completed"
             and isinstance(result.output.get("observation_readiness"), Mapping)
             and result.output["observation_readiness"].get("verified") is True)
        for capture in result.output.get("verified_pages") or ()
    )]:
        try:
            snapshot = _VerifiedBrowserSnapshot.model_validate(capture)
        except ValidationError:
            continue
        if not _page_address(snapshot.page_url):
            continue
        key = snapshot.page_url, tuple(snapshot.context)
        if key not in pages or snapshot.captured_at >= pages[key]["captured_at"]:
            pages.pop(key, None)
            pages[key] = dict(capture)
    snapshots = list(pages.values())
    return snapshots[-MAX_VERIFIED_PAGES:] if checkpoint else snapshots


def captured_browser_reply(results, *, previous=(), request_invocation_ids=()):
    """Project the current handoff once, independently of how answer writing stopped."""
    if not previous and not any(isinstance(result.output, Mapping)
            and (result.output.get("verified_pages") or result.output.get("continuation")) for result in results):
        return None
    from nullion.source_observation_contract import retained_browser_handoff_documents, source_continuation_state

    pending, index = source_continuation_state(results, require_source_read=True, original_source_only=True)
    pages = verified_browser_pages(results, previous=previous, checkpoint=False)
    unresolved = _page_address(pending.get("source_url")) if pending else None
    excerpts = {}
    if unresolved and pending.get("source_readiness_required") is True:
        seen = {page["page_url"] for page in pages}
        for document in retained_browser_handoff_documents(
                results, index, request_invocation_ids=request_invocation_ids).values():
            url = document["url"]
            target = _page_address(url)
            # An unready view of the blocked origin is not a finding from another source.
            if target and target.netloc != unresolved.netloc and url not in seen:
                excerpts[url] = document["text"]
    reply = _render_browser_results(pages, unresolved=unresolved, excerpts=excerpts)
    return (reply, len(pages)) if reply else None


def _render_browser_results(pages, *, unresolved, excerpts):
    """Render the stored fields without a provider or an extra model call."""
    from nullion.artifacts import literal_attachment_text
    from nullion.chat_text import ReplySection, UserMessage, render_user_message
    from nullion.redaction import redact_text
    from nullion.search_coverage import public_source_url

    def link_for(url, label):
        if public_source_url(url) is None:
            return ""
        link = quote(url, safe=":/?&=%#@!$+,;~[]")
        return f"[{label}](<{link}>)"

    def escape(value):
        return literal_attachment_text(redact_text(value)).translate(str.maketrans(
            {"&": "&amp;", "<": "&lt;", ">": "&gt;", "[": r"\[", "]": r"\]", "*": r"\*", "`": r"\`"}
        ))

    sections = []
    for capture in pages:
        url = capture["page_url"]
        address = _page_address(url)
        rows = []
        for record in capture["records"][:MAX_PAGE_RECORDS]:
            if not isinstance(record, Mapping) or not isinstance(record.get("title"), str):
                continue
            pieces = [escape(record["title"])]
            if isinstance(record.get("price_text"), str):
                pieces.append(escape(record["price_text"]))
            detail = escape(record["compact_text"]) if isinstance(record.get("compact_text"), str) else ""
            heading = " · ".join(pieces)
            if detail and detail != heading:
                heading += f" — {detail}"
            rows.append(heading)
        if rows:
            context = " · ".join(escape(value) for value in capture["context"])
            sections.append(ReplySection(heading=address.hostname, items=tuple(rows),
                paragraphs=tuple(filter(None, (context, link_for(url, "Captured results"))))))
    for url, text in excerpts.items():
        sections.append(ReplySection(heading=_page_address(url).hostname,
            paragraphs=(f'“{escape(text)}” {link_for(url, "Source")}'.rstrip(),)))
    if not sections:
        return None
    summary = (f"I couldn’t finish verifying {unresolved.hostname}. I captured these results:"
               if unresolved else "I captured these results before the lookup ended:")
    return render_user_message(UserMessage(summary=summary, sections=tuple(sections)))
