"""Text projection for feed bytes already fetched by the web tool."""

from io import BytesIO


def parse_captured_feed(body: bytes, page_url: str):
    """Only parse captured bytes, never pass a URL or path to feedparser."""
    from feedparser import parse

    return parse(BytesIO(body), response_headers={
        "content-location": page_url, "content-type": "application/xml; charset=utf-8",
    })


def detail_text(record, field):
    from nullion.html_source_reads import visible_text

    detail = record.get(field + "_detail") or {}
    value = detail.get("value", record.get(field, ""))
    if detail.get("type") in {"text/html", "application/xhtml+xml"}:
        value = visible_text(value)
    return " ".join(value.split())


def read_feed_text(body: str, page_url: str) -> tuple[str | None, str] | None:
    from nullion.html_source_reads import visible_text

    parsed = parse_captured_feed(body.encode("utf-8"), page_url)
    if not parsed.version:
        return None

    title = detail_text(parsed.feed, "title")
    sections = ["\n".join(filter(None, (title, detail_text(parsed.feed, "subtitle"))))]
    for entry in parsed.entries:
        content = entry.get("content", ())
        # Feedparser may copy Atom content into summary without a type record.
        summary = detail_text(entry, "summary") if entry.get("summary_detail") or not content else ""
        fields = [detail_text(entry, "title"), entry.get("published") or entry.get("updated"),
                  summary, entry.get("link")]
        for part in content:
            value = part.get("value", "")
            if part.get("type") in {"text/html", "application/xhtml+xml"}:
                value = visible_text(value)
            fields.append(" ".join(value.split()))
        sections.append("\n".join(dict.fromkeys(filter(None, fields))))
    text = "\n\n".join(filter(None, sections))
    return (title or None, text) if text else None
