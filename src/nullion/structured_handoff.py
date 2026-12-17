"""Read structured browser results and their persisted copies through the same schema."""

from __future__ import annotations

import csv
from itertools import chain
import json
import logging
from pathlib import Path, PurePosixPath
from typing import Any

from pydantic import AliasChoices, BaseModel, Field

from nullion.execution_outcome import normalized_tool_result_status, tool_result_name, tool_result_output
from nullion.markdown_tables import markdown_source_spans, markdown_tables
from nullion.search_coverage import public_source_url

logger = logging.getLogger(__name__)
_MAX_TEXT_BYTES = 25 * 1024 * 1024
_COLLECTION_FIELDS = ("items", "record", "records", "rows", "data", "output", "result", "payload",
                      "context", "dependencies", "explicit_context")
_TEXT_FIELDS = ("summary", "result_summary", "text", "content", "body")
_SOURCE_FIELDS = ("source_fields", "sourcefields", "fields")
_IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".webp", ".gif", ".avif"}


class _Row(BaseModel):
    """Alias names refer to record keys supplied by tools or a structured file."""
    title: Any = Field(None, validation_alias=AliasChoices("title", "name", "label", "heading"))
    url: Any = Field(None, validation_alias=AliasChoices("url", "href", "link", "canonical_url", "canonicalurl"))
    image_url: Any = Field(None, validation_alias=AliasChoices(
        "image_url", "imageurl", "image", "src", "thumbnail", "thumbnail_url", "thumbnailurl", "featured_image"))
    source_text: Any = Field(None, validation_alias=AliasChoices(
        "source_text", "text", "content", "body", "summary", "aria_label", "arialabel"))


_PROVENANCE = {"source_page_url", "source_index", "source_tool", "index"}
_RESERVED = {*_PROVENANCE, "links", "scripts", "html", "htmllen", "extra_fields", *_SOURCE_FIELDS,
             *(key for field in _Row.model_fields.values() for key in field.validation_alias.choices)}


def prompt_preview(context):
    """Use the shared evidence projection only at the model boundary."""
    from pydantic_core import to_jsonable_python
    from nullion.workflow_reasoning import compact_evidence_value

    data = to_jsonable_python(context, fallback=str)
    view, omitted = compact_evidence_value(data, max_chars=16000)
    text = view if isinstance(view, str) else json.dumps(view, ensure_ascii=False, separators=(",", ":"))
    return f"Partial view of retained data:\n{text}" if omitted else text


def column_label(key: str) -> str:
    import regex

    return " ".join(word[:1].upper() + word[1:] for word in regex.findall(r"[\p{L}\p{M}\p{N}]+", key))[:80]


def _keys(row):
    return {str(k).strip().casefold(): value for k, value in row.items() if value is not None and value != ""}


def _text(value):
    if isinstance(value, dict):
        fields = _keys(value)
        value = next((fields[k] for k in ("text", "label", "value", "name", "title", "content") if k in fields), "")
    if isinstance(value, (list, tuple)):
        return " ".join(filter(None, map(_text, value[:4])))[:1200]
    return " ".join(str(value).split())[:1200] if isinstance(value, (str, int, float, bool)) else ""


def _url(value):
    if isinstance(value, dict):
        fields = _keys(value)
        return next(filter(None, (_url(fields.get(k)) for k in ("url", "href", "src", "source_url", "final_url"))), "")
    if isinstance(value, (list, tuple)):
        return next(filter(None, map(_url, value)), "")
    if isinstance(value, str):
        value = value.strip()
        if value.startswith(("[", "<")):
            links, _ = markdown_source_spans(value)
            if len(links) == 1:
                value = links[0].url
        if value[:8].lower().startswith(("http://", "https://")) and public_source_url(value):
            return value
    return ""


def _source_position(row):
    for source in (row, row.get("source_fields")):
        if not isinstance(source, dict):
            continue
        index = source.get("source_index")
        if type(index) is int and index >= 0 and (origin := _url(source.get("source_page_url"))):
            return origin, index
    return None


def _record(item, fields):
    """Use named fields first. Unknown table headers may contain a literal URL and a display value."""
    sources = [fields[k] for k in _SOURCE_FIELDS if isinstance(fields.get(k), dict)]
    nested = [_keys(source) for source in sources]
    parts = [_Row.model_validate(mapping) for mapping in (fields, *nested)]
    title = next(filter(None, (_text(row.title) for row in [*parts[1:], parts[0]])), "")
    url = next(filter(None, (_url(row.url) for row in parts)), "")
    image = next(filter(None, (_url(row.image_url) for row in parts)), "")
    text = next(filter(None, (_text(row.source_text) for row in parts)), "")
    if not (title and url and image):
        labels = []
        for field, value in chain.from_iterable(m.items() for m in (fields, *nested)):
            if field in _PROVENANCE:
                continue
            if link := _url(value):
                if PurePosixPath(public_source_url(link).path).suffix.casefold() in _IMAGE_EXTENSIONS:
                    image = image or link
                else:
                    url = url or link
            elif label := _text(value):
                labels.append(label)
        if not title:
            title = next((v for v in labels if not v.isnumeric()), next(iter(labels), ""))
    # Keep sparse siblings. A lone page summary or URL is not itself an exported table row.
    if not (title and (url or image or text and title != text or _source_position(fields))):
        return None
    extras = {}
    for source in [*sources, item, fields.get("extra_fields")]:
        if not isinstance(source, dict):
            continue
        for key, value in source.items():
            label = str(key or "").strip()
            if not label or label.startswith("_") or label.casefold() in _RESERVED:
                continue
            if (rendered := _text(value)) and (column := column_label(label)):
                extras.setdefault(column, rendered)
    return {"title": title, "url": url, "image_url": image, "source_text": text,
            **({"extra_fields": extras} if extras else {})}


def _table_cell(value):
    if "<br" in value.casefold():
        from bs4 import BeautifulSoup

        value = BeautifulSoup(value, "html.parser").get_text(" ", strip=True)
    return value.strip()


def table_records(text):
    for table in markdown_tables(text):
        if len(table.headers) >= 2:
            for row in table.rows:
                yield {key: _table_cell(cell) for key, cell in zip(table.headers, row) if key}


def _text_rows(text):
    if len(text.encode("utf-8", errors="ignore")) > _MAX_TEXT_BYTES:
        return
    # Decode a whole JSON value first. An inline citation like [1] or an
    # unrelated {} heading must not hide a Markdown table later in the text.
    stripped = text.lstrip()
    if stripped.startswith(("[", "{")):
        try:
            yield json.loads(stripped)
            return
        except (ValueError, RecursionError):
            pass
    if "|" in text:
        tables = table_records(text)
        first = next(tables, None)
        if first is not None:
            yield first
            yield from tables
            return
    # JSON viewers may prefix a record with a heading. Let the standard decoder
    # identify the complete value, including embedded delimiters and quotes.
    start = min((i for i in (text.find("{"), text.find("[")) if i >= 0), default=-1)
    if start >= 0:
        try:
            value, _ = json.JSONDecoder().raw_decode(text, start)
        except (ValueError, RecursionError):
            pass
        else:
            yield value
            return


def _rows(value, *, depth=0):
    if depth > 16:
        return
    if isinstance(value, dict):
        fields = _keys(value)
        collections = [fields[k] for k in _COLLECTION_FIELDS if k in fields]
        if collections:
            found = False
            for child in collections:
                for row in _rows(child, depth=depth + 1):
                    found = True
                    yield row
            if found:
                return
        if not collections or any(key in fields for key in ("title", "name", "label", "heading")):
            if record := _record(value, fields):
                yield record, value
                return
        children = (fields[k] for k in (*_TEXT_FIELDS, *_SOURCE_FIELDS) if k in fields)
    elif isinstance(value, (list, tuple)):
        children = value
    elif isinstance(value, str):
        children = _text_rows(value)
    else:
        return
    for child in children:
        yield from _rows(child, depth=depth + 1)


def _file_values(path):
    try:
        suffix = path.suffix.lower()
        if suffix in {".csv", ".tsv"}:
            with path.open(encoding="utf-8-sig", newline="") as handle:
                yield from csv.DictReader(handle, dialect="excel-tab" if suffix == ".tsv" else "excel")
        elif suffix in {".json", ".txt"} and path.stat().st_size <= _MAX_TEXT_BYTES:
            with path.open(encoding="utf-8-sig") as handle:
                yield json.load(handle) if suffix == ".json" else handle.read()
    except (OSError, UnicodeDecodeError, ValueError, RecursionError, csv.Error):
        logger.debug("Could not read structured report input", exc_info=True)


def _merge(target, source):
    for key in ("image_url", "source_text"):
        if not target[key]:
            target[key] = source[key]
    for key, value in source.get("extra_fields", {}).items():
        target.setdefault("extra_fields", {}).setdefault(key, value)


def _collect(inputs, *, limit, provenance=False):
    records = {}
    if limit is not None and limit <= 0:
        return []
    for tool, value in inputs:
        for record, original in _rows(value):
            # A shared title, final path segment or image does not make two
            # destinations identical. Trust an explicit canonical link.
            canonical = _url(original.get("canonical_url") or original.get("canonicalUrl"))
            key = canonical or record["url"] or _source_position(original) or (record["title"], record["image_url"])
            if key in records:
                _merge(records[key], record)
                continue
            if provenance:
                if position := _source_position(original):
                    record.update(source_page_url=position[0], source_index=position[1])
                record.update(index=len(records) + 1, source_fields=original, source_tool=tool)
            records[key] = record
            if limit is not None and len(records) >= limit:
                return list(records.values())
    return list(records.values())


def file_records(path: Path, *, limit: int | None = None):
    return _collect(((None, value) for value in _file_values(path)), limit=limit)


def _declared_rows(context_in) -> int | None:
    if not isinstance(context_in, dict):
        return None
    for key in (
        "expected_rows",
        "expected_row_count",
        "required_rows",
        "required_row_count",
        "artifact_row_count",
    ):
        value = context_in.get(key)
        if isinstance(value, bool):
            continue
        if isinstance(value, int) and value > 0:
            return value
    artifacts = context_in.get("artifacts")
    if isinstance(artifacts, list):
        for artifact in artifacts:
            if not isinstance(artifact, dict):
                continue
            for key in ("expected_rows", "expected_row_count", "row_count", "data_rows"):
                value = artifact.get(key)
                if isinstance(value, bool):
                    continue
                if isinstance(value, int) and value > 0:
                    return value
    for key in ("output", "result", "summary", "result_summary", "content", "body", "text"):
        value = context_in.get(key)
        if not isinstance(value, str):
            continue
        count = sum(1 for _ in table_records(value))
        if count > 0:
            return count
    return None


def expected_rows(context):
    """Use the explicit contract of the task or the dependency supplying the data."""
    if not isinstance(context, dict):
        return None
    if count := _declared_rows(context):
        return count
    sources = [context.get(key) for key in ("explicit_context", "context", "output")]
    dependencies = context.get("dependencies")
    if isinstance(dependencies, (list, tuple)):
        for row in dependencies:
            if isinstance(row, dict):
                sources.extend((row, row.get("context"), row.get("output")))
    # Do not inherit counts from an unrelated metadata-only sibling.
    return max((count for source in sources if (count := _declared_rows(source)) and
                (source.get("workspace_files") or source.get("workspace_file_paths") or
                 next(_rows(source), None) is not None)), default=None)


def context_records(context, paths, *, limit=None, observed=()):
    direct = _collect([(None, context)], limit=limit)
    files = [file_records(path, limit=limit) for path in dict.fromkeys(paths)]
    # A task can pass its display table plus the full source file. Never
    # concatenate distinct datasets. Fill missing cells only for exact URLs.
    selected = max([direct, *files, observed], key=len)
    by_url = {r["url"]: r for r in selected if r["url"]}
    for row in chain(direct, *files, observed):
        if (target := by_url.get(row["url"])) and target is not row:
            _merge(target, row)
    return selected


def _tool_inputs(results):
    from nullion.source_context_projection import browser_listing_records, native_document_rows

    for result in results or ():
        if normalized_tool_result_status(result) != "completed":
            continue
        tool, output = tool_result_name(result), tool_result_output(result)
        if tool in {"browser_extract_detail", "browser_extract_items", "browser_extract_text", "browser_run_js"}:
            # The rendered-text receipt identifies the document. Only its
            # captured content contains the rows, not its page URL or selector.
            if isinstance(output, dict) and output.get("result_kind") == "browser_rendered_text":
                record = output.get("record")
                yield tool, output.get("text") or (record.get("text") if isinstance(record, dict) else None)
            else:
                yield tool, output
        elif tool in {"browser_read_pages", "browser_run_task"} and isinstance(output, dict):
            if output.get("terminal_user_action_required") or output.get("goal_status") == "blocked":
                continue
            pages = {page.get("page_url") for page in output.get("pages") or ()
                     if isinstance(page, dict) and page.get("status") == "completed" and page.get("page_url")}
            if output.get("result_kind") == "browser_page_collection":
                for field in ("items", "details"):
                    for entry in output.get(field) or ():
                        if not isinstance(entry, dict) or entry.get("source_page_url") not in pages:
                            continue
                        if field == "items":
                            yield tool, entry
                        elif isinstance(record := entry.get("record"), dict):
                            origin = entry["source_page_url"]
                            yield tool, {"url": origin, **record, "source_page_url": origin}
            for _, document, url_field, _ in native_document_rows(output, include_siblings=True):
                if "pages" in output and document.get(url_field) not in pages:
                    continue
                for _, url, title, _ in browser_listing_records(document):
                    yield tool, {"url": url, "title": title}


def tool_records(results, *, limit=None, provenance=False):
    return _collect(_tool_inputs(results), limit=limit, provenance=provenance)
