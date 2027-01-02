"""Everything one request has read, each piece under one short ID.

The list is worked out from the request's own receipts, so nothing is stored and nothing outlives the request. An ID
names a place in a receipt and stays the same in every step. The model opens a piece whole by its ID and searches when it
doesn't know where something is. A search only points at places in the full text. It never proves a fact, and finding
nothing never means that a source doesn't say it.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import traceback
from typing import NamedTuple

logger = logging.getLogger(__name__)

# As much of a source as one search shows, and the places it shows in one source before another one gets its turn.
SEARCH_CHARS = 6_000
SEARCH_PLACES = 12
PLACES_PER_SOURCE = 3
# What Nullion made itself. It is often copied from a source, so it is shown apart and never proves anything.
OWN_OUTPUT = "program result"
OWN_SEARCH_CHARS = 1_500
# A table comes whole up to this size. A longer one comes from the row that was found.
WHOLE_TABLE_CHARS = 12_000
# The list of sources beside shortened results.
LIST_CHARS = 6_000
_LISTED_TITLE_CHARS = 70
_TEXT_FIELDS = ("stdout", "content", "text", "full_page_text", "text_preview")
# Each row of these is found and shown on its own.
_ROW_KINDS = {"list", "links"}
_ROW_FIELDS = ("results", "items", "events", "rows")


class Source(NamedTuple):
    """One page, mail, file, table, list or other result, at its place in a receipt."""

    id: str
    kind: str
    title: str
    invocation_id: str
    pointer: str
    text: str
    start: int = 0
    url: str = ""

    @property
    def end(self):
        return self.start + len(self.text)


def source_id(letter, invocation_id, pointer, start=0):
    """The same place always has the same ID, whatever was read before or after it."""
    digest = hashlib.sha256(f"{invocation_id}\0{pointer}\0{start}".encode()).digest()
    return letter + base64.b32encode(digest).decode()[:6].lower()


def _written(value):
    # The same form that an inspection of this place counts its characters in.
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, sort_keys=True)


def or_else(read, instead, *, what):
    """What `read` makes of one piece, or `instead` when that fails. One odd page never costs the whole answer or job."""
    try:
        return read()
    except Exception as error:
        # Without the error's own message, because that can quote the page or mail.
        logger.warning("%s could not be read. The rest goes on without it. %s at\n%s", what, type(error).__name__,
                       "".join(traceback.format_tb(error.__traceback__)))
        return instead


def table_blocks(text):
    """The (start, end) of every table that a text writes in rows, with the line above it."""
    return or_else(lambda: _table_blocks(text), [], what="The tables of a text")


def _table_blocks(text):
    blocks, first, last, rows, above, offset = [], None, 0, 0, 0, 0
    for line in [*text.splitlines(keepends=True), ""]:
        # A row of empty cells is only a gap, also before the first row with words.
        if line.strip() and (line.count("|") >= 2 or line.count("\t") >= 2):
            first = above if first is None else first
            rows += 1
        elif line.strip() or not line:
            if rows >= 3:
                blocks.append((first, last))
            # A long paragraph above a table is no title of it.
            first, rows, above = None, 0, offset if len(line) <= 300 else offset + len(line)
        offset += len(line)
        if rows and line.strip():
            last = offset
    return blocks


def _mail_places(message, pointer):
    from nullion.source_context_projection import email_body_field

    field = email_body_field(message)
    title = " · ".join(str(message[key]) for key in ("subject", "from", "sender", "date") if isinstance(message.get(key), str))
    yield "M", "mail", title, f"{pointer}/{field}", message[field], ""
    if isinstance(message.get("links"), list) and message["links"]:
        yield "L", "links", title, f"{pointer}/links", message["links"], ""


def _page_places(document, pointer, url_field):
    url = document.get(url_field) if isinstance(document.get(url_field), str) else ""
    title = next((document[key] for key in ("title", "document_title", "observed_title", "heading") if isinstance(document.get(key), str)), "") or url
    texts = [key for key in ("text", "observed_text") if isinstance(document.get(key), str) and document[key].strip()]
    for key in texts[:1]:
        yield "P", "page", title, f"{pointer}/{key}", document[key], url
    table = document.get("table_text")
    if isinstance(table, str) and table.strip() and not any(table in document[key] for key in texts[:1]):
        yield "T", "table", title, f"{pointer}/table_text", table, url


def _places(result, output):
    """(letter, kind, title, pointer, value, url) of each source in one completed receipt."""
    from nullion.source_context_projection import native_document_rows, native_mail_messages

    if result.tool_name == "email_read":
        for prefix, native in native_mail_messages(output):
            message = native["message"]
            yield from or_else(lambda: list(_mail_places(message, f"{prefix}/message")),
                               [("M", "mail", "", f"{prefix}/message", message, "")], what="A mail")
        return
    if documents := native_document_rows(output, include_siblings=True):
        for pointer, document, url_field, _ in documents:
            yield from or_else(lambda: list(_page_places(document, pointer, url_field)),
                               [("P", "page", "", pointer, document, "")], what="A page")
        return
    url = next((output[key] for key in ("page_url", "url") if isinstance(output.get(key), str)), "")
    title = next((output[key] for key in ("title", "filename", "path", "query") if isinstance(output.get(key), str) and output[key].strip()), "")
    if result.tool_name == "code_mode":
        if output.get("value") and not output.get("value_reference"):
            yield "R", OWN_OUTPUT, "", "/value", output["value"], ""
        return
    for key in _TEXT_FIELDS:
        if isinstance(output.get(key), str) and output[key].strip():
            letter, kind = ("F", "file") if any(isinstance(output.get(name), str) for name in ("path", "filename")) else ("P", "page") if url else ("R", "result")
            yield letter, kind, title or result.tool_name, f"/{key}", output[key], url
            return
    for key in _ROW_FIELDS:
        if isinstance(output.get(key), list) and output[key]:
            yield "L", "list", title or result.tool_name, f"/{key}", output[key], url
            return
    if output:
        yield "R", "result", title or result.tool_name, "", output, url


def _read_something(result):
    """Whether a receipt holds text that can be proof. A failed group of mails keeps those it did read."""
    from nullion.source_context_projection import partial_mail_read, source_execution_blocked

    if not isinstance(result.output, dict):
        return False
    if result.status == "completed" and not result.error:
        # A task can end normally on the page that blocked it.
        return not source_execution_blocked(result.output)
    return partial_mail_read(result)


def request_sources(results, *, redacted=None):
    """The sources of a request in the order they were read, with their full text.

    `redacted` keeps each output as the model may see it, so that places found here fit what an inspection shows.
    """
    from nullion.redaction import redact_value
    from nullion.retained_work_context import INSPECT_TOOL

    redacted, found = {} if redacted is None else redacted, {}
    for result in results:
        if result.tool_name in {INSPECT_TOOL, "request_tool_scope"} or not _read_something(result):
            continue
        if result.invocation_id not in redacted:
            if (safe := or_else(lambda: redact_value(result.output), None, what=f"A result of {result.tool_name}")) is None:
                continue  # Never the raw result instead.
            redacted[result.invocation_id] = safe
        output = redacted[result.invocation_id]
        # As one piece it can still be searched and opened.
        whole = [("R", "result", result.tool_name, "", output, "")]
        for letter, kind, title, pointer, value, url in or_else(
                lambda: list(_places(result, output)), whole, what=f"A result of {result.tool_name}"):
            text, title = _written(value), " ".join(title.split())
            identity = source_id(letter, result.invocation_id, pointer)
            found.setdefault(identity, Source(identity, kind, title, result.invocation_id, pointer, text, 0, url))
            for start, end in table_blocks(text) if kind in {"page", "mail", "file"} else ():
                identity = source_id("T", result.invocation_id, pointer, start)
                found.setdefault(identity, Source(identity, "table", title, result.invocation_id, pointer, text[start:end], start, url))
    return list(found.values())


def source_of(sources, ref):
    """The source that holds the place of this evidence, or None. The innermost one, if a source holds another."""
    pointer = str(ref.get("json_pointer") or "")
    holding = [source for source in sources if source.invocation_id == ref["invocation_id"] and source.kind != "table"
               and f"{pointer}/".startswith(f"{source.pointer}/")]
    return max(holding, key=lambda source: len(source.pointer), default=None)


def source_list(sources, *, max_chars=LIST_CHARS):
    """One short row for each source, the newest first while there is room, and how many don't fit."""
    # The same page read twice needs one row, the newest.
    once = {(source.kind, source.url or source.title, len(source.text)): source for source in sources if source.kind != "links"}
    # The links of a mail belong to its row.
    links = {(source.invocation_id, source.pointer.rpartition("/")[0]): source.id for source in sources if source.kind == "links"}
    rows, room = [], max_chars
    order = {source.id: position for position, source in enumerate(sources)}
    for source in sorted(once.values(), key=lambda source: order[source.id], reverse=True):
        row = {"id": source.id, "is": source.kind, "chars": len(source.text)}
        if source.title:
            row["title"] = source.title[:_LISTED_TITLE_CHARS]
        if source.kind == "mail" and (identity := links.get((source.invocation_id, source.pointer.rpartition("/")[0]))):
            row["links"] = identity
        room -= len(json.dumps(row, ensure_ascii=False)) + 1
        if room < 0:
            return rows[::-1], len(once) - len(rows)
        rows.append(row)
    return rows[::-1], 0


def whole_windows(source, *, offset=0, length=None, size):
    """The (offset, length) windows that show a source, cut at line ends, because half a line can't be cited."""
    at, stop = source.start + offset, source.end if length is None else min(source.end, source.start + offset + length)
    windows = []
    while at < stop:
        end = min(stop, at + size)
        if end < stop and (line := source.text.rfind("\n", at - source.start, end - source.start) + 1) > at - source.start:
            end = source.start + line
        windows.append((at, end - at))
        at = end
    return windows


def _rows(source):
    """The rows of a list, each at its own place, because a row cut in two says nothing."""
    return [source._replace(pointer=f"{source.pointer}/{index}", text=_written(row))
            for index, row in enumerate(json.loads(source.text))]


def _searched(source, start, end):
    """The text of a place as the index sees it. A link counts for its label and its offer.

    With its address and the title of its mail, its short row would come before every text of that mail.
    """
    if source.kind == "links":
        row = json.loads(source.text)
        return " ".join(str(row[key]) for key in ("text", "context") if row.get(key)) if isinstance(row, dict) else ""
    return f"{source.title}\n{source.text[start:end]}"


def _passages(source, tables):
    """The (start, end) pieces of a source's own text. A table is one piece, and the rest splits at its paragraphs."""
    from nullion.plugins.browser_plugin.browser_research import passage_spans

    if source.kind == "table" and len(source.text) <= WHOLE_TABLE_CHARS:
        return [(0, len(source.text))]
    pieces, at = [], 0
    for start, end in [*tables, (len(source.text), len(source.text))]:
        pieces += [(at + a, at + b) for a, b in passage_spans(source.text[at:start])]
        at = end
    return pieces


def search_sources(sources, words, *, only=(), max_chars=SEARCH_CHARS):
    """The places that fit the words best: [(source, start, end)] in the coordinates of the receipt's field.

    A hit inside a table brings the whole table. Each source shows its best places first, so a long one hides no other.
    Results of Nullion's own programs come after every source, in a small room of their own beside sources.
    """
    from nullion.research_ranking import PassageIndex, word_beginnings

    chosen = [source for source in sources if not only or source.id in only]
    if only:
        # Naming a page also searches its tables.
        named = {(source.invocation_id, source.pointer) for source in chosen}
        chosen = [source for source in sources if source.id in only
                  or source.kind == "table" and (source.invocation_id, source.pointer) in named]
    inside = {}
    for source in sources:
        if source.kind == "table":
            inside.setdefault((source.invocation_id, source.pointer), []).append((source.start, source.end))
    places = [(row, 0, len(row.text)) for source in chosen if source.kind in _ROW_KINDS for row in _rows(source)]
    places += [(source, start, end) for source in chosen if source.kind not in _ROW_KINDS
              for start, end in _passages(source, () if source.kind == "table" else
                                          sorted(inside.get((source.invocation_id, source.pointer), ())))]
    if not places:
        return []
    # The title says what a passage belongs to, such as the shop of a mail.
    index = PassageIndex(word_beginnings(_searched(source, start, end)) for source, start, end in places)
    scores = index.scores(word_beginnings(words))
    ranked = [places[row] for row in sorted(scores, key=lambda row: (-scores[row], row))]
    found = _best([place for place in ranked if place[0].kind != OWN_OUTPUT], max_chars)
    return found + _best([place for place in ranked if place[0].kind == OWN_OUTPUT], min(OWN_SEARCH_CHARS, max_chars) if found else max_chars)


def _best(ranked, room):
    taken, found = {}, []
    for source, start, end in ranked:
        if taken.get(source.id, 0) == PLACES_PER_SOURCE or found and end - start > room:
            continue
        taken[source.id] = taken.get(source.id, 0) + 1
        found.append((source, source.start + start, source.start + end))
        room -= end - start
        if len(found) == SEARCH_PLACES or room <= 0:
            break
    return found
