"""Shared local GFM table parsing for chat and exported answers."""

from dataclasses import dataclass
from functools import lru_cache
import re

from markdown_it import MarkdownIt
from markdown_it.rules_block.table import escapedSplit
from markdown_it.rules_inline.autolink import autolink
from markdown_it.rules_inline.backticks import backtick
from markdown_it.rules_inline.link import link
from markdown_it.rules_inline.emphasis import tokenize as tokenize_emphasis
from markdown_it.tree import SyntaxTreeNode


@dataclass(frozen=True)
class MarkdownTable:
    start: int
    stop: int
    headers: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]
    alignments: tuple[str | None, ...]


@dataclass(frozen=True)
class MarkdownSourceLink:
    start: int
    end: int
    url: str
    label: str


@lru_cache(maxsize=1)
def _markdown_parser():
    return MarkdownIt("commonmark", {"html": False}).enable("table")


def markdown_prose_blocks(text: str):
    """Split on Markdown block boundaries while preserving nested items and original whitespace."""
    lines = text.splitlines(keepends=True)
    tree = SyntaxTreeNode(_markdown_parser().parse(text))
    parts, headings, labels = [], [], {}
    trailing = ""
    cursor = 0
    for top in tree.children:
        for block in (top.children if top.type in {"ordered_list", "bullet_list"} else (top,)):
            if not block.map:
                continue
            start, end = block.map
            raw = "".join(lines[start:end])
            if parts:
                parts.append(trailing + "".join(lines[cursor:start]))
            elif start:
                raw = "".join(lines[:start]) + raw
            index = len(parts)
            body = raw.rstrip("\r\n")
            trailing = raw[len(body):]
            parts.append(body)
            cursor = end
            strong = {"".join(child.content for child in node.walk() if child.type in {"text", "code_inline"})
                      for node in block.walk() if node.type == "strong"}
            labels[index] = strong
            if block.type == "heading":
                headings.append((index, block.children[0].content))
            elif block.type == "paragraph" and len(strong) == 1:
                inline = block.children[0]
                if all(child.type == "strong" or (child.type == "text" and not child.content.strip())
                       for child in inline.children):
                    headings.append((index, next(iter(strong))))
    if not parts:
        return [text], headings, labels
    parts[-1] += trailing + "".join(lines[cursor:])
    return parts, headings, labels


def reserve_choice_numbers(text: str) -> str:
    """Only the typed menu is selectable. Keep authored list contents as bullets."""
    from io import StringIO

    lines = StringIO(text, newline="").readlines()
    for block in SyntaxTreeNode(_markdown_parser().parse(text)).children:
        if block.type != "ordered_list":
            continue
        for item in block.children:
            start = item.map[0]
            line = lines[start].lstrip()
            lines[start] = "- " + line[len(item.info) + 1:].lstrip(" \t")
    return "".join(lines)


def markdown_numbered_groups(text: str):
    """Read ordered UI lists from rendered history, ignoring code and nested lists."""
    groups = []
    context = []
    for block in SyntaxTreeNode(_markdown_parser().parse(text)).children:
        if block.type != "ordered_list":
            context.extend(child.content for child in block.children if child.type == "inline")
            continue
        group = {}
        for item in block.children:
            number = item.info
            if number in group:
                groups.append(group)
                group = {}
            group[number] = [child.content.strip() for paragraph in item.children
                             if paragraph.type == "paragraph" for child in paragraph.children
                             if child.type == "inline" and child.content.strip()]
        if group:
            groups.append(group)
    return groups, "\n".join(context).strip()


def markdown_list_rows(text: str) -> list[tuple[int, int]]:
    """The lines (first, end) that each list item opens with, nested ones too. Code is no list."""
    tokens, lines, rows = _markdown_parser().parse(text), text.split("\n"), []
    for token, following in zip(tokens, tokens[1:]):
        if token.type == "list_item_open" and following.type == "paragraph_open" and following.map:
            first, end = following.map
            # Text at the margin below an item is a line of its own to the reader.
            rows.append((first, next((at for at in range(first + 1, end) if not lines[at][:1].isspace()), end)))
    return rows


def markdown_code_rows(text: str) -> set[int]:
    return {line for token in _markdown_parser().parse(text)
            if token.type in {"fence", "code_block"} and token.map
            for line in range(*token.map)}


def markdown_fences(text: str):
    return tuple((token.map, token.info, token.content) for token in _markdown_parser().parse(text)
                 if token.type == 'fence' and token.level == 0 and token.map)


def markdown_link_parts(text: str):
    """Yield Markdown link destinations and plain text outside links and code."""
    for block in _markdown_parser().parse(text):
        link_depth = 0
        for token in block.children or ():
            if token.type == 'link_open':
                link_depth += 1
                if href := token.attrGet('href'):
                    yield href, ''
            elif token.type == 'link_close':
                link_depth -= 1
            elif token.type == 'text' and not link_depth:
                yield '', token.content


@lru_cache(maxsize=1)
def _source_inline_parser():
    parser = MarkdownIt("commonmark", {"html": False})
    # The caller compares the destination to an exact captured URL.
    parser.normalizeLink = lambda url: url

    def record_span(rule, token_type):
        def parse(state, silent):
            start = state.pos
            first = len(state.tokens)
            if not rule(state, silent):
                return False
            if not silent:
                token = next((token for token in state.tokens[first:] if token.type == token_type), None)
                if token is not None:
                    token.meta["source_span"] = start, state.pos
            return True
        return parse

    def mark_delimiters(state, silent):
        start = state.pos
        if not tokenize_emphasis(state, silent):
            return False
        if not silent:
            # Pushing the first marker also flushes any pending prose.
            count = state.pos - start
            for position, token in enumerate(state.tokens[-count:], start):
                token.meta["marker_position"] = position
        return True

    parser.inline.ruler.at("emphasis", mark_delimiters)
    for name, rule, token_type in (
        ("link", link, "link_open"), ("autolink", autolink, "link_open"),
        ("backticks", backtick, "code_inline"),
    ):
        parser.inline.ruler.at(name, record_span(rule, token_type))
    return parser


def markdown_source_spans(text: str, *, emphasis: dict[int, tuple[int, int]] | None = None) -> tuple[list[MarkdownSourceLink], list[tuple[int, int]]]:
    """Locate links and literal code without reserializing the surrounding Markdown."""
    parser = _source_inline_parser()
    offsets = [0, *(match.end() for match in re.finditer(r"\r\n?|\n", text))]
    if offsets[-1] < len(text):
        offsets.append(len(text))
    env = {}
    blocks = _markdown_parser().parse(text, env)
    code = [(offsets[token.map[0]], offsets[token.map[1]]) for token in blocks
            if token.type in {"fence", "code_block"} and token.map]
    links = []
    cursor = 0
    for start, end in [*code, (len(text), len(text))]:
        tokens = []
        parser.inline.parse(text[cursor:start], parser, env, tokens)
        # Only matched Markdown delimiters count. Asterisks inside URLs are data.
        stack = []
        for index, token in enumerate(tokens):
            if emphasis is not None and "marker_position" in token.meta:
                pos = cursor + token.meta["marker_position"]
                if token.type in {"em_open", "strong_open"}:
                    stack.append(pos + 1)
                elif token.type in {"em_close", "strong_close"} and stack:
                    emphasis[stack.pop()] = pos, len(token.markup)
            span = token.meta.get("source_span")
            if span is None:
                continue
            left, right = (cursor + position for position in span)
            if token.type == "code_inline":
                code.append((left, right))
            elif url := token.attrGet("href"):
                label_parts = []
                for part in tokens[index + 1:]:
                    if part.type == "link_close":
                        break
                    if part.type in {"text", "code_inline"}:
                        label_parts.append(part.content)
                links.append(MarkdownSourceLink(left, right, url, "".join(label_parts)))
        cursor = end
    return links, sorted(code)


def markdown_code_spans(text: str) -> list[tuple[int, int]]:
    if not any(character in text for character in ("`", "~", "\t", "    ")):
        return []
    return markdown_source_spans(text)[1]


def markdown_tables(text: str, *, explicit_rows: bool = False) -> tuple[MarkdownTable, ...]:
    """Use the parser's source map to locate and read top-level tables."""
    if "|" not in text or "\n" not in text:
        return ()
    tree = SyntaxTreeNode(_markdown_parser().parse(text))
    lines = text.split("\n") if explicit_rows else ()

    def cells(row):
        return tuple(cell.children[0].content for cell in row.children)

    def chat_cells(row):
        values = cells(row)
        if not explicit_rows:
            return values
        fields = escapedSplit(lines[row.map[0]].strip())[1:-1]
        # GFM ignores surplus cells. Chat reports keep them as unlabeled facts.
        return (*values, *(field.strip() for field in fields[len(values):]))

    tables = []
    for block in tree.children:
        if block.type != "table":
            continue
        head, *rest = block.children
        if not rest:
            continue
        header, = head.children
        start, stop = block.map
        if explicit_rows:
            # Chat's table format delimits data rows with pipes. Markdown-it
            # also accepts adjacent prose as rows, which would truncate it.
            for index in range(start + 2, stop):
                line = lines[index].strip()
                if not (line.startswith("|") and line.endswith("|")):
                    stop = index
                    break
        rows = tuple(chat_cells(row) for row in rest[0].children[:stop - start - 2])
        if not rows:
            continue
        alignments = tuple(cell.attrs.get("style", "").removeprefix("text-align:") or None
                           for cell in header.children)
        tables.append(MarkdownTable(start, stop, cells(header), rows, alignments))
    return tuple(tables)
