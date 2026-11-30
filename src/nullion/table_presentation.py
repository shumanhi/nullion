"""Presentation and export data for tables in an already authored answer."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from functools import cached_property, lru_cache
from html import escape, unescape
from io import StringIO
import json
import re
from unicodedata import normalize
from urllib.parse import urlsplit

import mistune
from mistune.core import BlockState
from mistune.renderers.markdown import MarkdownRenderer

from nullion.artifacts import literal_attachment_text
from nullion.chat_text import _render_table_as_list


SLACK_MARKDOWN_LIMIT = 12_000
_MESSAGE_ROW_LIMIT = 8
_MESSAGE_COLUMN_LIMIT = 3
_MESSAGE_CELL_CHARS = 180
_MESSAGE_TABLE_CHARS = 1_800
_PREVIEW_CHARS = 160
_MAX_IMPLICIT_TABLE_CELLS = 65_536
_PLUGINS = ('table', 'strikethrough', 'url')
_TABLE_DELIMITER = re.compile(r':?-+:?\Z')


def _web_link(url: str) -> bool:
    try:
        parsed = urlsplit(url)
        return parsed.scheme.lower() in {'http', 'https'} and bool(parsed.hostname)
    except ValueError:
        return False


def _plain_tokens(tokens, *, include_links=False):
    parts = []
    for token in tokens:
        kind = token['type']
        if kind in {'inline_html', 'block_html'}:
            continue
        if kind in {'softbreak', 'linebreak', 'blank_line'}:
            parts.append('\n')
        elif 'children' in token:
            rendered = _plain_tokens(token['children'], include_links=include_links)
            if include_links and kind == 'link' and _web_link(url := token['attrs']['url']) and rendered != url:
                rendered += f' ({url})'
            if kind in {'list_item', 'block_text', 'paragraph'}:
                rendered += '\n'
            parts.append(rendered)
        elif 'raw' in token:
            parts.append(unescape(token['raw']) if kind == 'text' else token['raw'])
    return ''.join(parts)


def _csv_cell(value):
    canonical = normalize('NFKC', value)
    stripped = canonical.lstrip(' \u200b\ufeff')
    if stripped.startswith(('=', '+', '-', '@', '\t', '\r', '\n', '\x00')):
        return "'" + value
    return value


def _table_cells(line):
    line = line.strip()
    cells = []
    start = 0
    escaped = False
    for position, char in enumerate(line):
        if char == '|' and not escaped:
            cells.append(line[start:position].strip())
            start = position + 1
        escaped = char == '\\' and not escaped
    cells.append(line[start:].strip())
    if line.startswith('|'):
        cells.pop(0)
    if line.endswith('|') and start == len(line) and cells:
        cells.pop()
    return [cell.replace(r'\|', '|') for cell in cells]


def _parse_gfm_table(block, match, state):
    position = match.end()
    delimiter_line = state.get_line(position)
    headers, delimiters = _table_cells(match.group()), _table_cells(delimiter_line)
    if not headers or len(headers) != len(delimiters) or not all(_TABLE_DELIMITER.fullmatch(x) for x in delimiters):
        return None
    alignments = [('center' if x.endswith(':') else 'left') if x.startswith(':')
                  else 'right' if x.endswith(':') else None for x in delimiters]

    def cells(values, *, head=False):
        return [{'type': 'table_cell', 'text': value, 'attrs': {'head': head, 'align': align}}
                for value, align in zip(values, alignments)]

    rows = []
    implicit = 0
    position += len(delimiter_line)
    stops = block.compile_sc([rule for rule in block.rules if rule != 'gfm_data_table'])
    while position < state.cursor_max and stops.match(state.src, position) is None:
        line = state.get_line(position)
        row = _table_cells(line)
        missing = max(0, len(headers) - len(row))
        implicit += missing
        if implicit > _MAX_IMPLICIT_TABLE_CELLS:
            return None
        rows.append({'type': 'table_row', 'children': cells([*row, *([''] * missing)])})
        position += len(line)
    state.append_token({'type': 'table', 'children': [
        {'type': 'table_head', 'children': cells(headers, head=True)},
        {'type': 'table_body', 'children': rows},
    ]})
    return position


def _gfm_data_tables(markdown):
    # Mistune supplies the block/inline AST. Its stock table plugin rejects
    # ragged rows, while GFM pads short rows and ignores excess cells.
    markdown.block.register('gfm_data_table', r'^ {0,3}\S[^\n]*\|[^\n]*(?:\n|$)', _parse_gfm_table, before='paragraph')


@lru_cache(maxsize=1)
def _table_parser():
    return mistune.create_markdown(renderer='ast', plugins=[_gfm_data_tables, 'strikethrough', 'url'])


class _SafeMarkdownRenderer(MarkdownRenderer):
    def text(self, token, state):
        return literal_attachment_text(super().text(token, state).replace('<', '&lt;').replace('>', '&gt;'))

    def link(self, token, state):
        url = token['attrs']['url']
        if not _web_link(url):
            return self.render_children(token, state)
        # Emit the already resolved citation. Do not reproduce raw reference
        # definitions, which may contain an unvalidated destination.
        clean = {key: value for key, value in token.items() if key != 'label'}
        return super().link(clean, state)

    def image(self, token, state):
        return self.render_children(token, state)

    def inline_html(self, token, state):
        return escape(literal_attachment_text(token['raw']), quote=False)

    def block_html(self, token, state):
        return self.inline_html(token, state) + '\n\n'

    def strikethrough(self, token, state):
        return '~~' + self.render_children(token, state) + '~~'


class _MessageRenderer(_SafeMarkdownRenderer):
    def table(self, token, state):
        head, body = token['children']
        headers = [self.render_children(cell, state) for cell in head['children']]
        rows = [[self.render_children(cell, state) for cell in row['children']] for row in body['children']]
        parts = _render_table_as_list(headers, rows)
        return '\n'.join(parts) + '\n\n' if parts else ''


class _FileRenderer(mistune.HTMLRenderer):
    def link(self, text, url, title=None):
        return super().link(text, url, title) if _web_link(url) else text

    def image(self, text, url, title=None):
        return text

    def table(self, text):
        return '<div class="table-scroll" tabindex="0"><table>\n' + text + '</table></div>\n'


@lru_cache(maxsize=1)
def _file_renderer():
    renderer = _FileRenderer(escape=True)
    mistune.create_markdown(renderer=renderer, plugins=_PLUGINS)
    return renderer


_PAGE_START = '''<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Table answer</title>
<style>
:root{color-scheme:light dark;font-family:system-ui,sans-serif;line-height:1.5}
body{max-width:72rem;margin:auto;padding:clamp(1rem,4vw,3rem);overflow-wrap:anywhere}
.table-scroll{overflow-x:auto;margin:1.25rem 0}
table{width:100%;border-collapse:collapse;text-align:start}
th,td{border:1px solid #8994a3;padding:.55rem .8rem;vertical-align:top;min-width:5rem}
th{background:color-mix(in srgb,CanvasText 9%,Canvas);text-align:left}
pre{white-space:pre-wrap}
@media print{body{max-width:none;padding:0}.table-scroll{overflow:visible}th,td{min-width:0}thead{display:table-header-group}tr{break-inside:avoid}}
</style></head><body><main>
'''


@dataclass(frozen=True)
class TableData:
    headers: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]


def _table_data(token, *, include_links=False) -> TableData:
    head, body = token['children']

    def cell_text(cell):
        return _plain_tokens(cell.get('children', ()), include_links=include_links).strip()

    return TableData(tuple(cell_text(cell) for cell in head['children']),
                     tuple(tuple(cell_text(cell) for cell in row['children']) for row in body['children']))


@dataclass(frozen=True)
class TableAnswer:
    markdown: str
    tables: tuple[TableData, ...]
    _tokens: list[dict] = field(repr=False, compare=False)
    _state: BlockState = field(repr=False, compare=False)

    @property
    def row_count(self) -> int:
        return sum(len(table.rows) for table in self.tables)

    @property
    def column_count(self) -> int:
        return max(len(table.headers) for table in self.tables)

    @property
    def first_row_preview(self) -> str | None:
        row = self.tables[0].rows[0]
        # A plain preview cannot contribute tags or platform media directives.
        fields = (' '.join(cell.split()).translate(str.maketrans('<>', '‹›')) for cell in row)
        text = literal_attachment_text(' · '.join(value for value in fields if value))
        if not text:
            return None
        return text if len(text) <= _PREVIEW_CHARS else text[:_PREVIEW_CHARS - 1].rstrip() + '…'

    def supports_native_table(self, platform: str) -> bool:
        if platform == 'web':
            return True
        if platform != 'slack':
            return False
        return len(self.render_markdown().encode('utf-16-le', errors='surrogatepass')) // 2 <= SLACK_MARKDOWN_LIMIT

    def requires_table_choice(self, platform: str) -> bool:
        if self.supports_native_table(platform):
            return False
        if (platform == 'slack' or len(self.tables) > 1 or self.row_count > _MESSAGE_ROW_LIMIT
                or self.column_count > _MESSAGE_COLUMN_LIMIT):
            return True
        lengths = [len(cell) for table in self.tables for row in (table.headers, *table.rows) for cell in row]
        return max(lengths, default=0) > _MESSAGE_CELL_CHARS or sum(lengths) > _MESSAGE_TABLE_CHARS

    def message_part_view(self) -> str:
        return _MessageRenderer().render_tokens(self._tokens, self._state).strip()

    def document_blocks(self) -> tuple[TableData | str, ...]:
        """Tables and visible prose in document order, with citation destinations."""
        blocks = []
        for token in self._tokens:
            if token['type'] == 'table':
                blocks.append(_table_data(token, include_links=True))
            elif text := _plain_tokens((token,), include_links=True).strip():
                blocks.append(text)
        return tuple(blocks)

    def render_html(self) -> str:
        return _PAGE_START + _file_renderer().render_tokens(self._tokens, self._state) + '</main></body></html>\n'

    def render_markdown(self) -> str:
        return self._safe_markdown

    @cached_property
    def _safe_markdown(self) -> str:
        return _SafeMarkdownRenderer().render_tokens(self._tokens, self._state).strip() + '\n'

    def render_text(self) -> str:
        return '\n\n'.join('\n'.join(_render_table_as_list(list(block.headers), [list(row) for row in block.rows]))
                          if isinstance(block, TableData) else block for block in self.document_blocks()) + '\n'

    def render_csv(self, *, delimiter=',') -> str:
        output = StringIO(newline='')
        writer = csv.writer(output, delimiter=delimiter, quoting=csv.QUOTE_ALL)

        def write_row(row):
            writer.writerow(_csv_cell(value) for value in row)

        if len(self.tables) == 1:
            table = self.tables[0]
            write_row(table.headers)
            for row in table.rows:
                write_row(row)
        else:
            width = self.column_count
            write_row(('Table', 'Row kind', *(f'Column {index}' for index in range(1, width + 1))))
            for index, table in enumerate(self.tables, 1):
                padding = ('',) * (width - len(table.headers))
                write_row((str(index), 'Header', *table.headers, *padding))
                for row in table.rows:
                    write_row((str(index), 'Data', *row, *padding))
        return output.getvalue()

    def render_json(self) -> str:
        document = {'tables': [{'headers': table.headers, 'rows': table.rows} for table in self.tables]}
        return json.dumps(document, ensure_ascii=False, indent=2) + '\n'


def inspect_table_answer(text: str) -> TableAnswer | None:
    """Recognize top-level Markdown data tables, leaving prose and code alone."""
    if '|' not in text or '\n' not in text:
        return None
    tokens, state = _table_parser().parse(text)
    tables = tuple(table for token in tokens if token['type'] == 'table'
                   and (table := _table_data(token)).rows)
    return TableAnswer(text, tables, tokens, state) if tables else None
