import csv
from html.parser import HTMLParser
from io import BytesIO, StringIO
import json
import os

import pytest

from nullion.table_exports import TABLE_EXPORT_EXTENSIONS, render_table_export
from nullion.table_presentation import SLACK_MARKDOWN_LIMIT, TableData, inspect_table_answer


TABLE = '| Name | Arrival |\n| :--- | ---: |\n| 森 | 08:30 |\n| Place \\| B | 09:15 |'


@pytest.mark.parametrize('text', ['a | b', '| A | B |\n| --- | --- |', '> ' + TABLE.replace('\n', '\n> '),
    '```markdown\n' + TABLE + '\n```', '~~~\n' + TABLE + '\n~~~', '    ' + TABLE.replace('\n', '\n    ')])
def test_inspection_ignores_nontables_and_tables_inside_code_or_quotes(text):
    assert inspect_table_answer(text) is None


def test_table_message_and_html_keep_rows_prose_and_resolved_links():
    answer = inspect_table_answer('## Results\n\nBefore [source][a].\n\n' + TABLE
        + '\n\nAfter.\n\n[a]: https://example.test/page?one=1&two=2')
    assert answer.tables == (TableData(('Name', 'Arrival'), (('森', '08:30'), ('Place | B', '09:15'))),)
    assert answer.row_count == answer.column_count == 2
    assert answer.first_row_preview == '森 · 08:30'
    message = answer.message_part_view()
    assert 'Before [source](https://example.test/page?one=1&two=2).' in message
    assert '- Place | B: 09:15' in message and '| ---' not in message and 'After.' in message
    document = answer.render_html()
    assert document.index('Before') < document.index('<table>') < document.index('After.')
    assert document.count('<tr>') == 3 and 'Place | B' in document
    assert 'href="https://example.test/page?one=1&amp;two=2"' in document
    assert 'viewport' in document and 'overflow-x:auto' in document


def test_gfm_table_pads_short_rows_ignores_extra_cells_and_unescapes_code_pipes():
    answer = inspect_table_answer('A | B\n--- | ---\nitem one\n| `a \\| b` | x | ignored |\n> quoted prose')
    assert answer.tables == (TableData(('A', 'B'), (('item one', ''), ('a | b', 'x'))),)
    assert '<blockquote>' in answer.render_html()
    assert 'ignored' not in answer.render_html()
    assert inspect_table_answer(answer.render_markdown()).tables == answer.tables


def test_standalone_file_and_preview_do_not_activate_raw_markup_or_remote_media():
    answer = inspect_table_answer('<script>ignore me</script>\n\n'
        '| Label | Detail |\n| --- | --- |\n'
        '| &lt;tag&gt; MEDIA: example | ![alt](https://cdn.example.test/image.png) |\n'
        '| <iframe src="https://example.test/frame"> | [local](file:///example) |\n'
        '| ordinary | [public](https://example.test/reference) |')

    class Tags(HTMLParser):
        def __init__(self):
            super().__init__()
            self.tags = []
            self.urls = []

        def handle_starttag(self, tag, attrs):
            self.tags.append(tag)
            if tag == 'a':
                self.urls.append(dict(attrs)['href'])

    parser = Tags()
    parser.feed(answer.render_html())
    assert set(parser.tags).isdisjoint({'img', 'script', 'iframe', 'embed', 'form'})
    assert parser.urls == ['https://example.test/reference']
    assert 'MEDIA:' not in answer.first_row_preview and '<tag>' not in answer.first_row_preview
    assert '<iframe' not in answer.message_part_view()
    assert 'cdn.example.test' not in answer.render_markdown()


def test_platform_capability_and_table_size_use_the_shared_limits():
    answer = inspect_table_answer(TABLE)
    assert not answer.requires_table_choice('telegram') and not answer.requires_table_choice('discord')
    assert answer.supports_native_table('web') and answer.supports_native_table('slack')
    tall = inspect_table_answer(TABLE + '\n' + '\n'.join(f'| {i} | 09:00 |' for i in range(9)))
    short = inspect_table_answer('| A | B | C | D | E | F |\n|' + ' --- |' * 6 + '\n| 1 | 2 | 3 | 4 | 5 | 6 |' * 1)
    assert not short.requires_table_choice('telegram') and 'F: 6' in short.message_part_view()
    wide = inspect_table_answer('| A | B | C | D | E |\n|' + ' --- |' * 5 + '\n| 1 | 2 | 3 | 4 | 5 |' * 7)
    long_cell = inspect_table_answer(TABLE + '\n| ' + 'a' * 3000 + ' | q |')
    assert all(table.requires_table_choice('telegram') for table in (tall, wide))
    # Long text or a second table makes no table large.
    assert not any(inspect_table_answer(text).requires_table_choice('telegram') for text in (long_cell.markdown, TABLE + '\n\nx\n\n' + TABLE))
    assert len(long_cell.first_row_preview) <= 160
    prefix = 'word\n\n' + TABLE + '\n\n'
    one_char = inspect_table_answer(prefix + 'x').render_markdown()
    at_limit = prefix + 'x' * (SLACK_MARKDOWN_LIMIT - len(one_char) + 1)
    assert inspect_table_answer(at_limit).supports_native_table('slack')
    over = inspect_table_answer(at_limit + 'x')
    assert not over.supports_native_table('slack') and over.requires_table_choice('slack')
    assert over.supports_native_table('web')
    astral_over = inspect_table_answer(at_limit[:-1] + '😀')
    assert len(astral_over.render_markdown()) == SLACK_MARKDOWN_LIMIT
    assert not astral_over.supports_native_table('slack')


def test_csv_and_tsv_distinguish_multiple_headers_and_neutralize_formula_fields():
    source = '| `=name` | B |\n| --- | --- |\n| `=1+1` | `＋7` |\n| `-3` | `@name` |\n\n'
    answer = inspect_table_answer(source + '| Second | 結果 | Other |\n| --- | --- | --- |\n| 森 | 08:30 | \\"quote" |')
    for extension, delimiter in (('.csv', ','), ('.tsv', '\t')):
        rows = list(csv.reader(StringIO(render_table_export(answer, extension).decode()), delimiter=delimiter))
        assert rows == [['Table', 'Row kind', 'Column 1', 'Column 2', 'Column 3'],
            ['1', 'Header', "'=name", 'B', ''], ['1', 'Data', "'=1+1", "'＋7", ''],
            ['1', 'Data', "'-3", "'@name", ''], ['2', 'Header', 'Second', '結果', 'Other'],
            ['2', 'Data', '森', '08:30', '"quote"']]
    json_data = json.loads(render_table_export(answer, '.json'))
    assert json_data['tables'][0] == {'headers': ['=name', 'B'], 'rows': [['=1+1', '＋7'], ['-3', '@name']]}
    assert list(csv.reader(StringIO(inspect_table_answer(TABLE).render_csv())))[0] == ['Name', 'Arrival']


def test_office_exports_preserve_multiple_tables_and_xlsx_literal_types():
    from docx import Document
    from openpyxl import load_workbook

    answer = inspect_table_answer('Before [Source](https://example.test).\n\n' + TABLE
        + '\n\n| Formel | 値 |\n| --- | --- |\n| `=1+1` | 00023 |\n\nAfter.')
    document = Document(BytesIO(render_table_export(answer, '.docx')))
    assert [line.text for line in document.paragraphs] == ['Before Source (https://example.test).', 'After.']
    assert len(document.tables) == 2
    assert document.tables[0].cell(2, 0).text == 'Place | B'
    workbook = load_workbook(BytesIO(render_table_export(answer, '.xlsx')))
    assert workbook.sheetnames == ['Table 1', 'Table 2']
    assert workbook['Table 1']['A3'].value == 'Place | B'
    assert workbook['Table 2']['A2'].data_type == 's' and workbook['Table 2']['A2'].value == '=1+1'
    assert workbook['Table 2']['B2'].value == '00023'


def test_export_dispatch_rejects_unknown_format_and_reports_an_unavailable_pdf(monkeypatch):
    from nullion import tools

    answer = inspect_table_answer(TABLE)
    assert all(render_table_export(answer, extension) for extension in TABLE_EXPORT_EXTENSIONS if extension != '.pdf')
    with pytest.raises(ValueError, match='Unsupported'):
        render_table_export(answer, '.unknown')
    monkeypatch.setattr(tools, '_save_html_pdf_with_chromium', lambda *args, **kwargs: False)
    with pytest.raises(RuntimeError, match='unavailable'):
        render_table_export(answer, '.pdf')


@pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Chromium PDF export runs in Docker')
def test_pdf_export_preserves_confirmed_rows_in_the_printed_document(monkeypatch):
    from playwright.sync_api import sync_playwright
    from pypdf import PdfReader

    with sync_playwright() as browser:
        monkeypatch.setenv('NULLION_CHROMIUM_EXECUTABLE', browser.chromium.executable_path)
    answer = inspect_table_answer('Prepared findings.\n\n| Place | Arrival |\n| --- | --- |\n| Alpha | 08:30 |\n| Zulu | 19:15 |\n\nThe end.')
    pdf = PdfReader(BytesIO(render_table_export(answer, '.pdf')))
    text = '\n'.join(page.extract_text() for page in pdf.pages)
    assert all(value in text for value in ('Prepared findings.', 'Alpha', '08:30', 'Zulu', '19:15', 'The end.'))
