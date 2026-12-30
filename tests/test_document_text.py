"""A fact far behind the beginning of a file must stay in what is kept of it."""

import io
import time
import zipfile

import pytest

from nullion.document_text import KEPT_TEXT_CHARS, kept_text, office_text
from nullion.tools import _email_attachment_text

LATE = 'Abgabe bis 14. Juli 2027'


def _word():
    from docx import Document

    document = Document()
    document.add_paragraph('Zeitplan')
    table = document.add_table(rows=2, cols=2)
    for cell, text in zip((cell for row in table.rows for cell in row.cells), ('Schritt', 'Tag', 'Start', '3. Mai'), strict=True):
        cell.text = text
    for number in range(700):
        document.add_paragraph(f'Absatz {number} ' + 'über andere Fragen ' * 5)
    document.add_paragraph(LATE)
    document.save(output := io.BytesIO())
    return output.getvalue(), '.docx'


def _slides():
    from pptx import Presentation
    from pptx.util import Inches

    presentation = Presentation()
    for number in range(120):
        slide = presentation.slides.add_slide(presentation.slide_layouts[6])
        slide.shapes.add_textbox(0, 0, Inches(4), Inches(1)).text_frame.text = f'Folie {number}'
    group = slide.shapes.add_group_shape()
    group.shapes.add_textbox(0, 0, Inches(4), Inches(1)).text_frame.text = LATE
    slide.notes_slide.notes_text_frame.text = 'Nur für Redner'
    presentation.save(output := io.BytesIO())
    return output.getvalue(), '.pptx'


def _table():
    from openpyxl import Workbook

    workbook = Workbook()
    for number in range(3_000):
        workbook.active.append([number, 'Posten', number * 2])
    workbook.create_sheet('Ende').append([LATE, None, 7])
    workbook.save(output := io.BytesIO())
    return output.getvalue(), '.xlsx'


@pytest.mark.parametrize('build', [_word, _slides, _table])
def test_an_office_file_is_kept_whole_also_as_an_attachment(build, tmp_path):
    data, suffix = build()
    text, details = office_text(data, suffix)
    assert LATE in text and details['truncated'] is False
    assert _email_attachment_text(data, mime_type='application/octet-stream', filename='Datei' + suffix)[0] == text
    (path := tmp_path / ('Datei' + suffix)).write_bytes(data)
    assert office_text(path, suffix)[0] == text


def test_a_table_of_a_document_stands_below_its_heading():
    text = office_text(*_word())[0]
    assert text.index('Zeitplan') < text.index('Start\t3. Mai') < text.index('Absatz 0')


def test_speaker_notes_and_groups_belong_to_a_presentation():
    text = office_text(*_slides())[0]
    assert 'Notes: Nur für Redner' in text and 'Slide 120' in text


@pytest.mark.parametrize(('mime', 'name'), [('text/plain', 'a.txt'), ('text/csv', 'a.csv'), ('application/json', 'a.json')])
def test_a_long_text_attachment_keeps_its_rows_and_its_end(mime, name):
    rows = '\n'.join(f'{number},Posten' for number in range(9_000)) + '\n' + LATE
    text, details = _email_attachment_text(rows.encode(), mime_type=mime, filename=name)
    assert text == rows and details == {'truncated': False}


def test_a_long_page_attachment_keeps_its_end():
    page = '<p>Hallo</p>' * 4_000 + f'<p>{LATE}</p><script>x()</script>'
    text = _email_attachment_text(page.encode(), mime_type='text/html', filename='a.html')[0]
    assert LATE in text and 'x()' not in text


def test_a_cut_says_how_much_is_missing():
    text, details = kept_text('a' * (KEPT_TEXT_CHARS + 5))
    assert len(text) == KEPT_TEXT_CHARS and details == {'truncated': True, 'text_chars': KEPT_TEXT_CHARS + 5, 'omitted_chars': 5}


def test_an_unreadable_attachment_says_so():
    assert _email_attachment_text(b'broken', mime_type='application/pdf', filename='a.pdf') == ('', {'text_unreadable': True})
    assert _email_attachment_text(b'broken', mime_type='', filename='a.docx') == ('', {'text_unreadable': True})
    assert _email_attachment_text(b'\x89PNG', mime_type='image/png', filename='a.png') == ('', {})


def _with_body(xml):
    """A Word file with this body, as a stranger could build it."""
    from docx import Document

    Document().save(plain := io.BytesIO())
    out = io.BytesIO()
    with zipfile.ZipFile(plain) as old, zipfile.ZipFile(out, 'w', zipfile.ZIP_DEFLATED) as new:
        for name in old.namelist():
            data = old.read(name)
            if name == 'word/document.xml':
                data = data[:data.index(b'<w:body>') + 8] + xml.encode() + b'</w:body></w:document>'
            new.writestr(name, data)
    return out.getvalue()


@pytest.mark.parametrize('xml', [
    '<w:p/>' * 700_000,
    '<w:tbl><w:tr><w:tc><w:tcPr><w:gridSpan w:val="3000000"/></w:tcPr><w:p><w:r><w:t>Preis</w:t></w:r></w:p></w:tc></w:tr></w:tbl>',
])
def test_a_tiny_file_cannot_keep_nullion_busy(xml):
    def seconds(source):
        started = time.process_time()
        return office_text(source, '.docx'), time.process_time() - started

    # A tenth of the long file is the measure, so that a slow computer gets more time.
    data, (_, measure) = _with_body(xml), seconds(_with_body('<w:p/>' * 70_000))
    (text, details), used = seconds(data)
    assert len(data) < 100_000 and len(text) <= KEPT_TEXT_CHARS and used < measure * 25
    assert details['truncated'] is (len(xml) > 1_000)


def test_a_file_that_unpacks_hugely_is_refused():
    with pytest.raises(ValueError):
        office_text(_with_body('<w:p/>' * 4_000_000), '.docx')


def test_a_word_file_keeps_inner_tables_headers_and_merged_cells_once():
    from docx import Document

    document = Document()
    document.sections[0].header.paragraphs[0].text = 'Rechnung 17'
    table = document.add_table(rows=2, cols=3)
    table.cell(0, 0).merge(table.cell(0, 2)).text = 'Übersicht'
    table.cell(1, 1).add_table(rows=1, cols=1).cell(0, 0).text = 'Innen'
    document.save(output := io.BytesIO())
    text = office_text(output.getvalue(), '.docx')[0]
    assert text.count('Übersicht') == 1 and 'Innen' in text and 'Rechnung 17' in text


def test_a_workbook_shows_the_result_and_else_the_formula():
    from openpyxl import Workbook

    workbook = Workbook()
    workbook.active.append([2, 3, '=A1*B1'])
    workbook.save(plain := io.BytesIO())
    assert office_text(plain.getvalue(), '.xlsx')[0].endswith('2\t3\t=A1*B1')
    out = io.BytesIO()
    with zipfile.ZipFile(plain) as old, zipfile.ZipFile(out, 'w') as new:
        for name in old.namelist():
            data = old.read(name)
            new.writestr(name, data.replace(b'<v></v>', b'<v>6</v>').replace(b'<v />', b'<v>6</v>').replace(b'<v/>', b'<v>6</v>'))
    assert office_text(out.getvalue(), '.xlsx')[0].endswith('2\t3\t6')


def _with_sheet(rows, dimension='A1'):
    """An Excel file with these rows as they are written, and a stated size."""
    from openpyxl import Workbook

    Workbook().save(plain := io.BytesIO())
    out = io.BytesIO()
    with zipfile.ZipFile(plain) as old, zipfile.ZipFile(out, 'w', zipfile.ZIP_DEFLATED) as new:
        for name in old.namelist():
            data = old.read(name)
            if name == 'xl/worksheets/sheet1.xml':
                data = ('<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                        f'<dimension ref="{dimension}"/><sheetData>{rows}</sheetData></worksheet>').encode()
            new.writestr(name, data)
    return out.getvalue()


def test_a_workbook_with_a_wrong_size_keeps_all_its_rows():
    rows = ''.join(f'<row r="{n}"><c r="A{n}"><v>{n}</v></c><c r="B{n}"><v>{n * 2}</v></c></row>' for n in range(1, 101))
    text, details = office_text(_with_sheet(rows), '.xlsx')
    assert text.endswith('100\t200') and text.count('\n') == 100 and details['truncated'] is False


def test_rows_of_empty_cells_cannot_keep_nullion_busy():
    rows = ''.join(f'<row r="{n}"><c r="XFD{n}"/></row>' for n in range(1, 100_001))
    started = time.monotonic()
    details = office_text(_with_sheet(rows), '.xlsx')[1]
    assert details['truncated'] is True and time.monotonic() - started < 8
