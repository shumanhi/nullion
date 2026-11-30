"""Create a user-selected file from an existing table answer."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

from nullion.table_presentation import TableAnswer


TABLE_EXPORT_EXTENSIONS = ('.html', '.csv', '.tsv', '.json', '.docx', '.xlsx', '.pdf', '.md', '.txt')


def _office_text(text: str) -> str:
    # XML 1.0 cannot encode these characters in a Word or Excel cell.
    return ''.join(char if char in '\t\n\r' or 0x20 <= ord(char) <= 0xD7FF
                   or 0xE000 <= ord(char) <= 0xFFFD or 0x10000 <= ord(char) <= 0x10FFFF
                   else '\ufffd' for char in text)


def render_docx(answer: TableAnswer) -> bytes:
    from docx import Document
    from docx.enum.section import WD_ORIENT
    from docx.oxml import OxmlElement

    document = Document()
    if answer.column_count > 5:
        section = document.sections[0]
        section.orientation = WD_ORIENT.LANDSCAPE
        section.page_width, section.page_height = section.page_height, section.page_width
    for block in answer.document_blocks():
        if isinstance(block, str):
            document.add_paragraph(_office_text(block))
            continue
        table = document.add_table(rows=1, cols=len(block.headers), style='Table Grid')
        header = table.rows[0]
        header._tr.get_or_add_trPr().append(OxmlElement('w:tblHeader'))
        for cell, value in zip(header.cells, block.headers):
            cell.paragraphs[0].add_run(_office_text(value)).bold = True
        for values in block.rows:
            for cell, value in zip(table.add_row().cells, values):
                cell.text = _office_text(value)
    output = BytesIO()
    document.save(output)
    return output.getvalue()


def render_xlsx(answer: TableAnswer) -> bytes:
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from openpyxl.styles import Alignment, Font
    from openpyxl.utils.cell import get_column_letter

    workbook = Workbook(write_only=True)
    wrap = Alignment(vertical='top', wrap_text=True)
    bold = Font(bold=True)
    for index, table in enumerate(answer.tables, 1):
        sheet = workbook.create_sheet(f'Table {index}')
        sheet.freeze_panes = 'A2'
        for column, values in enumerate(zip(table.headers, *table.rows), 1):
            sheet.column_dimensions[get_column_letter(column)].width = min(54, max(12, max(map(len, values)) + 2))

        def cells(values, *, header=False):
            for value in values:
                cell = WriteOnlyCell(sheet, value=_office_text(value))
                cell.data_type = 's'  # Even a literal "=..." is never a formula.
                cell.alignment = wrap
                if header:
                    cell.font = bold
                yield cell

        sheet.append(cells(table.headers, header=True))
        for values in table.rows:
            sheet.append(cells(values))
    output = BytesIO()
    workbook.save(output)
    return output.getvalue()


def render_pdf(answer: TableAnswer) -> bytes:
    from nullion.tools import _save_html_pdf_with_chromium

    with TemporaryDirectory(prefix='nullion-table-print-') as directory:
        path = Path(directory) / 'table-answer.pdf'
        try:
            saved = _save_html_pdf_with_chromium(path, title='Table answer',
                html_pages=[answer.render_html()], page_size_name='a4')
        except Exception as error:
            raise RuntimeError('PDF export is unavailable.') from error
        if not saved or not path.is_file():
            raise RuntimeError('PDF export is unavailable.')
        return path.read_bytes()


def render_table_export(answer: TableAnswer, extension: str) -> bytes:
    """Render an approved format using only the already retained answer."""
    extension = '.' + extension.strip().lower().lstrip('.')
    if extension == '.docx':
        return render_docx(answer)
    if extension == '.xlsx':
        return render_xlsx(answer)
    if extension == '.pdf':
        return render_pdf(answer)
    text_exporters = {
        '.html': answer.render_html,
        '.csv': answer.render_csv,
        '.tsv': lambda: answer.render_csv(delimiter='\t'),
        '.json': answer.render_json,
        '.md': answer.render_markdown,
        '.txt': answer.render_text,
    }
    if extension not in text_exporters:
        raise ValueError('Unsupported table export format.')
    return text_exporters[extension]().encode('utf-8')
