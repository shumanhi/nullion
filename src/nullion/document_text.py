"""The text of a document, for files in the workspace and for mail attachments alike.

It is kept whole up to one limit, because a deadline or a price often stands far behind the beginning. How much of it a
model sees at once is decided later, and the rest opens by its ID or is found by a search.
"""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

# Protects memory only. About four long books.
KEPT_TEXT_CHARS = 2_000_000
# Empty paragraphs hold no text but take time to go through.
_MAX_LINES = 400_000
# How much a file may grow when it is unpacked, because a small one can hide gigabytes. Word and PowerPoint keep their text
# in memory as a tree, which is many times larger. Pictures are packed already, so they hardly count.
_MAX_GROWTH_BYTES = 10 * 1024 * 1024
_MAX_WORKBOOK_GROWTH_BYTES = 100 * 1024 * 1024
# One cell far to the right makes a row of thousands of empty ones.
_MAX_CELLS = 2_000_000
OFFICE_SUFFIXES = frozenset({".docx", ".pptx", ".xlsx", ".xlsm"})


def kept_text(text):
    """The text up to the limit, and what a receipt says about a cut."""
    if len(text) <= KEPT_TEXT_CHARS:
        return text, {"truncated": False}
    return text[:KEPT_TEXT_CHARS], {"truncated": True, "text_chars": len(text), "omitted_chars": len(text) - KEPT_TEXT_CHARS}


def _row(cells):
    return "\t".join("" if value is None else " ".join(str(value).split()) for value in cells).rstrip("\t")


class _Blocks(list):
    """Lines in reading order. It is full once nothing more would be kept."""

    size = 0

    def add(self, text):
        self.append(text)
        self.size += len(text) + 1
        return self.size <= KEPT_TEXT_CHARS and len(self) <= _MAX_LINES


def _word_table(table, blocks):
    from docx.table import Table, _Cell

    for row in table._tbl.tr_lst:
        # The cells as they are stored. A merged cell counts once, however many columns it claims.
        cells = [_Cell(cell, table) for cell in row.tc_lst]
        if not blocks.add(_row(cell.text for cell in cells)):
            return False
        for cell in cells:
            for inner in cell._tc.tbl_lst:
                if not _word_table(Table(inner, cell), blocks):
                    return False
    return True


def _word_blocks(container, blocks):
    return all(_word_table(block, blocks) if hasattr(block, "rows") else blocks.add(block.text)
               for block in container.iter_inner_content())


def _document(source):
    from docx import Document

    document, blocks = Document(source), _Blocks()
    whole = _word_blocks(document, blocks)
    for section in document.sections:
        for part in (section.header, section.footer):
            # A linked one repeats the section before it.
            whole = whole and (part.is_linked_to_previous or _word_blocks(part, blocks))
    return "\n".join(blocks), {"table_count": len(document.tables)}, whole


def _presentation(source):
    from pptx import Presentation
    from pptx.table import _Cell

    presentation, blocks = Presentation(source), _Blocks()

    def read(shapes):
        for shape in shapes:
            if hasattr(shape, "shapes"):  # A group.
                whole = read(shape.shapes)
            elif shape.has_text_frame:
                whole = blocks.add(shape.text)
            elif getattr(shape, "has_table", False):
                whole = all(blocks.add(_row(_Cell(cell, shape.table).text for cell in row.tc_lst)) for row in shape.table._tbl.tr_lst)
            else:
                continue
            if not whole:
                return False
        return True

    def slides():
        for number, slide in enumerate(presentation.slides, 1):
            if not (blocks.add(f"Slide {number}") and read(slide.shapes)):
                return False
            if slide.has_notes_slide and (notes := slide.notes_slide.notes_text_frame) is not None and notes.text.strip():
                if not blocks.add("Notes: " + notes.text):
                    return False
        return True

    whole = slides()
    return "\n".join(blocks), {"slide_count": len(presentation.slides)}, whole


def _workbook(source):
    from openpyxl import load_workbook

    # The saved results, because the reader asks for a total and not for its formula.
    results = load_workbook(source, read_only=True, data_only=True)
    formulas = load_workbook(source, read_only=True, data_only=False)
    blocks, room = _Blocks(), _MAX_CELLS

    def read(sheet, written):
        nonlocal room
        for each in (sheet, written):
            # A file can state a smaller size than it has.
            each.reset_dimensions()
        for cells, originals in zip(sheet.iter_rows(values_only=True), written.iter_rows(values_only=True)):
            room -= len(cells) + 1
            # A program that writes files can leave the result out.
            line = _row(formula if value is None else value for value, formula in zip(cells, originals))
            if line and not blocks.add(line) or room < 0:
                return False
        return blocks.add("")

    try:
        whole = all(blocks.add(f"Sheet: {sheet.title}") and read(sheet, formulas[sheet.title]) for sheet in results.worksheets)
        return "\n".join(blocks).rstrip(), {"sheet_count": len(results.worksheets)}, whole
    finally:
        results.close()
        formulas.close()


def office_text(source, suffix):
    """(text, details) of a Word, PowerPoint or Excel file, from its bytes or its path."""
    source = source if isinstance(source, bytes) else Path(source).read_bytes()
    workbook = suffix not in {".docx", ".pptx"}
    with zipfile.ZipFile(io.BytesIO(source)) as archive:
        growth = sum(max(0, entry.file_size - entry.compress_size) for entry in archive.infolist())
        if growth > (_MAX_WORKBOOK_GROWTH_BYTES if workbook else _MAX_GROWTH_BYTES):
            raise ValueError("The file is too large to read when it is unpacked.")
    read = _workbook if workbook else _document if suffix == ".docx" else _presentation
    text, details, whole = read(io.BytesIO(source))
    text, cut = kept_text(text)
    # Reading stopped early, so nobody knows how much is missing.
    return text, {**details, **cut} if whole else {**details, "truncated": True}
