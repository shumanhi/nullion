"""The same PDF is read once, and a follow-up gets the same text from memory."""
from pathlib import Path

import pytest

from nullion import pdf_preview
from tests.test_pdf_tables import _pdf, _timetable

PDF = (Path(__file__).parent / "fixtures/pdf/transformed-table-page.pdf").read_bytes()


@pytest.fixture
def readings(monkeypatch):
    monkeypatch.setattr(pdf_preview, "_kept_texts", type(pdf_preview._kept_texts)())
    count, read = [], pdf_preview._read_pdf_text
    monkeypatch.setattr(pdf_preview, "_read_pdf_text", lambda *args: count.append(1) or read(*args))
    return count


def test_the_same_file_is_read_once_with_the_same_places(readings):
    first, second = [], []
    text = pdf_preview.extract_pdf_text(PDF, limit=5000, page_spans=first)
    first[0][0] = 99  # What a caller does with its copy stays there.
    assert pdf_preview.extract_pdf_text(PDF, limit=5000, page_spans=second) == text
    assert len(readings) == 1 and second[0][0] == 1


def test_another_file_or_length_is_read_again(readings):
    pdf_preview.extract_pdf_text(PDF, limit=5000)
    pdf_preview.extract_pdf_text(PDF, limit=20)
    pdf_preview.extract_pdf_text(PDF + b"\n", limit=5000)
    assert len(readings) == 3


def test_only_the_last_files_are_kept(readings):
    for number in range(pdf_preview._KEPT_DOCUMENTS + 1):
        pdf_preview.extract_pdf_text(PDF, limit=5000 + number)
    assert len(pdf_preview._kept_texts) == pdf_preview._KEPT_DOCUMENTS


def test_a_failed_table_is_tried_again(readings, monkeypatch):
    timetable = _pdf([(7, _timetable())])
    whole = pdf_preview.extract_pdf_text(timetable, limit=5000)
    pdf_preview._kept_texts.clear()
    read, failures = pdf_preview.page_tables, [MemoryError()]

    def once_without_memory(*args):
        if failures:
            raise failures.pop()
        return read(*args)

    monkeypatch.setattr(pdf_preview, "page_tables", once_without_memory)
    assert "|" not in pdf_preview.extract_pdf_text(timetable, limit=5000)[0]
    assert "|" in whole[0] and pdf_preview.extract_pdf_text(timetable, limit=5000) == whole
