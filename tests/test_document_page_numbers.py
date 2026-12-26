"""Dynamic native page fields are explicit tool input and inspected file facts."""
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pytest
from hypothesis import given, settings, strategies as st

from nullion.tools import ToolInvocation, _build_document_create_handler
from nullion.artifact_evidence import _native_layout_evidence


@pytest.mark.parametrize('enabled', [None, False, True])
def test_document_numbering_is_explicit_and_reviewer_reads_actual_fields(tmp_path, enabled):
    path = tmp_path/'document.docx'
    args = {'output_path': str(path), 'title': '記録', 'paragraphs': ['Page 1 — this body label is not a page field.']}
    if enabled is not None:
        args['page_numbers'] = enabled
    result = _build_document_create_handler(tmp_path)(ToolInvocation('doc', 'document_create', 'operator', args))
    assert result.status == 'completed', result
    assert _native_layout_evidence(path)['footer_page_number_field_count'] == int(enabled is True)
    assert ('dynamic_page_numbers' in result.output['layout_features']) is (enabled is True)
    if enabled:
        from xml.etree import ElementTree as ET
        with ZipFile(path) as package:
            fields = [node.get('{http://schemas.openxmlformats.org/wordprocessingml/2006/main}instr', '')
                for name in package.namelist() if name.startswith('word/footer') and name.endswith('.xml')
                for node in ET.fromstring(package.read(name)).iter() if node.tag.endswith('}fldSimple')]
        assert any('PAGE' in value.split() for value in fields)


@pytest.mark.parametrize('value,suffix', [('yes', '.docx'), (1, '.docx'), (True, '.html'), (True, '.pdf')])
def test_unsupported_numbering_input_does_not_silently_write_unnumbered_file(tmp_path, value, suffix):
    _assert_invalid_numbering(tmp_path, value, suffix)


@given(st.one_of(st.text(max_size=20), st.integers(), st.lists(st.booleans(), max_size=3)))
def test_malformed_numbering_never_reaches_document_creation(value):
    with TemporaryDirectory() as directory:
        _assert_invalid_numbering(Path(directory), value, '.docx')


def _assert_invalid_numbering(tmp_path, value, suffix):
    path = tmp_path/('document'+suffix)
    result = _build_document_create_handler(tmp_path)(ToolInvocation('doc', 'document_create', 'operator',
        {'output_path': str(path), 'title': 'Informe', 'paragraphs': ['37'], 'page_numbers': value}))
    assert result.status == 'failed' and not path.exists(), result
    from nullion.tool_repair_contract import tool_repair_kind
    from nullion.agent_turn.recovery import _should_block_failed_tool_during_recovery
    assert tool_repair_kind(result) == 'correct_arguments'
    assert not _should_block_failed_tool_during_recovery(result)


@given(title=st.sampled_from(["資料", "Dossier", "État du projet"]),
       separate=st.booleans(), same=st.booleans(), count=st.integers(min_value=0, max_value=2),
       length=st.integers(min_value=0, max_value=100))
@settings(max_examples=24, deadline=None)
def test_word_opening_tables_and_sections(title, separate, same, count, length):
    from docx import Document
    from docx.table import Table

    with TemporaryDirectory() as directory:
        path = Path(directory)/"note.docx"
        heading = "  " + title.upper() + " " if same else "異なる"
        args = {"output_path": str(path), "title": title,
                "paragraphs": ["Résumé"] if separate else [],
                "sections": [{"heading": heading, "body": "序文", "bullets": ["詳細"]},
                             {"heading": title, "body": "結論"}],
                "tables": [{"headers": ["人", "作業"], "rows": [["佐藤", "文"*length], ["李"]]} for _ in range(count)]}
        result = _build_document_create_handler(Path(directory))(ToolInvocation("doc", "document_create", "operator", args))
        assert result.status == "completed", result
        doc = Document(path)
        blocks = ["TABLE" if isinstance(b, Table) else b.text for b in doc.iter_inner_content()]
        opening = (["異なる"] if not same else []) + ["序文", "詳細"]
        tables = ["TABLE"]*count
        prefix = ["Résumé"] if separate else []
        content = opening + tables if same and not separate else tables + opening
        assert [b for b in blocks if b] == [title] + prefix + content + [title, "結論"]
        for table in doc.tables:
            assert not table.autofit
            assert table.rows[0]._tr.xpath("./w:trPr/w:tblHeader")
            assert table.cell(1,1).text == "文"*length and table.cell(2,1).text == ""
            assert table.columns[1].width >= table.columns[0].width


@given(tag=st.sampled_from(["em", "strong", "b", "i"]), blocks=st.integers(1,3),
       plain=st.sampled_from(["比較 < 5", "3 > 1", "例 <x> y", "A & B", "<p>literal <code>x</code></p>"]))
@settings(max_examples=16, deadline=None)
def test_word_rich_opening_with_table_and_following_sections(tag, blocks, plain):
    from docx import Document
    from docx.table import Table
    with TemporaryDirectory() as directory:
        path = Path(directory)/"report.docx"
        args = {"output_path":str(path), "title":"選択",
                "sections":[{"heading":"条件", "body":f"<p><{tag}>A &amp; B</{tag}><br>案</p>"*blocks},
                            {"heading":"詳細", "body":plain}],
                "tables":[{"headers":["列"], "rows":[["1"]]}]}
        result = _build_document_create_handler(Path(directory))(ToolInvocation("doc","document_create","operator",args))
        assert result.status == "completed"
        doc = Document(path)
        assert ["TABLE" if isinstance(b,Table) else b.text for b in doc.iter_inner_content()] == [
            "選択", "条件", "\n\n".join(["A & B\n案"]*blocks), "TABLE", "詳細", plain]
        first = doc.paragraphs[2].runs[0]
        assert first.italic if tag in {"em","i"} else first.bold


@given(offset=st.integers(1, 26))
@settings(max_examples=12, deadline=None)
def test_word_wrapped_link_keeps_full_target_and_ignores_html_comments(offset):
    from docx import Document
    from nullion.tools import _document_add_paragraph_with_links
    url = "https://example.org/report/123"
    p = _document_add_paragraph_with_links(Document(),
        f"<p><!--https://hidden.test/-->{url[:offset]}<strong>{url[offset:]}</strong></p>")
    assert p.text == url
    assert [link.url for link in p.hyperlinks] == [url]
