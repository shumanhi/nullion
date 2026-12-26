from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st
from openpyxl import Workbook

from nullion.tools import ToolResult, ToolInvocation, _build_weather_forecast_handler, _spreadsheet_formula_cached_values


@given(x=st.integers(-5000,5000), y=st.integers(-5000,5000), label=st.sampled_from(['Abc','承認','Ópera']))
def test_cross_sheet_totals_and_unsupported_dependencies(x,y,label):
    book = Workbook()
    first = book.active
    other = book.create_sheet("L'été")
    other.append([x,label])
    other.append([y,"zzz"])
    other.append(["=Sheet!D1"])
    first.append(["=SUM('L''été'!A1:A2)", f"""=SUMIF('L''été'!B1:B2,"{label}",'L''été'!A1:A2)""",
                  "=A1-B1", "='L''été'!A3", "=SUM(Absent!A1:A2)", '=SUMIF(B1:B2,"*",A1:A2)'])
    first["E2"] = "=SUM(\'L\'\'été\'!D:D)"
    assert _spreadsheet_formula_cached_values(first)=={'A1':x+y,'B1':x,'C1':y,'E2':0}


@settings(max_examples=18, deadline=None)
@given(count=st.integers(0,75), private=st.booleans())
def test_day_forecast_visible_by_native_index(count,private):
    from nullion.agent_turn.context import _compact_tool_output_for_model_context
    from nullion.search_coverage import observed_source_urls
    def fetch(url,timeout):
        if '/search?' in url:
            return {'results':[{'name':'港','country':'Example','latitude':41,'longitude':-90}]}
        return {'hourly':{'time':[f'2026-12-{20+i//24}T{i%24:02}:00' for i in range(count)],
                          'temperature_2m':list(range(count))}}
    args={'location_text':'港','forecast_days':3,'include_hourly':True}
    if private:
        args.update(latitude=41,longitude=-90)
    r=_build_weather_forecast_handler(fetch)(ToolInvocation('a','weather_forecast','u',args))
    assert r.status=='completed'
    preview=_compact_tool_output_for_model_context(r.tool_name,r.output)
    assert preview['hourly']==r.output['hourly'][:48]
    assert (r.output['source_url'] in observed_source_urls(r.output,tool_name=r.tool_name))==bool(count and not private)


@settings(max_examples=8,deadline=None)
@given(label=st.sampled_from(['版','Mémo','Sección']),media=st.booleans(),wrapped=st.booleans())
def test_selected_revision_keeps_caption_and_single_path(label,media,wrapped):
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.artifacts import split_media_reply_attachments
    from nullion.chat_operator import _append_chat_artifacts_to_reply
    from docx import Document
    with TemporaryDirectory() as tmp:
        root=Path(tmp)/'workspaces/workspace_admin/artifacts'
        root.mkdir(parents=True)
        a,b=[str(root/f'{label} ({i}).docx') for i in (1,2)]
        doc=Document()
        doc.add_paragraph(label)
        for path in [a,b]:
            doc.save(path)
        rs=[ToolResult('a','file_read','completed',{'path':a}),
            ToolResult('b','document_create','completed',{'artifact_path':b}),
            ToolResult('c','file_read','completed',{'path':b})]
        record_delivery_manifest(rs,[b])
        caption=label+' — 12345. '+label*40
        directive=f'[{label}](MEDIA:{b})' if wrapped else f'MEDIA:{b}'
        reply=caption+ ('\n'+directive if media else f'\n[{label}](')
        out=_append_chat_artifacts_to_reply(SimpleNamespace(checkpoint_path=Path(tmp)/'runtime.db'),
            principal_id='admin',reply=reply,prompt=label,artifact_paths=[b],tool_results=rs,
            required_attachment_extensions=('.docx',))
        text,paths=split_media_reply_attachments(out,is_safe_attachment_path=lambda p:p.parent==root)
        assert paths==(Path(b),),out
        assert '](' not in text and Path(a).name not in text and caption in text, out



@given(st.sets(st.sampled_from(['spreadsheet_create','document_create','pdf_create','terminal_exec']),min_size=1))
def test_initial_scope_only_offers_available_producers(names):
    from copy import deepcopy
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC,compact_initial_scope

    schema=deepcopy(_SCOPE_REQUEST_TOOL_SPEC.input_schema)
    schema['properties']['tool_names']['items']={'enum':sorted(names)}
    description=compact_initial_scope({'name':'request_tool_scope','input_schema':schema})['description']
    for name in ('spreadsheet_create','document_create','pdf_create'):
        assert (name in description)==(name in names)


@settings(max_examples=6, deadline=None)
@given(st.sampled_from(['Å','月','🌀']),st.booleans())
def test_native_tables_preserve_order_or_literal_fenced_text(label,fenced):
    from docx import Document
    from nullion.tools import _build_document_create_handler
    text=f'| A | B |\n| --- | --- |\n| **{label}** | https://example.org/ab |'
    if fenced:
        text=f'```\n{text}\n```'
    with TemporaryDirectory() as tmp:
        path=Path(tmp)/'sheet.docx'
        args={'output_path':str(path),'sections':[{'body':'**'+label+'**\n\n'+text+'\n\nFin.'}]}
        result=_build_document_create_handler(Path(tmp))(ToolInvocation('a','document_create','u',args))
        assert result.status=='completed'
        doc=Document(path)
        if fenced:
            assert not doc.tables and text in doc.paragraphs[-1].text
        else:
            assert doc.tables[0].cell(1,0).text==label
            assert any(rel.target_ref=='https://example.org/ab' for rel in doc.part.rels.values())
            assert doc.paragraphs[-2].text==label and doc.paragraphs[-1].text=='Fin.'


@given(st.sampled_from(['完了','Done','Listo']))
def test_invalidated_file_does_not_get_a_success_receipt(caption):
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.chat_operator import _append_chat_artifacts_to_reply
    path='/managed/original.docx'
    results=[ToolResult('d','document_create','completed',{'artifact_path':path})]
    record_delivery_manifest(results,[path])
    out=_append_chat_artifacts_to_reply(SimpleNamespace(),prompt='改訂',reply=caption+'\nMEDIA:'+path,
        tool_results=results,artifact_paths=[],required_attachment_extensions=('.docx',))
    # The run only made this file, so one sentence about it goes with it.
    assert out == "I couldn't attach the requested file." and path not in out
