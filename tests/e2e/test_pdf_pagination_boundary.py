"""Delivered PDF pagination uses native Chromium, storage and the chat API."""
import io
import os
from pathlib import Path

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Native PDF boundary in Docker')


def _download_report(tmp_path, monkeypatch, arguments, *, label, repair_arguments=None,
                     expected_repair_reason='html_pdf_unplaced_media', code_mode_budget_repair=False, extension_only=False,
                     repair_after_final_answer=False, after_page=False, extension='.pdf'):
    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, _build_pdf_create_handler
    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CHAT_STARTUP_WARMUP', '0')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    if code_mode_budget_repair or after_page == "direct":
        monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    with sync_playwright() as playwright:
        monkeypatch.setenv('NULLION_CHROMIUM_EXECUTABLE', playwright.chromium.executable_path)
    cid = 'web:pagination-' + label
    root = artifact_root_for_principal(cid); root.mkdir(parents=True, exist_ok=True)
    output = root / ('report' + extension)
    from nullion.tools import _build_spreadsheet_create_handler, _build_document_create_handler
    producer, builder = {'.docx': ('document_create', _build_document_create_handler),
                         '.pdf': ('pdf_create', _build_pdf_create_handler),
                         '.xlsx': ('spreadsheet_create', _build_spreadsheet_create_handler)}[extension]
    native = builder(tmp_path, allowed_roots=[tmp_path]); receipts = []
    def create(invocation):
        result = native(invocation)
        if result.output.get('reason') == 'html_pdf_unplaced_media':
            assert not output.exists() and not result.output.get('artifact_paths')
        receipts.append(result)
        return result

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec(producer, 'Create a local report', ToolRiskLevel.LOW,
                              ToolSideEffectClass.WRITE, False, 30, code_mode_allowed=True, produced_artifact_extensions=(extension,)), create)
    source_url = "https://museum.test/guide"
    if after_page:
        from nullion.tools import ToolResult

        def read(invocation):
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection", "completed_pages": 1, "requested_pages": 1,
                "pages": [{"page_url": source_url, "status": "completed", "read_kind": "items"}],
                "documents": [{"url": source_url, "text": "Horarios 14:27", "atomic_text_capture": True}],
                "items": [{"title": "Visita", "url": source_url + "/1", "source_page_url": source_url}]})
        registry.register(ToolSpec("browser_read_pages", "Read page", ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 15, capability_tags=("web",)), read)
    class Provider:
        phase = 0
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs)
            if protocol is not None: return protocol
            names = {tool['name'] for tool in kwargs.get('tools', [])}
            if 'select_attachment_format' in names:
                return tool_response('select_attachment_format', {'extension': extension, 'confidence': 1, 'output_kind': 'attachment'})
            if not names: return text_response('{}')
            self.phase += 1
            if self.phase == 1:
                if after_page and not getattr(self, "opened", False):
                    self.opened = True
                    self.phase -= 1
                    return tool_response("browser_read_pages", {"pages": [
                        {"url": source_url} if after_page == "direct" else {"url": source_url, "read_kind": "text"}]})
                if after_page == "direct":
                    self.first_offer = names
                    self.phase += 1
                elif after_page:
                    return tool_response("request_tool_scope", {"capabilities": ["local_files"],
                        "artifact_extensions": [], "tool_names": []})
                if extension_only:
                    return tool_response('request_tool_scope', {'capabilities': ['local_files'], 'artifact_extensions': ['.pdf']})
                if not after_page:
                    return tool_response('request_tool_scope', {'capabilities': ['local_files'],
                        'tool_names': [producer], 'required_tool_names': [producer], 'artifact_extensions': [extension]})
            if extension_only and self.phase == 2:
                assert 'registered producer (pdf_create)' in kwargs['system']
                if not getattr(self, 'premature', False):
                    self.premature = True
                    self.phase -= 1
                    return text_response('Listo.')
                assert kwargs['tools'][0]['name'] == 'pdf_create'
                assert 'Pending execution' in kwargs['tools'][0]['description']
            repair_phase = 4 if repair_after_final_answer else 3
            if repair_after_final_answer and self.phase == 3:
                return text_response('Listo.')
            if self.phase == 2 or (self.phase == repair_phase and repair_arguments is not None):
                if repair_after_final_answer and self.phase == repair_phase:
                    assert any("Render one layout repair" in block.get("text", "")
                               for message in kwargs["messages"] for block in message["content"])
                if code_mode_budget_repair:
                    from nullion.research_budget import current_budget
                    budget = current_budget()
                    assert budget is not None
                    if self.phase == 2:
                        budget.activate()
                        budget.finish_research('model_call_limit')
                        budget.writing_calls = 100
                    else:
                        assert budget.exhausted_writer()
                        assert any("Render one layout repair" in block.get("text", "")
                                   for message in kwargs["messages"] for block in message["content"])
                inputs = {'output_path': str(output), **(arguments if self.phase == 2 else repair_arguments)}
                if code_mode_budget_repair and 'code_mode' in names:
                    program = f"created = call_tool('pdf_create', {inputs!r})\n"
                    if self.phase == 3:
                        duplicate = {**inputs, 'text_pages': ['別の内容']}
                        program += (f"duplicate = call_tool('pdf_create', {duplicate!r}, on_error='return')\n"
                                    "assert duplicate['output']['reason'] == 'pdf_page_repair_scope_mismatch'\n"
                                    "assert duplicate['output']['executed'] is False\n")
                    result = tool_response('code_mode', {'tool_names': ['pdf_create'],
                        'code': program + "created['output']"})
                else:
                    assert not code_mode_budget_repair or self.phase == 3, names
                    result = tool_response(producer, inputs)
                result['content'][0]['id'] = f"pdf-production-{self.phase}"
                return result
            assert self.phase == (repair_phase + 1 if repair_arguments is not None else 3), receipts
            if code_mode_budget_repair:
                assert 'request_tool_scope' in names, names
            return text_response('Listo.\nMEDIA:' + str(output))
    model = Provider(); runtime.model_client = model
    with TestClient(web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)) as api:
        response = api.post('/api/chat', json={'text': f'Prepara el informe {extension[1:].upper()} adjunto.' + (' ' + source_url if after_page else ''), 'conversation_id': cid}).json()
        if after_page == "direct":
            assert {producer, "code_mode"} <= model.first_offer, model.first_offer
        assert len(receipts) == (2 if repair_arguments is not None else 1) and receipts[-1].status == 'completed', (response, receipts)
        if repair_arguments is not None:
            assert receipts[0].status == 'failed' and receipts[0].output['reason'] == expected_repair_reason
        assert len(response.get('artifacts', [])) == 1, response
        downloaded = api.get(response['artifacts'][0]['url'])
        assert downloaded.status_code == 200 and downloaded.content == output.read_bytes()
        turn = next(event for event in reversed(runtime.store.list_conversation_events(cid))
                    if event.get('event_type') == 'conversation.chat_turn')
        assert turn['response_fulfilled'] is True, turn
        if after_page:
            scope = next(r for r in turn["tool_results"] if r["tool_name"] == "request_tool_scope")
            assert extension in scope["output"]["artifact_extensions"]
            assert producer in scope["output"]["available_tools"]
        if code_mode_budget_repair:
            stopped = next(row for row in turn['tool_results'] if row['tool_name'] == 'code_mode'
                           and row['status'] == 'failed')
            assert stopped['output']['stopped_native_operation_id'] == receipts[0].invocation_id
            assert model.phase == 4
            duplicate = next(row for row in turn['tool_results'] if row['tool_name'] == 'pdf_create'
                             and row['output'].get('reason') == 'pdf_page_repair_scope_mismatch')
            assert duplicate['output']['executed'] is False
        native = [row for row in turn['tool_results'] if row['tool_name'] == producer
                  and row['output'].get('executed') is not False]
        assert native[-1]['status'] == 'completed'
    receipt = dict(receipts[-1].output)
    if repair_arguments is not None: receipt['prior_failure'] = receipts[0].output
    return downloaded.content, receipt


def _inspect(data, label):
    import pypdfium2 as pdfium
    destination = Path('/outputs/pdf-pagination') if Path('/outputs').is_dir() else Path('.e2e-artifacts/pdf-pagination')
    destination.mkdir(parents=True, exist_ok=True)
    (destination / (label + '.pdf')).write_bytes(data)
    pages = []
    with pdfium.PdfDocument(data) as document:
        for number in range(len(document)):
            page = document[number]; bitmap = page.render(scale=1.25); text = page.get_textpage()
            try:
                bitmap.to_pil().save(destination / f'{label}-{number + 1}.png')
                chars = []
                for index in range(text.count_chars()):
                    left, bottom, right, top = text.get_charbox(index)
                    chars.append({'text': text.get_text_range(index, 1), 'size': pdfium.raw.FPDFText_GetFontSize(text.raw, index),
                                  'left': left, 'bottom': bottom, 'right': right, 'top': top})
                pages.append({'text': text.get_text_range(), 'chars': chars,
                              'width': page.get_width(), 'height': page.get_height()})
            finally: text.close(); bitmap.close(); page.close()
    return pages


@pytest.mark.parametrize('extension_only', [False, True])
def test_compact_sections_flow_without_reserving_five_sheets(tmp_path, monkeypatch, extension_only):
    fragments = [f'<article><h2>Sección {i}</h2><p>Registro {i} — precio 25 EUR. '
                 'Una descripción breve y una referencia verificada para esta selección.</p>'
                 f'<p>Referencia {i}: https://example.test/item/{i}</p></article>' for i in range(1, 6)]
    data, receipt = _download_report(tmp_path, monkeypatch, {'html_pages': fragments}, label='compact', extension_only=extension_only)
    pages = _inspect(data, 'compact')
    assert len(pages) == 1, [(p['text'], p['height']) for p in pages]
    for i in range(1, 6): assert f'Registro {i}' in pages[0]['text']
    assert min(char['size'] for char in pages[0]['chars'] if char['text'].strip()) >= 10
    assert receipt['pagination'] == 'flow'


@pytest.mark.parametrize('paper', ['letter', 'a4'])
def test_long_blocks_tables_and_headings_flow_at_readable_size(tmp_path, monkeypatch, paper):
    paragraph = ' '.join(f'P{i:03d} descripción' for i in range(260))
    oversized = ' '.join(f'C{i:03d} contenido' for i in range(260))
    rows = ''.join(f'<tr><td>R{i:03d}</td><td>Dato verificado {i} — detalle y fuente.</td></tr>' for i in range(40))
    markup = (f'<main style="break-inside:avoid"><h1>Informe largo — análisis</h1><p>{paragraph}</p>'
              f'<h2>Tabla de resultados</h2><table><thead><tr><th>Código</th><th>Descripción</th></tr></thead><tbody>{rows}</tbody></table>'
              f'<article style="height:130px;overflow:hidden;break-inside:avoid"><h2>Bloque extenso</h2><p>{oversized}</p></article>'
              '<h2>Conclusión enlazada</h2><p>FIRST FOLLOWING LINE. Todos los registros están presentes.</p></main>')
    data, receipt = _download_report(tmp_path, monkeypatch, {'html_pages': [markup], 'page_size': paper}, label='long-' + paper)
    pages = _inspect(data, 'long-' + paper)
    assert 3 <= len(pages) <= 5, [p['text'] for p in pages]
    visible = '\n'.join(page['text'] for page in pages)
    for prefix, count in [('P', 260), ('C', 260), ('R', 40)]:
        for i in range(count): assert f'{prefix}{i:03d}' in visible, (prefix, i, visible)
    assert sum('Código' in page['text'] for page in pages) >= 2  # Native Chromium repeats thead.
    assert any('Conclusión enlazada' in p['text'] and 'FIRST FOLLOWING LINE' in p['text'] for p in pages)
    for index, page in enumerate(pages):
        expected_size = (612, 792) if paper == 'letter' else (595.28, 841.89)
        assert abs(page['width'] - expected_size[0]) < 1 and abs(page['height'] - expected_size[1]) < 1
        chars = [c for c in page['chars'] if c['text'].strip()]
        assert chars and min(c['size'] for c in chars) >= 10
        assert all(c['left'] >= 28 and c['right'] <= page['width'] - 28 and c['bottom'] >= 28 and c['top'] <= page['height'] - 28 for c in chars)
        if index < len(pages) - 1:
            assert min(c['bottom'] for c in chars) < page['height'] * .32, (index, page['text'])
    assert receipt['pagination_receipt']['scale'] == 1


@pytest.mark.parametrize('paper', ['letter', 'a4'])
def test_explicit_section_boundaries_are_preserved_without_shrinking(tmp_path, monkeypatch, paper):
    data, receipt = _download_report(tmp_path, monkeypatch, {'text_pages': ['# Primera sección\n\nContenido UNO.', '# Deuxième section\n\nContenu DEUX.'],
        'page_size': paper, 'pagination': 'pages', 'expected_page_count': 2}, label='pages-' + paper)
    pages = _inspect(data, 'pages-' + paper)
    assert len(pages) == 2
    assert 'UNO' in pages[0]['text'] and 'DEUX' not in pages[0]['text'] and 'DEUX' in pages[1]['text']
    assert receipt['pagination'] == 'pages'
    assert min(c['size'] for p in pages for c in p['chars'] if c['text'].strip()) >= 10


@pytest.mark.parametrize("code_mode_budget_repair", [False, True], ids=["direct", "code-mode-soft-limit"])
def test_wrong_page_count_repair_delivers_only_the_corrected_pdf(tmp_path, monkeypatch, code_mode_budget_repair):
    from nullion.tool_repair_contract import tool_repair_kind

    label = "typed-page-repair-code-mode" if code_mode_budget_repair else "typed-page-repair"
    data, receipt = _download_report(tmp_path, monkeypatch, {
        "text_pages": ["Contenido A", "Contenido B"], "expected_page_count": 1,
    }, label=label, repair_arguments={
        "text_pages": ["Contenido A\n\nContenido B"], "expected_page_count": 1,
    }, expected_repair_reason="artifact_page_count_mismatch", code_mode_budget_repair=code_mode_budget_repair)
    pages = _inspect(data, label)
    assert len(pages) == 1 and all(value in pages[0]["text"] for value in ("Contenido A", "Contenido B"))
    from nullion.tools import ToolResult
    failed = ToolResult("wrong-page-count", "pdf_create", "failed", receipt["prior_failure"])
    assert tool_repair_kind(failed) == "repair_existing_artifact"


def test_delivery_attempt_repairs_required_pdf_before_publication(tmp_path, monkeypatch):
    data, receipt = _download_report(tmp_path, monkeypatch, {
        "text_pages": ["Contenido A", "Contenido B"], "expected_page_count": 1,
    }, label="repair-before-delivery", repair_arguments={
        "text_pages": ["Contenido A\n\nContenido B"], "expected_page_count": 1,
    }, expected_repair_reason="artifact_page_count_mismatch", repair_after_final_answer=True)
    page, = _inspect(data, "repair-before-delivery")
    assert "Contenido A" in page["text"] and "Contenido B" in page["text"]
    assert receipt["prior_failure"]["page_count"] == 2


def test_modest_overflow_fits_authored_flyer_without_clipping(tmp_path, monkeypatch):
    markup = (
        '<main style="font-size:16pt"><h1>Festival del barrio</h1>'
        '<section style="height:460px">Programa de la tarde</section>'
        '<section style="height:460px">Detalles de acceso</section>'
        '<p>Entrada gratuita hasta las 21:00.</p></main>'
    )
    data, receipt = _download_report(tmp_path, monkeypatch, {
        "html_pages": [markup], "expected_page_count": 1,
    }, label="fit-authored-flyer")
    page, = _inspect(data, "fit-authored-flyer")
    assert receipt["pagination_receipt"]["overflow"] == "fit_to_requested_pages"
    for line in ("Festival del barrio", "Programa de la tarde", "Detalles de acceso", "Entrada gratuita"):
        assert line in page["text"]
    assert min(c["size"] for c in page["chars"] if c["text"].strip()) >= 10


def test_oversized_exact_page_constraint_is_repairable_without_losing_content(tmp_path, monkeypatch):
    from playwright.sync_api import sync_playwright
    from nullion.tools import ToolInvocation, _build_pdf_create_handler
    with sync_playwright() as playwright:
        monkeypatch.setenv('NULLION_CHROMIUM_EXECUTABLE', playwright.chromium.executable_path)
    target = tmp_path / 'overflow.pdf'
    markup = '<article><h1>Informe completo</h1><p>' + ' '.join(f'COMPLETE{i:04d}' for i in range(1500)) + '</p></article>'
    result = _build_pdf_create_handler(tmp_path)(ToolInvocation('overflow', 'pdf_create', 'operator', {
        'output_path': str(target), 'html_pages': [markup], 'expected_page_count': 1}))
    assert result.status == 'failed' and result.output['reason'] == 'artifact_page_count_mismatch', result
    assert result.output['recovery']['kind'] == 'repair_existing_artifact'
    assert not result.output.get('artifact_paths')
    pages = _inspect(target.read_bytes(), 'exact-overflow')
    assert len(pages) > 1
    visible = '\n'.join(p['text'] for p in pages)
    assert all(f'COMPLETE{i:04d}' in visible for i in range(1500))
    assert min(c['size'] for p in pages for c in p['chars'] if c['text'].strip()) >= 10


def test_indexed_media_are_embedded_once_when_sections_are_fewer_than_images(tmp_path, monkeypatch):
    from PIL import Image
    from pypdf import PdfReader
    colors = [(210, 30, 40), (20, 170, 60), (30, 60, 220)]
    sources = []
    for index, color in enumerate(colors):
        path = tmp_path / f'source-{index}.png'; Image.new('RGB', (90 + index * 10, 70), color).save(path); sources.append(str(path))
    data, receipt = _download_report(tmp_path, monkeypatch, {'html_pages': [
        '<h2>Primer conjunto</h2><p>Registro asociado UNO.</p>',
        '<h2>Segundo conjunto</h2><p>Registros asociados DOS y TRES.</p>'],
        'image_paths': sources}, label='indexed-media')
    pages = _inspect(data, 'indexed-media')
    assert receipt['source_image_paths'] == sources
    images = [Image.open(io.BytesIO(image.data)).convert('RGB') for page in PdfReader(io.BytesIO(data)).pages for image in page.images]
    try:
        assert len(images) == 3
        assert sorted(image.getpixel((5, 5)) for image in images) == sorted(colors)
    finally:
        for image in images: image.close()
    assert all(label in '\n'.join(p['text'] for p in pages) for label in ('UNO', 'DOS', 'TRES'))


@pytest.mark.parametrize('design', ['original-flyer', 'responsive-extra-media'])
def test_authored_oversized_posters_preserve_content_and_report_count_constraint(tmp_path, monkeypatch, design):
    from playwright.sync_api import sync_playwright
    from nullion.tools import ToolInvocation, _build_pdf_create_handler
    from tests.test_inline_svg_media import SVG
    with sync_playwright() as playwright:
        monkeypatch.setenv('NULLION_CHROMIUM_EXECUTABLE', playwright.chromium.executable_path)
    directory = Path(__file__).parents[1] / 'fixtures/artifacts'
    if design == 'original-flyer':
        markup = (directory / 'inline_svg_flyer.html').read_text(); images = []
    else:
        import re
        from PIL import Image
        markup = re.sub(r'<img\s[^>]+>', SVG, (directory / 'responsive_poster.html').read_text())
        source = tmp_path / 'extra.png'; Image.new('RGB', (200, 100), 'purple').save(source); images = [str(source)]
    output = tmp_path / 'poster.pdf'
    result = _build_pdf_create_handler(tmp_path)(ToolInvocation('poster-size', 'pdf_create', 'operator', {
        'output_path': str(output), 'html_pages': [markup], 'image_paths': images, 'expected_page_count': 1},
        flow_context={'required_embedded_media_extensions': ['.pdf']}))
    assert result.status == 'failed' and result.output['reason'] == 'artifact_page_count_mismatch', result
    pages = _inspect(output.read_bytes(), design)
    compact = ''.join(''.join(page['text'] for page in pages).split())
    assert 'STAGEFORMATQA' in compact and 'Community'.lower() in compact.lower()
    assert result.output['page_count'] == len(pages) > 1
    assert result.output['inspection']['embedded_image_count'] == (1 if design == 'original-flyer' else 2)


def test_typed_card_sections_flow_together_with_readable_bodies(tmp_path, monkeypatch):
    content = [{'title': f'Colección {section}', 'cards': [
        {'heading': f'Ficha {index}', 'text': f'REGISTRO{index} — detalles verificados, precio 25 EUR y referencia de la selección.'}
        for index in range(section * 4, section * 4 + 4)]} for section in range(2)]
    data, receipt = _download_report(tmp_path, monkeypatch, {'card_pages': content}, label='cards')
    pages = _inspect(data, 'cards'); assert len(pages) == 1
    assert all(f'REGISTRO{i}' in pages[0]['text'] for i in range(8))
    assert min(c['size'] for c in pages[0]['chars'] if c['text'].strip()) >= 10
    assert receipt['pagination_receipt']['section_count'] == 2


def test_long_pdf_edit_appendix_preserves_base_media_and_every_text_record(tmp_path, monkeypatch):
    from PIL import Image
    from pypdf import PdfReader
    from playwright.sync_api import sync_playwright
    from nullion.tools import ToolInvocation, _build_pdf_create_handler, _build_pdf_edit_handler
    with sync_playwright() as playwright:
        monkeypatch.setenv('NULLION_CHROMIUM_EXECUTABLE', playwright.chromium.executable_path)
    create = _build_pdf_create_handler(tmp_path)
    base, extra = tmp_path / 'base.pdf', tmp_path / 'extra.pdf'
    for path, label in [(base, 'ORIGINAL BASE'), (extra, 'APPENDED PDF')]:
        result = create(ToolInvocation(label, 'pdf_create', 'operator', {'output_path': str(path), 'text_pages': [label]}))
        assert result.status == 'completed', result
    original = base.read_bytes(); output = tmp_path / 'edited.pdf'
    picture = tmp_path / 'append.png'; Image.new('RGB', (80, 60), 'orange').save(picture)
    text = ' '.join(f'APPEND{i:04d}' for i in range(1300))
    result = _build_pdf_edit_handler(tmp_path)(ToolInvocation('edit-long', 'pdf_edit', 'operator', {
        'input_path': str(base), 'output_path': str(output), 'append_pdf_paths': [str(extra)],
        'append_image_paths': [str(picture)], 'append_text_pages': [text]}))
    assert result.status == 'completed', result
    pages = _inspect(output.read_bytes(), 'edited-long')
    assert base.read_bytes() == original and 'ORIGINAL BASE' in pages[0]['text'] and 'APPENDED PDF' in pages[1]['text']
    assert len(PdfReader(output).pages[2].images) == 1
    visible = '\n'.join(p['text'] for p in pages[3:])
    assert all(f'APPEND{i:04d}' in visible for i in range(1300))
    assert len(pages) >= 6 and not list(tmp_path.glob('.*-text-*.pdf'))
    assert min(c['size'] for p in pages[3:] for c in p['chars'] if c['text'].strip()) >= 10


def test_short_fixed_height_card_cannot_hide_its_last_lines(tmp_path, monkeypatch):
    from PIL import Image
    markup = '<main><article style="height:50px;overflow:hidden"><h2>Ficha breve</h2>' + ''.join(
        f'<p>Registro corto {index} — contenido legible.</p>' for index in range(4)) + '<p style="color:#c00000">FINAL VISIBLE</p></article></main>'
    data, _ = _download_report(tmp_path, monkeypatch, {'html_pages': [markup]}, label='short-clipped-card')
    pages = _inspect(data, 'short-clipped-card')
    assert len(pages) == 1 and 'FINAL VISIBLE' in pages[0]['text']
    destination = Path('/outputs/pdf-pagination') if Path('/outputs').is_dir() else Path('.e2e-artifacts/pdf-pagination')
    with Image.open(destination / 'short-clipped-card-1.png') as bitmap:
        assert sum(1 for r, g, b in bitmap.convert('RGB').getdata() if r > 120 and g < 60 and b < 60) > 80


def test_mixed_authored_media_require_exact_placement_before_download(tmp_path, monkeypatch):
    from PIL import Image
    from pypdf import PdfReader
    sources = []
    colors = [(180, 25, 35), (25, 150, 65)]
    for index, color in enumerate(colors):
        path = tmp_path / f'authored-{index}.png'; Image.new('RGB', (80, 60), color).save(path); sources.append(str(path))
    args = {'html_pages': [f'<h1>Selección completa</h1><img src="{sources[0]}">'], 'image_paths': sources}
    repaired = {'html_pages': [f'<h1>Selección completa</h1><img src="{sources[0]}"><img src="{sources[1]}">'], 'image_paths': sources}
    data, receipt = _download_report(tmp_path, monkeypatch, args, label='mixed-media', repair_arguments=repaired)
    assert receipt['prior_failure']['unplaced_media_paths'] == [sources[1]]
    assert receipt['prior_failure']['recovery']['kind'] == 'correct_arguments'
    images = [Image.open(io.BytesIO(image.data)).convert('RGB') for page in PdfReader(io.BytesIO(data)).pages for image in page.images]
    try:
        assert len(images) == 2 and sorted(image.getpixel((5, 5)) for image in images) == sorted(colors)
    finally:
        for image in images: image.close()
    _inspect(data, 'mixed-media')


def test_native_card_image_keeps_authored_max_height(tmp_path, monkeypatch):
    import math
    from PIL import Image
    from pypdf import PdfReader
    path = tmp_path / 'portrait.png'; Image.new('RGB', (400, 1600), '#e8a53b').save(path)
    data, _ = _download_report(tmp_path, monkeypatch, {'card_pages': [{'title': 'Tarjeta compacta', 'cards': [
        {'heading': 'Imagen completa', 'text': 'Conservar proporciones y tamaño editorial.', 'image_path': str(path)}]}]}, label='image-height')
    pages = _inspect(data, 'image-height'); assert len(pages) == 1
    heights = []
    document = PdfReader(io.BytesIO(data))
    def capture(operator, operands, matrix, text_matrix):
        if operator == b'Do':
            image = document.pages[0]['/Resources']['/XObject'][operands[0]].get_object()
            if image.get('/Subtype') == '/Image': heights.append(math.hypot(matrix[2], matrix[3]))
    document.pages[0].extract_text(visitor_operand_before=capture)
    assert len(heights) == 1 and 90 <= heights[0] <= 98, heights  # Native 130 CSS px = 97.5 pt.


@pytest.mark.parametrize('named', [False, True])
def test_typed_paper_size_cannot_be_silently_scaled_by_authored_page_rules(tmp_path, monkeypatch, named):
    selector = 'oversized:first' if named else ''
    markup = (f'<style>@page {selector} {{size:A3!important;margin:2in!important}}'
              + ('main{page:oversized}' if named else '')
              + '</style><main><p style="font-size:12pt">PAPER CONTRACT — tamaño legible</p></main>')
    label = 'paper-contract-' + ('named' if named else 'ordinary')
    data, _ = _download_report(tmp_path, monkeypatch, {'html_pages': [markup], 'page_size': 'letter'}, label=label)
    pages = _inspect(data, label); assert len(pages) == 1
    assert abs(pages[0]['width'] - 612) < 1 and abs(pages[0]['height'] - 792) < 1
    assert min(c['size'] for c in pages[0]['chars'] if c['text'].strip()) >= 11.9
    assert min(c['top'] - c['bottom'] for c in pages[0]['chars'] if c['text'] in 'PAPER') >= 7.8
    assert min(c['left'] for c in pages[0]['chars'] if c['text'].strip()) < 35  # fixed .42in margin


@pytest.mark.parametrize('scenario', ['one_selected', 'unique_pending', 'two_pending', 'missing_file',
    'duplicate_binding', 'distinct_formats'])
def test_selected_package_validates_pending_file_bindings(tmp_path, monkeypatch, scenario):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass
    from nullion.tools import _build_file_write_handler, _build_pdf_create_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    cid = 'web:artifact-outcome-package'
    root = artifact_root_for_principal(cid)
    root.mkdir(parents=True, exist_ok=True)
    keys = ('informe', 'anexo') if scenario == 'distinct_formats' else ('informe', 'anexo', 'borrador')
    paths = {key: root / f'{key}.pdf' for key in keys}
    if scenario == 'distinct_formats':
        paths['anexo'] = paths['anexo'].with_suffix('.csv')
    outcome_keys = ('informe',) if scenario == 'one_selected' else ('informe', 'anexo')
    final_names = {paths[key].name for key in outcome_keys}
    formats = list(dict.fromkeys(path.suffix for path in paths.values()))
    producers = ['pdf_create', 'file_write'] if scenario == 'distinct_formats' else ['pdf_create']
    native = _build_pdf_create_handler(tmp_path, allowed_roots=[tmp_path])
    receipts = {}

    def create(invocation):
        result = native(invocation)
        if result.status == 'completed':
            receipts[Path(result.output['artifact_path']).stem] = result
        return result

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('pdf_create', 'Create a local PDF', ToolRiskLevel.LOW,
                              ToolSideEffectClass.WRITE, False, 30), create)
    if 'file_write' in producers:
        registry.register(ToolSpec('file_write', 'Write CSV', ToolRiskLevel.LOW,
                                  ToolSideEffectClass.WRITE, False, 15),
                          _build_file_write_handler(tmp_path, allowed_roots=[tmp_path]))

    class Provider:
        phase = 0

        def create(self, **kwargs):
            from json import JSONDecoder

            from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

            protocol = workflow_provider_reply(kwargs)
            if protocol is not None:
                return protocol
            names = {tool['name'] for tool in kwargs.get('tools', [])}
            if 'select_attachment_format' in names:
                return tool_response('select_attachment_format', {'extension': extension, 'confidence': 1, 'output_kind': 'attachment'})
            if 'select_artifact_delivery' in names:
                text = kwargs['messages'][0]['content'][0]['text']
                candidates, _ = JSONDecoder().raw_decode(text.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1].lstrip())

                wanted = {paths['anexo'].name} if scenario == 'missing_file' else final_names
                selection = {Path(row['filename']).stem: row['candidate_id'] for row in candidates
                             if row['filename'] in wanted}
                bindings = []
                if scenario in {'two_pending', 'duplicate_binding', 'distinct_formats'}:
                    bindings = [{'outcome_id': key, 'candidate_id': selection[key]} for key in ('informe', 'anexo')]
                    if scenario == 'duplicate_binding':
                        bindings[1]['candidate_id'] = bindings[0]['candidate_id']
                return tool_response('select_artifact_delivery', {
                    'status': 'selected', 'selected_ids': list(selection.values()),
                    'required_html_variants': [], 'artifact_outcome_bindings': bindings,
                    'reason': 'Selección final.'})
            if not names:
                return text_response('{}')
            self.phase += 1
            if self.phase == 1:
                return tool_response('request_tool_scope', {'capabilities': ['local_files'],
                    'tool_names': producers, 'artifact_extensions': formats,
                    'required_outcomes': [{'id': key, 'kind': 'artifact', 'description': f'Entregar {paths[key].name}'}
                                          for key in outcome_keys]})
            if 2 <= self.phase < 2 + len(keys):
                key = keys[self.phase - 2]
                path = paths[key]
                if path.suffix == '.csv':
                    reply = tool_response('file_write', {'path': str(path), 'content': 'Nombre,Valor\nCedar,37\n'})
                else:
                    reply = tool_response('pdf_create', {'output_path': str(path), 'text_pages': [key]})
                reply['content'][0]['id'] = f'package-{key}'
                return reply
            if self.phase == 5 and scenario in {'unique_pending', 'missing_file'}:
                receipt = receipts['informe']
                reply = tool_response('request_tool_scope', {'capabilities': ['local_files'],
                    'outcome_updates': [{'id': 'informe', 'status': 'verified', 'evidence': [{
                        'invocation_id': receipt.invocation_id, 'json_pointer': '/artifact_path',
                        'value': str(paths['informe'])}]}]})
                reply['content'][0]['id'] = 'package-bind-first'
                return reply
            return text_response('Los archivos están preparados.\n' + '\n'.join(
                'MEDIA:' + str(paths[key]) for key in keys))

    model = Provider()
    runtime.model_client = model
    with TestClient(web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)) as api:
        prompt = 'Crea y adjunta ' + ' y '.join(paths[key].name for key in outcome_keys) + '.'
        response = api.post('/api/chat', json={'text': prompt, 'conversation_id': cid})
        assert response.status_code == 200
        result = response.json()
        turn = next(event for event in reversed(runtime.store.list_conversation_events(cid))
                    if event.get('event_type') == 'conversation.chat_turn')
        complete_package = scenario in {'one_selected', 'unique_pending', 'two_pending', 'distinct_formats'}
        assert turn['response_fulfilled'] is complete_package, (result, turn)
        if complete_package:
            assert {row['name'] for row in result['artifacts']} == final_names
            for row in result['artifacts']:
                assert api.get(row['url']).content == paths[Path(row['name']).stem].read_bytes()


@pytest.mark.parametrize('operation', ['pdf_create', 'pdf_edit'])
def test_rejected_pdf_replacement_preserves_verified_file_and_producer(tmp_path, monkeypatch, operation):
    from playwright.sync_api import sync_playwright
    from nullion.artifact_lifecycle import filter_delivery_paths
    from nullion.tools import ToolInvocation, _build_pdf_create_handler, _build_pdf_edit_handler

    with sync_playwright() as playwright:
        monkeypatch.setenv('NULLION_CHROMIUM_EXECUTABLE', playwright.chromium.executable_path)
    target = tmp_path / 'informe.pdf'
    create = _build_pdf_create_handler(tmp_path)
    first = create(ToolInvocation('initial', 'pdf_create', 'operator', {
        'output_path': str(target), 'text_pages': ['Contenido original'], 'expected_page_count': 1}))
    assert first.status == 'completed'
    original_bytes = target.read_bytes()
    if operation == 'pdf_edit':
        handler = _build_pdf_edit_handler(tmp_path)
        arguments = {'input_path': str(target), 'append_text_pages': ['Apéndice']}
    else:
        handler = create
        arguments = {'text_pages': ['Primero', 'Segundo']}
    rejected = handler(ToolInvocation('invalid', operation, 'operator', {
        **arguments, 'output_path': str(target), 'expected_page_count': 1}))
    assert rejected.status == 'failed' and rejected.output['reason'] == 'artifact_page_count_mismatch'
    assert rejected.output['previous_output_preserved'] is True
    assert rejected.output['path'] == rejected.output['recovery']['path'] == str(target)
    assert not rejected.output.get('artifact_paths')
    assert target.read_bytes() == original_bytes
    assert filter_delivery_paths([str(target)], [first, rejected]) == [str(target)]
    assert not list(tmp_path.glob('.nullion-pdf-*.pdf'))

    replaced = handler(ToolInvocation('corrected', operation, 'operator', {
        **arguments, 'output_path': str(target), 'expected_page_count': 2}))
    assert replaced.status == 'completed' and replaced.output['artifact_paths'] == [str(target)]
    assert target.read_bytes() != original_bytes
    assert filter_delivery_paths([str(target)], [first, rejected, replaced]) == [str(target)]


def test_page_then_unplanned_file(tmp_path, monkeypatch):
    data, _ = _download_report(tmp_path, monkeypatch, {"text_pages": ["Horario 14:27"]},
                               label="page-file", after_page=True)
    assert data.startswith(b"%PDF")


def test_page_then_unplanned_spreadsheet(tmp_path, monkeypatch):
    from openpyxl import load_workbook
    data, _ = _download_report(tmp_path, monkeypatch, {"columns": ["Horario"], "rows": [["14:27"]]},
                               label="page-sheet", after_page=True, extension=".xlsx")
    book = load_workbook(io.BytesIO(data), read_only=True)
    try:
        assert book.active["A2"].value == "14:27"
    finally:
        book.close()


@pytest.mark.parametrize("extension", [".pdf", ".xlsx"])
def test_page_selects_producer_before_draft(tmp_path, monkeypatch, extension):
    arguments = {"text_pages": ["Horario 14:27"]} if extension == ".pdf" else {
        "columns": ["Horario"], "rows": [["14:27"]]}
    data, _ = _download_report(tmp_path, monkeypatch, arguments, label="direct-page",
                               after_page="direct", extension=extension)
    assert data.startswith(b"%PDF" if extension == ".pdf" else b"PK")


def test_word_download_opens_before_table_without_duplicate_heading(tmp_path, monkeypatch):
    from docx import Document
    from docx.table import Table

    data, _ = _download_report(tmp_path, monkeypatch, {
        "title": "Entrega", "sections": [{"heading": "Entrega", "body": "Faltan dos revisiones."}],
        "tables": [{"headers": ["Persona", "Tarea"], "rows": [["Ana", "Verificar los permisos de acceso"]]}],
    }, label="word-opening", extension=".docx")
    doc = Document(io.BytesIO(data))
    assert ["table" if isinstance(b, Table) else b.text for b in doc.iter_inner_content()] == [
        "Entrega", "Faltan dos revisiones.", "table"]
    assert doc.tables[0].cell(1, 1).text == "Verificar los permisos de acceso"
